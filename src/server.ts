import http from "node:http";
import https from "node:https";

import type { Readable } from "node:stream";

import { HOP_HEADERS, isRequestScopedFailure, type KeyState } from "./core.ts";
import { upstreamParts } from "./upstream.ts";
import type { UpstreamConfig } from "./upstreams.ts";

export interface GatewayServer {
	server: http.Server;
	host: string;
	port: number;
	close(): Promise<void>;
}

/**
 * server.ts 只依赖 Pool 的窄接口，不直接触碰 key 表、上游健康表等内部字段。
 * `acquireKey` / `noteFailure` / `computeSignal` 是核心调度面；其余方法用于多上游转发。
 */
export interface GatewayPool {
	readonly cfg: {
		models?: string[];
		timeout_s?: number;
		max_attempts?: number;
	};
	enabledCount(): number;
	acquireKey(exclude?: Set<string>): KeyState | null;
	acquireRoute(exclude?: Set<string>): { key: KeyState; upstream: UpstreamConfig } | null;
	releaseKey(k: KeyState, success?: boolean): void;
	noteFailure(
		k: KeyState,
		kind: string,
		opts?: { retryAfter?: string | null; body?: string },
	): Promise<void>;
	computeSignal(nowMs?: number): Record<string, any>;
	nextRetryAfter(nowMs?: number, includeQuota?: boolean): number;
	classifyResponse(status: number, bodyText: string): string;
	markUpstreamSuccess(upstream: UpstreamConfig): void;
	markUpstreamFailure(upstream: UpstreamConfig, error?: string): void;
}

export type RouteHandler = (
	req: http.IncomingMessage,
	res: http.ServerResponse,
	ctx: RequestContext,
) => void | Promise<void>;

export type MaybePromise<T> = T | Promise<T>;

/** 请求钩子上下文；transformResponse 额外带 key/upstream/status。 */
export interface RequestContext {
	method: string;
	path: string;
	url: URL;
	req: http.IncomingMessage;
	res: http.ServerResponse;
	body?: Buffer;
}

export interface ResponseContext extends RequestContext {
	key?: KeyState;
	upstream?: UpstreamConfig;
	status?: number;
	upstreamHeaders?: http.IncomingHttpHeaders;
}

export type TransformRequest = (
	body: Buffer,
	ctx: RequestContext,
) => MaybePromise<Buffer | Uint8Array | string | Record<string, any>>;

export type TransformResponse = (
	stream: Readable,
	ctx: ResponseContext,
) => MaybePromise<Readable | void>;

export interface GatewayServerOptions {
	/**
	 * 自定义路由：键为 `"METHOD /path"`（如 `"GET /metrics"`），或仅 `"/path"` 匹配任意方法。
	 * 在 onRequest 之后、内置路由之前匹配；处理器自行响应（可用 `sendJson` 外的标准 res API）。
	 */
	routes?: Record<string, RouteHandler>;
	/** 每个 HTTP 请求进入时调用；返回 false 或已结束响应可短路后续处理。 */
	onRequest?: (
		req: http.IncomingMessage,
		res: http.ServerResponse,
		ctx: RequestContext,
	) => MaybePromise<void | boolean>;
	/** POST /v1/* 读取请求体后、转发前改写请求体；可返回 Buffer/Uint8Array/string/对象。 */
	transformRequest?: TransformRequest;
	/** 上游成功响应流透传前改写；返回新可读流（或 undefined 保持原流）。 */
	transformResponse?: TransformResponse;
}

function sendJson(
	res: http.ServerResponse,
	status: number,
	obj: unknown,
	extraHeaders: Record<string, string> = {},
): void {
	const body = Buffer.from(JSON.stringify(obj), "utf8");
	if (res.headersSent) return;
	res.writeHead(status, {
		"Content-Type": "application/json",
		"Content-Length": String(body.length),
		...extraHeaders,
	});
	try {
		res.end(body);
	} catch {
		/* client gone */
	}
}

function copyHeaders(src: http.IncomingHttpHeaders, skipContentLength: boolean): Record<string, string> {
	const out: Record<string, string> = {};
	for (const [k, v] of Object.entries(src)) {
		const lk = k.toLowerCase();
		if (HOP_HEADERS.has(lk) || lk === "server" || lk === "date") continue;
		if (skipContentLength && lk === "content-length") continue;
		if (v == null) continue;
		out[k] = Array.isArray(v) ? v.join(", ") : v;
	}
	return out;
}

export function createGatewayServer(
	pool: GatewayPool,
	options: GatewayServerOptions = {},
): GatewayServer {
	const server = http.createServer((req, res) => {
		handleRequest(pool, options, req, res).catch((e) => {
			console.error(`[pool-gate] request error: ${e?.stack || e}`);
			if (!res.headersSent) {
				sendJson(res, 502, { error: { message: "internal gateway error", type: "upstream_error" } });
			} else {
				res.destroy();
			}
		});
	});
	server.keepAliveTimeout = 65_000;
	return {
		server,
		host: "",
		port: 0,
		close() {
			return new Promise<void>((resolve) => server.close(() => resolve()));
		},
	};
}

function makeContext(
	req: http.IncomingMessage,
	res: http.ServerResponse,
	url: URL,
	body?: Buffer,
): RequestContext {
	return {
		method: req.method || "GET",
		path: url.pathname,
		url,
		req,
		res,
		...(body !== undefined ? { body } : {}),
	};
}

function matchRoute(
	routes: Record<string, RouteHandler> | undefined,
	method: string,
	path: string,
): RouteHandler | undefined {
	if (!routes) return undefined;
	const upper = method.toUpperCase();
	const exact = routes[`${upper} ${path}`];
	if (exact) return exact;
	return routes[path];
}

async function handleRequest(
	pool: GatewayPool,
	options: GatewayServerOptions,
	req: http.IncomingMessage,
	res: http.ServerResponse,
): Promise<void> {
	const url = new URL(req.url || "/", "http://localhost");
	const path = url.pathname;
	const method = (req.method || "GET").toUpperCase();
	const ctx = makeContext(req, res, url);

	if (options.onRequest) {
		const cont = await options.onRequest(req, res, ctx);
		if (cont === false || res.writableEnded) return;
	}

	const route = matchRoute(options.routes, method, path);
	if (route) {
		await route(req, res, ctx);
		return;
	}

	if (req.method === "GET") {
		if (path === "/healthz") {
			sendJson(res, 200, { ok: true, service: "pool-gate" });
			return;
		}
		if (path === "/pool/status" || path === "/pool/signal") {
			sendJson(res, 200, pool.computeSignal());
			return;
		}
		if (path === "/v1/models") {
			const models = pool.cfg.models || [];
			sendJson(res, 200, {
				object: "list",
				data: models.map((id) => ({ id, object: "model", created: 0, owned_by: "pool" })),
			});
			return;
		}
		sendJson(res, 404, { error: { message: `not found: ${path}`, type: "not_found" } });
		return;
	}

	if (req.method === "POST") {
		if (!path.startsWith("/v1/")) {
			sendJson(res, 404, { error: { message: `not found: ${path}`, type: "not_found" } });
			return;
		}
		let body = await readBody(req);
		const bodyCtx = makeContext(req, res, url, body);
		if (options.transformRequest) {
			const transformed = await options.transformRequest(body, bodyCtx);
			body = normalizeRequestBody(transformed);
			bodyCtx.body = body;
		}
		await proxy(pool, options, req, res, url, bodyCtx, body);
		return;
	}

	sendJson(res, 404, { error: { message: `not found: ${path}`, type: "not_found" } });
}

function normalizeRequestBody(body: Buffer | Uint8Array | string | Record<string, any>): Buffer {
	if (Buffer.isBuffer(body)) return body;
	if (body instanceof Uint8Array) return Buffer.from(body);
	if (typeof body === "string") return Buffer.from(body);
	return Buffer.from(JSON.stringify(body ?? {}), "utf8");
}

function readBody(req: http.IncomingMessage): Promise<Buffer> {
	return new Promise((resolve, reject) => {
		const chunks: Buffer[] = [];
		req.on("data", (c: Buffer) => chunks.push(c));
		req.on("end", () => resolve(Buffer.concat(chunks)));
		req.on("error", reject);
	});
}

interface UpstreamResponse {
	status: number;
	headers: http.IncomingHttpHeaders;
	res: http.IncomingMessage;
	req: http.ClientRequest;
}

function sendUpstream(
	cfg: GatewayPool["cfg"],
	upstreamUrl: string,
	method: string,
	upstreamPath: string,
	body: Buffer,
	headers: Record<string, string>,
	key: string,
): Promise<UpstreamResponse> {
	return new Promise((resolve, reject) => {
		const up = upstreamParts({ url: upstreamUrl });
		const mod = up.scheme === "https" ? https : http;
		const hdrs = { ...headers, Authorization: `Bearer ${key}`, "Content-Length": String(body.length) };
		const creq = mod.request(
			{
				hostname: up.host,
				port: up.port,
				path: upstreamPath,
				method,
				headers: hdrs,
				agent: false,
			},
			(ures) => resolve({ status: ures.statusCode ?? 0, headers: ures.headers, res: ures, req: creq }),
		);
		creq.setTimeout(Number(cfg.timeout_s || 1200) * 1000, () => {
			creq.destroy(new Error("upstream timeout"));
		});
		creq.on("error", reject);
		creq.end(body);
	});
}

function readErrorBody(res: http.IncomingMessage, limit = 1024 * 1024): Promise<Buffer> {
	return new Promise((resolve) => {
		const chunks: Buffer[] = [];
		let size = 0;
		res.on("data", (c: Buffer) => {
			if (size < limit) {
				const take = c.subarray(0, limit - size);
				chunks.push(take);
				size += take.length;
			}
		});
		res.on("end", () => resolve(Buffer.concat(chunks)));
		res.on("error", () => resolve(Buffer.concat(chunks)));
		res.on("close", () => resolve(Buffer.concat(chunks)));
	});
}

async function proxy(
	pool: GatewayPool,
	options: GatewayServerOptions,
	req: http.IncomingMessage,
	res: http.ServerResponse,
	url: URL,
	ctx: RequestContext,
	body: Buffer,
): Promise<void> {
	const path = url.pathname;
	const cfg = pool.cfg;
	const baseHeaders: Record<string, string> = {};
	for (const [k, v] of Object.entries(req.headers)) {
		const lk = k.toLowerCase();
		if (HOP_HEADERS.has(lk) || lk === "authorization") continue;
		if (v == null) continue;
		baseHeaders[k] = Array.isArray(v) ? v.join(", ") : v;
	}
	baseHeaders["Content-Length"] = String(body.length);

	const excluded = new Set<string>();
	const maxAttempts = Math.max(1, Math.min(pool.enabledCount() || 1, Number(cfg.max_attempts || 6)));
	let last: { status: number; headers: http.IncomingHttpHeaders; body: Buffer } | null = null;
	let attempts = 0;
	let clientGone = false;
	res.on("close", () => {
		if (!res.writableEnded) clientGone = true;
	});

	while (attempts < maxAttempts) {
		attempts += 1;
		const route = pool.acquireRoute(excluded);
		if (!route) break;
		const { key: k, upstream } = route;
		const upParts = upstreamParts({ url: upstream.url });
		const upstreamPath = upParts.prefix + path.slice("/v1".length);
		try {
			const upRes = await sendUpstream(
				cfg,
				upstream.url,
				req.method || "POST",
				upstreamPath,
				body,
				baseHeaders,
				k.value,
			);
			const status = upRes.status;
			if (status < 500) pool.markUpstreamSuccess(upstream);
			if (status >= 200 && status < 300) {
				console.log(`[pool-gate] upstream=${upstream.name} key=${k.name} status=${status} action=serve path=${path}`);
				pool.releaseKey(k, true);
				let outStream: Readable = upRes.res;
				let transformed = false;
				if (options.transformResponse) {
					const rctx: ResponseContext = {
						...ctx,
						key: k,
						upstream,
						status,
						upstreamHeaders: upRes.headers,
						body,
					};
					const next = await options.transformResponse(upRes.res, rctx);
					if (next && next !== upRes.res) {
						outStream = next;
						transformed = true;
					}
				}
				streamSuccess(res, upRes, outStream, transformed);
				return;
			}
			const errBody = await readErrorBody(upRes.res);
			const text = errBody.toString("utf8");
			const kind = pool.classifyResponse(status, text);
			const retryAfter = upRes.headers["retry-after"];
			if (isRequestScopedFailure(kind)) {
				pool.releaseKey(k, false);
				sendUpstreamError(res, status, upRes.headers, errBody);
				return;
			}
			if (status >= 500) pool.markUpstreamFailure(upstream, `HTTP ${status}`);
			console.log(
				`[pool-gate] upstream=${upstream.name} key=${k.name} status=${status} kind=${kind} action=rotate path=${path}`,
			);
			await pool.noteFailure(k, kind, {
				retryAfter: Array.isArray(retryAfter) ? retryAfter[0] : retryAfter,
				body: text,
			});
			last = { status, headers: upRes.headers, body: errBody };
			excluded.add(k.name);
		} catch (e: any) {
			if (clientGone) {
				pool.releaseKey(k, false);
				return;
			}
			pool.markUpstreamFailure(upstream, e?.name || "Error");
			console.log(
				`[pool-gate] upstream=${upstream.name} key=${k.name} error=${e?.name || "Error"} action=rotate path=${path}`,
			);
			await pool.noteFailure(k, "upstream", { body: "" });
			last = {
				status: 502,
				headers: {},
				body: Buffer.from(
					JSON.stringify({
						error: { message: `upstream connection error: ${e?.name || "Error"}`, type: "upstream_error" },
					}),
				),
			};
			excluded.add(k.name);
		}
	}

	const payload = pool.computeSignal();
	const unavailableStates = ["quota_cooldown", "rpm_throttled", "upstream_blocked"];
	const availableKeys = payload?.signal?.rpm?.available_keys;
	if (last && availableKeys === 0 && unavailableStates.includes(payload.state)) {
		last = null;
	}
	if (last) {
		const extra: Record<string, string> = { "x-pool-state": payload.state };
		if (unavailableStates.includes(payload.state)) {
			extra["Retry-After"] = String(pool.nextRetryAfter());
		}
		sendUpstreamError(res, last.status, last.headers, last.body, extra);
		return;
	}
	const state = payload.state;
	const after = pool.nextRetryAfter();
	console.log(`[pool-gate] unavailable state=${state} retry_after=${after} path=${path}`);
	sendJson(
		res,
		429,
		{
			error: {
				message: `pool unavailable: ${state}; retry after ${after}s`,
				type: "pool_unavailable",
				code: "429",
			},
		},
		{ "x-pool-state": state, "Retry-After": String(after) },
	);
}

function streamSuccess(
	res: http.ServerResponse,
	upRes: UpstreamResponse,
	outStream: Readable = upRes.res,
	transformed = false,
): void {
	const headers = copyHeaders(upRes.headers, true);
	const cl = upRes.headers["content-length"];
	if (cl && !transformed) headers["Content-Length"] = Array.isArray(cl) ? cl[0] : cl;
	res.writeHead(upRes.status, headers);
	outStream.pipe(res);
	outStream.on("error", () => {
		try {
			res.destroy();
		} catch {
			/* ignore */
		}
	});
	res.on("close", () => {
		try {
			upRes.req.destroy();
			if (transformed) outStream.destroy();
		} catch {
			/* ignore */
		}
	});
}

function sendUpstreamError(
	res: http.ServerResponse,
	status: number,
	headers: http.IncomingHttpHeaders,
	body: Buffer,
	extra: Record<string, string> = {},
): void {
	if (res.headersSent) return;
	const out = copyHeaders(headers, true);
	if (!Object.keys(out).some((k) => k.toLowerCase() === "content-type")) {
		out["Content-Type"] = "application/json";
	}
	out["Content-Length"] = String(body.length);
	for (const [k, v] of Object.entries(extra)) out[k] = v;
	res.writeHead(status, out);
	try {
		res.end(body);
	} catch {
		/* ignore */
	}
}
