import http from "node:http";
import https from "node:https";

import { HOP_HEADERS } from "./core.ts";
import { upstreamParts } from "./upstream.ts";
import type { Pool } from "./pool.ts";

export interface GatewayServer {
	server: http.Server;
	host: string;
	port: number;
	close(): Promise<void>;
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

export function createGatewayServer(pool: Pool): GatewayServer {
	const server = http.createServer((req, res) => {
		handleRequest(pool, req, res).catch((e) => {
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

async function handleRequest(pool: Pool, req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
	const url = new URL(req.url || "/", "http://localhost");
	const path = url.pathname;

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
		const body = await readBody(req);
		await proxy(pool, req, res, path, body);
		return;
	}

	sendJson(res, 404, { error: { message: `not found: ${path}`, type: "not_found" } });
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
	cfg: Pool["cfg"],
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
	pool: Pool,
	req: http.IncomingMessage,
	res: http.ServerResponse,
	path: string,
	body: Buffer,
): Promise<void> {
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
				streamSuccess(res, upRes);
				return;
			}
			const errBody = await readErrorBody(upRes.res);
			const text = errBody.toString("utf8");
			const kind = pool.classifyResponse(status, text);
			const retryAfter = upRes.headers["retry-after"];
			if (kind === "passthrough") {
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

function streamSuccess(res: http.ServerResponse, upRes: UpstreamResponse): void {
	const headers = copyHeaders(upRes.headers, true);
	const cl = upRes.headers["content-length"];
	if (cl) headers["Content-Length"] = Array.isArray(cl) ? cl[0] : cl;
	res.writeHead(upRes.status, headers);
	upRes.res.pipe(res);
	upRes.res.on("error", () => {
		try {
			res.destroy();
		} catch {
			/* ignore */
		}
	});
	res.on("close", () => {
		try {
			upRes.req.destroy();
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
