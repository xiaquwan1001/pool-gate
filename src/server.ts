import http from "node:http";
import https from "node:https";

// 上游出站遵循 https_proxy/no_proxy 环境变量；请求不得再传 agent:false，否则会绕过全局代理。
http.setGlobalProxyFromEnv?.();

import { Readable } from "node:stream";
import { createBrotliDecompress, createUnzip } from "node:zlib";

import { failureCooldownMs, HOP_HEADERS, isRequestScopedFailure, parseRetryAfterSeconds, type KeyState } from "./core.ts";
import { classifyTerminal, httpErrorText, poolError, type UpstreamErrorCode } from "./upstream-error.ts";
import { bufferedFrames, jsonIssue, MAX_BUFFER_BYTES, ResponseInspection, type ResponseIssue } from "./response-stream.ts";
import type { HeaderBag, PinnedBlock, Route, RouteOptions } from "./pool.ts";
import { chatToResponsesRequest, createResponsesToChatStream, responsesToChatResponse } from "./responses.ts";
import { upstreamParts, type UpstreamParts } from "./upstream.ts";
import type { UpstreamConfig } from "./upstreams.ts";
import type { PoolConfig } from "./core.ts";
import { guardRequest, inspectRequestPayload, isProtectedUpstream, safeGuardError, type GuardErrorCode, type RequestGuardOptions } from "./request-guard.ts";
import { createAudit, noteAttempt, noteInput, noteTerminal, type AuditRecord } from "./audit.ts";
import { createListener } from "./listener.ts";
import { summarize, type Incident, type Phase } from "./incidents.ts";
import { requestWorkspace, workspaceAllowed, WORKSPACE_ERROR, WORKSPACE_HEADER } from "./workspace.ts";

export interface GatewayServer {
	server: http.Server;
	host: string;
	port: number;
	auditSnapshot(): AuditRecord[];
	close(graceMs?: number): Promise<void>;
}

/**
 * server.ts 只依赖 Pool 的窄接口，不直接触碰 key 表、上游健康表等内部字段。
 * `acquireKey` / `noteFailure` / `computeSignal` 是核心调度面；其余方法用于多上游转发。
 */
export interface GatewayPool {
	readonly cfg: {
		models?: string[];
		upstreams?: UpstreamConfig[];
		credentialGuard?: boolean;
		keys?: PoolConfig["keys"];
		disabledKeys?: PoolConfig["disabledKeys"];
		audit?: PoolConfig["audit"];
		timeout_s?: number;
		first_byte_timeout_s?: number;
		stream_idle_timeout_s?: number;
		stream_buffer?: boolean;
		max_attempts?: number;
	};
	enabledCount(): number;
	acquireKey(exclude?: Set<string>): KeyState | null;
	acquireRoute(exclude?: Set<string>, opts?: RouteOptions): Route | null;
	routeError?(model?: string, headers?: HeaderBag, workspace?: string | null): { status: number; code: string; message: string } | null;
	commitSessionBinding?(route: Route): void;
	trackSessionAttempt?(route: Route, headers: HeaderBag): (() => void) | undefined;
	releaseKey(k: KeyState, success?: boolean): void;
	noteFailure(
		k: KeyState,
		kind: string,
		opts?: { retryAfter?: string | null; body?: string; upstream?: UpstreamConfig },
	): Promise<void>;
	computeSignal(nowMs?: number, model?: string, headers?: HeaderBag, workspace?: string | null): Record<string, any>;
	nextRetryAfter(nowMs?: number, includeQuota?: boolean, model?: string, headers?: HeaderBag, workspace?: string | null): number;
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

export interface GatewayServerOptions extends RequestGuardOptions {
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
	/** Sanitized failure metadata only; the observer never decides routing. */
	onIncident?: (event: Incident) => void;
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
	const { handle, auditSnapshot } = createGatewayHandler(pool, options);
	return createListener(handle, auditSnapshot);
}

/** CLI 可以按 HTTP 请求切换处理器，而不是按 TCP 连接或监听端口切换。 */
export function createGatewayHandler(pool: GatewayPool, options: GatewayServerOptions = {}) {
	const audit = createAudit(() => pool.cfg.audit);
	const handle: http.RequestListener = (req, res) => {
		handleRequest(pool, options, req, res, audit).catch(() => {
			console.error("[pool-gate] request error");
			if (!res.headersSent) {
				sendJson(res, 502, { error: { message: "internal gateway error", type: "upstream_error" } });
			} else {
				res.destroy();
			}
		});
	};
	return { handle, auditSnapshot: audit.snapshot };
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
	audit: ReturnType<typeof createAudit>,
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
		audit.begin(res, path);
		let body = await readBody(req);
		// A hook may mutate its buffer in place. Retain the original only in this call.
		const originalBody = options.transformRequest ? Buffer.from(body) : body;
		const bodyCtx = makeContext(req, res, url, body);
		if (options.transformRequest) {
			const transformed = await options.transformRequest(body, bodyCtx);
			body = normalizeRequestBody(transformed);
			bodyCtx.body = body;
		}
		await proxy(pool, options, req, res, url, bodyCtx, body, originalBody);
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
	up: UpstreamParts,
	method: string,
	upstreamPath: string,
	body: Buffer,
	headers: Record<string, string>,
	key: string,
	client: http.ServerResponse,
	extraHeaders?: Record<string, string>,
	timeoutMs?: number,
): Promise<UpstreamResponse> {
	return new Promise((resolve, reject) => {
		const mod = up.scheme === "https" ? https : http;
		const hdrs = {
			...headers,
			...(extraHeaders ?? {}),
			Authorization: `Bearer ${key}`,
			"Content-Length": String(body.length),
		};
		const creq = mod.request(
			{
				hostname: up.host,
				port: up.port,
				path: upstreamPath,
				method,
				headers: hdrs,
			},
			(ures) => resolve({ status: ures.statusCode ?? 0, headers: ures.headers, res: ures, req: creq }),
		);
		// Layered timeout contract: timeout_s is per-attempt socket inactivity and covers
		// the header wait; it is not an end-to-end deadline. first_byte/stream_idle timers
		// start only after headers are received.
		creq.setTimeout(timeoutMs ?? Number(cfg.timeout_s || 1200) * 1000, () => {
			creq.destroy(new Error("upstream timeout"));
		});
		// Cancellation must also interrupt the wait for upstream headers.
		const cancel = () => { if (!client.writableEnded) creq.destroy(new Error("request_cancelled")); };
		client.once("close", cancel);
		creq.once("close", () => client.off("close", cancel));
		creq.on("error", reject);
		creq.end(body);
	});
}


interface ContentProbeResult {
	status?: number;
	headers?: http.IncomingHttpHeaders;
	body?: Buffer;
	error?: string;
}

const CONTENT_PROBE_BODY_LIMIT = 64 * 1024;

/**
 * 发送用户内容前的最小探测：固定极小 prompt、非流式、不带客户端会话头。
 * 只用于确认候选 key 当前可用（额度/鉴权/并发）；不包含用户内容，失败可安全换 key。
 */
async function probeUpstreamContent(
	cfg: GatewayPool["cfg"],
	upstream: UpstreamConfig,
	key: string,
	model: string,
	client: http.ServerResponse,
): Promise<ContentProbeResult> {
	const upParts = upstreamParts(upstream);
	const responses = upstream.protocol === "openai-responses";
	const probePath = upParts.prefix + (responses ? "/responses" : "/chat/completions");
	const payload = responses
		? { model, input: "ping", max_output_tokens: 1, stream: false }
		: { model, messages: [{ role: "user", content: "ping" }], max_tokens: 1, stream: false };
	const body = Buffer.from(JSON.stringify(payload));
	const headers = { "Content-Type": "application/json", Accept: "application/json" };
	const timeoutMs = Math.min(Number(cfg.timeout_s || 1200), 60) * 1000;
	let upRes: UpstreamResponse;
	try {
		upRes = await sendUpstream(cfg, upParts, "POST", probePath, body, headers, key, client, upstream.headers, timeoutMs);
	} catch (e: any) {
		return { error: String(e?.message || e || "probe_error") };
	}
	const chunks: Buffer[] = [];
	let size = 0;
	try {
		await new Promise<void>((resolve, reject) => {
			upRes.res.on("data", (chunk: Buffer) => {
				const part = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
				const room = CONTENT_PROBE_BODY_LIMIT - size;
				if (room > 0) {
					chunks.push(room >= part.length ? part : part.subarray(0, room));
					size += Math.min(part.length, room);
				}
				if (part.length > room) {
					upRes.req.destroy();
					resolve();
				}
			});
			upRes.res.once("end", () => resolve());
			upRes.res.once("error", (e) => reject(e));
			upRes.res.once("aborted", () => reject(new Error("aborted")));
		});
	} catch (e: any) {
		upRes.req.destroy();
		return { error: String(e?.message || e || "probe_body_error") };
	}
	upRes.req.destroy();
	return { status: upRes.status, headers: upRes.headers, body: Buffer.concat(chunks) };
}

/** 退避期间不占并发槽，客户端离开时立即撤销定时器。 */
function waitForRetry(res: http.ServerResponse, ms: number): Promise<void> {
	return new Promise((resolve) => {
		const done = () => {
			clearTimeout(timer);
			res.off("close", done);
			resolve();
		};
		const timer = setTimeout(done, ms);
		res.once("close", done);
	});
}

function parseRequest(body: Buffer): Record<string, any> | undefined {
	try {
		const parsed = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
		if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) return parsed;
	} catch { /* legacy routes may transport non-JSON */ }
}

async function proxy(
	pool: GatewayPool,
	options: GatewayServerOptions,
	req: http.IncomingMessage,
	res: http.ServerResponse,
	url: URL,
	ctx: RequestContext,
	body: Buffer,
	originalBody: Buffer,
): Promise<void> {
	const path = url.pathname;
	const cfg = pool.cfg;
	const baseHeaders: Record<string, string> = {};
	for (const [k, v] of Object.entries(req.headers)) {
		const lk = k.toLowerCase();
		if (HOP_HEADERS.has(lk) || lk === "authorization" || lk === WORKSPACE_HEADER) continue;
		if (v == null) continue;
		baseHeaders[k] = Array.isArray(v) ? v.join(", ") : v;
	}
	baseHeaders["Content-Length"] = String(body.length);

	const requestJson = parseRequest(body);
	const original = body === originalBody ? requestJson : parseRequest(originalBody);
	const clientStreaming = requestJson?.stream === true;
	const requestModel = typeof requestJson?.model === "string" ? requestJson.model : undefined;
	if (cfg.audit && original) noteInput(res, cfg.models, requestModel, inspectRequestPayload(original).modalities);
	let workspace: string | null | undefined;
	function denyWorkspace() {
		const { status, code, message } = WORKSPACE_ERROR;
		noteTerminal(res, code);
		sendJson(res, status, { error: { type: "invalid_request", code, message } }, { "x-pool-error": code });
		return false;
	}
	function reject(code: GuardErrorCode) {
		noteTerminal(res, code);
		sendJson(res, 400, safeGuardError(code), { "x-pool-error": code });
		return false;
	}
	function observe(phase: Phase, status: number, reason: string, error?: unknown, tool = false, upstream = "") {
		try { options.onIncident?.(summarize(phase, status, reason, error, res.headersSent, tool, upstream)); }
		catch { /* monitoring must never affect settlement or retries */ }
	}
	const excluded = new Set<string>();
	const limit = Number(cfg.max_attempts);
	const maxAttempts = Number.isSafeInteger(limit) ? Math.max(1, limit) : 6;
	let pinned: Route | undefined;
	let last: { status: number; headers: http.IncomingHttpHeaders; body: Buffer } | null = null;
	let attempts = 0;
	let retryAllowed = true;
	const cancellation = new AbortController();
	let clientGone = res.destroyed;
	res.on("close", () => {
		if (!res.writableEnded) {
			clientGone = true;
			cancellation.abort();
		}
	});

	// 只计计划退避，不计网络耗时和定时器容差；默认 2+4+8+16+30 秒恰好可用完。
	let remainingWaitMs = 60_000;
	async function waitPinned(log: string, action: "retry_same_key" | "wait_cooldown", delay: number): Promise<boolean> {
		// 预算不足直接交还最后的错误，不截短 Retry-After 或冷却时间。
		if (!Number.isSafeInteger(delay) || delay > remainingWaitMs) {
			console.log(`${log} action=return reason=wait_budget wait_ms=${delay} remaining_ms=${remainingWaitMs} path=${path}`);
			return false;
		}
		remainingWaitMs -= delay;
		console.log(`${log} action=${action} attempt=${attempts + 1}/${maxAttempts} wait_ms=${delay} path=${path}`);
		await waitForRetry(res, delay + 1);
		return true;
	}

	while (retryAllowed && attempts < maxAttempts && !clientGone && !res.headersSent) {
		const active = pool.cfg;
		// A queued or retrying request may wake up under a stricter configuration.
		if (workspace === undefined && active.upstreams?.some(u => u?.workspace_policy)) {
			workspace = requestWorkspace(req.headers[WORKSPACE_HEADER], original, requestJson);
		}
		const routeError = pool.routeError?.(requestModel, req.headers, workspace);
		if (routeError) {
			if (routeError.code === WORKSPACE_ERROR.code) denyWorkspace();
			else sendJson(res, routeError.status, {
				error: { message: routeError.message, type: "invalid_request", code: routeError.code },
			});
			return;
		}
		let prepared: UpstreamConfig | undefined;
		let sendBody = body;
		const preflight = (target: UpstreamConfig): boolean => {
			if (!workspaceAllowed(target.workspace_policy, workspace)) return denyWorkspace();
			const convert = target.protocol === "openai-responses" && path === "/v1/chat/completions";
			const protectedRoute = isProtectedUpstream(target, active.credentialGuard);
			try {
				if (convert) sendBody = Buffer.from(JSON.stringify(chatToResponsesRequest(requestJson ?? {})));
				if (protectedRoute) {
					const outbound = parseRequest(sendBody);
					if (!original || !requestJson || !outbound) return reject("invalid_request");
					const known = active.credentialGuard ? [...(active.keys ?? []), ...(active.disabledKeys ?? [])]
						.map(k => k.value).filter(value => value?.length >= 8) : [];
					const problem = guardRequest(original, requestJson, outbound, target, options, !!active.credentialGuard, known);
					if (problem) return reject(problem);
				}
			} catch { return reject("invalid_request"); }
			prepared = target;
			return true;
		};
		let blocked: PinnedBlock | undefined;
		let queued: Promise<boolean> | undefined;
		const route = pool.acquireRoute(excluded, {
			model: requestModel, headers: req.headers, workspace, pinned, preflight,
			onPinnedBlocked: block => { blocked = block; },
			queue: { signal: cancellation.signal, wait: ready => { queued = ready; } },
		});
		if (res.headersSent) return;
		if (!route && queued) {
			// 等槽位不计尝试、不占退避预算；唤醒并非预留，每次都重新选路和预检。
			if (await queued) continue;
			if (clientGone || res.destroyed) return;
			if (last) break;
			noteTerminal(res, "upstream_unavailable");
			sendJson(res, 503, poolError("upstream_unavailable"), { "x-pool-error": "upstream_unavailable" });
			return;
		}
		if (!route) {
			if (!pinned || !last) break;
			const log = `[pool-gate] upstream=${pinned.upstream.name} key=${pinned.key.name} status=${last.status}`;
			if (blocked?.reason !== "cooldown" || !(blocked.waitMs > 0)) {
				console.log(`${log} action=return reason=${blocked?.reason ?? "route_unavailable"} path=${path}`);
				break;
			}
			// 同 key 的其他请求可能延长冷却。补等后重新选路和预检，不占槽、不计尝试。
			if (!await waitPinned(log, "wait_cooldown", blocked.waitMs)) break;
			continue;
		}
		// Older external GatewayPool implementations may not yet implement preflight.
		if (prepared !== route.upstream && !preflight(route.upstream)) {
			pool.releaseKey(route.key, false);
			return;
		}
		const { key: k, upstream } = route;
		const requestBackoff = !!upstream.concurrency_only_limit;
		const markFailure = (reason: string) => {
			if (!requestBackoff) pool.markUpstreamFailure(upstream, reason);
		};
		// 发送真实内容前先探测候选 key：探测不含用户内容/会话头，失败可安全换 key；
		// 探测通过后再发送内容并提交会话绑定（后续同会话固定该 key，不跨账号重放）。
		const shouldProbe = upstream.probe_before_content === true && !pinned &&
			(!route.bound || !!route.pendingSession) &&
			typeof requestModel === "string" && requestModel.length > 0;
		if (shouldProbe) {
			const probe = await probeUpstreamContent(cfg, upstream, k.value, requestModel, res);
			if (clientGone || res.destroyed) {
				pool.releaseKey(k, false);
				return;
			}
			const probeStatus = probe.status ?? 0;
			const probeText = probe.body?.toString("utf8") ?? "";
			const probeHttpError = probeStatus < 200 || probeStatus >= 300;
			const probeIssue = !probe.error && !probeHttpError ? jsonIssue(probe.body ?? Buffer.alloc(0)) : undefined;
			if (!probe.error && !probeHttpError && !probeIssue) {
				// No content sent yet. Re-select and recheck before binding after a reload.
				if (pool.cfg !== active) {
					pool.releaseKey(k, false);
					continue;
				}
				console.log(`[pool-gate] upstream=${upstream.name} key=${k.name} probe=ok path=${path}`);
				pool.commitSessionBinding?.(route);
			} else if (probe.error) {
				observe("probe", 0, "connection_error", undefined, false, upstream.name);
				markFailure("probe_connection_error");
				await pool.noteFailure(k, "upstream", { upstream });
				excluded.add(k.name);
				console.log(`[pool-gate] upstream=${upstream.name} key=${k.name} probe=error error=connection_error action=rotate path=${path}`);
				last = { status: 502, headers: { "x-pool-error": "upstream_unavailable" }, body: Buffer.from(JSON.stringify(poolError("upstream_unavailable"))) };
				continue;
			} else {
				const classified = probeIssue
					? (pool.classifyResponse(429, probeText) === "budget" ? "budget" : "upstream")
					: pool.classifyResponse(probeStatus, probeText);
				const kind = requestBackoff && classified === "rpm" ? "concurrency" : classified;
				observe("probe", probeStatus, kind, probeIssue?.error ?? httpErrorText(probeText), false, upstream.name);
				if (!probeIssue && isRequestScopedFailure(kind)) {
					pool.releaseKey(k, false);
					const native = path === "/v1/responses";
					if (kind === "credential_risk") sendTerminalError(res, "credential_risk", native, false);
					else sendUpstreamError(res, probeStatus, probe.headers ?? {}, probe.body ?? Buffer.alloc(0));
					return;
				}
				const retryAfter = probe.headers?.["retry-after"];
				if (probeStatus >= 500) markFailure(`HTTP ${probeStatus}`);
				await pool.noteFailure(k, kind, { body: probeText, retryAfter, upstream });
				excluded.add(k.name);
				console.log(`[pool-gate] upstream=${upstream.name} key=${k.name} status=${probeStatus} kind=${kind} action=rotate reason=probe path=${path}`);
				last = { status: probeStatus, headers: probe.headers ?? {}, body: probe.body ?? Buffer.alloc(0) };
				continue;
			}
		}
		attempts += 1;
		noteAttempt(res, attempts);
		if (requestBackoff || upstream.retry_policy === "same_key" || route.bound || upstream.probe_before_content) pinned = route;
		// Both releaseKey and noteFailure consume the slot, including on the overflow path.
		const endSession = pool.trackSessionAttempt?.(route, req.headers);
		let settled = false;
		const settle = () => {
			if (settled) return false;
			settled = true;
			endSession?.();
			return true;
		};
		const release = (success: boolean) => {
			if (settle()) pool.releaseKey(k, success);
		};
		const failAttempt = async (kind: string, detail: string, text = "", retryAfter?: string) => {
			if (!settle()) return;
			await pool.noteFailure(k, kind, { body: text, retryAfter, upstream });
			const log = `[pool-gate] upstream=${upstream.name} key=${k.name} ${detail} kind=${kind}`;
			if (kind === "account_inactive") {
				console.log(`${log} action=return reason=account_inactive path=${path}`);
				retryAllowed = false;
				return;
			}
			if (!pinned) {
				excluded.add(k.name);
				console.log(`${log} action=rotate path=${path}`);
				return;
			}
			const reason = kind !== "upstream" && kind !== "rpm" && kind !== "concurrency" ? "not_retryable"
				: attempts >= maxAttempts ? "max_attempts"
				: clientGone ? "client_gone"
				: res.headersSent ? "committed" : null;
			if (reason) {
				console.log(`${log} action=return reason=${reason} path=${path}`);
				retryAllowed = false;
				return;
			}
			const now = Date.now();
			const retryMs = (parseRetryAfterSeconds(retryAfter, now) ?? 0) * 1000;
			const delay = Math.ceil(requestBackoff
				? retryMs || failureCooldownMs("upstream", attempts - 1)
				: Math.max(0, k.cooldownUntil - now, retryMs));
			retryAllowed = await waitPinned(log, "retry_same_key", delay);
		};
		try {
			// 地址解析在占用并发槽之后，失败时必须释放并执行故障转移。
			const upParts = upstreamParts(upstream);
			const upstreamPath = upParts.prefix + path.slice("/v1".length);
			const convertResponses =
				upstream.protocol === "openai-responses" && path === "/v1/chat/completions";
			let sendPath = upstreamPath;
			const upstreamHeaders: Record<string, string> = { ...baseHeaders };
			if (convertResponses) {
				sendPath = `${upParts.prefix}/responses`;
				// 翻译需要明文 JSON / SSE，禁用压缩协商。
				for (const hk of Object.keys(upstreamHeaders)) {
					if (hk.toLowerCase() === "accept-encoding") delete upstreamHeaders[hk];
				}
			}
			const upRes = await sendUpstream(
				cfg,
				upParts,
				req.method || "POST",
				sendPath,
				sendBody,
				upstreamHeaders,
				k.value,
				res,
				upstream.headers,
			);
			const status = upRes.status;
			const httpError = status < 200 || status >= 300;
			const native = path === "/v1/responses";
			const jsonResponse = /(?:application\/json|\+json)\b/i.test(upRes.headers["content-type"] ?? "");
			const sse = isSseHeaders(upRes.headers) || (!httpError && clientStreaming && !jsonResponse);
			if (upRes.headers["x-pool-error"] === "credential_risk") {
				observe("http", status, "credential_risk", undefined, false, upstream.name);
				upRes.req.destroy();
				release(false);
				if (!clientGone) sendTerminalError(res, "credential_risk", native, false);
				return;
			}
			const result = await consumeResponse(upRes, {
				...ctx, key: k, upstream, status, upstreamHeaders: upRes.headers, body,
			}, cfg, sse, convertResponses, requestJson, options.transformResponse, () => pool.commitSessionBinding?.(route));
			if (clientGone || res.destroyed) {
				release(false);
				return;
			}
			const issue = result.issue;
			if (issue?.code || result.failure) {
				observe(httpError ? "http" : sse ? "sse" : "json", status, issue?.code ?? result.failure!, issue?.error, result.toolOutput, upstream.name);
			}
			if (issue?.code) {
				const cause = classifyTerminal(issue.code, attempts, res.headersSent);
				noteTerminal(res, cause.classification);
				release(false);
				console.log(`[pool-gate] upstream=${upstream.name} key=${k.name} status=${status} action=refuse reason=${issue.code}`);
				if (httpError && result.body && (issue.code === "content_refusal" || issue.code === "context_limit")) {
					sendUpstreamError(res, status, upRes.headers, result.body, { "x-pool-error": issue.code });
				} else if (issue.code === "content_refusal") {
					sendContentRefusal(res, issue, sse, native);
				} else {
					sendTerminalError(res, cause.classification, native, cause.partial_output);
				}
				return;
			}
			if (result.failure) {
				const reason = result.failure;
				markFailure(reason);
				// Only a completely private attempt can be discarded. No alternate key,
				// response hook, hosted tools, ambiguous fragment or explicit rejection.
				const privateStream = pinned && sse && !httpError && !options.transformResponse &&
					(upstream.stream_buffer ?? cfg.stream_buffer) && !result.terminal && !issue &&
					(!result.interrupted || result.missingTerminal);
				const retryProposals = privateStream && result.functionDeltasOnly;
				const blockedBy = res.headersSent ? "committed" : result.terminal ? "terminal" :
					result.toolOutput && !retryProposals ? "tool_output" :
					result.interrupted && !privateStream ? "interrupted" : undefined;
				if (blockedBy) {
					noteTerminal(res, "stream_interrupted");
					if (settle()) await pool.noteFailure(k, "upstream", { upstream });
					console.log(`[pool-gate] upstream=${upstream.name} key=${k.name} action=truncate reason=${reason} blocked_by=${blockedBy}`);
					// A committed tool delta followed by a bare socket reset invites an SDK retry.
					// Only append an error when we own complete SSE frames (no arbitrary hook).
					if (res.headersSent && !(sse && result.toolOutput && !options.transformResponse)) res.destroy();
					else sendTerminalError(res, "stream_interrupted", native, res.headersSent);
					return;
				}
				const retryAfter = requestBackoff ? upRes.headers["retry-after"] : undefined;
				await failAttempt("upstream", `error=${reason}`, "", retryAfter);
				last = {
					status: 502,
					headers: { "x-pool-error": "upstream_unavailable", ...(retryAfter ? { "retry-after": retryAfter } : {}) },
					body: Buffer.from(JSON.stringify(poolError("upstream_unavailable"))),
				};
				continue;
			}
			if (status < 500) pool.markUpstreamSuccess(upstream);
			if (!httpError) {
				pool.commitSessionBinding?.(route);
				release(true);
				if (sse) res.end();
				else writeBufferedResponse(res, upRes, result.body!, convertResponses);
				return;
			}
			const errBody = result.body!;
			const text = errBody.toString("utf8");
			const classified = pool.classifyResponse(status, text);
			const kind = requestBackoff && classified === "rpm" ? "concurrency" : classified;
			const retryAfter = upRes.headers["retry-after"];
			observe("http", status, kind, issue?.error, false, upstream.name);
			if (isRequestScopedFailure(kind)) {
				release(false);
				if (kind === "credential_risk") sendTerminalError(res, "credential_risk", native, false);
				else sendUpstreamError(res, status, upRes.headers, errBody);
				return;
			}
			if (status >= 500) markFailure(`HTTP ${status}`);
			await failAttempt(kind, `status=${status}`, text, retryAfter);
			last = { status, headers: upRes.headers, body: errBody };
		} catch {
			if (settled || clientGone || res.headersSent || res.destroyed) {
				release(false);
				if (!clientGone && !res.writableEnded) res.destroy();
				return;
			}
			observe("connection", 0, "connection_error", undefined, false, upstream.name);
			markFailure("connection_error");
			await failAttempt("upstream", "error=connection_error");
			last = { status: 502, headers: { "x-pool-error": "upstream_unavailable" }, body: Buffer.from(JSON.stringify(poolError("upstream_unavailable"))) };
		}
	}

	if (clientGone || res.headersSent) return;
	noteTerminal(res, "upstream_unavailable");
	const payload = pool.computeSignal(undefined, requestModel, req.headers, workspace);
	const unavailableStates = ["quota_cooldown", "rpm_throttled", "upstream_blocked"];
	const availableKeys = payload?.signal?.rpm?.available_keys;
	if (last && retryAllowed && !pinned && availableKeys === 0 && unavailableStates.includes(payload.state)) {
		last = null;
	}
	if (last) {
		const extra: Record<string, string> = { "x-pool-state": payload.state };
		if (unavailableStates.includes(payload.state) && !last.headers["retry-after"]) {
			extra["Retry-After"] = String(pool.nextRetryAfter(undefined, true, requestModel, req.headers, workspace));
		}
		sendUpstreamError(res, last.status, last.headers, last.body, extra);
		return;
	}
	const state = payload.state;
	const after = pool.nextRetryAfter(undefined, true, requestModel, req.headers, workspace);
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

function isSseHeaders(headers: http.IncomingHttpHeaders): boolean {
	const ct = headers["content-type"];
	const text = Array.isArray(ct) ? ct.join(",") : String(ct || "");
	return /text\/event-stream/i.test(text);
}

interface ResponseResult {
	body?: Buffer;
	issue?: ResponseIssue;
	failure?: string;
	interrupted?: boolean;
	missingTerminal?: boolean;
	terminal?: ResponseInspection["terminal"];
	toolOutput?: boolean;
	functionDeltasOnly?: boolean;
}

function waitForDrain(res: http.ServerResponse): Promise<void> {
	return new Promise((resolve) => {
		const done = () => {
			res.off("drain", done);
			res.off("close", done);
			resolve();
		};
		res.once("drain", done);
		res.once("close", done);
	});
}

/** Read the upstream once. Only the proxy owns the slot, and settles it after this returns. */
async function consumeResponse(
	upRes: UpstreamResponse,
	ctx: ResponseContext,
	cfg: GatewayPool["cfg"],
	sse: boolean,
	convert: boolean,
	request: Record<string, any> | undefined,
	hook?: TransformResponse,
	commitSession?: () => void,
): Promise<ResponseResult> {
	const { res } = ctx;
	const httpError = upRes.status < 200 || upRes.status >= 300;
	const inspect = new ResponseInspection(!hook && sse ? request?.tools : undefined);
	const streams: Readable[] = [upRes.res];
	let timer: NodeJS.Timeout | undefined;
	let failure: string | undefined;
	const abort = () => {
		for (const stream of streams) stream.destroy();
		upRes.req.destroy();
	};
	const tick = () => {
		clearTimeout(timer);
		// first_byte_timeout_s clocks from the response headers (SSE only); non-streaming
		// bodies and chunks after the first use stream_idle_timeout_s.
		const first = !inspect.received && sse;
		const ms = first ? firstByteTimeoutMs(cfg) : streamIdleTimeoutMs(cfg);
		if (ms > 0) {
			timer = setTimeout(() => {
				failure = first ? "first_byte_timeout" : "stream_idle_timeout";
				abort();
			}, ms);
			timer.unref();
		}
	};
	const track = (stream: Readable) => {
		const prev = streams.at(-1)!;
		prev.once("error", () => stream.destroy(new Error("upstream_stream_error")));
		// The response hook can be asynchronous: keep errors handled until iteration begins.
		stream.on("error", () => {});
		streams.push(stream);
	};
	res.once("close", abort);
	tick();
	try {
		let source: Readable = upRes.res;
		const encoding = upRes.headers["content-encoding"]?.toLowerCase();
		if (encoding && encoding !== "identity") {
			if (!["br", "gzip", "deflate"].includes(encoding)) return { interrupted: true, failure: "unsupported_response_encoding" };
			const decoder = encoding === "br" ? createBrotliDecompress() : createUnzip();
			track(decoder);
			source = source.pipe(decoder);
			delete upRes.headers["content-encoding"];
		}
		const raw = inspect.read(source, sse, tick, httpError);
		let output: AsyncIterable<Buffer> = raw;
		if (!httpError && ((convert && sse) || hook)) {
			// Detect refusals and tool output *before* translation (including events a hook drops).
			let stream: Readable = Readable.from(raw, { objectMode: false });
			stream.on("error", () => {});
			streams.push(stream);
			if (convert && sse) {
				const translated = createResponsesToChatStream({
					model: request?.model, includeUsage: request?.stream_options?.include_usage === true,
				});
				track(translated);
				stream = stream.pipe(translated);
			}
			if (hook) {
				const next = await hook(stream, ctx);
				if (next && next !== stream) {
					track(next);
					stream = next;
				}
			}
			output = stream;
		}
		if (!httpError && sse && (ctx.upstream?.stream_buffer ?? cfg.stream_buffer)) output = bufferedFrames(output);
		const parts: Buffer[] = [];
		let size = 0;
		for await (const chunk of output) {
			if (res.destroyed || failure) break;
			if (!sse || httpError) {
				const part = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
				size += part.length;
				if (size > (httpError ? 1024 * 1024 : MAX_BUFFER_BYTES)) {
					inspect.interrupted = true;
					break;
				}
				parts.push(part);
				continue;
			}
			if (inspect.issue || inspect.interrupted) break;
			if (!res.headersSent) {
				commitSession?.();
				res.writeHead(upRes.status, copyHeaders(upRes.headers, true));
			}
			if (!res.write(chunk)) {
				clearTimeout(timer);
				await waitForDrain(res);
				tick();
			}
		}
		if ((!sse || httpError) && !failure && !inspect.interrupted && (!inspect.issue || httpError)) {
			let body = parts.length === 1 ? parts[0] : Buffer.concat(parts);
			if (hook && !httpError) inspect.issue = jsonIssue(body);
			if (convert && !httpError && !inspect.issue) {
				body = Buffer.from(JSON.stringify(responsesToChatResponse(JSON.parse(body.toString("utf8")), request?.model)));
			}
			return { body, issue: inspect.issue };
		}
	} catch {
		failure ??= "upstream_stream_error";
	} finally {
		clearTimeout(timer);
		res.off("close", abort);
		abort();
	}
	if (inspect.terminal === "incomplete") noteTerminal(res, "incomplete");
	if (inspect.issue) failure = sse ? "upstream_error_event" : "upstream_error_body";
	if (inspect.missingTerminal && !inspect.issue) failure = "stream_missing_terminal";
	else if (!failure && sse && !inspect.terminal) failure = "stream_interrupted";
	return {
		issue: inspect.issue, failure: failure ?? (inspect.interrupted ? "stream_interrupted" : undefined),
		interrupted: inspect.interrupted, missingTerminal: inspect.missingTerminal, terminal: inspect.terminal,
		toolOutput: inspect.toolOutput, functionDeltasOnly: inspect.functionDeltasOnly,
	};
}

function sendTerminalError(res: http.ServerResponse, code: UpstreamErrorCode, native: boolean, partial: boolean): void {
	noteTerminal(res, code);
	const payload = poolError(code, partial || res.headersSent);
	if (!res.headersSent) {
		sendJson(res, 400, payload, { "x-pool-error": code });
		return;
	}
	// No success sentinel and no late headers. Native Responses uses a named, typed error event.
	const event = native ? { ...payload, ...payload.error, type: "error" } : payload;
	res.end((native ? "event: error\n" : "") + "data: " + JSON.stringify(event) + "\n\n");
}

function sendContentRefusal(res: http.ServerResponse, issue: ResponseIssue, sse: boolean, native: boolean): void {
	const error = issue.error;
	const payload = { error: typeof error === "string" ? { message: error, type: "content_refusal", code: "content_refusal" } : error };
	if (!sse) {
		sendJson(res, 400, payload, { "x-pool-error": "content_refusal" });
		return;
	}
	if (!res.headersSent) res.writeHead(200, {
		"Content-Type": "text/event-stream; charset=utf-8", "Cache-Control": "no-cache", "x-pool-error": "content_refusal",
	});
	res.end(native && issue.frame ? issue.frame : "data: " + JSON.stringify(payload) + "\n\ndata: [DONE]\n\n");
}

export function findJsonBodyError(body: Buffer): unknown {
	const issue = jsonIssue(body);
	return issue?.code === "credential_risk" ? poolError(issue.code).error : issue?.error ?? null;
}

function writeBufferedResponse(res: http.ServerResponse, upRes: UpstreamResponse, body: Buffer, convert: boolean): void {
	const headers = copyHeaders(upRes.headers, true);
	if (convert) headers["content-type"] = "application/json";
	headers["Content-Length"] = String(body.length);
	res.writeHead(upRes.status, headers);
	try {
		res.end(body);
	} catch {
		/* client gone */
	}
}

const DEFAULT_FIRST_BYTE_TIMEOUT_S = 120;
const DEFAULT_STREAM_IDLE_TIMEOUT_S = 300;

function positiveSeconds(v: unknown, fallback: number): number {
	const n = Number(v);
	return Number.isFinite(n) && n >= 0 ? n : fallback;
}

function firstByteTimeoutMs(cfg: GatewayPool["cfg"]): number {
	return positiveSeconds(cfg.first_byte_timeout_s, DEFAULT_FIRST_BYTE_TIMEOUT_S) * 1000;
}

function streamIdleTimeoutMs(cfg: GatewayPool["cfg"]): number {
	return positiveSeconds(cfg.stream_idle_timeout_s, DEFAULT_STREAM_IDLE_TIMEOUT_S) * 1000;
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
