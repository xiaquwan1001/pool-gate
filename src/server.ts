import http from "node:http";
import https from "node:https";

// 上游出站遵循 https_proxy/no_proxy 环境变量；请求不得再传 agent:false，否则会绕过全局代理。
http.setGlobalProxyFromEnv?.();

import { Readable } from "node:stream";
import { createBrotliDecompress, createUnzip } from "node:zlib";

import { failureCooldownMs, HOP_HEADERS, isRequestScopedFailure, isRollingAllowance, parseRetryAfterSeconds, type KeyState } from "./core.ts";
import { poolError, type UpstreamErrorCode } from "./upstream-error.ts";
import { bufferedFrames, jsonIssue, MAX_BUFFER_BYTES, ResponseInspection, type ResponseIssue } from "./response-stream.ts";
import type { HeaderBag, PinnedBlock, Route, RouteOptions } from "./pool.ts";
import { chatToResponsesRequest, createChatEncoder, responsesToChatResponse } from "./responses.ts";
import { chatToGeminiRequest, createGeminiChatEncoder, geminiToChatResponse } from "./gemini.ts";
import { upstreamParts, type UpstreamParts } from "./upstream.ts";
import { contextLimitFor, conversationLimitFor, isMeterHeader, isPirten, rejectContentProbe, supportsWire, usesRequestBackoff, type RequestWire, type UpstreamConfig } from "./upstreams.ts";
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
	routeError?(model?: string, headers?: HeaderBag, workspace?: string | null, wire?: RequestWire): { status: number; code: string; message: string } | null;
	commitSessionBinding?(route: Route, headers?: HeaderBag): void;
	completeSessionTurn?(route: Route, headers: HeaderBag): void;
	trackSessionAttempt?(route: Route, headers: HeaderBag): (() => void) | undefined;
	releaseKey(k: KeyState, success?: boolean): void;
	noteStreamInterruption?(k: KeyState): void;
	noteFailure(
		k: KeyState,
		kind: string,
		opts?: { retryAfter?: string | null; body?: string; upstream?: UpstreamConfig },
	): Promise<void>;
	computeSignal(nowMs?: number, model?: string, headers?: HeaderBag, workspace?: string | null, wire?: RequestWire): Record<string, any>;
	nextRetryAfter(nowMs?: number, includeQuota?: boolean, model?: string, headers?: HeaderBag, workspace?: string | null, wire?: RequestWire): number;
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
	/** 代理 POST 读取请求体后、转发前改写请求体；可返回 Buffer/Uint8Array/string/对象。 */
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

// Local accounting hints from Pi, never part of the provider payload.
function meterValue(raw: string | string[] | undefined): number | undefined {
	if (typeof raw === "string" && /^\d{1,15}$/.test(raw)) return Number(raw);
}

function copyHeaders(src: http.IncomingHttpHeaders, skipContentLength: boolean): Record<string, string> {
	const out: Record<string, string> = {};
	for (const [k, v] of Object.entries(src)) {
		const lk = k.toLowerCase();
		if (isMeterHeader(lk) || HOP_HEADERS.has(lk) || lk === "server" || lk === "date") continue;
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

const GEMINI_PATH = /^\/v1beta\/models\/([a-zA-Z0-9][a-zA-Z0-9._-]*):(generateContent|streamGenerateContent)$/;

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
		if (path === "/v1beta/models") {
			const ids = new Set(pool.cfg.upstreams?.filter(u => u.protocol === "gemini").flatMap(u => u.models ?? []));
			sendJson(res, 200, { models: Array.from(ids, id => ({
				name: "models/" + id, displayName: id, supportedGenerationMethods: ["generateContent", "streamGenerateContent"],
			})) });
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
		const gemini = GEMINI_PATH.exec(path);
		if (!gemini && !path.startsWith("/v1/")) {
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
		await proxy(pool, options, req, res, url, bodyCtx, body, originalBody, gemini);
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
	upstream: UpstreamConfig,
): Promise<UpstreamResponse> {
	return new Promise((resolve, reject) => {
		const mod = up.scheme === "https" ? https : http;
		const hdrs = { ...headers };
		const gemini = upstream.protocol === "gemini";
		for (const [name, value] of Object.entries(upstream.headers ?? {})) {
			hdrs[name.toLowerCase()] = value;
		}
		delete hdrs.authorization;
		delete hdrs["x-goog-api-key"];
		if (gemini) {
			delete hdrs["x-api-key"];
			delete hdrs.cookie;
			if (isPirten(upstream.url) && !/^opencode\//i.test(String(hdrs["user-agent"] ?? ""))) {
				// Pirten's Gemini group requires the OpenCode client fingerprint; the
				// local gateway itself is the lightweight client, no OpenCode install needed.
				hdrs["user-agent"] = "opencode/1.19.6 ai-sdk/provider-utils/4";
			}
			hdrs["x-goog-api-key"] = key;
		} else hdrs.authorization = `Bearer ${key}`;
		hdrs["content-length"] = String(body.length);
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
		creq.setTimeout(Number(cfg.timeout_s || 1200) * 1000, () => {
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
	gemini: RegExpExecArray | null,
): Promise<void> {
	const path = url.pathname;
	const wire: RequestWire = gemini ? "gemini" : path === "/v1/chat/completions" ? "openai-chat" : "openai";
	const cfg = pool.cfg;
	const baseHeaders: Record<string, string> = {};
	for (const [k, v] of Object.entries(req.headers)) {
		const lk = k.toLowerCase();
		if (isMeterHeader(lk) || HOP_HEADERS.has(lk) || lk === "authorization" || lk === WORKSPACE_HEADER) continue;
		if (v == null) continue;
		baseHeaders[k] = Array.isArray(v) ? v.join(", ") : v;
	}

	// Older Pi installations have no meter headers. Count one Chat/Gemini reply
	// per assistant/model message, never parallel function calls or tool results.
	const priorTurns = meterValue(req.headers["x-pool-prior-turns"]);
	const contextTokens = meterValue(req.headers["x-pool-context-tokens"]);
	const requestJson = parseRequest(body);
	const original = body === originalBody ? requestJson : parseRequest(originalBody);
	const history = gemini ? original?.contents : path === "/v1/chat/completions" ? original?.messages : undefined;
	const priorReplies = priorTurns ?? (Array.isArray(history) ? history.filter(m => m?.role === (gemini ? "model" : "assistant")).length : 0);
	const clientStreaming = gemini ? gemini[2] === "streamGenerateContent" : requestJson?.stream === true;
	const requestModel = gemini ? gemini[1] : typeof requestJson?.model === "string" ? requestJson.model : undefined;
	if (gemini && [original, requestJson].some(p => !Array.isArray(p?.contents) ||
		(p?.model !== undefined && p.model !== requestModel && p.model !== "models/" + requestModel))) {
		reject("invalid_request");
		return;
	}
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
		const routeError = pool.routeError?.(requestModel, req.headers, workspace, wire);
		if (routeError) {
			if (routeError.code === WORKSPACE_ERROR.code) denyWorkspace();
			else sendJson(res, routeError.status, {
				error: { message: routeError.message, type: "invalid_request", code: routeError.code },
			}, routeError.code.startsWith("gemini_") ? { "x-pool-error": routeError.code } : {});
			return;
		}
		let prepared: UpstreamConfig | undefined;
		let sendBody = body;
		const preflight = (target: UpstreamConfig): boolean => {
			if (!supportsWire(target, wire)) return reject("invalid_request");
			if (!workspaceAllowed(target.workspace_policy, workspace)) return denyWorkspace();
			const convertResponses = target.protocol === "openai-responses" && path === "/v1/chat/completions";
			const convertGemini = target.protocol === "gemini" && path === "/v1/chat/completions";
			const protectedRoute = isProtectedUpstream(target, active.credentialGuard) ||
				(isPirten(target.url) && !!(options.contextTokenCounter || options.conversationTurnCounter));
			try {
				rejectContentProbe(target.probe_before_content);
				if (convertResponses) {
					sendBody = Buffer.from(JSON.stringify(chatToResponsesRequest(requestJson ?? {})));
				} else if (convertGemini) {
					if (!requestModel) return reject("invalid_request");
					sendBody = Buffer.from(JSON.stringify(chatToGeminiRequest(requestJson ?? {}, requestModel)));
				}
				const contextLimit = contextLimitFor(target);
				if (contextTokens !== undefined && contextLimit && contextTokens > contextLimit) return reject("context_limit");
				if (protectedRoute) {
					const outbound = parseRequest(sendBody);
					if (!original || !requestJson || !outbound) return reject("invalid_request");
					const known = active.credentialGuard ? [...(active.keys ?? []), ...(active.disabledKeys ?? [])]
						.map(k => k.value).filter(value => value?.length >= 8) : [];
					const problem = guardRequest(original, requestJson, outbound, target, options, !!active.credentialGuard, known);
					if (problem) return reject(problem);
				}
				const turnLimit = conversationLimitFor(target);
				if (priorTurns !== undefined && turnLimit && priorTurns >= turnLimit) return reject("conversation_limit");
			} catch { return reject("invalid_request"); }
			prepared = target;
			return true;
		};
		let blocked: PinnedBlock | undefined;
		let sessionLimited = false;
		let queued: Promise<boolean> | undefined;
		const route = pool.acquireRoute(excluded, {
			model: requestModel, wire, headers: req.headers, workspace, pinned, preflight, priorTurns: priorReplies,
			onPinnedBlocked: block => { blocked = block; },
			onSessionLimit: () => { sessionLimited = true; },
			queue: { signal: cancellation.signal, wait: ready => { queued = ready; } },
		});
		if (res.headersSent) return;
		if (!route && sessionLimited) {
			noteTerminal(res, "conversation_limit");
			sendJson(res, 400, poolError("conversation_limit"), { "x-pool-error": "conversation_limit" });
			return;
		}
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
		if (route.sessionCalls !== undefined) res.setHeader("x-pool-session-calls", route.sessionCalls);
		const requestBackoff = usesRequestBackoff(upstream);
		const markFailure = (reason: string) => {
			if (!requestBackoff) pool.markUpstreamFailure(upstream, reason);
		};
		attempts += 1;
		noteAttempt(res, attempts);
		if (requestBackoff || upstream.retry_policy === "same_key" || route.bound) pinned = route;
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
			if (kind === "account_inactive" || (kind === "budget" && isRollingAllowance(text))) {
				const reason = kind === "budget" ? "rolling_allowance" : kind;
				console.log(`${log} action=return reason=${reason} path=${path}`);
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
			const bridge = path === "/v1/chat/completions"
				? upstream.protocol === "openai-responses" ? "responses" as const
					: upstream.protocol === "gemini" ? "gemini" as const : undefined
				: undefined;
			const geminiPrefix = upParts.root.replace(/\/v1beta$/, "") + "/v1beta";
			// Rebuild from the validated method, never relay a client query key.
			let sendPath: string;
			if (gemini) {
				sendPath = upParts.root.replace(/\/v1beta$/, "") + path + (clientStreaming ? "?alt=sse" : "");
			} else if (bridge === "responses") {
				sendPath = `${upParts.prefix}/responses`;
			} else if (bridge === "gemini") {
				sendPath = `${geminiPrefix}/models/${encodeURIComponent(requestModel ?? "")}:` +
					(clientStreaming ? "streamGenerateContent?alt=sse" : "generateContent");
			} else {
				sendPath = upParts.prefix + path.slice("/v1".length);
			}
			const upstreamHeaders: Record<string, string> = { ...baseHeaders };
			if (bridge) {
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
				upstream,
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
			}, cfg, sse, bridge, requestJson, options.transformResponse, () => pool.commitSessionBinding?.(route, req.headers));
			if (clientGone || res.destroyed) {
				release(false);
				return;
			}
			const issue = result.issue;
			if (issue?.code === "stream_interrupted" || (sse && !httpError && !issue && result.failure &&
				result.failure !== "unsupported_response_encoding")) pool.noteStreamInterruption?.(k);
			if (issue?.code || result.failure) {
				observe(httpError ? "http" : sse ? "sse" : "json", status, issue?.code ?? result.failure!, issue?.error, result.toolOutput, upstream.name);
			}
			if (issue?.code) {
				noteTerminal(res, issue.code);
				release(false);
				console.log(`[pool-gate] upstream=${upstream.name} key=${k.name} status=${status} action=refuse reason=${issue.code}`);
				if (httpError && result.body && (issue.code === "content_refusal" || issue.code === "context_limit")) {
					sendUpstreamError(res, status, upRes.headers, result.body, { "x-pool-error": issue.code });
				} else if (issue.code === "content_refusal") {
					sendContentRefusal(res, issue, sse, native || !!gemini);
				} else {
					sendTerminalError(res, issue.code, native, res.headersSent);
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
				pool.completeSessionTurn?.(route, req.headers);
				pool.commitSessionBinding?.(route, req.headers);
				release(true);
				if (sse) res.end();
				else writeBufferedResponse(res, upRes, result.body!, !!bridge);
				return;
			}
			const errBody = result.body!;
			const text = errBody.toString("utf8");
			const classified = pool.classifyResponse(status, text);
			const kind = requestBackoff && classified === "rpm" ? "concurrency" : classified;
			const retryAfter = upRes.headers["retry-after"];
			observe("http", status, kind, issue?.error, false, upstream.name);
			if (status === 403 && upstream.protocol === "gemini" && route.pendingSession &&
				/gemini_new_session_requires_tier|GPT\s*(?:S\s*\/\s*A|S\s*或\s*A)\s*(?:档|tier)/i.test(text)) {
				// A tier downgrade must not disable a key that can still continue sessions.
				release(false);
				sendUpstreamError(res, status, upRes.headers, errBody, { "x-pool-error": "gemini_new_session_requires_tier" });
				return;
			}
			if (status === 429 && classified === "rpm" && route.pendingSession && upstream.protocol === "gemini" &&
				(isPirten(upstream.url) || upstream.new_session_allowed !== undefined)) {
				// 同样记下新会话收到的限流，不重放也不推断并发容量。
				if (isPirten(upstream.url)) {
					if (settle()) await pool.noteFailure(k, kind, { upstream, retryAfter });
				} else release(false);
				sendUpstreamError(res, status, upRes.headers, errBody,
					{ "x-pool-error": "gemini_new_session_busy", ...(!retryAfter ? { "Retry-After": "5" } : {}) });
				return;
			}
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
	const payload = pool.computeSignal(undefined, requestModel, req.headers, workspace, wire);
	const unavailableStates = ["quota_cooldown", "rpm_throttled", "upstream_blocked"];
	const availableKeys = payload?.signal?.rpm?.available_keys;
	if (last && retryAllowed && !pinned && availableKeys === 0 && unavailableStates.includes(payload.state)) {
		last = null;
	}
	if (last) {
		const extra: Record<string, string> = { "x-pool-state": payload.state };
		if (unavailableStates.includes(payload.state) && !last.headers["retry-after"]) {
			extra["Retry-After"] = String(pool.nextRetryAfter(undefined, true, requestModel, req.headers, workspace, wire));
		}
		sendUpstreamError(res, last.status, last.headers, last.body, extra);
		return;
	}
	const state = payload.state;
	const after = pool.nextRetryAfter(undefined, true, requestModel, req.headers, workspace, wire);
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
	bridge: "responses" | "gemini" | undefined,
	request: Record<string, any> | undefined,
	hook?: TransformResponse,
	commitSession?: () => void,
): Promise<ResponseResult> {
	const { res } = ctx;
	const httpError = upRes.status < 200 || upRes.status >= 300;
	const inspect = new ResponseInspection(!hook && sse ? request?.tools : undefined, ctx.upstream?.protocol === "gemini");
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
		const encode = !httpError && sse
			? bridge === "responses" ? createChatEncoder({
				model: request?.model, includeUsage: request?.stream_options?.include_usage === true,
			})
				: bridge === "gemini" ? createGeminiChatEncoder({
					model: request?.model, includeUsage: request?.stream_options?.include_usage === true,
				}) : undefined
			: undefined;
		let output: AsyncIterable<Buffer> = inspect.read(source, sse, tick, httpError, encode);
		if (!httpError && hook) {
			// Hooks still consume checked, translated bytes, never raw upstream events.
			const stream = Readable.from(output, { objectMode: false });
			stream.on("error", () => {});
			streams.push(stream);
			const next = await hook(stream, ctx);
			if (next && next !== stream) track(next);
			output = next || stream;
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
			if (bridge && !httpError && !inspect.issue) {
				const parsed = JSON.parse(body.toString("utf8"));
				const converted = bridge === "responses"
					? responsesToChatResponse(parsed, request?.model)
					: geminiToChatResponse(parsed, request?.model);
				body = Buffer.from(JSON.stringify(converted));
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
