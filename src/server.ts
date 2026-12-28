import http from "node:http";
import https from "node:https";

import type { Readable } from "node:stream";
import { StringDecoder } from "node:string_decoder";

import { HOP_HEADERS, isRequestScopedFailure, type KeyState } from "./core.ts";
import { errorText, httpErrorText, isContentRefusal } from "./upstream-error.ts";
import { chatToResponsesRequest, createResponsesToChatStream, responsesToChatResponse } from "./responses.ts";
import { upstreamParts, type UpstreamParts } from "./upstream.ts";
import type { UpstreamConfig } from "./upstreams.ts";

export interface GatewayServer {
	server: http.Server;
	host: string;
	port: number;
	close(graceMs?: number): Promise<void>;
}

/**
 * server.ts 只依赖 Pool 的窄接口，不直接触碰 key 表、上游健康表等内部字段。
 * `acquireKey` / `noteFailure` / `computeSignal` 是核心调度面；其余方法用于多上游转发。
 */
export interface GatewayPool {
	readonly cfg: {
		models?: string[];
		timeout_s?: number;
		first_byte_timeout_s?: number;
		stream_idle_timeout_s?: number;
		stream_buffer?: boolean;
		max_attempts?: number;
	};
	enabledCount(): number;
	acquireKey(exclude?: Set<string>): KeyState | null;
	acquireRoute(
		exclude?: Set<string>,
		opts?: { model?: string },
	): { key: KeyState; upstream: UpstreamConfig } | null;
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
		close(graceMs = 1000) {
			return new Promise<void>((resolve) => {
				let settled = false;
				let timer: NodeJS.Timeout | null = null;
				const done = () => {
					if (settled) return;
					settled = true;
					if (timer) clearTimeout(timer);
					resolve();
				};
				try {
					server.close(done);
				} catch {
					done();
					return;
				}
				// 立即断开空闲 keep-alive 连接；仅给在途请求很短的收尾窗口，
				// 超时后强制关闭剩余连接，避免重启时端口被旧进程长期占用（此前会挂 ~90s）。
				server.closeIdleConnections?.();
				const waitMs = Number.isFinite(graceMs) && graceMs >= 0 ? graceMs : 1000;
				timer = setTimeout(() => {
					server.closeAllConnections?.();
					done();
				}, waitMs);
				timer.unref?.();
			});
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
	up: UpstreamParts,
	method: string,
	upstreamPath: string,
	body: Buffer,
	headers: Record<string, string>,
	key: string,
	extraHeaders?: Record<string, string>,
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

	let clientStreaming = false;
	let requestJson: Record<string, any> | undefined;
	try {
		requestJson = JSON.parse(body.toString("utf8"));
		clientStreaming = requestJson?.stream === true;
	} catch {
		/* 非 JSON 体按流式透传处理 */
	}
	const requestModel = typeof requestJson?.model === "string" ? requestJson.model : undefined;
	const excluded = new Set<string>();
	const maxAttempts = Math.max(1, Math.min(pool.enabledCount() || 1, Number(cfg.max_attempts || 6)));
	let last: { status: number; headers: http.IncomingHttpHeaders; body: Buffer } | null = null;
	let attempts = 0;
	let clientGone = false;
	res.on("close", () => {
		if (!res.writableEnded) clientGone = true;
	});

	while (attempts < maxAttempts && !clientGone) {
		attempts += 1;
		const route = pool.acquireRoute(excluded, { model: requestModel });
		if (!route) break;
		const { key: k, upstream } = route;
		try {
			// 地址解析和协议转换也在占用并发槽之后，失败时必须释放并执行故障转移。
			const upParts = upstreamParts(upstream);
			const upstreamPath = upParts.prefix + path.slice("/v1".length);
			const convertResponses =
				upstream.protocol === "openai-responses" && path === "/v1/chat/completions";
			let sendBody = body;
			let sendPath = upstreamPath;
			const upstreamHeaders: Record<string, string> = { ...baseHeaders };
			if (convertResponses) {
				const converted = Buffer.from(JSON.stringify(chatToResponsesRequest(requestJson ?? {})), "utf8");
				sendBody = converted;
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
				upstream.headers,
			);
			const status = upRes.status;
			if (status < 500) pool.markUpstreamSuccess(upstream);
			if (status >= 200 && status < 300) {
				console.log(`[pool-gate] upstream=${upstream.name} key=${k.name} status=${status} action=serve path=${path}`);
				let outStream: Readable = upRes.res;
				let transformed = false;
				const sseResponse = isSseHeaders(upRes.headers);
				// 即使请求了流，上游仍可能整包返回 JSON 错误，不能喂给 SSE 翻译器。
				const jsonResponse = /(?:application\/json|\+json)\b/i.test(upRes.headers["content-type"] ?? "");
				if (convertResponses && clientStreaming && !jsonResponse) {
					const includeUsage = requestJson?.stream_options?.include_usage === true;
					const sseStream = createResponsesToChatStream({ model: requestModel, includeUsage });
					upRes.res.once("error", (error) => sseStream.destroy(error));
					upRes.res.pipe(sseStream);
					outStream = sseStream;
					transformed = true;
				}
				if (options.transformResponse) {
					const rctx: ResponseContext = {
						...ctx,
						key: k,
						upstream,
						status,
						upstreamHeaders: upRes.headers,
						body,
					};
					const next = await options.transformResponse(outStream, rctx);
					if (next && next !== outStream) {
						outStream = next;
						transformed = true;
					}
				}
				const abortStream = () => {
					try {
						upRes.req.destroy();
						if (transformed) outStream.destroy();
					} catch {
						/* ignore */
					}
				};
				const rotateBeforeResponse = async (reason: string): Promise<void> => {
					abortStream();
					if (clientGone) {
						pool.releaseKey(k, false);
						return;
					}
					pool.markUpstreamFailure(upstream, reason);
					console.log(
						`[pool-gate] upstream=${upstream.name} key=${k.name} error=${reason} action=rotate path=${path}`,
					);
					await pool.noteFailure(k, "upstream", { body: "" });
					last = {
						status: 502,
						headers: {},
						body: Buffer.from(
							JSON.stringify({
								error: {
									message: `upstream stream error before response: ${reason}`,
									type: "upstream_error",
								},
							}),
						),
					};
					excluded.add(k.name);
				};
				const bufferStreaming =
					clientStreaming && (upstream.stream_buffer ?? cfg.stream_buffer ?? false);
				const inspectError = (chunk: Buffer) => sseResponse
					? findSseErrorPayload(chunk.toString("utf8"))
					: findJsonBodyError(chunk);
				const appErrorReason = sseResponse ? "upstream_error_event" : "upstream_error_body";
				const handleRefusal = (chunk: Buffer, err: unknown): boolean => {
					if (err == null || !isContentRefusal(errorText(err))) return false;
					pool.releaseKey(k, false);
					abortStream();
					console.log(
						`[pool-gate] upstream=${upstream.name} key=${k.name} status=${status} action=refuse reason=content_refusal path=${path}`,
					);
					if (path === "/v1/responses" && sseResponse) {
						// 原生 Responses 保留事件名、response.failed 及其错误结构，不注入 Chat 的 [DONE]。
						writeBufferedResponse(res, upRes, transformed, chunk, { "x-pool-error": "content_refusal" });
					} else {
						sendContentRefusal(res, err, clientStreaming && sseResponse);
					}
					return true;
				};
				// 在写响应头前先拿到完整可判定的响应：
				// - 非流式请求 / 启用 stream_buffer 的流式请求：缓冲完整响应体，
				//   期间断流/静默超时/上游错误事件可安全换 key 重试；
				// - 普通流式请求：等第一块数据（或干净结束）即可，之后透传。
				if (!clientStreaming || bufferStreaming || jsonResponse) {
					const whole = await readWholeBody(outStream, res, streamIdleTimeoutMs(cfg), MAX_BUFFER_BYTES);
					if (whole.type === "complete") {
						const appErr = bufferStreaming || !transformed ? inspectError(whole.body) : null;
						if (appErr != null) {
							if (handleRefusal(whole.body, appErr)) return;
							await rotateBeforeResponse(appErrorReason);
							continue;
						}
						pool.releaseKey(k, true);
						if (convertResponses && !clientStreaming) {
							try {
								const parsedResp = JSON.parse(whole.body.toString("utf8"));
								const chatResp = responsesToChatResponse(parsedResp, requestModel);
								writeBufferedResponse(res, upRes, true, Buffer.from(JSON.stringify(chatResp), "utf8"), {
									"Content-Type": "application/json",
								});
							} catch (e: any) {
								console.error(`[pool-gate] responses translate failed: ${e?.name || "Error"}`);
								writeBufferedResponse(
									res,
									{ ...upRes, status: 502 },
									true,
									Buffer.from(JSON.stringify({
										error: { message: "upstream response translation failed", type: "upstream_error" },
									}), "utf8"),
									{ "Content-Type": "application/json" },
								);
							}
							return;
						}
						writeBufferedResponse(res, upRes, transformed, whole.body);
						return;
					}
					if (whole.type === "overflow") {
						pool.releaseKey(k, true);
						for (let i = whole.chunks.length - 1; i >= 0; i--) {
							try {
								outStream.unshift(whole.chunks[i]);
							} catch {
								break;
							}
						}
						streamSuccess(res, upRes, outStream, transformed, {
							pool,
							key: k,
							upstream,
							clientGone: () => clientGone,
							idleTimeoutMs: streamIdleTimeoutMs(cfg),
							path,
							scanSse: convertResponses,
						});
						return;
					}
					if (whole.type === "client_gone") {
						pool.releaseKey(k, false);
						abortStream();
						return;
					}
					// 可能已收到完整拒绝事件，随后上游直接断开；此时同样禁止换 key 重放。
					if (whole.chunks.length && (bufferStreaming || !transformed)) {
						const partial = Buffer.concat(whole.chunks);
						if (handleRefusal(partial, inspectError(partial))) return;
					}
					const reason = whole.type === "timeout" ? "stream_idle_timeout" : whole.reason;
					await rotateBeforeResponse(reason);
					continue;
				}
				const first = await readFirstChunk(outStream, res, firstByteTimeoutMs(cfg));
				if (first.type === "client_gone") {
					pool.releaseKey(k, false);
					abortStream();
					return;
				}
				if (first.type === "error" || first.type === "timeout") {
					const reason = first.type === "timeout" ? "first_byte_timeout" : first.reason;
					await rotateBeforeResponse(reason);
					continue;
				}
				if (first.type === "data" && first.chunk) {
					const appErr = inspectError(first.chunk);
					if (appErr != null) {
						if (handleRefusal(first.chunk, appErr)) return;
						await rotateBeforeResponse(appErrorReason);
						continue;
					}
				}
				pool.releaseKey(k, true);
				streamSuccess(res, upRes, outStream, transformed, {
					pool,
					key: k,
					upstream,
					clientGone: () => clientGone,
					idleTimeoutMs: streamIdleTimeoutMs(cfg),
					path,
					scanSse: convertResponses,
				});
				return;
			}
			const errBody = await readErrorBody(upRes.res);
			const text = errBody.toString("utf8");
			const kind = pool.classifyResponse(status, text);
			const retryAfter = upRes.headers["retry-after"];
			if (isRequestScopedFailure(kind)) {
				pool.releaseKey(k, false);
				if (status >= 400 && isContentRefusal(httpErrorText(text))) {
					console.log(
						`[pool-gate] upstream=${upstream.name} key=${k.name} status=${status} action=refuse reason=content_refusal path=${path}`,
					);
					sendUpstreamError(res, status, upRes.headers, errBody, { "x-pool-error": "content_refusal" });
				} else {
					sendUpstreamError(res, status, upRes.headers, errBody);
				}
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

const MAX_BUFFER_BYTES = 64 * 1024 * 1024;

function isSseHeaders(headers: http.IncomingHttpHeaders): boolean {
	const ct = headers["content-type"];
	const text = Array.isArray(ct) ? ct.join(",") : String(ct || "");
	return /text\/event-stream/i.test(text);
}

function parseSseErrorPayload(line: string): unknown {
	const t = line.trim();
	if (!t.startsWith("data:")) return null;
	const payload = t.slice(5).trim();
	if (!payload.startsWith("{")) return null;
	try {
		const event = JSON.parse(payload);
		if (event?.type === "response.failed") return event.response?.error ?? event.error ?? { message: "upstream response failed" };
		if (event?.type === "error") return event.error ?? event;
		return event?.error ?? null;
	} catch {
		return null;
	}
}

function findSseErrorPayload(text: string): unknown {
	let first: unknown = null;
	for (const line of text.split(/\r?\n/)) {
		const err = parseSseErrorPayload(line);
		if (err == null) continue;
		// 缓冲区内同时包含多条错误时，明确拒绝优先，不能因先看到传输故障而重放。
		if (isContentRefusal(errorText(err))) return err;
		first ??= err;
	}
	return first;
}

export function findJsonBodyError(body: Buffer): unknown {
	const text = body.toString("utf8").trim();
	if (!text.startsWith("{")) return null;
	try {
		const obj = JSON.parse(text);
		if (obj.choices !== undefined && (!Array.isArray(obj.choices) || obj.choices.length)) return null;
		if (obj.error) return obj.error;
		if (obj.status === "failed") return obj.incomplete_details ?? { message: "upstream response failed" };
	} catch {
		/* 非 JSON */
	}
	return null;
}

/** Chat 客户端收到一个错误，不把拒绝改写成成功的助手回答。 */
function sendContentRefusal(res: http.ServerResponse, err: unknown, streaming: boolean): void {
	if (res.headersSent) return;
	const payload = { error: typeof err === "string" ? { message: err, type: "content_refusal", code: "content_refusal" } : err };
	if (streaming) {
		const body = Buffer.from(`data: ${JSON.stringify(payload)}\n\ndata: [DONE]\n\n`, "utf8");
		res.writeHead(200, {
			"Content-Type": "text/event-stream; charset=utf-8",
			"Content-Length": String(body.length),
			"Cache-Control": "no-cache",
			"x-pool-error": "content_refusal",
		});
		try {
			res.end(body);
		} catch {
			/* client gone */
		}
		return;
	}
	sendJson(res, 400, payload, { "x-pool-error": "content_refusal" });
}

type WholeBodyResult =
	| { type: "complete"; body: Buffer }
	| { type: "overflow"; chunks: Buffer[] }
	| { type: "error"; reason: string; chunks: Buffer[] }
	| { type: "timeout"; chunks: Buffer[] }
	| { type: "client_gone" };

/** 缓冲非流式 2xx 响应体；断流/报错/静默超时视为可重试，超过上限退回流式透传。 */
function readWholeBody(
	outStream: Readable,
	clientRes: http.ServerResponse,
	timeoutMs: number,
	maxBytes: number,
): Promise<WholeBodyResult> {
	return new Promise((resolve) => {
		let settled = false;
		const chunks: Buffer[] = [];
		let size = 0;
		let timer: NodeJS.Timeout | null = null;
		const cleanup = () => {
			outStream.off("data", onData);
			outStream.off("end", onEnd);
			outStream.off("error", onError);
			outStream.off("aborted", onAborted);
			outStream.off("close", onClose);
			clientRes.off("close", onClientClose);
			if (timer) clearTimeout(timer);
		};
		const settle = (r: WholeBodyResult) => {
			if (settled) return;
			settled = true;
			cleanup();
			outStream.pause();
			resolve(r);
		};
		const bump = () => {
			if (timeoutMs <= 0 || settled) return;
			if (timer) clearTimeout(timer);
			timer = setTimeout(() => settle({ type: "timeout", chunks }), timeoutMs);
			timer.unref?.();
		};
		const onData = (c: Buffer | string) => {
			const buf = Buffer.isBuffer(c) ? c : Buffer.from(c);
			chunks.push(buf);
			size += buf.length;
			if (size > maxBytes) {
				settle({ type: "overflow", chunks });
				return;
			}
			bump();
		};
		const onEnd = () => settle({ type: "complete", body: Buffer.concat(chunks) });
		const onError = (e: any) => settle({ type: "error", chunks, reason: String(e?.message || e?.name || "stream_error") });
		const onAborted = () => settle({ type: "error", chunks, reason: "aborted" });
		const onClose = () => {
			if (!settled) settle({ type: "error", chunks, reason: "premature_close" });
		};
		const onClientClose = () => settle({ type: "client_gone" });
		outStream.on("data", onData);
		outStream.once("end", onEnd);
		outStream.once("error", onError);
		outStream.once("aborted", onAborted);
		outStream.once("close", onClose);
		clientRes.once("close", onClientClose);
		bump();
	});
}

function writeBufferedResponse(
	res: http.ServerResponse,
	upRes: UpstreamResponse,
	transformed: boolean,
	body: Buffer,
	headerOverrides?: Record<string, string>,
): void {
	const headers = copyHeaders(upRes.headers, true);
	if (transformed) {
		for (const hk of Object.keys(headers)) {
			if (hk.toLowerCase() === "content-encoding") delete headers[hk];
		}
	}
	if (headerOverrides) {
		for (const [hk, hv] of Object.entries(headerOverrides)) headers[hk] = hv;
	}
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

type FirstChunkResult =
	| { type: "data"; chunk?: Buffer }
	| { type: "end" }
	| { type: "error"; reason: string }
	| { type: "timeout" }
	| { type: "client_gone" };

/**
 * 在写响应头前读取上游第一块数据（读取后 unshift 回缓冲，交给后续 pipe）。
 * 净结束返回 end；错误/提前关闭返回 error；超时返回 timeout；客户端断开返回 client_gone。
 */
function readFirstChunk(
	outStream: Readable,
	clientRes: http.ServerResponse,
	timeoutMs: number,
): Promise<FirstChunkResult> {
	return new Promise((resolve) => {
		let settled = false;
		let timer: NodeJS.Timeout | null = null;
		const cleanup = () => {
			outStream.off("readable", onReadable);
			outStream.off("end", onEnd);
			outStream.off("error", onError);
			outStream.off("aborted", onAborted);
			outStream.off("close", onClose);
			clientRes.off("close", onClientClose);
			if (timer) clearTimeout(timer);
		};
		const settle = (r: FirstChunkResult, chunk?: Buffer) => {
			if (settled) return;
			let result = r;
			if (chunk) {
				try {
					outStream.unshift(chunk);
				} catch {
					result = { type: "error", reason: "unshift_failed" };
				}
			}
			settled = true;
			cleanup();
			resolve(result);
		};
		const onReadable = () => {
			let chunk: Buffer | string | null;
			try {
				chunk = outStream.read();
			} catch (e: any) {
				settle({ type: "error", reason: String(e?.message || "read_error") });
				return;
			}
			if (chunk !== null) {
				const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
				settle({ type: "data", chunk: buf }, buf);
			}
		};
		const onEnd = () => settle({ type: "end" });
		const onError = (e: any) => settle({ type: "error", reason: String(e?.message || e?.name || "stream_error") });
		const onAborted = () => settle({ type: "error", reason: "aborted" });
		const onClose = () => {
			if (!settled) settle({ type: "error", reason: "premature_close" });
		};
		const onClientClose = () => settle({ type: "client_gone" });
		outStream.on("readable", onReadable);
		outStream.once("end", onEnd);
		outStream.once("error", onError);
		outStream.once("aborted", onAborted);
		outStream.once("close", onClose);
		clientRes.once("close", onClientClose);
		if (timeoutMs > 0) {
			timer = setTimeout(() => settle({ type: "timeout" }), timeoutMs);
			timer.unref?.();
		}
	});
}

interface StreamSuccessDeps {
	pool: GatewayPool;
	key: KeyState;
	upstream: UpstreamConfig;
	clientGone: () => boolean;
	idleTimeoutMs: number;
	path: string;
	/** transformed 流是否仍是 SSE（如 openai-responses 翻译流），以便继续扫描上游错误事件。 */
	scanSse?: boolean;
}

function streamSuccess(
	res: http.ServerResponse,
	upRes: UpstreamResponse,
	outStream: Readable = upRes.res,
	transformed = false,
	deps?: StreamSuccessDeps,
): void {
	const headers = copyHeaders(upRes.headers, true);
	const cl = upRes.headers["content-length"];
	if (cl && !transformed) headers["Content-Length"] = Array.isArray(cl) ? cl[0] : cl;
	res.writeHead(upRes.status, headers);

	let finished = false;
	let failed = false;
	let refused = false;
	let refusalLogged = false;
	let idleTimer: NodeJS.Timeout | null = null;
	const clearIdle = () => {
		if (idleTimer) clearTimeout(idleTimer);
		idleTimer = null;
	};
	const logRefusal = (clientGone: boolean) => {
		if (refusalLogged || !deps) return;
		refusalLogged = true;
		console.log(
			`[pool-gate] upstream=${deps.upstream.name} key=${deps.key.name} action=refuse reason=content_refusal${clientGone ? " client_gone=1" : ""} path=${deps.path}`,
		);
	};
	const fail = (reason: string) => {
		if (finished || failed) return;
		failed = true;
		clearIdle();
		const clientGone = deps ? deps.clientGone() : false;
		if (deps && refused) {
			// 上游已明确内容/隐私拒绝：不冷却 key、不标记上游，尽量把已透传的错误事件正常收尾。
			logRefusal(clientGone);
			try {
				outStream.unpipe(res);
				upRes.req.destroy();
			} catch {
				/* ignore */
			}
			try {
				if (!res.writableEnded) res.end();
			} catch {
				/* ignore */
			}
			return;
		}
		if (deps) {
			console.log(
				`[pool-gate] upstream=${deps.upstream.name} key=${deps.key.name} action=truncate reason=${reason}${clientGone ? " client_gone=1" : ""} path=${deps.path}`,
			);
			if (!clientGone) {
				deps.pool.markUpstreamFailure(deps.upstream, reason);
				void Promise.resolve(deps.pool.noteFailure(deps.key, "upstream", { body: "" })).catch(() => {});
			}
		}
		try {
			res.destroy();
		} catch {
			/* ignore */
		}
	};
	const bumpIdle = () => {
		if (!deps || deps.idleTimeoutMs <= 0 || finished || failed) return;
		clearIdle();
		idleTimer = setTimeout(() => {
			if (finished || failed) return;
			const reason = "stream_idle_timeout";
			try {
				upRes.req.destroy(new Error(reason));
			} catch {
				/* ignore */
			}
			fail(reason);
		}, deps.idleTimeoutMs);
		idleTimer.unref?.();
	};

	outStream.pipe(res);
	const scanSse = isSseHeaders(upRes.headers) && (!transformed || Boolean(deps?.scanSse));
	const sseDecoder = new StringDecoder("utf8");
	let ssePending = "";
	const onData = (c: Buffer | string) => {
		bumpIdle();
		if (!scanSse || finished || failed) return;
		const buf = Buffer.isBuffer(c) ? c : Buffer.from(c);
		ssePending += sseDecoder.write(buf);
		let nl: number;
		while ((nl = ssePending.indexOf("\n")) >= 0) {
			const line = ssePending.slice(0, nl).replace(/\r$/, "");
			ssePending = ssePending.slice(nl + 1);
			const err = parseSseErrorPayload(line);
			if (err != null) {
				if (isContentRefusal(errorText(err))) {
					refused = true;
					logRefusal(deps?.clientGone() ?? false);
					return;
				}
				fail("upstream_error_event");
				return;
			}
		}
		if (ssePending.length > 1024 * 1024) ssePending = ssePending.slice(-4096);
	};
	outStream.on("data", onData);
	outStream.once("end", () => {
		finished = true;
		clearIdle();
	});
	outStream.on("error", (e: any) => fail(String(e?.message || e?.name || "stream_error")));
	outStream.once("aborted", () => fail("aborted"));
	outStream.once("close", () => {
		if (!finished) fail("premature_close");
	});
	bumpIdle();
	res.on("close", () => {
		clearIdle();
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
