/**
 * 多上游端点：配置归一化、加权轮询顺序、被动健康状态纯函数。
 *
 * 约束：纯函数部分不读时钟（nowMs 一律注入）、不做 IO；
 * 状态容器（health map / 轮询计数器）由 src/pool.ts 持有并调用这里的纯函数转移。
 */

import { normalizeWorkspacePolicy, WORKSPACE_HEADER, type WorkspacePolicy } from "./workspace.ts";

export const DEFAULT_UPSTREAM = "https://api.llm.ustc.edu.cn";

export const DEFAULT_HEALTH_INTERVAL_S = 30;
export const DEFAULT_HEALTH_TIMEOUT_S = 5;

export interface HealthCheckConfig {
	interval_s: number;
	timeout_s: number;
}

export type UpstreamProtocol = "openai-chat" | "openai-responses" | "gemini";
export type RequestWire = "openai" | "openai-chat" | "gemini";

/** 上游默认接受的协议线；openai-chat 表示 Chat Completions（可由各协议桥接）。 */
export function requestWire(u: UpstreamConfig): RequestWire {
	return u.protocol === "gemini" ? "gemini" : "openai";
}

export function supportsWire(u: UpstreamConfig, wire?: RequestWire): boolean {
	if (!wire) return true;
	if (wire === "gemini") return u.protocol === "gemini";
	if (wire === "openai-chat") return true;
	return u.protocol !== "gemini";
}
export const INPUT_MODALITIES = ["text", "image", "audio", "file"] as const;
export type InputModality = typeof INPUT_MODALITIES[number];

export function validModalities(value: unknown): value is InputModality[] {
	return Array.isArray(value) && value.length > 0 && value.every(m => INPUT_MODALITIES.includes(m));
}

export interface SessionLimits {
	maxTurns: number;
	maxCalls: number;
}

export interface UpstreamConfig {
	name: string;
	url: string;
	weight?: number;
	health_check?: HealthCheckConfig;
	/** 默认 openai-chat；openai-responses 与 gemini 都会把 Chat 请求翻译到对应上游协议。 */
	protocol?: UpstreamProtocol;
	/** 该上游支持的模型 id 白名单；缺省/空数组表示接受任意模型（旧行为）。 */
	models?: string[];
	/** 只接收来自允许目录的请求；启用后工作目录未知也拒绝。 */
	workspace_policy?: WorkspacePolicy;
	/** 是否拉取 /key/info 额度信息；默认 true，不支持该接口的上游显式设 false。 */
	key_info?: boolean;
	/** 不提供 /key/info 的上游可用本地拒绝和并发状态展示预算。 */
	local_budget?: boolean;
	/** 仅按端点并发调度，瞬时错误只在本次请求内退避；false 关闭端点预设。 */
	concurrency_only_limit?: number | false;
	/** Input modalities this endpoint has explicitly verified. Missing means legacy/unrestricted. */
	inputModalities?: InputModality[];
	/** Trusted host-provided limits; the gateway never estimates tokens or turns from user text. */
	maxContextTokens?: number;
	maxConversationTurns?: number;
	/** Gateway-observed per-session assistant turns / upstream calls; official Pirten caps cannot be raised. */
	session_limits?: SessionLimits | false;
	/** Operator override to switch a group to continuation-only. */
	new_session_allowed?: boolean;
	/** 单请求内失败后轮换（默认），或仅重试原端点和原 key。 */
	retry_policy?: "rotate" | "same_key";
	/**
	 * key 绑定范围：`"rotate"`（默认，按剩余额度逐请求选 key）或 `"session"`
	 * （按请求头里的会话 id 固定一把 key；同会话内、含切换模型都不换账号）。
	 */
	key_binding?: "rotate" | "session";
	/** `key_binding: "session"` 时读取的请求头名（默认 `x-session-affinity`）。 */
	session_header?: string;
	/** 转发到该上游时附加/覆盖的请求头（例如特定客户端 User-Agent）。 */
	headers?: Record<string, string>;
	/** @deprecated Only an explicit opt-out remains valid. */
	probe_before_content?: false;
	/**
	 * 流式（SSE）响应整包缓冲后重放：整包收完并确认无错误事件后才写给客户端，
	 * 期间断流/错误事件可透明换 key 重试（代价是失去逐 chunk 实时输出）。覆盖顶层 stream_buffer。
	 */
	stream_buffer?: boolean;
}

/** Verified post-switch verdicts only. Rates are percentages, not request success rates. */
export interface GeminiScore {
	gpt_tier?: "S" | "A" | "other";
	judged?: number;
	pass_rate?: number;
	amount_pass_rate?: number;
	consecutive_losses?: number;
	hard_violation?: boolean;
}

export function validateGeminiScore(score: GeminiScore): void {
	if (!score || typeof score !== "object" || Array.isArray(score)) throw new Error("Invalid pirten_gemini");
	for (const [key, value] of Object.entries(score)) {
		const valid = key === "gpt_tier" ? ["S", "A", "other"].includes(value)
			: key === "judged" || key === "consecutive_losses" ? Number.isSafeInteger(value) && value >= 0
			: key === "pass_rate" || key === "amount_pass_rate" ? Number.isFinite(value) && value >= 0 && value <= 100
			: key === "hard_violation" && typeof value === "boolean";
		if (!valid) throw new Error("Invalid pirten_gemini score field");
	}
}

export function geminiLanes(score: GeminiScore = {}): 0 | 1 | 2 {
	const judged = score.judged ?? 0;
	if (score.hard_violation || (score.consecutive_losses ?? 0) >= 2 ||
		(judged >= 5 && ((score.pass_rate ?? 100) < 85 || (score.amount_pass_rate ?? 100) < 85))) return 0;
	return judged >= 3 && (score.pass_rate ?? 0) >= 90 ? 2 : 1;
}

export interface KeyEntry {
	name: string;
	pirten_gemini?: GeminiScore;
	value: string;
	upstream?: string;
	group?: string;
	/** 配置显式声明的单 key 并发上限（正整数）；优先于 /key/info，仅并发模式也保留。 */
	max_parallel?: number;
}

export interface UpstreamHealth {
	healthy: boolean;
	failCount: number;
	unavailableUntil: number; // ms epoch；到点后允许半开重试
	lastError: string;
}

const MAX_WEIGHT = 1000;
const MAX_BACKOFF_S = 60;

function positiveNumber(v: unknown): number | undefined {
	const n = Number(v);
	return Number.isFinite(n) && n > 0 ? n : undefined;
}

/** `health_check` 对象出现即启用主动探测；缺省间隔/超时用 DEFAULT_HEALTH_* 补齐。 */
function normalizeHealthCheck(raw: unknown): HealthCheckConfig | undefined {
	if (!raw || typeof raw !== "object" || Array.isArray(raw)) return undefined;
	const r = raw as Record<string, unknown>;
	const interval_s = positiveNumber(r.interval_s ?? r.interval_seconds) ?? DEFAULT_HEALTH_INTERVAL_S;
	const timeout_s = positiveNumber(r.timeout_s ?? r.timeout_seconds) ?? DEFAULT_HEALTH_TIMEOUT_S;
	return { interval_s, timeout_s };
}

const METER_HEADERS = new Set(["x-pool-context-tokens", "x-pool-prior-turns", "x-pool-session-calls"]);
export function isMeterHeader(name?: string): boolean {
	return typeof name === "string" && METER_HEADERS.has(name.trim().toLowerCase());
}

export function isPirten(url: string): boolean {
	return URL.parse(url)?.origin === "https://api.pirten.com";
}

/** 官方 Pirten 的会话上限按端点协议取默认值；仅显式字段写入配置对象，便于热升级旧配置。 */
export function contextLimitFor(u: UpstreamConfig): number | undefined {
	if (!isPirten(u.url)) return u.maxContextTokens;
	return Math.min(u.maxContextTokens ?? Infinity, u.protocol === "gemini" ? 1_000_000 : 250_000);
}

export function sessionLimitsFor(u: UpstreamConfig): SessionLimits | undefined {
	const override = u.session_limits || undefined;
	if (!isPirten(u.url)) return override;
	const cap = u.protocol === "gemini" ? 140 : 100;
	return {
		maxTurns: Math.min(cap, override?.maxTurns ?? Infinity, u.maxConversationTurns ?? Infinity),
		maxCalls: Math.min(cap, override?.maxCalls ?? Infinity),
	};
}

/** Use the same official ceiling for host meters and the session ledger. */
export function conversationLimitFor(u: UpstreamConfig): number | undefined {
	return isPirten(u.url) ? sessionLimitsFor(u)?.maxTurns : u.maxConversationTurns;
}

/** Unknown tiers are checked by the upstream, never inferred from GPT parallelism. */
export function allowsNewSession(u: UpstreamConfig, score?: GeminiScore): boolean {
	return u.new_session_allowed !== false && (u.protocol !== "gemini" || score?.gpt_tier !== "other");
}

/** 缺省不写入配置对象，便于热升级已运行的 Pirten 端点。 */
export function usesLocalBudget(u: UpstreamConfig): boolean {
	return u.key_info === false && (u.local_budget ?? isPirten(u.url));
}

/** Never silently send content when a caller requires a preliminary model request. */
export function rejectContentProbe(value: unknown, where = "upstream"): void {
	if (value !== undefined && value !== false) {
		throw new Error(`${where}.probe_before_content 已退役；需要内容探测时请保留旧版，否则移除该字段`);
	}
}

function normalizeUrl(raw: unknown): string {
	return String(raw ?? "")
		.trim()
		.replace(/\/+$/, "");
}

/**
 * 归一化 `upstreams` 配置；缺省时退回旧 `upstream` 单字段（等价单元素 `default` 组）。
 * 无效/缺失 url 的条目被跳过；重名条目追加序号保证唯一。weight 缺省 1，限制到 1..1000。
 */
export function normalizeUpstreams(rawUpstreams: unknown, legacyUpstream?: string, keys: readonly KeyEntry[] = []): UpstreamConfig[] {
	const out: UpstreamConfig[] = [];
	const seen = new Set<string>();
	const add = (raw: any, idx: number, fallbackName: string) => {
		rejectContentProbe(raw?.probe_before_content, `upstreams[${idx}]`);
		const workspace_policy = normalizeWorkspacePolicy(raw?.workspace_policy);
		const url = normalizeUrl(raw?.url ?? raw?.base_url);
		if (workspace_policy && !url) throw new Error("workspace_policy requires an upstream URL");
		if (!url) return;
		let name = String(raw?.name ?? "").trim() || fallbackName;
		if (seen.has(name)) name = `${name}-${idx + 1}`;
		while (seen.has(name)) name = `${name}-x`;
		seen.add(name);
		const weightRaw = Number(raw?.weight);
		const weight = Number.isFinite(weightRaw) && weightRaw > 0
			? Math.max(1, Math.min(MAX_WEIGHT, Math.round(weightRaw)))
			: 1;
		const hc = normalizeHealthCheck(raw?.health_check);
		const protocol: UpstreamProtocol =
			raw?.protocol === "gemini" || raw?.protocol === "openai-responses" ? raw.protocol : "openai-chat";
		const models = Array.isArray(raw?.models)
			? raw.models.map((m: unknown) => String(m).trim()).filter(Boolean)
			: undefined;
		const key_info = protocol === "gemini" || raw?.key_info === false ? false : undefined;
		const local_budget = raw?.local_budget;
		if (local_budget !== undefined && (typeof local_budget !== "boolean" || (local_budget && key_info !== false))) {
			throw new Error("Invalid local_budget: requires key_info: false");
		}
		// 只匹配官方源，不根据可任意命名的组名或 key_info 本身猜测限流策略。
		let concurrency_only_limit = raw?.concurrency_only_limit;
		if (concurrency_only_limit === undefined && key_info === false && isPirten(url)) {
			// Conservative group ceiling: do not assume multiple keys mean distinct accounts.
			concurrency_only_limit = protocol !== "gemini" ? 32 : keys.some(k =>
				(k?.upstream ?? k?.group ?? "default") === name && (k?.max_parallel ?? 2) >= 2 && geminiLanes(k?.pirten_gemini) === 2) ? 2 : 1;
		}
		if (concurrency_only_limit !== undefined && concurrency_only_limit !== false &&
			(!Number.isSafeInteger(concurrency_only_limit) || concurrency_only_limit <= 0)) {
			throw new Error("Invalid concurrency_only_limit");
		}
		const stream_buffer = typeof raw?.stream_buffer === "boolean" ? raw.stream_buffer : undefined;
		const { inputModalities, maxContextTokens, maxConversationTurns } = raw;
		if (inputModalities !== undefined && !validModalities(inputModalities)) throw new Error("Invalid inputModalities");
		for (const limit of [maxContextTokens, maxConversationTurns]) {
			if (limit !== undefined && (!Number.isSafeInteger(limit) || limit <= 0)) throw new Error("Invalid request limit");
		}
		const rawSessionLimits = raw?.session_limits;
		let session_limits: SessionLimits | false | undefined;
		if (rawSessionLimits === false) session_limits = false;
		else if (rawSessionLimits !== undefined) {
			if (!rawSessionLimits || typeof rawSessionLimits !== "object" || Array.isArray(rawSessionLimits) ||
				Object.keys(rawSessionLimits).some(k => k !== "maxTurns" && k !== "maxCalls") ||
				!Number.isSafeInteger(rawSessionLimits.maxTurns) || rawSessionLimits.maxTurns <= 0 ||
				!Number.isSafeInteger(rawSessionLimits.maxCalls) || rawSessionLimits.maxCalls <= 0) {
				throw new Error("Invalid session_limits");
			}
			session_limits = { maxTurns: rawSessionLimits.maxTurns, maxCalls: rawSessionLimits.maxCalls };
		}
		if (session_limits && raw.key_binding !== "session") throw new Error("session_limits requires key_binding: session");
		if (isMeterHeader(raw?.session_header)) throw new Error("Reserved local meter header");
		if (raw?.new_session_allowed !== undefined && typeof raw.new_session_allowed !== "boolean") {
			throw new Error("Invalid new_session_allowed");
		}
		const key_binding = raw?.key_binding === "session" ? "session" : undefined;
		const session_header = typeof raw?.session_header === "string" && raw.session_header.trim()
			? raw.session_header.trim().toLowerCase()
			: undefined;
		if (session_header === WORKSPACE_HEADER) throw new Error("Reserved workspace header");
		let headers: Record<string, string> | undefined;
		if (raw?.headers && typeof raw.headers === "object" && !Array.isArray(raw.headers)) {
			const pairs: Record<string, string> = {};
			for (const [k, v] of Object.entries(raw.headers)) {
				if (isMeterHeader(k)) throw new Error("Reserved local meter header");
				if (k.toLowerCase() === WORKSPACE_HEADER) throw new Error("Reserved workspace header");
				if (typeof v === "string") pairs[k] = v;
			}
			if (Object.keys(pairs).length) headers = pairs;
		}
		out.push({
			name,
			url,
			weight,
			...(hc ? { health_check: hc } : {}),
			...(protocol !== "openai-chat" ? { protocol } : {}),
			...(models && models.length ? { models } : {}),
			...(workspace_policy ? { workspace_policy } : {}),
			...(key_info === false ? { key_info: false } : {}),
			...(local_budget !== undefined ? { local_budget } : {}),
			...(concurrency_only_limit !== undefined ? { concurrency_only_limit } : {}),
			...(concurrency_only_limit || raw?.retry_policy === "same_key" ? { retry_policy: "same_key" } : {}),
			...(key_binding ? { key_binding } : {}),
			...(key_binding === "session" && session_header ? { session_header } : {}),
			...(stream_buffer !== undefined ? { stream_buffer } : {}),
			// Preserve the previous generation’s normalized shape for hot upgrade and rollback.
			...(raw?.probe_before_content === false ? { probe_before_content: false as const } : {}),
			...(inputModalities ? { inputModalities: [...inputModalities] } : {}),
			...(maxContextTokens !== undefined ? { maxContextTokens } : {}),
			...(maxConversationTurns !== undefined ? { maxConversationTurns } : {}),
			...(session_limits !== undefined ? { session_limits } : {}),
			...(raw?.new_session_allowed !== undefined ? { new_session_allowed: raw.new_session_allowed } : {}),
			...(headers ? { headers } : {}),
		});
	};

	if (Array.isArray(rawUpstreams)) {
		rawUpstreams.forEach((item, idx) => add(item, idx, idx === 0 ? "default" : `upstream-${idx + 1}`));
	}
	if (!out.length) {
		const url = normalizeUrl(legacyUpstream) || DEFAULT_UPSTREAM;
		out.push({ name: "default", url, weight: 1 });
	}
	return out;
}

/** 未指定 `upstream`/`group` 的 key 落到默认上游：名为 `default` 的条目，否则第一个条目。 */
export function defaultUpstreamName(upstreams: readonly UpstreamConfig[]): string {
	return upstreams.find((u) => u.name === "default")?.name ?? upstreams[0]?.name ?? "default";
}

/** 端点被动健康退避（毫秒）：2,4,8,16,32,60s，封顶 60s。 */
export function upstreamBackoffMs(failCount: number): number {
	return Math.min(MAX_BACKOFF_S, 2 * 2 ** Math.min(Math.max(0, failCount), 5)) * 1000;
}

export function initialUpstreamHealth(): UpstreamHealth {
	return { healthy: true, failCount: 0, unavailableUntil: 0, lastError: "" };
}

/** 被动健康判断：未记录过视为可用；标记失败后在退避截止前不可用，到点后半开恢复。 */
export function isUpstreamAvailable(
	health: UpstreamHealth | undefined,
	nowMs: number,
): boolean {
	if (!health) return true;
	return nowMs >= health.unavailableUntil;
}

/** 记录一次网络错误/5xx：标记不可用并按指数退避设置恢复时间（纯函数，返回新对象）。 */
export function markUpstreamFailure(
	prev: UpstreamHealth | undefined,
	nowMs: number,
	error = "",
): UpstreamHealth {
	const base = prev ?? initialUpstreamHealth();
	const failCount = base.failCount + 1;
	return {
		healthy: false,
		failCount,
		unavailableUntil: nowMs + upstreamBackoffMs(failCount - 1),
		lastError: error,
	};
}

/** 端点成功响应（或非 5xx 应用响应）：清零失败计数并恢复可用（纯函数，返回新对象）。 */
export function markUpstreamSuccess(_prev?: UpstreamHealth): UpstreamHealth {
	return initialUpstreamHealth();
}

/** 按 weight 展开的加权轮询槽位（用于从任意起点扫描，weight 已归一化到 1..1000）。 */
export function weightedSlots(upstreams: readonly UpstreamConfig[]): UpstreamConfig[] {
	const slots: UpstreamConfig[] = [];
	for (const u of upstreams) {
		const w = Number.isFinite(Number(u.weight)) && Number(u.weight) > 0
			? Math.max(1, Math.min(MAX_WEIGHT, Math.round(Number(u.weight))))
			: 1;
		for (let i = 0; i < w; i++) slots.push(u);
	}
	return slots;
}
