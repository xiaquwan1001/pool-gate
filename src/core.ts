/**
 * 纯函数内核：解析 / 分类 / 选 key / 状态聚合 / 信号生成。
 *
 * 约束：不读时钟（now 一律传 ms epoch）、不读文件、不发网络、不打印。
 * 所有 IO（配置、探测、落盘、HTTP）在 src/pool.ts、src/server.ts、src/config.ts。
 */

import { httpErrorText, isContentRefusal, isCredentialRisk } from "./upstream-error.ts";
import {
	activityWindowSeconds,
	defaultUpstreamName,
	isUpstreamAvailable,
	type KeyEntry,
	type UpstreamConfig,
	type UpstreamHealth,
} from "./upstreams.ts";

export const SCHEMA = "pool-signal/1" as const;
export const CST_OFFSET_MS = 8 * 3600 * 1000;
export const STATES = [
	"healthy",
	"flaky",
	"rpm_throttled",
	"quota_cooldown",
	"upstream_blocked",
	"unknown",
] as const;
export type SignalState = (typeof STATES)[number];

export type FailureKind =
	| "budget"
	| "rpm"
	| "auth"
	| "account_inactive"
	| "payment"
	| "upstream"
	| "request"
	| "credential_risk"
	| "passthrough";

/** 细粒度失败分类：语义 reason + 是否凭证问题（需要冷却/停用 key）。 */
export interface FailureClassification {
	kind: FailureKind;
	reason: string;
	/** 凭证/上游问题：冷却或停用该 key，并轮换到下一个 key。 */
	credential: boolean;
	/** 请求问题：原样返回上游响应，不冷却健康 key、不切换上游。 */
	requestScoped: boolean;
}


export interface Bucket {
	limit: number | null;
	spend: number | null;
	rawSpend?: number | null;
	reset: number | null; // ms epoch
	stale: boolean;
	derived?: boolean;
	/** 来自用户级预算拒绝，不是单 key 的分时桶拼接。 */
	userReported?: boolean;
}

export interface KeyInfo {
	buckets: Record<string, Bucket>;
	h24: Bucket;
	rpm: number | null;
	parallel: number | null;
}

export interface NormalizedInfo extends KeyInfo {
	cacheEntry: Record<string, Record<string, number>>;
}

export interface KeyState {
	name: string;
	value: string;
	disabled: boolean;
	buckets: Record<string, Bucket>;
	h24: Bucket;
	rpmLimit: number | null;
	maxParallel: number | null;
	/** 配置显式声明的单 key 并发上限；存在时覆盖 /key/info，并在仅并发模式保留。 */
	configuredMaxParallel?: number | null;
	cooldownUntil: number;
	exhaustedUntil: number;
	/** 仅保留明确的额度拒绝类型，与 exhaustedUntil 同时过期。 */
	quotaReason?: "daily_free_quota" | "rolling_allowance";
	/** 仅用于观测，不参与冷却、熔断或容量估算。 */
	lastRateLimitAt?: number;
	lastStreamInterruptionAt?: number;
	failCount: number;
	rpmTimes: number[];
	inflight: number;
	lastUsed: number;
	lastStatus: string;
	lastError: string;
	infoError: string;
	infoUpdated: number;
}

export interface PoolConfig {
	/** 配置 schema 版本；旧 keys.json 缺省按 1 兼容。 */
	version?: number;
	upstream: string;
	/** 归一化后的上游端点列表；旧 `upstream` 配置等价于单元素 default 组。 */
	upstreams?: UpstreamConfig[];
	listen: string;
	models: string[];
	keys: KeyEntry[];
	disabledKeys: KeyEntry[];
	max_attempts?: number;
	timeout_s?: number;
	/** 上游返回 2xx 后等第一块数据的超时（缺省 120s）；超时/断流会在写响应头前换 key 重试。 */
	first_byte_timeout_s?: number;
	/** 已开始向客户端透传后，上游流无数据的静默超时（缺省 300s）；超时按断流处理。 */
	stream_idle_timeout_s?: number;
	/** 流式（SSE）响应整包缓冲重试的全局开关（缺省 false）；上游可用 upstreams[].stream_buffer 覆盖。 */
	stream_buffer?: boolean;
	credentialGuard?: boolean;
	audit?: boolean | { enabled?: boolean; maxEntries?: number; ttlMs?: number };
}

const DAILY_FREE_RE = /daily[ _-]+free[ _-]+quota|(?:今日|今天|当日|每日)的?免费额度/i;

const ROLLING_ALLOWANCE_RE = /\byour rolling allowance is too low\b/i;

export function isRollingAllowance(body: string): boolean {
	return ROLLING_ALLOWANCE_RE.test(httpErrorText(body));
}

export function isDailyFreeQuota(body: string): boolean {
	return DAILY_FREE_RE.test(httpErrorText(body));
}

export const BUDGET_RE =
	/budget_exceeded|ExceededBudget|Budget has been exceeded|over budget|pool out of budget|Spend=.*Limit|Current cost.*Max budget|daily (?:free )?quota|used (?:your )?(?:daily|free|monthly)[^.]{0,24}quota|free quota (?:exhausted|exceeded|limit|used)|quota (?:exceeded|exhausted|limit reached)|insufficient[_ ]quota|超过预算|(?<!并发)额度/i;
export const RPM_RE = /per-key rate limit|rate limit exceeded|too many requests|\brpm\b/i;
export const CONTEXT_TOO_LARGE_RE =
	/context[ _-]?(?:window|length|too large|limit exceeded)|context_length_exceeded|maximum context|prompt is too long|input token count.*exceed|reduce the length of the messages|上下文.*(?:过长|超限)|超过.*上下文/i;
export const MODEL_NOT_FOUND_RE =
	/model[_ ]?not[_ ]?found|no endpoints found|model.*(?:not found|does not exist|unavailable|deprecated|removed)|模型.*(?:不存在|下架|已移除)/i;

export const HOP_HEADERS = new Set([
	"connection",
	"keep-alive",
	"proxy-authenticate",
	"proxy-authorization",
	"te",
	"trailers",
	"transfer-encoding",
	"upgrade",
	"host",
	"content-length",
]);

export function parseIsoMs(s: unknown): number | null {
	if (typeof s !== "string" || !s) return null;
	const ms = Date.parse(s);
	return Number.isFinite(ms) ? ms : null;
}

export function isoFromMs(ms: number | null): string | null {
	if (ms == null) return null;
	// 与旧 Python 端 / 上游口径一致：CST (+08:00) 秒级 ISO，无毫秒、无 Z。
	return `${new Date(ms + CST_OFFSET_MS).toISOString().slice(0, 19)}+08:00`;
}

// ---------------------------------------------------------------------------
// /key/info 解析与额度计算
// ---------------------------------------------------------------------------

export function parseBuckets(info: any, nowMs: number): Record<string, Bucket> {
	const usage = info?.budget_limits_usage ?? {};
	const out: Record<string, Bucket> = {};
	for (const lim of info?.budget_limits ?? []) {
		const dur = lim?.budget_duration;
		if (!dur) continue;
		const resetMs = parseIsoMs(lim.reset_at);
		const stale = resetMs != null && resetMs <= nowMs;
		const u = usage[dur] ?? {};
		const spend = u.current_spend ?? null;
		out[dur] = {
			limit: lim.max_budget ?? null,
			spend: stale ? 0.0 : spend,
			rawSpend: spend,
			reset: resetMs,
			stale,
		};
	}
	return out;
}

/** 合并 12h 桶缓存（纯函数，返回新 cache）；cache 形状与旧版 buckets.json 一致。 */
export function mergeBucketCache(
	cache: Record<string, Record<string, number>>,
	name: string,
	buckets: Record<string, Bucket>,
	nowMs: number,
): Record<string, Record<string, number>> {
	const next: Record<string, Record<string, number>> = { ...cache };
	// 先按时刻去重（同一 reset 可能同时存在 +08:00 / +00:00 两种写法），保留最大值。
	const byMs = new Map<number, { iso: string; spend: number }>();
	for (const [endIso, spend] of Object.entries(next[name] ?? {})) {
		const ms = parseIsoMs(endIso);
		if (ms == null) continue;
		const prev = byMs.get(ms);
		byMs.set(ms, { iso: prev?.iso ?? endIso, spend: Math.max(prev?.spend ?? 0, Number(spend)) });
	}
	const b = buckets["12h"];
	if (b && b.reset != null && b.rawSpend != null) {
		const endIso = isoFromMs(b.reset)!;
		const prev = byMs.get(b.reset);
		byMs.set(b.reset, { iso: endIso, spend: Math.max(prev?.spend ?? 0, Number(b.rawSpend)) });
	}
	const cutoff = nowMs - 2 * 86400 * 1000;
	const cur: Record<string, number> = {};
	for (const [ms, v] of byMs) {
		if (ms < cutoff) continue;
		cur[v.iso] = v.spend;
	}
	next[name] = cur;
	return next;
}

export function derive24h(
	buckets: Record<string, Bucket>,
	cacheEntry: Record<string, number> | undefined,
	nowMs: number,
): number | null {
	const shifted = new Date(nowMs + CST_OFFSET_MS);
	const dayStart =
		Date.UTC(shifted.getUTCFullYear(), shifted.getUTCMonth(), shifted.getUTCDate()) - CST_OFFSET_MS;
	const dayEnd = dayStart + 86400 * 1000;
	let total = 0;
	let haveAny = false;
	const add = (endMs: number | null, spend: unknown) => {
		if (endMs == null || spend == null) return;
		const start = endMs - 12 * 3600 * 1000;
		if (endMs <= dayStart || start >= dayEnd) return;
		total += Number(spend);
		haveAny = true;
	};
	const cur12 = buckets["12h"];
	const curEnd = cur12?.reset ?? null;
	const byMs = new Map<number, number>();
	for (const [endIso, spend] of Object.entries(cacheEntry ?? {})) {
		const endMs = parseIsoMs(endIso);
		if (endMs == null) continue;
		byMs.set(endMs, Math.max(byMs.get(endMs) ?? 0, Number(spend)));
	}
	for (const [endMs, spend] of byMs) {
		if (curEnd != null && endMs === curEnd) continue;
		add(endMs, spend);
	}
	if (cur12?.spend != null && cur12?.reset != null) add(cur12.reset, cur12.spend);
	return haveAny ? total : null;
}

export function normalizeInfo(
	info: any,
	name: string,
	cache: Record<string, Record<string, number>>,
	nowMs: number,
): NormalizedInfo {
	const buckets = parseBuckets(info, nowMs);
	const nextCache = mergeBucketCache(cache, name, buckets, nowMs);
	const cacheEntry = nextCache[name] ?? {};
	const maxBudget = info?.max_budget ?? null;
	const spend24 = info?.spend ?? null;
	const reset24 = parseIsoMs(info?.budget_reset_at);
	const stale24 = Boolean(reset24 != null && reset24 <= nowMs);
	const h24: Bucket =
		maxBudget == null
			? buckets["24h"] ?? {
					limit: null,
					spend: derive24h(buckets, cacheEntry, nowMs),
					reset: reset24,
					derived: true,
					stale: stale24,
				}
			: {
					limit: maxBudget,
					spend: stale24 ? 0.0 : spend24,
					rawSpend: spend24,
					reset: reset24,
					stale: stale24,
				};
	return {
		buckets,
		h24,
		rpm: info?.rpm_limit ?? null,
		parallel: info?.max_parallel_requests ?? null,
		cacheEntry: nextCache,
	};
}

// ---------------------------------------------------------------------------
// Key 状态：纯查询
// ---------------------------------------------------------------------------

/** 只提取用户级拒绝里的两个金额；不存用户标识、报错原文或回显的请求内容。 */
export function userBudgetRejection(body: string, nowMs: number): Bucket | null {
	const error = httpErrorText(body);
	if (/\b(?:3h|12h)\b/i.test(error)) return null;
	const match = /\bExceededBudget:\s*User=[^\r\n]{1,128}?\s+Spend=\$?([\d.]+),?\s+Budget=\$?([\d.]+)/i.exec(error);
	if (!match) return null;
	const spend = Number(match[1]);
	const limit = Number(match[2]);
	if (!Number.isFinite(spend) || !Number.isFinite(limit) || limit <= 0 || spend < limit) return null;
	return { spend, limit, reset: cstNextMidnightMs(nowMs), stale: false, userReported: true };
}

export function budgetExhaustedUntil(k: KeyState, nowMs: number): number {
	const resets: number[] = [];
	for (const dur of ["3h", "12h", "24h"]) {
		let b: Bucket | undefined;
		if (dur === "24h") {
			if (k.h24?.limit == null) continue;
			b = k.h24;
		} else {
			b = k.buckets?.[dur];
			if (!b) continue;
		}
		const lim = b.limit;
		const spend = b.spend;
		if (lim && lim > 0 && spend != null && spend >= lim) {
			if (b.reset != null) {
				if (b.reset > nowMs) resets.push(b.reset);
			} else {
				resets.push(nowMs + 300 * 1000);
			}
		}
	}
	return resets.length ? Math.max(...resets) : 0;
}

/** 纯函数：只保留最近 60s 的请求时间戳，返回新数组（不修改入参）。 */
export function trimRpmTimes(times: readonly number[], nowMs: number): number[] {
	const cutoff = nowMs - 60_000;
	return times.filter((t) => t > cutoff);
}

export function rpmBlocked(k: KeyState, nowMs: number): boolean {
	if (k.rpmLimit == null) return false;
	return trimRpmTimes(k.rpmTimes, nowMs).length >= k.rpmLimit;
}

export function blockReason(k: KeyState, nowMs: number): string | null {
	if (k.disabled) return "disabled";
	if (k.maxParallel === 0) return "circuit_open";
	if (k.exhaustedUntil > nowMs) return "exhausted";
	if (budgetExhaustedUntil(k, nowMs) > nowMs) return "budget";
	if (k.cooldownUntil > nowMs) return "cooldown";
	if (rpmBlocked(k, nowMs)) return "rpm";
	if (k.maxParallel != null && k.inflight >= k.maxParallel) return "parallel";
	return null;
}

export function remainingRatio(k: KeyState): number {
	const ratios: number[] = [];
	for (const dur of ["3h", "12h"]) {
		const b = k.buckets?.[dur];
		const lim = b?.limit;
		const spend = b?.spend;
		if (lim && lim > 0) ratios.push(Math.max(0, Math.min(1, (lim - (spend ?? 0)) / lim)));
	}
	if (k.h24?.limit) {
		const lim = k.h24.limit;
		ratios.push(Math.max(0, Math.min(1, (lim - (k.h24.spend ?? 0)) / lim)));
	}
	return ratios.length ? Math.min(...ratios) : 1;
}

export function resetAtEpoch(k: KeyState): number | null {
	const eps: number[] = [];
	for (const b of [...Object.values(k.buckets ?? {}), k.h24]) {
		const r = b?.reset;
		if (r != null) eps.push(r);
	}
	return eps.length ? Math.min(...eps) : null;
}

/** 选 key：可用者中剩余比例最大，平手 inflight 最小、最久未用；全不可用返回 null。 */
export function pickKey(
	keys: Iterable<KeyState>,
	nowMs: number,
	exclude: Set<string> = new Set(),
): KeyState | null {
	const candidates: KeyState[] = [];
	for (const k of keys) {
		if (exclude.has(k.name)) continue;
		if (blockReason(k, nowMs) !== null) continue;
		candidates.push(k);
	}
	if (!candidates.length) return null;
	candidates.sort((a, b) => {
		const ra = remainingRatio(a);
		const rb = remainingRatio(b);
		if (ra !== rb) return ra - rb;
		if (a.inflight !== b.inflight) return b.inflight - a.inflight;
		return b.lastUsed - a.lastUsed;
	});
	return candidates[candidates.length - 1];
}

export function nextRetryAfter(
	keys: Iterable<KeyState>,
	nowMs: number,
	includeQuota = true,
): number {
	const waits: number[] = [];
	for (const k of keys) {
		if (k.disabled) continue;
		const quota = includeQuota ? Math.max(k.exhaustedUntil, budgetExhaustedUntil(k, nowMs)) : 0;
		const wait = Math.max(k.cooldownUntil - nowMs, quota - nowMs, rpmBlocked(k, nowMs) ? 5000 : 0);
		if (wait > 0) waits.push(wait);
	}
	if (!waits.length) return 5;
	return Math.max(1, Math.round(Math.min(...waits) / 1000));
}

// ---------------------------------------------------------------------------
// 失败处理的纯计算（Pool 只负责按结果落状态与做 IO）
// ---------------------------------------------------------------------------

/** Retry-After 头解析：支持秒数与 HTTP 日期；非法/缺失返回 null（纯函数）。 */
export function parseRetryAfterSeconds(
	value: string | string[] | null | undefined,
	nowMs = 0,
): number | null {
	const raw = Array.isArray(value) ? value[0] : value;
	if (raw == null) return null;
	const text = String(raw).trim();
	if (!text) return null;
	const asNumber = Number(text);
	if (Number.isFinite(asNumber)) return asNumber > 0 ? asNumber : null;
	const dateMs = Date.parse(text);
	if (!Number.isFinite(dateMs)) return null;
	return Math.max(0, (dateMs - nowMs) / 1000);
}

/** 失败后的冷却毫秒数（rpm: 1..60s；upstream: 2,4,8,16,30s 退避）。 */
export function failureCooldownMs(kind: string, failCount: number, retryAfter?: string | null, nowMs = 0): number {
	if (kind === "rpm") {
		const parsed = parseRetryAfterSeconds(retryAfter, nowMs);
		const delay = parsed != null && parsed > 0 ? parsed : 2;
		return Math.round(Math.max(1, Math.min(60, delay)) * 1000);
	}
	if (kind === "payment") return 30 * 60 * 1000;
	return Math.min(30, 2 * 2 ** Math.min(failCount, 4)) * 1000;
}

/** CST (+08:00) 次日零点（ms epoch）。用户级日额度没有 reset 时的兜底。 */
export function cstNextMidnightMs(nowMs: number): number {
	const offset = CST_OFFSET_MS;
	const local = new Date(nowMs + offset);
	const nextLocal = Date.UTC(local.getUTCFullYear(), local.getUTCMonth(), local.getUTCDate() + 1);
	return nextLocal - offset;
}

/** 只保留当前窗口内的观测，快照时间不能来自未来。 */
export function recentActivity(at: number | undefined, now: number, windowS: number): at is number {
	return at !== undefined && at > 0 && at <= now && now - at < windowS * 1000;
}

/**
 * budget 失败后该 key 的 exhaustedUntil 计算（纯函数）：
 * 滚动额度只按 Retry-After 或本地 5 分钟复查间隔处理，不推断审核完成时间。
 * 其他预算优先采用耗尽桶，再按窗口、h24 或 CST 次日零点兜底。
 */
export function resolveBudgetUntil(k: KeyState, nowMs: number, body = "", retryAfter?: string | null): number {
	let until = budgetExhaustedUntil(k, nowMs);
	if (isRollingAllowance(body)) {
		const seconds = parseRetryAfterSeconds(retryAfter, nowMs);
		const deadline = nowMs + Math.ceil((seconds || 300) * 1000);
		return Math.max(until, Number.isFinite(new Date(deadline).getTime()) ? deadline : nowMs + 300_000);
	}
	if (until > nowMs) return until;
	const lowered = (body ?? "").toLowerCase();
	let dur: string | null = null;
	for (const cand of ["24h", "12h", "3h"]) {
		if (lowered.includes(cand)) {
			dur = cand;
			break;
		}
	}
	let chosen: number | null = null;
	if (dur === "24h") chosen = k.h24.reset;
	else if (dur) chosen = k.buckets[dur]?.reset ?? null;
	if (chosen != null) until = chosen;
	else if (k.h24.reset != null) until = k.h24.reset;
	else until = cstNextMidnightMs(nowMs);
	if (until <= nowMs) until = nowMs + 300_000;
	return until;
}

// ---------------------------------------------------------------------------
// 失败分类
// ---------------------------------------------------------------------------

interface FailureRule {
	match(status: number, body: string): boolean;
	kind: FailureKind;
	reason: string;
	credential: boolean;
	requestScoped: boolean;
}

const CREDENTIAL: Pick<FailureClassification, "credential" | "requestScoped"> = {
	credential: true,
	requestScoped: false,
};
const REQUEST_SCOPED: Pick<FailureClassification, "credential" | "requestScoped"> = {
	credential: false,
	requestScoped: true,
};

/**
 * 表驱动失败规则：自上而下第一条命中。
 * 凭证问题（auth/payment/budget/rpm/upstream）冷却或停用 key 并轮换；
 * 请求问题（400/404/410/413/422/context-too-large 等）requestScoped，原样返回。
 */
const CLIENT_NOT_ALLOWED_RE =
	/permission_error|unsupported (?:client|client type)|client not allowed|不支持脚本|不支持.*中转|中转转发|仅支持\s*OpenCode|only supports? OpenCode|OpenCode (?:only|required)/i;

// permission_error is also used for account prerequisites. Only trust explicit
// evidence in protocol error fields, not the generic code or echoed request.
const INACTIVE_ACCOUNT_RE = /\b(?:not (?:yet )?accepted (?:the )?(?:[a-z-]+ ){0,5}agreement|agreement_not_accepted|(?:account|api[ _-]?key)[ _-](?:(?:is|has been) )?(?:inactive|not active|disabled|deactivated|suspended|expired))\b|(?:尚未|未)(?:接受|同意|签署).{0,16}协议|(?:账号|账户|API[ _-]?key)(?:已|处于)?(?:失活|未激活|停用|禁用|冻结|过期)/i;

const FAILURE_RULES: FailureRule[] = [
	// A credential warning explicitly about request/input content is terminal and request-scoped.
	{
		match: (s, b) => s >= 400 && isCredentialRisk(b),
		kind: "credential_risk",
		reason: "credential_risk",
		...REQUEST_SCOPED,
	},
	// 上游明确的内容/隐私安全拒绝：请求级拒绝，原样返回，不冷却 key、不切换上游、不重放敏感内容。
	{
		match: (s, b) => s >= 400 && isContentRefusal(b),
		kind: "request",
		reason: "content_refusal",
		...REQUEST_SCOPED,
	},
	{
		match: (s, b) => (s === 401 || s === 403) && INACTIVE_ACCOUNT_RE.test(b),
		kind: "account_inactive",
		reason: "account_inactive",
		...CREDENTIAL,
	},
	// 客户端指纹/中转限制属于请求级拒绝：不冷却或停用 key。
	{
		match: (s, b) => s === 403 && CLIENT_NOT_ALLOWED_RE.test(b),
		kind: "request",
		reason: "client_not_allowed",
		...REQUEST_SCOPED,
	},
	{ match: (s) => s === 401 || s === 403, kind: "auth", reason: "auth", ...CREDENTIAL },
	{ match: (s) => s === 402, kind: "payment", reason: "payment_required", ...CREDENTIAL },
	{
		match: (s, b) => s === 429 && ROLLING_ALLOWANCE_RE.test(b),
		kind: "budget",
		reason: "rolling_allowance",
		...CREDENTIAL,
	},
	{
		match: (s, b) => s === 429 && (DAILY_FREE_RE.test(b) || BUDGET_RE.test(b)),
		kind: "budget",
		reason: "budget",
		...CREDENTIAL,
	},
	{ match: (s) => s === 429, kind: "rpm", reason: "rate_limit", ...CREDENTIAL },
	{
		match: (s, b) => (s === 400 || s === 413 || s === 422) && CONTEXT_TOO_LARGE_RE.test(b),
		kind: "request",
		reason: "context_too_large",
		...REQUEST_SCOPED,
	},
	{
		match: (s, b) => s === 422 && BUDGET_RE.test(b),
		kind: "budget",
		reason: "budget",
		...CREDENTIAL,
	},
	{ match: (s) => s === 422, kind: "request", reason: "unprocessable_entity", ...REQUEST_SCOPED },
	{ match: (s) => s === 413, kind: "request", reason: "payload_too_large", ...REQUEST_SCOPED },
	{
		match: (s, b) => s === 404 && MODEL_NOT_FOUND_RE.test(b),
		kind: "request",
		reason: "model_not_found",
		...REQUEST_SCOPED,
	},
	{ match: (s) => s === 404, kind: "request", reason: "not_found", ...REQUEST_SCOPED },
	{ match: (s) => s === 410, kind: "request", reason: "model_gone", ...REQUEST_SCOPED },
	{ match: (s) => s === 400, kind: "request", reason: "invalid_request", ...REQUEST_SCOPED },
	{ match: (s) => s >= 500, kind: "upstream", reason: "upstream_error", ...CREDENTIAL },
	{
		match: (s) => s >= 400 && s < 500,
		kind: "request",
		reason: "client_error",
		...REQUEST_SCOPED,
	},
	{ match: () => true, kind: "passthrough", reason: "passthrough", ...REQUEST_SCOPED },
];

export function classifyFailure(status: number, bodyText: string): FailureClassification {
	const body = httpErrorText(bodyText);
	for (const rule of FAILURE_RULES) {
		if (rule.match(status, body)) {
			return {
				kind: rule.kind,
				reason: rule.reason,
				credential: rule.credential,
				requestScoped: rule.requestScoped,
			};
		}
	}
	return { kind: "passthrough", reason: "passthrough", ...REQUEST_SCOPED };
}

export function classifyResponse(status: number, bodyText: string): FailureKind {
	return classifyFailure(status, bodyText).kind;
}

/** 是否为请求级问题（不冷却/停用健康 key，原样返回）。 */
export function isRequestScopedFailure(kind: string): boolean {
	return kind === "request" || kind === "credential_risk" || kind === "passthrough";
}

// ---------------------------------------------------------------------------
// 信号聚合（pool-signal/1，与旧版网关输出字段一致）
// ---------------------------------------------------------------------------

export interface SignalContext {
	upstreams: readonly UpstreamConfig[];
	keyGroups?: ReadonlyMap<string, string> | Record<string, string>;
	upstreamHealth?: ReadonlyMap<string, UpstreamHealth> | Record<string, UpstreamHealth>;
	/** 只传计数，不让会话标识进入信号或调度策略。 */
	sessions?: ReadonlyMap<string, { active_sessions: number | null; bound_sessions: number }>;
	/** 整组并发，不受按会话、模型过滤候选 key 的影响。 */
	concurrency?: ReadonlyMap<string, { inflight: number; queued: number }>;
}

function contextLookup<T>(
	src: ReadonlyMap<string, T> | Record<string, T> | undefined,
	name: string,
): T | undefined {
	if (!src) return undefined;
	if (typeof (src as Map<string, T>).get === "function") {
		return (src as Map<string, T>).get(name);
	}
	return (src as Record<string, T>)[name];
}

export function computeSignal(
	keys: Iterable<KeyState>,
	lastRefresh: number,
	nowMs: number,
	context?: SignalContext,
): Record<string, any> {
	const states = [...keys];
	const inf = states.filter((k) => !k.disabled);
	const exhaustedKeys: string[] = [];
	const coolingKeys: Record<string, number> = {};
	const rpmSatKeys: string[] = [];
	let availableKeys = 0;
	let degradedUpstream = false;
	let inflight = 0;
	for (const k of inf) {
		const reason = blockReason(k, nowMs);
		inflight += k.inflight;
		if (
			reason === "budget" ||
			reason === "exhausted" ||
			budgetExhaustedUntil(k, nowMs) > nowMs ||
			k.exhaustedUntil > nowMs
		) {
			exhaustedKeys.push(k.name);
		}
		if (reason === "rpm") rpmSatKeys.push(k.name);
		if (reason === "cooldown") {
			coolingKeys[k.name] = Math.round(Math.max(0, k.cooldownUntil - nowMs) / 100) / 10;
			if (k.lastError === "upstream") degradedUpstream = true;
		}
		if (reason === null) availableKeys += 1;
	}

	const poolPct: Record<string, number | null> = {};
	let binding = "none";
	let bestPct = -1;
	for (const dur of ["3h", "12h", "24h"]) {
		let sumSpend = 0;
		let sumLimit = 0;
		for (const k of inf) {
			const b = dur === "24h" ? k.h24 : k.buckets?.[dur];
			const lim = b?.limit;
			const spend = b?.spend;
			if (lim && lim > 0 && spend != null) {
				sumLimit += Number(lim);
				sumSpend += Number(spend);
			}
		}
		if (sumLimit > 0) {
			const pct = Math.round((1000 * sumSpend) / sumLimit) / 10;
			poolPct[dur] = pct;
			if (pct > bestPct) {
				bestPct = pct;
				binding = dur;
			}
		} else {
			poolPct[dur] = null;
		}
	}

	const nextResets: number[] = [];
	for (const k of inf) {
		// 被多个窗口同时限制时，最早滚动的桶并不一定能释放该 key。
		const blockedUntil = Math.max(k.exhaustedUntil, budgetExhaustedUntil(k, nowMs));
		const ep = blockedUntil > nowMs ? blockedUntil : resetAtEpoch(k);
		if (ep != null) nextResets.push(ep);
	}
	const nextResetEpoch = nextResets.length ? Math.min(...nextResets) : null;
	const nextResetIn =
		nextResetEpoch != null ? Math.max(0, Math.round((nextResetEpoch - nowMs) / 1000)) : null;
	const nowS = nowMs / 1000;

	let state: SignalState;
	let severity: string;
	let confidence: string;
	let summary: string;
	let retry: Record<string, any>;
	if (!states.length) {
		state = "unknown";
		severity = "warn";
		confidence = "degraded";
		summary = "no keys configured";
		retry = { meaningful: true, after_s: 0, until: null, until_in_s: null, reason: "no-keys" };
	} else if (!inf.length) {
		state = "quota_cooldown";
		severity = "critical";
		confidence = "authoritative";
		summary = "all keys disabled";
		retry = {
			meaningful: false,
			after_s: 0,
			until: nextResetEpoch != null ? Math.floor(nextResetEpoch / 1000) : null,
			until_in_s: nextResetIn,
			reason: "no-keys",
		};
	} else if (exhaustedKeys.length >= inf.length) {
		state = "quota_cooldown";
		severity = "critical";
		confidence = "authoritative";
		summary = `all keys out of budget (${exhaustedKeys.length}/${inf.length}); next reset in ${nextResetIn}s`;
		retry = {
			meaningful: false,
			after_s: 0,
			until: nextResetEpoch != null ? Math.floor(nextResetEpoch / 1000) : null,
			until_in_s: nextResetIn,
			reason: "quota-reset",
		};
	} else if (availableKeys === 0 && rpmSatKeys.length >= inf.length) {
		state = "rpm_throttled";
		severity = "warn";
		confidence = "authoritative";
		const after = nextRetryAfter(inf, nowMs, false);
		summary = `per-key rate limit: all ${inf.length} keys at rpm ceiling`;
		retry = { meaningful: true, after_s: after, until: null, until_in_s: null, reason: "rpm" };
	} else if (availableKeys === 0 && degradedUpstream) {
		state = "upstream_blocked";
		severity = "error";
		confidence = "authoritative";
		const after = nextRetryAfter(inf, nowMs, false);
		summary = "all keys cooling after upstream errors";
		retry = { meaningful: true, after_s: after, until: null, until_in_s: null, reason: "upstream" };
	} else if (availableKeys < inf.length) {
		state = "flaky";
		severity = "warn";
		confidence = "authoritative";
		summary = `${availableKeys}/${inf.length} keys available; some cooling/exhausted`;
		retry = { meaningful: true, after_s: 0, until: null, until_in_s: null, reason: "flaky" };
	} else {
		state = "healthy";
		severity = "info";
		confidence = "authoritative";
		summary = `${availableKeys}/${inf.length} keys available; binding=${binding}`;
		retry = { meaningful: true, after_s: 0, until: null, until_in_s: null, reason: "none" };
	}

	const observations = new Map<string, { last_rate_limit_at: number | null; last_stream_interruption_at: number | null }>();
	let upstreamGroups: Record<string, any> = {};
	let degradedGroups: string[] = degradedUpstream ? ["default"] : [];
	if (context && Array.isArray(context.upstreams) && context.upstreams.length) {
		upstreamGroups = {};
		degradedGroups = [];
		const fallbackGroup = defaultUpstreamName(context.upstreams);
		for (const u of context.upstreams) {
			const health = contextLookup(context.upstreamHealth, u.name);
			const healthy = isUpstreamAvailable(health, nowMs);
			let enabled = 0;
			let available = 0;
			const windowS = activityWindowSeconds(u);
			let groupInflight = 0;
			let keyDegraded = false;
			let stopped = 0;
			for (const k of states) {
				const group = contextLookup(context.keyGroups, k.name) ?? fallbackGroup;
				if (group !== u.name) continue;
				groupInflight += k.inflight;
				if (windowS) observations.set(k.name, {
					last_rate_limit_at: recentActivity(k.lastRateLimitAt, nowMs, windowS) ? k.lastRateLimitAt / 1000 : null,
					last_stream_interruption_at: recentActivity(k.lastStreamInterruptionAt, nowMs, windowS) ? k.lastStreamInterruptionAt / 1000 : null,
				});
				if (k.disabled) continue;
				enabled += 1;
				const reason = blockReason(k, nowMs);
				if (reason === null) available += 1;
				if (reason === "circuit_open") stopped++;
				if (reason === "cooldown" && k.lastError === "upstream") keyDegraded = true;
			}
			let status: string;
			if (!healthy) status = "unavailable";
			else if (enabled === 0) status = "no_keys";
			else if (stopped === enabled) status = "circuit_open";
			else if (available === 0) status = "exhausted";
			else if (available < enabled) status = "degraded";
			else status = "healthy";
			if (!healthy || keyDegraded) degradedGroups.push(u.name);
			const concurrency = context.concurrency?.get(u.name);
			upstreamGroups[u.name] = {
				status,
				healthy,
				available_keys: available,
				enabled_keys: enabled,
				inflight: concurrency?.inflight ?? groupInflight,
				...(windowS ? { activity_window_s: windowS } : {}),
				...(u.concurrency_only_limit ? {
					concurrency_limit: stopped && stopped === enabled ? 0 : u.concurrency_only_limit, queued: concurrency?.queued ?? 0,
				} : {}),
				fail_count: health?.failCount ?? 0,
				unavailable_until:
					health && health.unavailableUntil > nowMs ? Math.floor(health.unavailableUntil / 1000) : null,
				last_error: health?.lastError || null,
			};
		}
	}

	return {
		schema: SCHEMA,
		ts: Math.floor(nowS),
		state,
		severity,
		confidence,
		summary,
		retry,
		signal: {
			quota: {
				binding,
				pool_pct: poolPct,
				exhausted_keys: exhaustedKeys,
				cooling_keys: coolingKeys,
				next_reset_in_s: nextResetIn,
			},
			rpm: {
				limit: null,
				window_s: 60,
				saturated: state === "rpm_throttled",
				saturated_keys: rpmSatKeys,
				available_keys: availableKeys,
			},
			upstream: {
				groups: upstreamGroups,
				degraded_groups: degradedGroups,
				inflight,
			},
		},
		data_sources: {
			keys: states.length,
			enabled: inf.length,
			last_refresh_age_s:
				lastRefresh > 0 ? Math.round(Math.max(0, nowMs - lastRefresh) / 100) / 10 : null,
		},
		keys: states.map((k) => ({
			name: k.name,
			upstream: contextLookup(context?.keyGroups, k.name),
			state: blockReason(k, nowMs) ?? "ok",
			disabled: k.disabled,
			cooldown_until: k.cooldownUntil > nowMs ? Math.floor(k.cooldownUntil / 1000) : null,
			exhausted_until: k.exhaustedUntil > nowMs ? Math.floor(k.exhaustedUntil / 1000) : null,
			...(k.exhaustedUntil > nowMs && k.quotaReason ? { quota_reason: k.quotaReason } : {}),
			inflight: k.inflight,
			...(context?.sessions?.has(k.name) ? { max_parallel: k.maxParallel, ...context.sessions.get(k.name) } : {}),
			...observations.get(k.name),
			last_error: k.lastError || null,
			info_error: k.infoError || null,
			buckets: Object.fromEntries(
				[...Object.entries(k.buckets ?? {}), ["24h", k.h24] as const]
					.filter(([, b]) => b)
					.map(([dur, b]) => [
						dur,
						{
							spend: b.spend,
							limit: b.limit,
							reset: isoFromMs(b.reset),
							...(b.derived ? { derived: true } : {}),
							...(b.userReported ? { user_reported: true } : {}),
						},
					]),
			),
		})),
	};
}

// ---------------------------------------------------------------------------
// Key 状态构造与转移（纯操作：给定对象直接更新，测试可克隆后验证）
// ---------------------------------------------------------------------------

export function makeKeyState(
	name: string,
	value: string,
	disabled = false,
	configuredMaxParallel: number | null = null,
): KeyState {
	return {
		name,
		value,
		disabled,
		buckets: {},
		h24: { limit: null, spend: null, reset: null, stale: false },
		rpmLimit: null,
		maxParallel: configuredMaxParallel,
		configuredMaxParallel,
		cooldownUntil: 0,
		exhaustedUntil: 0,
		failCount: 0,
		rpmTimes: [],
		inflight: 0,
		lastUsed: 0,
		lastStatus: "unknown",
		lastError: "",
		infoError: "",
		infoUpdated: 0,
	};
}

export function applyInfo(k: KeyState, norm: KeyInfo, nowMs: number): void {
	k.buckets = norm.buckets;
	// /key/info 只含分时桶时，不能覆盖同一天已确认的用户级拒绝。
	if (!k.h24.userReported || (k.h24.reset ?? 0) <= nowMs || !norm.h24.derived) k.h24 = norm.h24;
	k.rpmLimit = norm.rpm;
	k.maxParallel = k.configuredMaxParallel != null ? k.configuredMaxParallel : norm.parallel;
	k.infoError = "";
	k.infoUpdated = nowMs;
	if (k.lastStatus === "" || k.lastStatus === "unknown" || k.lastStatus === "error") {
		k.lastStatus = "ok";
	}
}
