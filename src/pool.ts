import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import {
	applyInfo,
	cstNextMidnightMs,
	recentActivity,
	failureCooldownMs,
	isDailyFreeQuota,
	isRollingAllowance,
	makeKeyState,
	normalizeInfo,
	resolveBudgetUntil,
	userBudgetRejection,
	trimRpmTimes,
	type KeyState,
	type PoolConfig,
} from "./core.ts";
import {
	cachePath,
	loadConfig,
	readJson,
	sessionKeysPath,
	sessionUsagePath,
	signalPath,
	writeJsonAtomic,
} from "./config.ts";
import { workspaceAllowed, WORKSPACE_ERROR } from "./workspace.ts";
import { resolvePolicy, type SchedulerPolicy } from "./policy.ts";
import {
	fetchKeyInfo,
	probeUpstreamHealth,
	type KeyInfoResult,
	type ProbeResult,
} from "./upstream.ts";
import {
	allowsNewSession,
	activityWindowSeconds,
	defaultUpstreamName,
	usesRequestBackoff,
	initialUpstreamHealth,
	isPirten,
	sessionLimitsFor,
	isUpstreamAvailable,
	markUpstreamFailure,
	markUpstreamSuccess,
	normalizeUpstreams,
	requestWire,
	supportsWire,
	type RequestWire,
	weightedSlots,
	type UpstreamConfig,
	type UpstreamHealth,
} from "./upstreams.ts";

const MAX_QUEUED_PER_GROUP = 256;
const MAX_SESSION_BINDINGS = 5000;

function affinityId(sessionKey: string): string {
	return createHash("sha256").update(sessionKey).digest("hex");
}
export const DEFAULT_SESSION_HEADER = "x-session-affinity";
export type HeaderBag = Record<string, string | string[] | undefined>;

export interface Route {
	key: KeyState;
	upstream: UpstreamConfig;
	/** 该路由由已建立的会话级 key 绑定决定，请求内不得轮换账号。 */
	bound?: boolean;
	/** 新建会话的待提交绑定：仅在该请求成功后落盘。 */
	pendingSession?: string;
	sessionCalls?: number;
}

export type PinnedBlock =
	| { reason: "cooldown"; waitMs: number }
	| { reason: "key_changed" | "upstream_changed" | "disabled" | "exhausted" | "budget" | "rpm" | "parallel" | "payment" | "policy" };

export interface RouteOptions {
	model?: string;
	wire?: RequestWire;
	headers?: HeaderBag;
	workspace?: string | null;
	preflight?: (target: UpstreamConfig) => boolean;
	pinned?: Route;
	/** 同步报告原路由不可用的原因；仅临时冷却可以补等。 */
	onPinnedBlocked?: (block: PinnedBlock) => void;
	/** 本次路由命中网关本地会话轮次/调用上限。 */
	onSessionLimit?: (upstream: UpstreamConfig) => void;
	/** Lower bound from a trusted local client resuming an older session. */
	priorTurns?: number;
	/** 仅 HTTP 调用方选择排队。唤醒只表示重新选路，尚未占槽或建立会话绑定。 */
	queue?: { signal: AbortSignal; wait: (ready: Promise<boolean>) => void };
}

interface SessionBinding {
	upstream: string;
	session: string;
	key: string;
	at: number;
}

interface SessionUsage {
	upstream: string;
	session: string;
	calls: number;
	turns: number;
	at: number;
}

function headerValue(headers: HeaderBag | undefined, name: string): string | undefined {
	if (!headers) return undefined;
	const lower = name.toLowerCase();
	let raw: string | string[] | undefined = headers[lower];
	if (raw === undefined) {
		for (const [k, v] of Object.entries(headers)) {
			if (k.toLowerCase() === lower) { raw = v; break; }
		}
	}
	const value = Array.isArray(raw) ? raw[0] : raw;
	if (typeof value !== "string") return undefined;
	const id = value.trim();
	return id && id.length <= 256 && !/[\r\n\0]/.test(id) ? id : undefined;
}

function sessionIdFor(u: UpstreamConfig, headers?: HeaderBag): string | undefined {
	if (u.key_binding !== "session") return undefined;
	return headerValue(headers, u.session_header ?? DEFAULT_SESSION_HEADER);
}

type FetchKeyInfo = (
	cfg: PoolConfig,
	key: string,
	timeout?: number,
	endpoint?: UpstreamConfig,
) => Promise<KeyInfoResult>;

type ProbeUpstream = (upstream: UpstreamConfig, timeoutMs: number) => Promise<ProbeResult>;

export interface PoolOptions {
	fetchKeyInfo?: FetchKeyInfo;
	probeUpstream?: ProbeUpstream;
	now?: () => number;
	/** 覆盖默认纯函数调度策略的部分字段。 */
	policy?: Partial<SchedulerPolicy>;
}

export interface ReloadResult {
	addedUpstreams: string[];
	changedUpstreams: string[];
	removedUpstreams: string[];
	addedKeys: string[];
	updatedKeys: string[];
	removedKeys: string[];
	/** 仅这些 key 需要重新拉取额度/状态（未变更的上游与 key 不受影响）。 */
	refreshKeys: string[];
}

// Compare normalized routes, not a second list of every field that can affect routing.
// Only these explicit defaults are equivalent to omission after normalization.
function routeSettings(u: UpstreamConfig) {
	return {
		...u,
		session_header: u.session_header ?? DEFAULT_SESSION_HEADER,
		concurrency_only_limit: u.concurrency_only_limit ?? false,
		probe_before_content: u.probe_before_content ?? false,
	};
}

export function sameUpstream(a: UpstreamConfig, b: UpstreamConfig): boolean {
	return isDeepStrictEqual(routeSettings(a), routeSettings(b));
}

function supportsModel(u: UpstreamConfig, model?: string, wire?: RequestWire): boolean {
	if (!supportsWire(u, wire)) return false;
	return !model || !u.models?.length || u.models.includes(model);
}

// 代码热切换的共享状态。改变布局或结算规则不再兼容时必须提升 generation.ts 的 ABI。
// 这里只放数据；策略、请求处理器和后台定时器属于各自代码代。
class PoolState {
	cfg: PoolConfig;
	upstreams: UpstreamConfig[] = [];
	upstreamHealth = new Map<string, UpstreamHealth>();
	keys = new Map<string, KeyState>();
	lastRefresh = 0;
	keyGroup = new Map<string, string>();
	// 替换或移除 key 后，旧请求仍占用该组容量直到结算。
	activeKeys = new Map<KeyState, string>();
	waiters = new Map<string, Set<() => void>>();
	sessionBindings = new Map<string, SessionBinding>();
	// 仅续聊查找；不保留空闲会话 ID，不计入负载。
	idleAffinity = new Map<string, string>();
	sessionUsage?: Map<string, SessionUsage>;
	// 繁忙时续聊优先：这些等待者同时保留在 waiters 中用于计数和兼容旧代。
	priorityWaiters?: Map<string, Set<() => void>>;
	// 可跨代共享。每个在途尝试一个对象，同一会话并行请求可独立释放。
	activeSessions?: Map<KeyState, Set<{ session: string }>>;
	rrCounter = 0;
	cache: Record<string, Record<string, number>>;
	lastProbe = new Map<string, number>();
	probing = new WeakSet<UpstreamConfig>();
	refreshPromise: Promise<void> | null = null;
	stopped = false;

	constructor(cfg: PoolConfig) {
		this.cfg = cfg;
		this.cache = readJson(cachePath(), {});
	}
}

export class Pool {
	private state: PoolState;
	readonly policy: SchedulerPolicy;
	private fetchImpl: FetchKeyInfo;
	private probeImpl: ProbeUpstream;
	private now: () => number;
	private timer: NodeJS.Timeout | null = null;
	private healthTimer: NodeJS.Timeout | null = null;

	get cfg() { return this.state.cfg; }
	set cfg(value: PoolConfig) { this.state.cfg = value; }
	get upstreams() { return this.state.upstreams; }
	set upstreams(value: UpstreamConfig[]) { this.state.upstreams = value; }
	get upstreamHealth() { return this.state.upstreamHealth; }
	set upstreamHealth(value: Map<string, UpstreamHealth>) { this.state.upstreamHealth = value; }
	get keys() { return this.state.keys; }
	set keys(value: Map<string, KeyState>) { this.state.keys = value; }
	get lastRefresh() { return this.state.lastRefresh; }
	set lastRefresh(value: number) { this.state.lastRefresh = value; }
	private get lastProbe() { return this.state.lastProbe; }

	constructor(cfg: PoolConfig, opts: PoolOptions = {}, previous?: Pool) {
		this.state = previous?.state ?? new PoolState(cfg);
		this.policy = resolvePolicy(opts.policy);
		this.fetchImpl = opts.fetchKeyInfo ?? fetchKeyInfo;
		this.probeImpl =
			opts.probeUpstream ??
			((u, timeoutMs) => probeUpstreamHealth(u.url, timeoutMs / 1000));
		this.now = opts.now ?? (() => Date.now());
		if (!previous) {
			this.state.sessionBindings = this.loadSessionBindings();
			this.applyConfig(cfg);
		}
	}

	/** 候选初始化和只读探针不接触实时对象。提交时换引用，绝不把过时的副本写回。 */
	stageGeneration<T extends { pool: Pool }>(factory: (preview: Pool) => T) {
		const preview = new Pool(this.cfg, {}, this);
		// 探针不需要唤醒回调、后台任务、会话索引或历史缓存。
		preview.state = {
			...structuredClone({
				...this.state,
				waiters: new Map(),
				probing: undefined,
				refreshPromise: null,
				sessionBindings: new Map(),
				idleAffinity: new Map(),
				sessionUsage: undefined,
				priorityWaiters: new Map(),
				activeSessions: undefined,
				cache: {},
			}),
			probing: new WeakSet(),
		};
		const next = factory(preview);
		if (next.pool === preview || next.pool.state !== preview.state) throw new Error("incompatible_pool");
		return { next, attach: () => { next.pool.state = this.state; } };
	}

	private sessionKey(upstream: string, session: string): string {
		return `${upstream}\0${session}`;
	}

	private loadSessionBindings(): Map<string, SessionBinding> {
		const out = new Map<string, SessionBinding>();
		const data: any = readJson(sessionKeysPath(), { version: 1, bindings: [] });
		if (!data || data.version !== 1 || !Array.isArray(data.bindings)) return out;
		if (Array.isArray(data.idleAffinity)) {
			for (const row of data.idleAffinity.slice(-MAX_SESSION_BINDINGS)) {
				if (Array.isArray(row) && typeof row[0] === "string" && /^[a-f0-9]{64}$/.test(row[0]) &&
					typeof row[1] === "string" && row[1]) this.state.idleAffinity.set(row[0], row[1]);
			}
		}
		for (const row of data.bindings.slice(-MAX_SESSION_BINDINGS) as any[]) {
			if (!row || typeof row.upstream !== "string" || typeof row.session !== "string" ||
				typeof row.key !== "string" || !row.upstream || !row.session || !row.key) continue;
			const binding: SessionBinding = {
				upstream: row.upstream,
				session: row.session,
				key: row.key,
				at: Number.isFinite(row.at) ? row.at : 0,
			};
			out.set(this.sessionKey(binding.upstream, binding.session), binding);
		}
		return out;
	}

	private bindingFor(upstream: string, session: string): SessionBinding | undefined {
		const id = this.sessionKey(upstream, session);
		const current = this.state.sessionBindings.get(id);
		if (current || !this.state.idleAffinity.size) return current;
		const key = this.state.idleAffinity.get(affinityId(id));
		return key ? { upstream, session, key, at: 0 } : undefined;
	}

	/** 已绑定的长流仍有归属。仅在网关写快照时收回空闲绑定，CLI/只读探针不写文件。 */
	private releaseIdleBindings(now: number): void {
		let changed = false;
		for (const u of this.upstreams) {
			if (!activityWindowSeconds(u)) continue;
			const active = this.sessionBindingsByKey(u.name, now);
			for (const [id, b] of this.state.sessionBindings) {
				if (b.upstream !== u.name || active.get(b.key)?.has(b.session)) continue;
				this.state.sessionBindings.delete(id);
				this.state.idleAffinity.set(affinityId(id), b.key);
				changed = true;
			}
		}
		if (changed) this.saveSessionBindings();
	}

	private saveSessionBindings(): void {
		const bindings = [...this.state.sessionBindings.values()]
			.sort((a, b) => a.at - b.at)
			.slice(-MAX_SESSION_BINDINGS);
		const idle = this.state.idleAffinity;
		while (idle.size > MAX_SESSION_BINDINGS - bindings.length) idle.delete(idle.keys().next().value!);
		try {
			writeJsonAtomic(sessionKeysPath(), { version: 1, bindings, idleAffinity: [...idle] }, 0o600);
		} catch (e: any) {
			console.error(`[pool-gate] write session binding failed: ${e?.message || e}`);
		}
	}

	private recordSessionBinding(upstream: UpstreamConfig, session: string, keyName: string): void {
		const key = this.sessionKey(upstream.name, session);
		const prior = this.bindingFor(upstream.name, session);
		const at = this.now();
		if (prior && (prior.key !== keyName || prior.at === at)) return;
		if (prior && prior.at > 0 && !activityWindowSeconds(upstream)) return;
		if (this.state.idleAffinity.size) this.state.idleAffinity.delete(affinityId(key));
		this.state.sessionBindings.set(key, { upstream: upstream.name, session, key: keyName, at });
		this.saveSessionBindings();
	}

	private loadSessionUsage(): Map<string, SessionUsage> {
		const out = new Map<string, SessionUsage>();
		const data: any = readJson(sessionUsagePath(), { version: 1, usage: [] });
		if (!data || data.version !== 1 || !Array.isArray(data.usage)) return out;
		for (const row of data.usage.slice(-5000) as any[]) {
			if (!row || typeof row.upstream !== "string" || typeof row.session !== "string" ||
				!row.upstream || !row.session) continue;
			const calls = Number.isSafeInteger(row.calls) && row.calls >= 0 ? row.calls : 0;
			const turns = Number.isSafeInteger(row.turns) && row.turns >= 0 ? row.turns : 0;
			if (!calls && !turns) continue;
			out.set(this.sessionKey(row.upstream, row.session), {
				upstream: row.upstream, session: row.session, calls, turns,
				at: Number.isFinite(row.at) ? row.at : 0,
			});
		}
		return out;
	}

	private ensureSessionUsage(): Map<string, SessionUsage> {
		return (this.state.sessionUsage ??= this.loadSessionUsage());
	}

	private saveSessionUsage(): void {
		const map = this.ensureSessionUsage();
		while (map.size > 5000) map.delete(map.keys().next().value!);
		const usage = [...map.values()];
		try { writeJsonAtomic(sessionUsagePath(), { version: 1, usage }, 0o600); }
		catch (e: any) { console.error(`[pool-gate] write session usage failed: ${e?.message || e}`); }
	}

	private sessionLimitReason(upstream: UpstreamConfig, session: string, prior: number): "turns" | "calls" | null {
		const limits = sessionLimitsFor(upstream);
		if (!limits) return null;
		const usage = this.ensureSessionUsage().get(this.sessionKey(upstream.name, session));
		if (Math.max(prior, usage?.calls ?? 0) >= limits.maxCalls) return "calls";
		let turns = Math.max(prior, usage?.turns ?? 0);
		// A parallel request may already own the last remaining turn.
		for (const [key, attempts] of this.state.activeSessions ?? []) {
			if (this.state.activeKeys.get(key) !== upstream.name) continue;
			for (const attempt of attempts) if (attempt.session === session) turns++;
		}
		if (turns >= limits.maxTurns) return "turns";
		return null;
	}

	private recordSessionUsage(upstream: UpstreamConfig, session: string, field: "calls" | "turns", prior = 0): number | undefined {
		if (!sessionLimitsFor(upstream)) return;
		const map = this.ensureSessionUsage();
		const key = this.sessionKey(upstream.name, session);
		const usage = map.get(key) ?? { upstream: upstream.name, session, calls: 0, turns: 0, at: 0 };
		usage.turns = Math.max(prior, usage.turns);
		usage.calls = Math.max(prior, usage.calls);
		usage[field] += 1;
		usage.at = this.now();
		map.delete(key);
		map.set(key, usage);
		this.saveSessionUsage();
		return usage.calls;
	}

	completeSessionTurn(route: Route, headers: HeaderBag): void {
		const session = sessionIdFor(route.upstream, headers);
		if (!session) return;
		this.recordSessionUsage(route.upstream, session, "turns");
	}

	/** 首个请求成功后才提交会话绑定；失败不占用会话绑定。 */
	commitSessionBinding(route: Route, headers?: HeaderBag): void {
		const session = route.pendingSession ?? sessionIdFor(route.upstream, headers);
		if (!session || route.upstream.key_binding !== "session") return;
		if (!route.pendingSession && !this.bindingFor(route.upstream.name, session)) return;
		if (!this.isCurrentUpstream(route.upstream)) return;
		if (this.keys.get(route.key.name) !== route.key) return;
		this.recordSessionBinding(route.upstream, session, route.key.name);
	}

	private existingSessionBinding(
		model: string | undefined,
		headers?: HeaderBag,
		wire?: RequestWire,
	): { upstream: UpstreamConfig; binding: SessionBinding } | undefined {
		for (const upstream of this.upstreams) {
			if (upstream.key_binding !== "session" || !supportsModel(upstream, model, wire)) continue;
			const session = sessionIdFor(upstream, headers);
			if (!session) continue;
			const binding = this.bindingFor(upstream.name, session);
			if (binding) return { upstream, binding };
		}
		return undefined;
	}

	/** 历史归属只防止续聊换号；空闲会话不占分摊权重，跨零点的在途请求例外。 */
	sessionBindingsByKey(upstream: string, now = this.now()): Map<string, Set<string>> {
		const groups = new Map<string, Set<string>>();
		const u = this.upstreams.find(u => u.name === upstream);
		if (!u) return groups;
		const windowS = activityWindowSeconds(u);
		const start = cstNextMidnightMs(now) - 86_400_000;
		const add = (key: string, session: string) => {
			let sessions = groups.get(key);
			if (!sessions) groups.set(key, sessions = new Set());
			sessions.add(session);
		};
		for (const b of this.state.sessionBindings.values()) {
			if (b.upstream !== upstream) continue;
			if (windowS && (b.at < start || !recentActivity(b.at, now, windowS))) continue;
			add(b.key, b.session);
		}
		if (!windowS) return groups;
		for (const [key, attempts] of this.state.activeSessions ?? []) {
			if (this.state.activeKeys.get(key) !== upstream) continue;
			for (const { session } of attempts) {
				const b = this.bindingFor(upstream, session);
				if (b?.key === key.name) add(key.name, session);
			}
		}
		return groups;
	}

	sessionBindingCounts(upstream: string, now = this.now()): Map<string, number> {
		return new Map(Array.from(this.sessionBindingsByKey(upstream, now), ([k, ids]) => [k, ids.size]));
	}

	trackSessionAttempt(route: Route, headers: HeaderBag): (() => void) | undefined {
		const session = sessionIdFor(route.upstream, headers);
		if (!session) return;
		const active = this.state.activeSessions ??= new Map();
		const attempts = active.get(route.key) ?? new Set<{ session: string }>();
		const attempt = { session };
		attempts.add(attempt);
		active.set(route.key, attempts);
		return () => {
			if (attempts.delete(attempt) && !attempts.size) active.delete(route.key);
		};
	}

	private sessionCounts(now: number) {
		const counts = new Map<string, { active_sessions: number | null; bound_sessions: number }>();
		for (const u of this.upstreams) {
			if (u.key_binding !== "session") continue;
			const bound = this.sessionBindingCounts(u.name, now);
			for (const key of this.keys.values()) {
				if (this.state.keyGroup.get(key.name) !== u.name) continue;
				const attempts = this.state.activeSessions?.get(key);
				// 旧代在途、探测及无会话的编程调用不能当成零个活跃会话。
				const active = (attempts?.size ?? 0) !== key.inflight ? null :
					attempts ? new Set(Array.from(attempts, a => a.session)).size : 0;
				counts.set(key.name, { active_sessions: active, bound_sessions: bound.get(key.name) ?? 0 });
			}
		}
		return counts;
	}

	private acceptsNew(upstream: UpstreamConfig, key: KeyState): boolean {
		if (upstream.protocol !== "gemini") return allowsNewSession(upstream);
		const score = this.cfg.keys.find(item => item.name === key.name)?.pirten_gemini;
		return key.maxParallel !== 0 && allowsNewSession(upstream, score);
	}

	private availableSessionKey(
		upstream: UpstreamConfig,
		session: string,
		nowMs: number,
		exclude: Set<string>,
	): KeyState | null {
		const candidates: KeyState[] = [];
		const verified = new Set<string>();
		for (const k of this.keys.values()) {
			if (this.state.keyGroup.get(k.name) !== upstream.name) continue;
			if (exclude.has(k.name)) continue;
			if (this.policy.blockReason(k, nowMs) !== null || !this.acceptsNew(upstream, k)) continue;
			if (upstream.protocol === "gemini" && this.cfg.keys.find(item => item.name === k.name)?.pirten_gemini?.gpt_tier) verified.add(k.name);
			candidates.push(k);
		}
		if (!candidates.length) return null;
		// 同一会话的并行首请求只能跟随正在使用的账号。失败仍不落盘绑定。
		for (const [key, attempts] of this.state.activeSessions ?? []) {
			if (this.state.activeKeys.get(key) !== upstream.name) continue;
			for (const attempt of attempts) {
				if (attempt.session === session) return candidates.includes(key) ? key : null;
			}
		}
		const load = this.sessionBindingCounts(upstream.name, nowMs);
		if (isPirten(upstream.url)) {
			// 首请求还未绑定，先看在途，平手再按近期会话分摊。不从成功/失败反推容量。
			return candidates.sort((a, b) => a.inflight - b.inflight ||
				(load.get(a.name) ?? 0) - (load.get(b.name) ?? 0) || a.lastUsed - b.lastUsed)[0];
		}
		// 新会话按「已有会话数 / 单 key 并发上限」分摊；无上限的 key 保持按会话数平摊。
		const ratio = (k: KeyState) => {
			const cap = k.maxParallel != null && k.maxParallel > 0 ? k.maxParallel : 1;
			return (load.get(k.name) ?? 0) / cap;
		};
		candidates.sort((a, b) => {
			if (verified.has(a.name) !== verified.has(b.name)) return verified.has(a.name) ? -1 : 1;
			const ra = ratio(a);
			const rb = ratio(b);
			if (ra !== rb) return ra - rb;
			const la = load.get(a.name) ?? 0;
			const lb = load.get(b.name) ?? 0;
			if (la !== lb) return la - lb;
			if (a.inflight !== b.inflight) return a.inflight - b.inflight;
			return a.name.localeCompare(b.name);
		});
		return candidates[0];
	}

	private boundSessionKey(
		upstream: UpstreamConfig,
		keyName: string,
		nowMs: number,
		exclude: Set<string>,
	): KeyState | null {
		const key = this.keys.get(keyName);
		if (!key || this.state.keyGroup.get(key.name) !== upstream.name) return null;
		if (exclude.has(key.name) || this.policy.blockReason(key, nowMs) !== null) return null;
		return key;
	}

	routeError(
		model?: string,
		headers: HeaderBag = {},
		workspace?: string | null,
		wire: RequestWire = "openai",
	): { status: number; code: string; message: string } | null {
		const supporting = this.upstreams.filter((u) => supportsModel(u, model, wire));
		if (!supporting.length) return wire === "gemini"
			? { status: 404, code: "model_not_found", message: "No Gemini upstream supports this model." } : null;
		const eligible = supporting.filter(u => workspaceAllowed(u.workspace_policy, workspace));
		const bound = this.existingSessionBinding(model, headers, wire);
		if (!eligible.length || (bound && !eligible.includes(bound.upstream))) return WORKSPACE_ERROR;
		if (bound && this.keys.get(bound.binding.key)?.maxParallel === 0) {
			return { status: 403, code: "gemini_circuit_open", message: "The bound Gemini account has no active slots." };
		}
		if (!bound && !eligible.some(u => allowsNewSession(u) && (u.protocol !== "gemini" ||
			[...this.keys.values()].some(k => this.state.keyGroup.get(k.name) === u.name && !k.disabled && this.acceptsNew(u, k))))) {
			const gemini = eligible.every(u => isPirten(u.url) && u.protocol === "gemini");
			if (gemini && eligible.every(u => [...this.keys.values()].every(k =>
				this.state.keyGroup.get(k.name) !== u.name || k.disabled || k.maxParallel === 0))) {
				return { status: 403, code: "gemini_circuit_open", message: "No active Gemini slots." };
			}
			return {
				status: 403,
				code: gemini ? "gemini_new_session_requires_tier" : "new_session_not_allowed",
				message: gemini
					? "New Gemini sessions require GPT tier S or A."
					: "This upstream does not allow new sessions.",
			};
		}
		if (bound) {
			const k = this.keys.get(bound.binding.key);
			if (k?.disabled && k.lastError === "account_inactive" && this.state.keyGroup.get(k.name) === bound.upstream.name) {
				// A previously successful session cannot change account. Do not advertise
				// a short Retry-After for an operator action.
				return { status: 403, code: "account_inactive", message: "The bound account is inactive." };
			}
		}
		const routable = eligible.some((u) => u.key_binding !== "session" || !!sessionIdFor(u, headers));
		if (routable) return null;
		const header = eligible.find((u) => u.key_binding === "session")?.session_header ?? DEFAULT_SESSION_HEADER;
		return {
			status: 400,
			code: "session_header_required",
			message: `pool-gate: missing or invalid session binding header ${header}`,
		};
	}

	/**
	 * 细粒度应用配置：只重建发生变化的 upstream / key 状态，
	 * 未变更的上游健康、探测节流、key 冷却/额度/inflight 与运行期 disabled 全部保留。
	 */
	private applyConfig(nextCfg: PoolConfig): ReloadResult {
		// 配置显式启用与未变更的运行期停用不是同一种状态转换。
		const wasDisabled = new Set((this.cfg.disabledKeys ?? []).map((item) => item.name));
		const prevUpstreams = this.upstreams;
		const prevHealth = this.upstreamHealth;
		const normalizedUpstreams = normalizeUpstreams(nextCfg.upstreams, nextCfg.upstream, nextCfg.keys);
		const prevByName = new Map(prevUpstreams.map((u) => [u.name, u]));
		// 未变更上游复用旧对象：对象身份即配置代际，旧在途探测/请求可据此拒绝写入。
		const nextUpstreams = normalizedUpstreams.map((u) => {
			const prev = prevByName.get(u.name);
			return prev && sameUpstream(prev, u) ? prev : u;
		});
		const nextNames = new Set(nextUpstreams.map((u) => u.name));
		const addedUpstreams: string[] = [];
		const changedUpstreams: string[] = [];
		const removedUpstreams: string[] = [];
		const nextHealth = new Map<string, UpstreamHealth>();
		for (const u of nextUpstreams) {
			const prev = prevByName.get(u.name);
			if (!prev) {
				addedUpstreams.push(u.name);
				nextHealth.set(u.name, initialUpstreamHealth());
			} else if (prev !== u) {
				changedUpstreams.push(u.name);
				nextHealth.set(u.name, initialUpstreamHealth());
			} else {
				const prevH = prevHealth.get(u.name);
				nextHealth.set(u.name, prevH ? { ...prevH } : initialUpstreamHealth());
			}
		}
		for (const u of prevUpstreams) {
			if (!nextNames.has(u.name)) removedUpstreams.push(u.name);
		}
		for (const name of [...addedUpstreams, ...changedUpstreams, ...removedUpstreams]) {
			this.lastProbe.delete(name);
		}
		const topologyChanged =
			addedUpstreams.length > 0 || changedUpstreams.length > 0 || removedUpstreams.length > 0;
		this.cfg = nextCfg;
		this.upstreams = nextUpstreams;
		this.upstreamHealth = nextHealth;
		if (topologyChanged) this.state.rrCounter = 0;

		const oldKeys = this.keys;
		const oldGroups = this.state.keyGroup;
		const newKeys = new Map<string, KeyState>();
		const newGroups = new Map<string, string>();
		const addedKeys = new Set<string>();
		const updatedKeys = new Set<string>();
		const refreshSet = new Set<string>();
		const def = defaultUpstreamName(nextUpstreams);
		const groupFor = (item: { upstream?: string; group?: string }) =>
			this.upstreamByName(item.upstream ?? item.group ?? def).name;
		const changedSet = new Set(changedUpstreams);
		const keyLimit = (group: string, limit?: number) => isPirten(this.upstreamByName(group).url) ? null : limit ?? null;

		for (const item of nextCfg.keys || []) {
			const group = groupFor(item);
			const prev = oldKeys.get(item.name);
			const prevGroup = oldGroups.get(item.name);
			const declared = keyLimit(group, item.max_parallel);
			if (!prev) {
				newKeys.set(item.name, makeKeyState(item.name, item.value, false, declared));
				newGroups.set(item.name, group);
				addedKeys.add(item.name);
				refreshSet.add(item.name);
			} else if (prev.value !== item.value || prevGroup !== group) {
				newKeys.set(item.name, makeKeyState(item.name, item.value, false, declared));
				newGroups.set(item.name, group);
				updatedKeys.add(item.name);
				refreshSet.add(item.name);
			} else {
				if (wasDisabled.has(item.name)) {
					prev.disabled = false;
					if (prev.lastError === "account_inactive" || prev.lastError === "auth") {
						prev.lastError = "";
						prev.lastStatus = "unknown";
					}
					updatedKeys.add(item.name);
					refreshSet.add(item.name);
				}
				if ((prev.configuredMaxParallel ?? null) !== declared) {
					prev.configuredMaxParallel = declared;
					prev.maxParallel = declared;
					updatedKeys.add(item.name);
				}
				newKeys.set(item.name, prev);
				newGroups.set(item.name, group);
				if (changedSet.has(group)) refreshSet.add(item.name);
			}
		}

		for (const item of nextCfg.disabledKeys || []) {
			const group = groupFor(item);
			const prev = oldKeys.get(item.name);
			const prevGroup = oldGroups.get(item.name);
			const declared = keyLimit(group, item.max_parallel);
			if (!prev) {
				newKeys.set(item.name, makeKeyState(item.name, item.value, true, declared));
				newGroups.set(item.name, group);
				addedKeys.add(item.name);
			} else if (prev.value !== item.value || prevGroup !== group) {
				newKeys.set(item.name, makeKeyState(item.name, item.value, true, declared));
				newGroups.set(item.name, group);
				updatedKeys.add(item.name);
			} else {
				if (!wasDisabled.has(item.name)) updatedKeys.add(item.name);
				if ((prev.configuredMaxParallel ?? null) !== declared) {
					prev.configuredMaxParallel = declared;
					prev.maxParallel = declared;
				}
				prev.disabled = true;
				newKeys.set(item.name, prev);
				newGroups.set(item.name, group);
			}
			refreshSet.delete(item.name);
		}

		const removedKeys: string[] = [];
		for (const name of oldKeys.keys()) {
			if (!newKeys.has(name)) removedKeys.push(name);
		}
		this.keys = newKeys;
		this.state.keyGroup = newGroups;
		for (const key of newKeys.values()) {
			if (!usesRequestBackoff(this.upstreamForKey(key))) continue;
			key.rpmLimit = null;
			key.maxParallel = key.configuredMaxParallel ?? null;
			key.rpmTimes = [];
			if (key.lastError === "rpm" || key.lastError === "upstream") {
				key.cooldownUntil = key.failCount = 0;
				key.lastError = "";
				key.lastStatus = "unknown";
			}
		}
		// 限额、模型、绑定和凭据可能已变化。重新选路时会复查原路由代际。
		for (const queue of this.state.waiters.values()) for (const wake of queue) wake();
		return {
			addedUpstreams,
			changedUpstreams,
			removedUpstreams,
			addedKeys: [...addedKeys],
			updatedKeys: [...updatedKeys],
			removedKeys,
			refreshKeys: [...refreshSet].filter((name) => {
				const k = newKeys.get(name);
				return !!k && !k.disabled;
			}),
		};
	}

	private upstreamByName(name?: string): UpstreamConfig {
		const def = defaultUpstreamName(this.upstreams);
		if (!name) return this.upstreams.find((u) => u.name === def) ?? this.upstreams[0];
		const hit = this.upstreams.find((u) => u.name === name);
		if (hit) return hit;
		const fallback = this.upstreams.find((u) => u.name === def) ?? this.upstreams[0];
		console.warn(`[pool-gate] key 指向未知 upstream=${name}，回退到 ${fallback.name}`);
		return fallback;
	}

	/** 重新加载配置并只重算受影响部分；返回差异摘要（不主动发网络请求）。 */
	reload(): ReloadResult {
		const cfg = loadConfig();
		return this.applyConfig(cfg);
	}

	/** 只刷新指定 key 的额度信息（用于局部热重载）。 */
	async refreshKeys(names: Iterable<string>, timeout = 8): Promise<void> {
		const targets: KeyState[] = [];
		for (const name of names) {
			const k = this.keys.get(name);
			if (k) targets.push(k);
		}
		if (!targets.length) return;
		await Promise.all(targets.map((k) => this.refreshKey(k, timeout)));
		this.lastRefresh = this.now();
	}

	upstreamForKey(k: KeyState | string): UpstreamConfig {
		const name = typeof k === "string" ? k : k.name;
		return this.upstreamByName(this.state.keyGroup.get(name));
	}

	async refreshKey(k: KeyState, timeout = 8): Promise<KeyInfoResult> {
		const endpoint = this.upstreamForKey(k);
		if (endpoint.key_info === false) {
			k.infoError = "";
			k.infoUpdated = this.now();
			return { ok: false, error: "key_info disabled" };
		}
		const res = await this.fetchImpl(this.cfg, k.value, timeout, endpoint);
		const now = this.now();
		if (res.ok && res.info) {
			try {
				const norm = normalizeInfo(res.info, k.name, this.state.cache, now);
				this.state.cache = norm.cacheEntry;
				if (usesRequestBackoff(this.upstreamForKey(k))) norm.rpm = norm.parallel = null;
				applyInfo(k, norm, now);
				this.saveCache();
			} catch (e: any) {
				k.infoError = `parse: ${e?.message || e}`;
			}
		} else {
			k.infoError = String(res.error || "unknown");
			k.infoUpdated = now;
		}
		return res;
	}

	private saveCache(): void {
		try {
			writeJsonAtomic(cachePath(), this.state.cache, 0o644);
		} catch {
			/* 缓存写失败不影响调度 */
		}
	}

	async refreshAll(timeout = 8): Promise<void> {
		if (this.state.refreshPromise) return this.state.refreshPromise;
		const states = [...this.keys.values()];
		if (!states.length) return;
		this.state.refreshPromise = (async () => {
			await Promise.all(states.map((k) => this.refreshKey(k, timeout)));
			this.lastRefresh = this.now();
		})().finally(() => {
			this.state.refreshPromise = null;
		});
		return this.state.refreshPromise;
	}

	private groupInflight(name: string): number {
		let active = 0;
		for (const [key, group] of this.state.activeKeys) {
			if (group === name) active += key.inflight;
		}
		return active;
	}

	private atCapacity(upstream: UpstreamConfig): boolean {
		return !!upstream.concurrency_only_limit && this.groupInflight(upstream.name) >= upstream.concurrency_only_limit;
	}

	private waitForSlot(upstream: UpstreamConfig, model: string | undefined, wire: RequestWire, signal: AbortSignal, priority = false): Promise<boolean> {
		const group = upstream.name;
		const queue = this.state.waiters.get(group) ?? new Set<() => void>();
		// 每个等待者持有请求体，不能无限累积。
		if (this.state.stopped || signal.aborted || queue.size >= MAX_QUEUED_PER_GROUP) return Promise.resolve(false);
		this.state.waiters.set(group, queue);
		const prioritySet = priority ? (this.state.priorityWaiters ??= new Map()) : undefined;
		const priorityQueue = prioritySet ? (prioritySet.get(group) ?? new Set<() => void>()) : undefined;
		if (prioritySet && priorityQueue) prioritySet.set(group, priorityQueue);
		return new Promise(resolve => {
			const wake = () => {
				queue.delete(wake);
				if (!queue.size) this.state.waiters.delete(group);
				if (priorityQueue) {
					priorityQueue.delete(wake);
					if (!priorityQueue.size) prioritySet?.delete(group);
				}
				signal.removeEventListener("abort", wake);
				// 排队期间可以调并发数，但不能因端点或会话路由被移除而转发到其他组。
				const current = this.upstreams.find(u => u.name === group);
				resolve(!this.state.stopped && !signal.aborted && current?.url === upstream.url &&
					current.key_binding === upstream.key_binding && current.session_header === upstream.session_header &&
					supportsModel(current, model, wire));
			};
			queue.add(wake);
			priorityQueue?.add(wake);
			signal.addEventListener("abort", wake, { once: true });
		});
	}

	private wakeNext(group: string): void {
		const queue = this.state.waiters.get(group);
		if (!queue?.size || this.state.stopped || this.atCapacity(this.upstreamByName(group))) return;
		// Snapshot one pass: a continuation requeued on a busy key must not
		// repeatedly jump ahead of a request that could use a different key.
		const priority = this.state.priorityWaiters?.get(group);
		const pending = new Set([...(priority ?? []), ...queue]).values();
		const next = () => {
			if (this.state.stopped || this.atCapacity(this.upstreamByName(group))) return;
			for (const wake of pending) {
				if (!queue.has(wake)) continue;
				wake();
				if (queue.size) queueMicrotask(next);
				break;
			}
		};
		next();
	}

	private takeKey(k: KeyState, now: number, upstream: UpstreamConfig): KeyState {
		this.state.activeKeys.set(k, upstream.name);
		k.inflight += 1;
		if (!usesRequestBackoff(upstream)) k.rpmTimes = trimRpmTimes([...k.rpmTimes, now], now);
		k.lastUsed = now;
		return k;
	}

	acquireKey(exclude: Set<string> = new Set()): KeyState | null {
		const now = this.now();
		// This legacy entry point has no workspace context.
		const candidates = [...this.keys.values()].filter(k => {
			const upstream = this.upstreamForKey(k);
			return requestWire(upstream) === "openai" && !upstream.workspace_policy && !this.atCapacity(upstream);
		});
		const k = this.policy.pickKey(candidates, now, exclude);
		if (!k) return null;
		return this.takeKey(k, now, this.upstreamForKey(k));
	}

	private pickKeyForUpstream(
		upstream: UpstreamConfig,
		nowMs: number,
		exclude: Set<string>,
	): KeyState | null {
		const candidates: KeyState[] = [];
		for (const k of this.keys.values()) {
			if (this.state.keyGroup.get(k.name) === upstream.name) candidates.push(k);
		}
		return this.policy.pickKey(candidates, nowMs, exclude);
	}

	private pinnedBlock(key: KeyState, now: number, exclude: Set<string>): PinnedBlock {
		if (exclude.has(key.name)) return { reason: "policy" };
		let reason = this.policy.blockReason(key, now);
		if (reason === "cooldown" && key.cooldownUntil > now) {
			// 默认策略先查冷却，不能让它掩盖 RPM 窗口或并发已满。
			reason = this.policy.blockReason({ ...key, cooldownUntil: 0 }, now);
			if (reason === null) {
				if (key.lastError === "payment") return { reason: "payment" };
				if (key.lastError === "upstream" || key.lastError === "rpm") {
					return { reason: "cooldown", waitMs: Math.ceil(key.cooldownUntil - now) };
				}
			}
		}
		// 不把自定义策略的任意文本传给日志。
		switch (reason) {
			case "disabled": case "exhausted": case "budget": case "rpm": case "parallel": return { reason };
			default: return { reason: "policy" };
		}
	}

	/**
	 * 按加权轮询 + 被动健康选择下一个 (upstream, key)。
	 * 优先健康端点；全部不可用（或健康端点都无可用 key）时退回退避最短的端点做尽力重试，
	 * 以保留旧单上游配置在 5xx 时继续轮换 key 的行为。
	 */
	acquireRoute(exclude: Set<string> = new Set(), opts: RouteOptions = {}): Route | null {
		const now = this.now();
		const cfg = this.cfg;
		// Run the check synchronously on this candidate, before taking a slot. Do
		// not fall through to a different candidate on rejection or reload.
		const wire = opts.wire ?? "openai";
		const model = typeof opts.model === "string" && opts.model ? opts.model : undefined;
		const existing = this.existingSessionBinding(model, opts.headers, wire);
		const continuation = existing?.upstream.protocol === "gemini" &&
			(isPirten(existing.upstream.url) || existing.upstream.new_session_allowed !== undefined);
		const prior = Number.isSafeInteger(opts.priorTurns) && opts.priorTurns! > 0 ? opts.priorTurns! : 0;
		const reserve = (key: KeyState, upstream: UpstreamConfig) => {
			if (opts.preflight && !opts.preflight(upstream)) return null;
			if (this.cfg !== cfg || !this.upstreams.includes(upstream) || this.keys.get(key.name) !== key) return null;
			const session = sessionIdFor(upstream, opts.headers);
			if (!existing && !this.acceptsNew(upstream, key)) return null;
			if (session && this.sessionLimitReason(upstream, session, prior)) {
				opts.onSessionLimit?.(upstream);
				return null;
			}
			if (this.atCapacity(upstream)) {
				if (opts.queue) opts.queue.wait(this.waitForSlot(upstream, model, wire, opts.queue.signal, continuation));
				else if (opts.pinned) opts.onPinnedBlocked?.({ reason: "parallel" });
				return null;
			}
			const taken = this.takeKey(key, now, upstream);
			const sessionCalls = session ? this.recordSessionUsage(upstream, session, "calls", prior) : undefined;
			return { key: taken, upstream, ...(sessionCalls === undefined ? {} : { sessionCalls }) };
		};
		const waitKeyCapacity = (upstream: UpstreamConfig) => {
			if (!opts.queue) return false;
			opts.queue.wait(this.waitForSlot(upstream, model, wire, opts.queue.signal, continuation));
			return true;
		};
		let capacityUpstream: UpstreamConfig | undefined;
		const noteKeyFull = (upstream: UpstreamConfig): void => {
			if (capacityUpstream || !upstream.concurrency_only_limit || !opts.queue) return;
			if (this.atCapacity(upstream)) {
				capacityUpstream = upstream;
				return;
			}
			let parallel = false;
			for (const k of this.keys.values()) {
				if (this.state.keyGroup.get(k.name) !== upstream.name) continue;
				if (exclude.has(k.name) || !this.acceptsNew(upstream, k)) continue;
				const reason = this.policy.blockReason(k, now);
				if (reason === null) return;
				if (reason === "parallel") parallel = true;
			}
			if (parallel) capacityUpstream = upstream;
		};
		if (opts.pinned) {
			// 重新占用原 key（含 RPM/并发记账），绝不按同名匹配替换后的凭据或端点。
			const { key, upstream } = opts.pinned;
			if (!this.isCurrentUpstream(upstream) || !supportsModel(upstream, model, wire) || !workspaceAllowed(upstream.workspace_policy, opts.workspace)) {
				opts.onPinnedBlocked?.({ reason: "upstream_changed" });
				return null;
			}
			if (this.keys.get(key.name) !== key || this.state.keyGroup.get(key.name) !== upstream.name) {
				opts.onPinnedBlocked?.({ reason: "key_changed" });
				return null;
			}
			if (this.policy.pickKey([key], now, exclude) !== key) {
				const block = this.pinnedBlock(key, now, exclude);
				if (block.reason === "parallel" && upstream.concurrency_only_limit && waitKeyCapacity(upstream)) return null;
				opts.onPinnedBlocked?.(block);
				return null;
			}
			const route = reserve(key, upstream);
			if (route && opts.pinned.pendingSession) return { ...route, pendingSession: opts.pinned.pendingSession };
			return route;
		}
		// 已有会话绑定：严格沿用原上游和原 key；不可用就失败，绝不换号重放。
		if (existing) {
			if (!workspaceAllowed(existing.upstream.workspace_policy, opts.workspace)) return null;
			const key = this.keys.get(existing.binding.key);
			if (!key || this.state.keyGroup.get(key.name) !== existing.upstream.name) return null;
			if (exclude.has(key.name)) return null;
			if (this.policy.blockReason(key, now) !== null) {
				const block = this.pinnedBlock(key, now, new Set());
				if (block.reason === "parallel" && existing.upstream.concurrency_only_limit && waitKeyCapacity(existing.upstream)) return null;
				return null;
			}
			const route = reserve(key, existing.upstream);
			return route ? { ...route, bound: true } : null;
		}
		const pickForUpstream = (upstream: UpstreamConfig): KeyState | null => {
			if (upstream.key_binding === "session") {
				const session = sessionIdFor(upstream, opts.headers);
				return session ? this.availableSessionKey(upstream, session, now, exclude) : null;
			}
			return this.pickKeyForUpstream(upstream, now, exclude);
		};
		const finalize = (key: KeyState, upstream: UpstreamConfig, wasHealthy: boolean) => {
			const route = reserve(key, upstream);
			if (!route) return null;
			if (upstream.key_binding === "session") {
				const session = sessionIdFor(upstream, opts.headers);
				// 请求内仍固定该 key（不跨账号重放）；绑定只在请求成功后提交，失败不占用绑定。
				return session ? { ...route, bound: true, pendingSession: session } : route;
			}
			if (wasHealthy) this.state.rrCounter++;
			return route;
		};
		const healthy: UpstreamConfig[] = [];
		const degraded: UpstreamConfig[] = [];
		for (const u of this.upstreams) {
			if (!allowsNewSession(u) || !supportsModel(u, model, wire) || !workspaceAllowed(u.workspace_policy, opts.workspace)) continue;
			if (isUpstreamAvailable(this.upstreamHealth.get(u.name), now)) healthy.push(u);
			else degraded.push(u);
		}
		if (healthy.length) {
			const slots = weightedSlots(healthy);
			const start = this.state.rrCounter % slots.length;
			const seen = new Set<string>();
			for (let i = 0; i < slots.length; i++) {
				const u = slots[(start + i) % slots.length];
				if (seen.has(u.name)) continue;
				seen.add(u.name);
				const k = pickForUpstream(u);
				if (k) return finalize(k, u, true);
				noteKeyFull(u);
			}
		}
		degraded.sort((a, b) => {
			const ua = this.upstreamHealth.get(a.name)?.unavailableUntil ?? 0;
			const ub = this.upstreamHealth.get(b.name)?.unavailableUntil ?? 0;
			return ua - ub;
		});
		for (const u of degraded) {
			const k = pickForUpstream(u);
			if (k) return finalize(k, u, false);
			noteKeyFull(u);
		}
		if (capacityUpstream && waitKeyCapacity(capacityUpstream)) return null;
		return null;
	}

	/** 仅接受当前配置中同一代际上游对象的健康写入；已替换/移除的旧对象结果直接丢弃。 */
	private isCurrentUpstream(upstream: UpstreamConfig): boolean {
		return this.upstreams.find((u) => u.name === upstream.name) === upstream;
	}

	markUpstreamFailure(upstream: UpstreamConfig, error = ""): void {
		if (!this.isCurrentUpstream(upstream)) return;
		const now = this.now();
		const prev = this.upstreamHealth.get(upstream.name);
		const wasAvailable = isUpstreamAvailable(prev, now);
		const next = markUpstreamFailure(prev, now, error);
		this.upstreamHealth.set(upstream.name, next);
		if (wasAvailable) {
			console.log(
				`[pool-gate] upstream=${upstream.name} marked unavailable backoff=${Math.round(
					Math.max(0, next.unavailableUntil - now) / 1000,
				)}s error=${error || "upstream"}`,
			);
		}
	}

	markUpstreamSuccess(upstream: UpstreamConfig): void {
		if (!this.isCurrentUpstream(upstream)) return;
		const now = this.now();
		const prev = this.upstreamHealth.get(upstream.name);
		if (prev && (!prev.healthy || prev.failCount > 0 || !isUpstreamAvailable(prev, now))) {
			console.log(`[pool-gate] upstream=${upstream.name} recovered`);
		}
		this.upstreamHealth.set(upstream.name, markUpstreamSuccess(prev));
	}

	upstreamState(name: string): UpstreamHealth {
		return this.upstreamHealth.get(name) ?? initialUpstreamHealth();
	}

	classifyResponse(status: number, bodyText: string): string {
		return this.policy.classifyResponse(status, bodyText);
	}

	releaseKey(k: KeyState, success = false): void {
		// 并发成功不能解除同一把 key 上尚未到期的付费、鉴权或额度拒绝。
		const hold = Math.max(k.cooldownUntil, k.exhaustedUntil) > this.now();
		if (success && !k.disabled && !(hold && usesRequestBackoff(this.upstreamForKey(k)))) {
			k.cooldownUntil = 0;
			k.failCount = 0;
			k.lastStatus = "ok";
			k.lastError = "";
		}
		this.finishAttempt(k);
	}

	private finishAttempt(k: KeyState): void {
		const group = this.state.activeKeys.get(k);
		k.inflight = Math.max(0, k.inflight - 1);
		if (!k.inflight) this.state.activeKeys.delete(k);
		if (group) this.wakeNext(group);
		this.writeSignal();
	}

	noteStreamInterruption(k: KeyState): void {
		k.lastStreamInterruptionAt = this.now();
	}

	async noteFailure(
		k: KeyState,
		kind: string,
		opts: { retryAfter?: string | null; body?: string; upstream?: UpstreamConfig } = {},
	): Promise<void> {
		if (kind === "rpm" || kind === "concurrency") k.lastRateLimitAt = this.now();
		if ((kind === "upstream" || kind === "rpm" || kind === "concurrency") &&
			((opts.upstream && usesRequestBackoff(opts.upstream)) || usesRequestBackoff(this.upstreamForKey(k)))) {
			// 瞬时故障的重试计数归单次请求，不改同组其他请求的准入状态。
			return this.finishAttempt(k);
		}
		const body = opts.body ?? "";
		let now = this.now();
		if (kind === "budget") {
			await this.refreshKey(k, 5);
			now = this.now();
			const userBudget = userBudgetRejection(body, now);
			if (userBudget) k.h24 = userBudget;
			const until = resolveBudgetUntil(k, now, body, opts.retryAfter);
			if (until >= k.exhaustedUntil) {
				k.quotaReason = isRollingAllowance(body) ? "rolling_allowance" : isDailyFreeQuota(body) ? "daily_free_quota" : undefined;
			}
			k.exhaustedUntil = Math.max(k.exhaustedUntil, until);
			k.cooldownUntil = 0;
			k.lastStatus = "exhausted";
			k.lastError = "budget";
		} else if (kind === "auth" || kind === "account_inactive") {
			k.disabled = true;
			k.lastStatus = kind;
			k.lastError = kind;
		} else if (kind === "payment") {
			const delayMs = failureCooldownMs("payment", k.failCount);
			k.cooldownUntil = Math.max(k.cooldownUntil, now + delayMs);
			k.lastStatus = "payment_required";
			k.lastError = "payment";
			k.failCount += 1;
		} else if (kind === "rpm") {
			const delayMs = failureCooldownMs("rpm", k.failCount, opts.retryAfter, now);
			k.cooldownUntil = Math.max(k.cooldownUntil, now + delayMs);
			k.lastStatus = "rate_limited";
			k.lastError = "rpm";
			k.failCount += 1;
		} else {
			const delayMs = failureCooldownMs("upstream", k.failCount);
			k.cooldownUntil = Math.max(k.cooldownUntil, now + delayMs);
			k.lastStatus = "error";
			k.lastError = "upstream";
			k.failCount += 1;
		}
		this.finishAttempt(k);
	}

	enabledCount(): number {
		let n = 0;
		for (const k of this.keys.values()) if (!k.disabled) n += 1;
		return n;
	}

	private keysForRequest(model?: string, headers: HeaderBag = {}, workspace?: string | null, wire?: RequestWire): KeyState[] {
		if (!model && workspace === undefined && !wire) return [...this.keys.values()];
		const existing = this.existingSessionBinding(model, headers, wire);
		if (existing) {
			if (!workspaceAllowed(existing.upstream.workspace_policy, workspace)) return [];
			const key = this.keys.get(existing.binding.key);
			return key && this.state.keyGroup.get(key.name) === existing.upstream.name ? [key] : [];
		}
		const out: KeyState[] = [];
		const seen = new Set<string>();
		for (const u of this.upstreams) {
			if (!supportsModel(u, model, wire) || !workspaceAllowed(u.workspace_policy, workspace)) continue;
			if (u.key_binding === "session" && !sessionIdFor(u, headers)) continue;
			for (const k of this.keys.values()) {
				if (this.state.keyGroup.get(k.name) === u.name && !seen.has(k.name)) {
					seen.add(k.name);
					out.push(k);
				}
			}
		}
		return out;
	}

	nextRetryAfter(nowMs?: number, includeQuota = true, model?: string, headers: HeaderBag = {}, workspace?: string | null, wire?: RequestWire): number {
		return this.policy.nextRetryAfter(this.keysForRequest(model, headers, workspace, wire), nowMs ?? this.now(), includeQuota);
	}

	computeSignal(nowMs?: number, model?: string, headers: HeaderBag = {}, workspace?: string | null, wire?: RequestWire): Record<string, any> {
		const now = nowMs ?? this.now();
		const scoped = !!model || workspace !== undefined || !!wire;
		const existing = scoped ? this.existingSessionBinding(model, headers, wire) : undefined;
		return this.policy.computeSignal(this.keysForRequest(model, headers, workspace, wire), this.lastRefresh, now, {
			upstreams: this.upstreams.filter((u) => supportsModel(u, model, wire) &&
				(!scoped || workspaceAllowed(u.workspace_policy, workspace)) &&
				(!existing || u.name === existing.upstream.name)),
			upstreamHealth: this.upstreamHealth,
			keyGroups: this.state.keyGroup,
			sessions: this.sessionCounts(now),
			concurrency: new Map(this.upstreams.filter(usesRequestBackoff).map(u => [u.name, {
				inflight: this.groupInflight(u.name), queued: this.state.waiters.get(u.name)?.size ?? 0,
			}])),
		});
	}

	writeSignal(nowMs?: number): Record<string, any> {
		this.releaseIdleBindings(nowMs ?? this.now());
		const payload = this.computeSignal(nowMs);
		try {
			writeJsonAtomic(signalPath(), payload, 0o644);
		} catch (e: any) {
			console.error(`[pool-gate] write signal failed: ${e?.message || e}`);
		}
		return payload;
	}

	/** 主动探测：按各端点 `health_check.interval_s` 节流，首轮立即探测；成功清零/恢复，失败标记不可用并退避。 */
	async probeUpstreamsOnce(): Promise<void> {
		const now = this.now();
		const jobs: Promise<void>[] = [];
		for (const u of this.upstreams) {
			const hc = u.health_check;
			if (!hc) continue;
			if (this.state.probing.has(u)) continue;
			const last = this.lastProbe.get(u.name);
			if (last !== undefined && now - last < hc.interval_s * 1000) continue;
			this.lastProbe.set(u.name, now);
			this.state.probing.add(u);
			jobs.push(
				Promise.resolve()
					.then(() => this.probeImpl(u, hc.timeout_s * 1000))
					.then(
						(res) => {
							if (res.ok) this.markUpstreamSuccess(u);
							else this.markUpstreamFailure(u, res.error || "health_check");
						},
						(e) => this.markUpstreamFailure(u, String(e?.message || e)),
					)
					.finally(() => this.state.probing.delete(u)),
			);
		}
		if (jobs.length) await Promise.all(jobs);
	}

	startBackground(refresh = true): NodeJS.Timeout {
		if (refresh) void this.refreshAll().then(() => this.writeSignal());
		this.timer = setInterval(() => {
			if (this.state.stopped) return;
			const now = this.now();
			if (now - this.lastRefresh >= 60_000) {
				void this.refreshAll()
					.then(() => this.writeSignal())
					.catch((e) => console.error(`[pool-gate] background error: ${e?.message || e}`));
			} else {
				this.writeSignal();
			}
		}, 5000);
		this.timer.unref?.();
		this.healthTimer = setInterval(() => {
			if (this.state.stopped) return;
			void this.probeUpstreamsOnce().catch((e) =>
				console.error(`[pool-gate] health_check error: ${e?.message || e}`),
			);
		}, 1000);
		this.healthTimer.unref?.();
		return this.timer;
	}

	stop(): void {
		this.state.stopped = true;
		for (const queue of this.state.waiters.values()) for (const wake of queue) wake();
		this.pauseBackground();
	}

	/** 交出后台任务所有权，不取消旧代请求、候选队列或在途刷新。 */
	pauseBackground(): void {
		if (this.timer) clearInterval(this.timer);
		this.timer = null;
		if (this.healthTimer) clearInterval(this.healthTimer);
		this.healthTimer = null;
	}

	/** 测试/诊断用：某 key 当前阻塞原因。 */
	keyState(k: KeyState): string {
		return this.policy.blockReason(k, this.now()) ?? "ok";
	}
}
