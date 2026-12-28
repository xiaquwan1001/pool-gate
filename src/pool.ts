import {
	applyInfo,
	failureCooldownMs,
	makeKeyState,
	normalizeInfo,
	resolveBudgetUntil,
	trimRpmTimes,
	type KeyState,
	type PoolConfig,
} from "./core.ts";
import {
	cachePath,
	configPath,
	loadConfig,
	readJson,
	signalPath,
	writeJsonAtomic,
} from "./config.ts";
import { resolvePolicy, type SchedulerPolicy } from "./policy.ts";
import {
	fetchKeyInfo,
	probeUpstreamHealth,
	type KeyInfoResult,
	type ProbeResult,
} from "./upstream.ts";
import {
	defaultUpstreamName,
	initialUpstreamHealth,
	isUpstreamAvailable,
	markUpstreamFailure,
	markUpstreamSuccess,
	normalizeUpstreams,
	weightedSlots,
	type UpstreamConfig,
	type UpstreamHealth,
} from "./upstreams.ts";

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

function stableHeaders(headers?: Record<string, string>): Record<string, string> | undefined {
	if (!headers) return undefined;
	const out: Record<string, string> = {};
	for (const key of Object.keys(headers).sort()) out[key] = headers[key];
	return out;
}

function upstreamFingerprint(u: UpstreamConfig): string {
	return JSON.stringify({
		name: u.name,
		url: u.url,
		weight: u.weight ?? 1,
		health_check: u.health_check ?? null,
		protocol: u.protocol ?? "openai-chat",
		models: u.models ?? [],
		key_info: u.key_info !== false,
		stream_buffer: u.stream_buffer ?? null,
		inputModalities: u.inputModalities ?? null,
		maxContextTokens: u.maxContextTokens ?? null,
		maxConversationTurns: u.maxConversationTurns ?? null,
		headers: stableHeaders(u.headers) ?? null,
	});
}

export class Pool {
	cfg: PoolConfig;
	upstreams: UpstreamConfig[] = [];
	upstreamHealth = new Map<string, UpstreamHealth>();
	keys = new Map<string, KeyState>();
	lastRefresh = 0;
	readonly policy: SchedulerPolicy;
	private keyGroup = new Map<string, string>();
	private rrCounter = 0;
	private cache: Record<string, Record<string, number>>;
	private fetchImpl: FetchKeyInfo;
	private probeImpl: ProbeUpstream;
	private lastProbe = new Map<string, number>();
	private probing = new Set<string>();
	private now: () => number;
	private refreshPromise: Promise<void> | null = null;
	private timer: NodeJS.Timeout | null = null;
	private healthTimer: NodeJS.Timeout | null = null;
	private stopped = false;

	constructor(cfg: PoolConfig, opts: PoolOptions = {}) {
		this.cfg = cfg;
		this.policy = resolvePolicy(opts.policy);
		this.fetchImpl = opts.fetchKeyInfo ?? fetchKeyInfo;
		this.probeImpl =
			opts.probeUpstream ??
			((u, timeoutMs) => probeUpstreamHealth(u.url, timeoutMs / 1000));
		this.now = opts.now ?? (() => Date.now());
		this.cache = readJson(cachePath(), {});
		this.applyConfig(cfg);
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
		const nextUpstreams = normalizeUpstreams(nextCfg.upstreams, nextCfg.upstream);
		const prevByName = new Map(prevUpstreams.map((u) => [u.name, u]));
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
			} else if (upstreamFingerprint(prev) !== upstreamFingerprint(u)) {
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
		if (topologyChanged) this.rrCounter = 0;

		const oldKeys = this.keys;
		const oldGroups = this.keyGroup;
		const newKeys = new Map<string, KeyState>();
		const newGroups = new Map<string, string>();
		const addedKeys = new Set<string>();
		const updatedKeys = new Set<string>();
		const refreshSet = new Set<string>();
		const def = defaultUpstreamName(nextUpstreams);
		const groupFor = (item: { upstream?: string; group?: string }) =>
			this.upstreamByName(item.upstream ?? item.group ?? def).name;
		const changedSet = new Set(changedUpstreams);

		for (const item of nextCfg.keys || []) {
			const group = groupFor(item);
			const prev = oldKeys.get(item.name);
			const prevGroup = oldGroups.get(item.name);
			if (!prev) {
				newKeys.set(item.name, makeKeyState(item.name, item.value, false));
				newGroups.set(item.name, group);
				addedKeys.add(item.name);
				refreshSet.add(item.name);
			} else if (prev.value !== item.value || prevGroup !== group) {
				newKeys.set(item.name, makeKeyState(item.name, item.value, false));
				newGroups.set(item.name, group);
				updatedKeys.add(item.name);
				refreshSet.add(item.name);
			} else {
				if (wasDisabled.has(item.name)) {
					prev.disabled = false;
					updatedKeys.add(item.name);
					refreshSet.add(item.name);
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
			if (!prev) {
				newKeys.set(item.name, makeKeyState(item.name, item.value, true));
				newGroups.set(item.name, group);
				addedKeys.add(item.name);
			} else if (prev.value !== item.value || prevGroup !== group) {
				newKeys.set(item.name, makeKeyState(item.name, item.value, true));
				newGroups.set(item.name, group);
				updatedKeys.add(item.name);
			} else {
				if (!wasDisabled.has(item.name)) updatedKeys.add(item.name);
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
		this.keyGroup = newGroups;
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
		return this.upstreamByName(this.keyGroup.get(name));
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
				const norm = normalizeInfo(res.info, k.name, this.cache, now);
				this.cache = norm.cacheEntry;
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
			writeJsonAtomic(cachePath(), this.cache, 0o644);
		} catch {
			/* 缓存写失败不影响调度 */
		}
	}

	async refreshAll(timeout = 8): Promise<void> {
		if (this.refreshPromise) return this.refreshPromise;
		const states = [...this.keys.values()];
		if (!states.length) return;
		this.refreshPromise = (async () => {
			await Promise.all(states.map((k) => this.refreshKey(k, timeout)));
			this.lastRefresh = this.now();
		})().finally(() => {
			this.refreshPromise = null;
		});
		return this.refreshPromise;
	}

	private takeKey(k: KeyState, now: number): KeyState {
		k.inflight += 1;
		k.rpmTimes = trimRpmTimes([...k.rpmTimes, now], now);
		k.lastUsed = now;
		return k;
	}

	acquireKey(exclude: Set<string> = new Set()): KeyState | null {
		const now = this.now();
		const k = this.policy.pickKey(this.keys.values(), now, exclude);
		if (!k) return null;
		return this.takeKey(k, now);
	}

	private pickKeyForUpstream(
		upstream: UpstreamConfig,
		nowMs: number,
		exclude: Set<string>,
	): KeyState | null {
		const candidates: KeyState[] = [];
		for (const k of this.keys.values()) {
			if (this.keyGroup.get(k.name) === upstream.name) candidates.push(k);
		}
		return this.policy.pickKey(candidates, nowMs, exclude);
	}

	/**
	 * 按加权轮询 + 被动健康选择下一个 (upstream, key)。
	 * 优先健康端点；全部不可用（或健康端点都无可用 key）时退回退避最短的端点做尽力重试，
	 * 以保留旧单上游配置在 5xx 时继续轮换 key 的行为。
	 */
	acquireRoute(
		exclude: Set<string> = new Set(),
		opts: { model?: string; preflight?: (target: UpstreamConfig) => boolean } = {},
	): { key: KeyState; upstream: UpstreamConfig } | null {
		const now = this.now();
		const cfg = this.cfg;
		// Run the check synchronously on this candidate, before taking a slot. Do
		// not fall through to a different candidate on rejection or reload.
		const reserve = (key: KeyState, upstream: UpstreamConfig) => {
			if (opts.preflight && !opts.preflight(upstream)) return null;
			if (this.cfg !== cfg || !this.upstreams.includes(upstream) || this.keys.get(key.name) !== key) return null;
			return { key: this.takeKey(key, now), upstream };
		};
		const model = typeof opts.model === "string" && opts.model ? opts.model : undefined;
		const supportsModel = (u: UpstreamConfig) =>
			!model || !u.models || u.models.length === 0 || u.models.includes(model);
		const healthy: UpstreamConfig[] = [];
		const degraded: UpstreamConfig[] = [];
		for (const u of this.upstreams) {
			if (!supportsModel(u)) continue;
			if (isUpstreamAvailable(this.upstreamHealth.get(u.name), now)) healthy.push(u);
			else degraded.push(u);
		}
		if (healthy.length) {
			const slots = weightedSlots(healthy);
			const start = this.rrCounter % slots.length;
			const seen = new Set<string>();
			for (let i = 0; i < slots.length; i++) {
				const u = slots[(start + i) % slots.length];
				if (seen.has(u.name)) continue;
				seen.add(u.name);
				const k = this.pickKeyForUpstream(u, now, exclude);
				if (k) {
					const route = reserve(k, u);
					if (route) this.rrCounter++;
					return route;
				}
			}
		}
		degraded.sort((a, b) => {
			const ua = this.upstreamHealth.get(a.name)?.unavailableUntil ?? 0;
			const ub = this.upstreamHealth.get(b.name)?.unavailableUntil ?? 0;
			return ua - ub;
		});
		for (const u of degraded) {
			const k = this.pickKeyForUpstream(u, now, exclude);
			if (k) return reserve(k, u);
		}
		return null;
	}

	markUpstreamFailure(upstream: UpstreamConfig, error = ""): void {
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
		k.inflight = Math.max(0, k.inflight - 1);
		if (success) {
			k.cooldownUntil = 0;
			k.failCount = 0;
			k.lastStatus = "ok";
			k.lastError = "";
		}
		this.writeSignal();
	}

	async noteFailure(
		k: KeyState,
		kind: string,
		opts: { retryAfter?: string | null; body?: string } = {},
	): Promise<void> {
		const body = opts.body ?? "";
		let now = this.now();
		if (kind === "budget") {
			await this.refreshKey(k, 5);
			now = this.now();
			const until = resolveBudgetUntil(k, now, body);
			k.exhaustedUntil = Math.max(k.exhaustedUntil, until);
			k.cooldownUntil = 0;
			k.lastStatus = "exhausted";
			k.lastError = "budget";
			k.inflight = Math.max(0, k.inflight - 1);
		} else if (kind === "auth") {
			k.disabled = true;
			k.lastStatus = "auth";
			k.lastError = "auth";
			k.inflight = Math.max(0, k.inflight - 1);
		} else if (kind === "payment") {
			const delayMs = failureCooldownMs("payment", k.failCount);
			k.cooldownUntil = Math.max(k.cooldownUntil, now + delayMs);
			k.lastStatus = "payment_required";
			k.lastError = "payment";
			k.failCount += 1;
			k.inflight = Math.max(0, k.inflight - 1);
		} else if (kind === "rpm") {
			const delayMs = failureCooldownMs("rpm", k.failCount, opts.retryAfter);
			k.cooldownUntil = Math.max(k.cooldownUntil, now + delayMs);
			k.lastStatus = "rate_limited";
			k.lastError = "rpm";
			k.failCount += 1;
			k.inflight = Math.max(0, k.inflight - 1);
		} else {
			const delayMs = failureCooldownMs("upstream", k.failCount);
			k.cooldownUntil = Math.max(k.cooldownUntil, now + delayMs);
			k.lastStatus = "error";
			k.lastError = "upstream";
			k.failCount += 1;
			k.inflight = Math.max(0, k.inflight - 1);
		}
		this.writeSignal();
	}

	enabledCount(): number {
		let n = 0;
		for (const k of this.keys.values()) if (!k.disabled) n += 1;
		return n;
	}

	nextRetryAfter(nowMs?: number, includeQuota = true): number {
		return this.policy.nextRetryAfter(this.keys.values(), nowMs ?? this.now(), includeQuota);
	}

	computeSignal(nowMs?: number): Record<string, any> {
		const now = nowMs ?? this.now();
		return this.policy.computeSignal(this.keys.values(), this.lastRefresh, now, {
			upstreams: this.upstreams,
			upstreamHealth: this.upstreamHealth,
			keyGroups: this.keyGroup,
		});
	}

	writeSignal(nowMs?: number): Record<string, any> {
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
			if (this.probing.has(u.name)) continue;
			const last = this.lastProbe.get(u.name);
			if (last !== undefined && now - last < hc.interval_s * 1000) continue;
			this.lastProbe.set(u.name, now);
			this.probing.add(u.name);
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
					.finally(() => this.probing.delete(u.name)),
			);
		}
		if (jobs.length) await Promise.all(jobs);
	}

	startBackground(): NodeJS.Timeout {
		void this.refreshAll().then(() => this.writeSignal());
		this.timer = setInterval(() => {
			if (this.stopped) return;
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
			if (this.stopped) return;
			void this.probeUpstreamsOnce().catch((e) =>
				console.error(`[pool-gate] health_check error: ${e?.message || e}`),
			);
		}, 1000);
		this.healthTimer.unref?.();
		return this.timer;
	}

	stop(): void {
		this.stopped = true;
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
