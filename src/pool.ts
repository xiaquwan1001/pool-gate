import {
	applyInfo,
	blockReason,
	budgetExhaustedUntil,
	computeSignal,
	makeKeyState,
	mergeBucketCache,
	nextRetryAfter,
	normalizeInfo,
	pickKey,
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
import { fetchKeyInfo, type KeyInfoResult } from "./upstream.ts";

type FetchKeyInfo = (cfg: PoolConfig, key: string, timeout?: number) => Promise<KeyInfoResult>;

export class Pool {
	cfg: PoolConfig;
	keys = new Map<string, KeyState>();
	lastRefresh = 0;
	private cache: Record<string, Record<string, number>>;
	private fetchImpl: FetchKeyInfo;
	private now: () => number;
	private refreshPromise: Promise<void> | null = null;
	private timer: NodeJS.Timeout | null = null;
	private stopped = false;

	constructor(cfg: PoolConfig, opts: { fetchKeyInfo?: FetchKeyInfo; now?: () => number } = {}) {
		this.cfg = cfg;
		this.fetchImpl = opts.fetchKeyInfo ?? fetchKeyInfo;
		this.now = opts.now ?? (() => Date.now());
		this.cache = readJson(cachePath(), {});
		this.buildKeys(cfg, new Map());
	}

	private buildKeys(cfg: PoolConfig, old: Map<string, KeyState>): void {
		const keys = new Map<string, KeyState>();
		for (const item of cfg.keys || []) {
			const prev = old.get(item.name);
			if (prev) {
				prev.value = item.value;
				prev.disabled = false;
				keys.set(item.name, prev);
			} else {
				keys.set(item.name, makeKeyState(item.name, item.value, false));
			}
		}
		for (const item of cfg.disabledKeys || []) {
			const prev = old.get(item.name);
			if (prev) {
				prev.value = item.value;
				prev.disabled = true;
				keys.set(item.name, prev);
			} else {
				keys.set(item.name, makeKeyState(item.name, item.value, true));
			}
		}
		this.keys = keys;
	}

	reload(): void {
		const cfg = loadConfig();
		this.cfg = cfg;
		this.buildKeys(cfg, this.keys);
		this.lastRefresh = 0;
	}

	async refreshKey(k: KeyState, timeout = 8): Promise<KeyInfoResult> {
		const res = await this.fetchImpl(this.cfg, k.value, timeout);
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

	acquireKey(exclude: Set<string> = new Set()): KeyState | null {
		const now = this.now();
		const k = pickKey(this.keys.values(), now, exclude);
		if (!k) return null;
		k.inflight += 1;
		k.rpmTimes.push(now);
		k.lastUsed = now;
		return k;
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
			let until = budgetExhaustedUntil(k, now);
			if (until <= now) {
				const lowered = body.toLowerCase();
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
				else {
					// 用户级日额度：按 CST 次日零点兜底
					const CST = 8 * 3600 * 1000;
					const local = new Date(now + CST);
					const nextMidnightLocal = Date.UTC(
						local.getUTCFullYear(),
						local.getUTCMonth(),
						local.getUTCDate() + 1,
					);
					until = nextMidnightLocal - CST;
				}
				if (until <= now) until = now + 300_000;
			}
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
		} else if (kind === "rpm") {
			let delay = 2;
			const ra = Number(opts.retryAfter);
			if (Number.isFinite(ra) && ra > 0) delay = ra;
			delay = Math.max(1, Math.min(60, delay));
			k.cooldownUntil = Math.max(k.cooldownUntil, now + delay * 1000);
			k.lastStatus = "rate_limited";
			k.lastError = "rpm";
			k.failCount += 1;
			k.inflight = Math.max(0, k.inflight - 1);
		} else {
			const delay = Math.min(30, 2 * 2 ** Math.min(k.failCount, 4));
			k.cooldownUntil = Math.max(k.cooldownUntil, now + delay * 1000);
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
		return nextRetryAfter(this.keys.values(), nowMs ?? this.now(), includeQuota);
	}

	computeSignal(nowMs?: number): Record<string, any> {
		return computeSignal(this.keys.values(), this.lastRefresh, nowMs ?? this.now());
	}

	writeSignal(nowMs?: number): Record<string, any> {
		const payload = this.computeSignal(nowMs);
		try {
			writeJsonAtomic(signalPath(), payload, 0o644);
		} catch (e: any) {
			console.error(`[pool-signal] write signal failed: ${e?.message || e}`);
		}
		return payload;
	}

	startBackground(): NodeJS.Timeout {
		void this.refreshAll().then(() => this.writeSignal());
		this.timer = setInterval(() => {
			if (this.stopped) return;
			const now = this.now();
			if (now - this.lastRefresh >= 60_000) {
				void this.refreshAll()
					.then(() => this.writeSignal())
					.catch((e) => console.error(`[pool-signal] background error: ${e?.message || e}`));
			} else {
				this.writeSignal();
			}
		}, 5000);
		this.timer.unref?.();
		return this.timer;
	}

	stop(): void {
		this.stopped = true;
		if (this.timer) clearInterval(this.timer);
		this.timer = null;
	}

	/** 测试/诊断用：某 key 当前阻塞原因。 */
	keyState(k: KeyState): string {
		return blockReason(k, this.now()) ?? "ok";
	}
}
