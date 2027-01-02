import fs from "node:fs";
import http from "node:http";
import readline from "node:readline";

import { DEFAULT_UPSTREAM, loadConfig, loadBudgetConfig, saveConfig, listenerAddr, configPath, pidPath, readJson, signalPath, stateDir } from "./config.ts";
import { cmdReload } from "./control.ts";
import { createLiveGateway } from "./reload.ts";
import { Pool } from "./pool.ts";
import { activityWindowSeconds, usesLocalBudget, type UpstreamConfig } from "./upstreams.ts";
import { SCHEMA, isoFromMs, parseIsoMs, recentActivity, budgetExhaustedUntil, type Bucket, type KeyState } from "./core.ts";
import {
	DEFAULT_KEYRING_SERVICE,
	keyringClear,
	keyringRef,
	keyringStore,
	parseKeyringRef,
} from "./keyring.ts";

function parseArgs(argv: string[]): { cmd: string; rest: string[] } {
	if (!argv.length) return { cmd: "budget", rest: [] };
	const [head, ...rest] = argv;
	if (head.startsWith("-")) return { cmd: "budget", rest: argv };
	if (["serve", "reload", "budget", "keys", "signal"].includes(head)) return { cmd: head, rest };
	return { cmd: "budget", rest: argv };
}

function flagValue(args: string[], name: string): string | undefined {
	const idx = args.indexOf(name);
	if (idx >= 0 && idx + 1 < args.length) return args[idx + 1];
	const prefix = `${name}=`;
	const hit = args.find((a) => a.startsWith(prefix));
	return hit ? hit.slice(prefix.length) : undefined;
}

function hasFlag(args: string[], name: string): boolean {
	return args.includes(name);
}

const USAGE = `用法：pool-gate [命令] [选项]

命令：
  budget [--group 组名] [--json] [--sessions]
                               按组查看额度或本地并发与绑定；--sessions 仅列本机近期绑定 ID
  serve [--host H] [--port P]
                               启动网关（默认 127.0.0.1:4000）
  reload [--rollback]          检查并切换已安装的数据面代码，或切回上一代；不重读配置
  keys list | add <name> [--upstream <组名>] [--plaintext] | enable <name> | disable <name> | rm <name>
                               管理 key；add 交互/stdin 读入 key，优先存 keyring（config 只写引用）
  signal [--json]              输出 pool-signal/1 契约信号
  -h, --help                   显示本帮助

配置：~/.config/pool-signal/keys.json（POOL_SIGNAL_CONFIG 可覆盖）`;

function printHelp(): number {
	console.log(USAGE);
	return 0;
}

// ---------------------------------------------------------------------------
// serve
// ---------------------------------------------------------------------------

function recentSignal(snapshot: any, now: number): boolean {
	if (snapshot?.schema !== SCHEMA || !Array.isArray(snapshot.keys) || !Number.isFinite(snapshot.ts)) return false;
	const age = now - snapshot.ts * 1000;
	return age >= 0 && age <= 90_000;
}

function observationMs(value: unknown, now: number, windowS?: number): number | undefined {
	if (!windowS || typeof value !== "number") return;
	const at = Math.round(value * 1000);
	return recentActivity(at, now, windowS) ? at : undefined;
}

/** 只接续近期网关明确记录、且仍在有效期内的拒绝与观测；不恢复并发占用或临时冷却。 */
export function restoreBudgetHolds(pool: Pool, snapshot: any, now: number, scope: "local" | "remote" | "all" = "all"): void {
	if (!recentSignal(snapshot, now)) return;
	for (const row of snapshot.keys) {
		const k = pool.keys.get(row?.name);
		if (!k || k.disabled) continue;
		const upstream = pool.upstreamForKey(k);
		const local = usesLocalBudget(upstream);
		if (scope !== "all" && local !== (scope === "local")) continue;
		if ((row.upstream != null || local) && row.upstream !== upstream.name) continue;
		const windowS = activityWindowSeconds(upstream);
		if (windowS) {
			k.lastRateLimitAt = observationMs(row.last_rate_limit_at, now, windowS);
			k.lastStreamInterruptionAt = observationMs(row.last_stream_interruption_at, now, windowS);
		}
		if (!Number.isFinite(row.exhausted_until)) continue;
		const until = row.exhausted_until * 1000;
		if (until <= now || !Number.isFinite(new Date(until).getTime())) continue;
		k.exhaustedUntil = Math.max(k.exhaustedUntil, until);
		if (row.quota_reason === "daily_free_quota" || row.quota_reason === "rolling_allowance") k.quotaReason = row.quota_reason;
		const day = row.buckets?.["24h"];
		const reset = parseIsoMs(day?.reset);
		if (day?.user_reported && reset && reset > now && reset <= until && Number.isFinite(day.spend) &&
			Number.isFinite(day.limit) && day.limit > 0 && day.spend >= day.limit) {
			k.h24 = { spend: day.spend, limit: day.limit, reset, stale: false, userReported: true };
		}
	}
}

function currentSignal(snapshot: any, now: number): boolean {
	// 配置更新后可能有同名新 key，不沿用更新前的快照。
	const modified = fs.statSync(configPath(), { throwIfNoEntry: false })?.mtimeMs;
	return modified != null && recentSignal(snapshot, now) && snapshot.ts >= Math.floor(modified / 1000);
}

function restoreRecentSignal(pool: Pool, scope: "all" | "remote" = "all"): void {
	const snapshot = readJson(signalPath(), null);
	const now = Date.now();
	if (currentSignal(snapshot, now)) restoreBudgetHolds(pool, snapshot, now, scope);
}

async function cmdServe(args: string[]): Promise<number> {
	const cfg = loadConfig();
	let [host, port] = listenerAddr(cfg);
	host = flagValue(args, "--host") ?? host;
	const p = flagValue(args, "--port");
	if (p != null) port = Number(p);

	const live = createLiveGateway(new Pool(cfg));
	const { gateway } = live;
	const listenError = await new Promise<NodeJS.ErrnoException | null>((resolve) => {
		gateway.server.once("error", (e) => resolve(e as NodeJS.ErrnoException));
		gateway.server.listen(port, host, () => {
			gateway.server.removeAllListeners("error");
			resolve(null);
		});
	});
	if (listenError) {
		if (listenError.code === "EADDRINUSE") {
			console.error(
				`pool-gate: 监听地址 ${host}:${port} 已被占用（网关可能已在运行；看状态用 pool-gate signal，看额度用 pool-gate budget）`,
			);
			return 2;
		}
		throw listenError;
	}
	const addr = gateway.server.address();
	const boundPort = typeof addr === "object" && addr ? addr.port : port;
	const boundHost = typeof addr === "object" && addr ? addr.address : host;
	restoreRecentSignal(live.pool);
	live.pool.startBackground();
	try {
		await live.listenControl();
	} catch {
		console.error("[pool-gate] code reload unavailable; check installation and private control directory");
	}
	try {
		fs.mkdirSync(stateDir(), { recursive: true });
		fs.writeFileSync(pidPath(), `${JSON.stringify({ pid: process.pid, listen: `${boundHost}:${boundPort}` }, null, 2)}\n`, {
			mode: 0o644,
		});
	} catch {
		/* pid 文件失败不影响服务 */
	}

	const shutdown = (sig: string) => {
		console.log(`[pool-gate] signal ${sig}, shutting down`);
		live.stop();
		const rawGrace = Number(process.env.POOL_SIGNAL_SHUTDOWN_GRACE_MS ?? 300);
		const graceMs = Number.isFinite(rawGrace) && rawGrace >= 0 ? rawGrace : 300;
		let exited = false;
		const finish = () => {
			if (exited) return;
			exited = true;
			try {
				const cur = JSON.parse(fs.readFileSync(pidPath(), "utf8"));
				if (cur?.pid === process.pid) fs.unlinkSync(pidPath());
			} catch {
				/* ignore */
			}
			process.exit(0);
		};
		// 兜底：即使有连接/Socket 异常滞留，也在 grace+1s 内退出，让 systemd 立刻拉起新进程。
		const hardTimer = setTimeout(finish, graceMs + 1000);
		hardTimer.unref?.();
		void gateway.close(graceMs).then(finish, finish);
	};
	process.on("SIGTERM", () => shutdown("SIGTERM"));
	process.on("SIGINT", () => shutdown("SIGINT"));
	process.on("SIGHUP", () => {
		console.log("[pool-gate] SIGHUP reload config (granular)");
		try {
			const pool = live.pool;
			const diff = pool.reload();
			const touched = [
				...diff.addedUpstreams.map((n) => `+up:${n}`),
				...diff.changedUpstreams.map((n) => `~up:${n}`),
				...diff.removedUpstreams.map((n) => `-up:${n}`),
				...diff.addedKeys.map((n) => `+key:${n}`),
				...diff.updatedKeys.map((n) => `~key:${n}`),
				...diff.removedKeys.map((n) => `-key:${n}`),
			];
			console.log(
				`[pool-gate] reload applied${touched.length ? ` ${touched.join(",")}` : " (no changes)"}; refresh_keys=${diff.refreshKeys.join(",") || "-"}`,
			);
			if (diff.refreshKeys.length) {
				void pool.refreshKeys(diff.refreshKeys).then(() => pool.writeSignal());
			} else {
				pool.writeSignal();
			}
		} catch (e: any) {
			console.error(`[pool-gate] reload failed: ${e?.message || e}`);
		}
	});

	const upstreamDesc =
		live.pool.upstreams.length <= 1
			? live.pool.upstreams[0]?.url || cfg.upstream
			: live.pool.upstreams.map((u) => `${u.name}(${u.weight ?? 1})`).join(",");
	console.log(
		`[pool-gate] listening on ${boundHost}:${boundPort} upstreams=${upstreamDesc} keys=${live.pool.enabledCount()}`,
	);
	// 保持进程存活直到收到信号
	await new Promise<void>(() => {});
	return 0;
}

// ---------------------------------------------------------------------------
// budget
// ---------------------------------------------------------------------------

function fmtDur(ms: number | null, now: number): string {
	if (ms == null) return "?";
	let s = Math.max(0, Math.floor((ms - now) / 1000));
	if (s >= 86400) return `${Math.floor(s / 86400)}d${Math.floor((s % 86400) / 3600)
		.toString()
		.padStart(2, "0")}h`;
	if (s >= 3600)
		return `${Math.floor(s / 3600)}h${Math.floor((s % 3600) / 60)
			.toString()
			.padStart(2, "0")}m`;
	return `${Math.floor(s / 60)}m`;
}

function bar(pct: number, colorize: boolean): string {
	const filled = Math.max(0, Math.min(10, Math.round(pct * 10)));
	const body = "[" + "#".repeat(filled) + ".".repeat(10 - filled) + "]";
	if (!colorize || !process.stdout.isTTY || process.env.NO_COLOR) return body;
	const color = pct >= 1 ? 31 : pct >= 0.8 ? 33 : 32;
	return `\x1b[${color}m${body}\x1b[0m`;
}

const quotaLabels = { disabled: "已停用", exhausted: "已耗尽", unknown: "未知", estimated: "估算", within_limits: "未超限" };

function isUstc(upstream: UpstreamConfig): boolean {
	return upstream.url === DEFAULT_UPSTREAM || upstream.url.startsWith(DEFAULT_UPSTREAM + "/");
}

export function budgetRow(k: KeyState, upstream: UpstreamConfig, now: number) {
	const until = Math.max(k.exhaustedUntil, budgetExhaustedUntil(k, now));
	const exhausted = until > now;
	const day = bucketOut(k.h24);
	// USTC 用户级 key 的顶层 spend 是累计值，不是日花销。统一日上限只用于展示。
	if (isUstc(upstream) && day.limit == null) day.limit = 100;
	const unknown = upstream.key_info === false || k.infoError || day.stale || day.spend == null || day.limit == null ||
		Object.values(k.buckets).some((b) => b.stale || b.spend == null);
	let state: keyof typeof quotaLabels;
	if (k.disabled) state = "disabled";
	else if (exhausted) state = "exhausted";
	else if (unknown) state = "unknown";
	else state = day.derived ? "estimated" : "within_limits";
	return {
		name: k.name,
		upstream: upstream.name,
		disabled: k.disabled,
		quota_state: state,
		exhausted_until: exhausted ? isoFromMs(until) : null,
		buckets: Object.fromEntries(Object.entries(k.buckets).map(([dur, b]) => [dur, bucketOut(b)])),
		h24: exhausted && day.derived
			? { ...day, spend: null, estimated_spend: day.spend }
			: day,
		rpm: k.rpmLimit,
		error: k.infoError.replace(/^(HTTP \d+):[\s\S]*/, "$1"),
	};
}

function budgetCell(b: ReturnType<typeof bucketOut> | undefined, colorize: boolean): string {
	if (!b) return "-";
	if (b.stale) return "*";
	const { spend, limit } = b;
	const used = spend == null ? "?" : (b.derived ? "~" : "") + spend.toFixed(2);
	const amount = used.padStart(7) + "/" + (limit == null ? "?" : limit.toFixed(1)).padEnd(5);
	if (spend == null || !limit) return amount;
	const pct = spend / limit;
	return `${amount} ${bar(pct, colorize && !b.derived)} ${(pct * 100).toFixed(1).padStart(5)}%`;
}

type LocalSignal = { snapshot: any; source: "live" | "snapshot" | "unavailable" };
type LocalBudgetRow = ReturnType<typeof localBudgetRow>;

async function localSignal(pool: Pool): Promise<LocalSignal> {
	const [host, port] = listenerAddr(pool.cfg);
	// 只读回环，不带任何认证头，也不沿用上游代理。
	const address = host === "localhost" ? "127.0.0.1" : host === "::1" ? "[::1]" : host;
	if (address === "127.0.0.1" || address === "[::1]") {
		try {
			const snapshot = await httpGetJson(`http://${address}:${port}/pool/status`, 1000);
			// 监听地址可能被另一实例复用，不能因此遮住本实例有效的文件快照。
			if (currentSignal(snapshot, Date.now()) && snapshot.keys.some((r: any) => {
				const key = pool.keys.get(r?.name);
				if (!key) return false;
				const u = pool.upstreamForKey(key);
				return usesLocalBudget(u) && r.upstream === u.name;
			})) return { snapshot, source: "live" };
		} catch { /* 未启动或旧网关，退到本地快照。 */ }
	}
	const snapshot = readJson(signalPath(), null);
	return currentSignal(snapshot, Date.now()) ? { snapshot, source: "snapshot" } : { snapshot: null, source: "unavailable" };
}

function counter(value: unknown): number | null {
	return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : null;
}

function printLocalBudget(rows: LocalBudgetRow[], width: number) {
	const enabled = rows.filter(r => !r.disabled);
	const exhausted = enabled.filter(r => r.quota_state === "exhausted").length;
	const sample = rows.find(r => r.source !== "unavailable");
	const { upstream, group_inflight, concurrency_limit, queued } = sample ?? rows[0];
	const label = !sample ? "本地状态不可用" : sample.source === "live" ? "本地实时" :
		`本地快照 ${sample.sampled_at?.slice(11, 19)} CST`;
	const summary = sample ? `${exhausted}/${enabled.length} 把已耗尽` : "额度未确认";
	const windowS = rows[0].activity_window_s;
	const capped = rows.some(r => r.max_parallel != null);
	const capacity = concurrency_limit ? `组并发 ${group_inflight ?? "?"}/${concurrency_limit}` : `组在途 ${group_inflight ?? "?"}`;
	console.log(`[${upstream} · ${label}] ${summary}，${capacity}${concurrency_limit ? `，排队 ${queued ?? "?"}` : ""}`);
	console.log(`${"key".padEnd(width)} 额度状态  ${capped ? "在途/上限" : "在途     "}  在途会话  ${windowS ? "活跃绑定" : "已绑会话"}  近期异常 / 额度恢复`);
	for (const r of rows) {
		const state = r.quota_state === "unknown" ? (r.source === "unavailable" ? "状态未知" : "未见耗尽") : quotaLabels[r.quota_state] + "  ";
		const load = capped ? `${r.inflight ?? "?"}/${r.max_parallel ?? "-"}` : String(r.inflight ?? "?");
		const active = String(r.active_sessions ?? (r.bound_sessions == null ? "-" : "?")).padEnd(8);
		const bound = String(r.bound_sessions ?? "-").padEnd(8);
		const reason = r.quota_reason === "daily_free_quota" ? "今日免费额度耗尽" :
			r.quota_reason === "rolling_allowance" ? "滚动额度不足" : "预算耗尽";
		const hold = r.exhausted_until ? `${reason}，预计至 ${r.exhausted_until.slice(5, 16).replace("T", " ")} CST` : null;
		const notes = [r.last_rate_limit_at && `限流 ${r.last_rate_limit_at.slice(11, 19)}`,
			r.last_stream_interruption_at && `断流 ${r.last_stream_interruption_at.slice(11, 19)}`, hold];
		console.log(`${r.name.padEnd(width)} ${state}  ${load.padEnd(9)}  ${active}  ${bound}  ${notes.filter(Boolean).join("；") || "-"}`);
		if (r.local_session_ids?.length) console.log(`  本机近期绑定：${JSON.stringify(r.local_session_ids)}`);
	}
	if (windowS) {
		const span = windowS % 60 === 0 ? `${windowS / 60} 分钟` : `${windowS} 秒`;
		console.log(`活跃绑定：今天最近 ${span} 内有活动或仍在途。异常显示最近 ${span} 内的最后发生时间（北京时间）。`);
	}
	console.log("在途会话按会话 ID 去重。本地不查询余额，? 表示未知，- 表示无记录或不适用。");
}

function localBudgetRow(k: KeyState, upstream: UpstreamConfig, now: number, signal: LocalSignal, bindings?: Map<string, Set<string>>, showSessions = false) {
	const { snapshot, source } = signal;
	const row = snapshot?.keys.find((r: any) => r?.name === k.name && r.upstream === upstream.name);
	const group = row && snapshot.signal?.upstream?.groups?.[upstream.name];
	const base = budgetRow(k, upstream, now);
	const windowS = activityWindowSeconds(upstream);
	// 旧网关的 bound_sessions 是历史总数，不能当成活跃负载。
	const currentCounts = !windowS || (source === "live" && group?.activity_window_s === windowS);
	const bound = currentCounts ? counter(row?.bound_sessions) : null;
	const persisted = bindings?.get(k.name);
	return {
		...base,
		...(row?.disabled === true ? { disabled: true, quota_state: "disabled" as const } : {}),
		source: row ? source : "unavailable" as const,
		sampled_at: row ? isoFromMs(snapshot.ts * 1000) : null,
		quota_reason: base.exhausted_until ? k.quotaReason ?? "budget" : null,
		inflight: counter(row?.inflight),
		max_parallel: k.maxParallel,
		active_sessions: bindings ? counter(row?.active_sessions) : null,
		bound_sessions: bindings ? bound ?? persisted?.size ?? 0 : null,
		...(showSessions && windowS && bindings ? { local_session_ids: [...(persisted ?? [])] } : {}),
		activity_window_s: windowS ?? null,
		last_rate_limit_at: isoFromMs(k.lastRateLimitAt ?? null),
		last_stream_interruption_at: isoFromMs(k.lastStreamInterruptionAt ?? null),
		group_inflight: counter(group?.inflight),
		concurrency_limit: upstream.concurrency_only_limit || null,
		queued: upstream.concurrency_only_limit ? counter(group?.queued) : null,
	};
}

async function cmdBudget(args: string[]): Promise<number> {
	const groupName = flagValue(args, "--group");
	if (args.some(a => a === "--group" || a.startsWith("--group=")) && (!groupName || groupName.startsWith("--"))) {
		console.error("budget --group 需要组名");
		return 2;
	}
	let cfg;
	try { cfg = loadBudgetConfig(groupName); }
	catch (error) {
		// JSON 语法错误可能带有原始片段，不将配置内容带入命令输出。
		if (error instanceof Error && error.message.startsWith("config 读取失败")) {
			console.error("无法读取额度配置，请检查配置格式和权限");
			return 1;
		}
		throw error;
	}
	const pool = new Pool(cfg);
	if (groupName && !pool.upstreams.some(u => u.name === groupName)) {
		console.error("未找到指定的上游组");
		return 2;
	}
	if (!pool.keys.size) {
		console.error("没有找到 keys（检查 ~/.config/pool-signal/keys.json）");
		return 1;
	}
	const selected = pool.upstreams.filter(u => !groupName || groupName === u.name);
	const local = selected.filter(usesLocalBudget);
	// 常规组仍先接续文件中的预算拒绝，再拉 /key/info；本地组最后采样，避免等待远端期间并发过时。
	if (local.length < selected.length) restoreRecentSignal(pool, "remote");
	await pool.refreshAll();
	const signal = local.length ? await localSignal(pool) : null;
	const now = Date.now();
	if (signal) restoreBudgetHolds(pool, signal.snapshot, now, "local");
	const bindings = new Map(local.filter(u => u.key_binding === "session").map(u => [u.name, pool.sessionBindingsByKey(u.name, now)]));
	const rows = [...pool.keys.values()].map(k => {
		const upstream = pool.upstreamForKey(k);
		return signal && usesLocalBudget(upstream)
			? localBudgetRow(k, upstream, now, signal, bindings.get(upstream.name), hasFlag(args, "--sessions"))
			: budgetRow(k, upstream, now);
	});
	if (hasFlag(args, "--json")) {
		console.log(JSON.stringify(rows, null, 2));
		return 0;
	}
	const width = Math.max(5, ...rows.map((r) => r.name.length));
	const pad = (s: string) => s + " ".repeat(Math.max(0, 34 - s.replace(/\x1b\[[0-9;]*m/g, "").length));
	for (const upstream of selected) {
		const group = rows.filter((r) => r.upstream === upstream.name);
		if (!group.length) continue;
		if (usesLocalBudget(upstream)) {
			printLocalBudget(group.filter((r): r is LocalBudgetRow => "source" in r), width);
			continue;
		}
		const enabled = group.filter((r) => !r.disabled);
		const count = enabled.filter((r) => r.quota_state === "exhausted").length;
		const uncertain = enabled.filter((r) => r.quota_state === "unknown" || r.quota_state === "estimated").length;
		const title = upstream.key_info === false && !count ? "不提供额度查询" :
			`${count}/${enabled.length} 把已耗尽${uncertain ? `，${uncertain} 把额度未确认` : ""}`;
		console.log(`[${upstream.name}${isUstc(upstream) ? " · USTC" : ""}] ${title}`);
		if (upstream.key_info !== false) {
			console.log(`${"key".padEnd(width)} 状态    ${["3h", "12h", "24h"].map((d) => pad(d + " (used/limit)")).join(" ")} rpm  reset`);
		}
		for (const r of group) {
			const label = quotaLabels[r.quota_state];
			const name = r.name.padEnd(width) + " " + label + (label.length === 2 ? "    " : "  ");
			const until = r.exhausted_until;
			const hold = until ? "预计至 " + until.slice(5, 16).replace("T", " ") + " CST" : "";
			if (r.disabled || upstream.key_info === false) {
				console.log((name + hold).trimEnd());
				continue;
			}
			const buckets = [r.buckets["3h"], r.buckets["12h"], r.h24];
			const cells = buckets.map((b) => pad(budgetCell(b, !until))).join(" ");
			const resets = buckets.map((b) => b?.reset && !b.stale ? "@" + fmtDur(parseIsoMs(b.reset), now) : "-");
			console.log(`${name}${cells} ${String(r.rpm ?? "-").padEnd(4)} ${hold || resets.join(" ")}`);
			if (r.error) console.log("  额度查询失败");
		}
	}
	if (rows.some(r => !("source" in r))) {
		console.log("\n各窗口显示已用量；任一窗口或用户预算耗尽即不可用。~ 为分时桶估算，不代表用户总额；? 未知；* 上一窗口。");
	}
	return 0;
}

function bucketOut(b: Bucket) {
	return {
		limit: b.limit,
		spend: b.spend,
		raw_spend: b.derived ? null : b.rawSpend ?? b.spend,
		reset: isoFromMs(b.reset),
		stale: b.stale,
		...(b.derived ? { derived: true } : {}),
		...(b.userReported ? { user_reported: true } : {}),
	};
}

// ---------------------------------------------------------------------------
// keys
// ---------------------------------------------------------------------------

function findNamed(entries: Array<{ name: string; value: string }>, target: string) {
	const low = String(target).toLowerCase();
	const hit = entries.find((e) => String(e.name).toLowerCase() === low);
	if (hit) return hit;
	if (String(target).includes(".") === false && /^\d+$/.test(String(target))) {
		return entries.find((e) => String(e.name).toLowerCase() === `k${target}`);
	}
	return undefined;
}

/** TTY 下无回显读取（不回显、不进 shell 历史）；非 TTY 从 stdin 读第一行。 */
async function readSecret(): Promise<string> {
	if (!process.stdin.isTTY) {
		const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
		for await (const line of rl) {
			rl.close();
			return line.trim();
		}
		return "";
	}
	return new Promise((resolve, reject) => {
		const stdin = process.stdin;
		process.stderr.write("API key（输入不回显）: ");
		stdin.setRawMode(true);
		stdin.resume();
		stdin.setEncoding("utf8");
		let value = "";
		let settled = false;
		const finish = (err?: Error) => {
			if (settled) return;
			settled = true;
			stdin.removeListener("data", onData);
			try {
				stdin.setRawMode(false);
			} catch {
				/* ignore */
			}
			stdin.pause();
			process.stderr.write("\n");
			if (err) reject(err);
			else resolve(value.trim());
		};
		const onData = (chunk: string) => {
			for (const ch of chunk) {
				if (ch === "\u0003") return finish(new Error("已取消"));
				if (ch === "\r" || ch === "\n" || ch === "\u0004") return finish();
				if (ch === "\u007f" || ch === "\b") {
					value = value.slice(0, -1);
					continue;
				}
				if (ch === "\u0015") {
					value = "";
					continue;
				}
				if (ch >= " ") value += ch;
			}
		};
		stdin.on("data", onData);
	});
}

function notifyReload(): void {
	try {
		const info = JSON.parse(fs.readFileSync(pidPath(), "utf8"));
		const pid = Number(info.pid);
		process.kill(pid, "SIGHUP");
		console.log(`已通知网关重载（pid ${pid}）`);
	} catch {
		console.log("提示：网关未运行；启动后生效");
	}
}

async function cmdKeys(args: string[]): Promise<number> {
	const action = (args[0] || "list").toLowerCase();
	if (action === "ls" || action === "list") {
		const cfg = loadConfig();
		const fmt = (k: { name: string; upstream?: string; group?: string }, state: string) => {
			const grp = k.upstream ?? k.group;
			console.log(`${k.name.padEnd(5)} ${state}${grp ? ` group=${grp}` : ""}`);
		};
		for (const k of cfg.keys) fmt(k, "enabled");
		for (const k of cfg.disabledKeys) fmt(k, "disabled");
		return 0;
	}
	if (!["add", "enable", "disable", "rm", "remove", "del"].includes(action)) {
		console.error(`未知子命令 keys ${action}；可用：list / add / enable / disable / rm`);
		return 2;
	}
	// 读原始配置以保留上游配置与 $ENV 引用
	let raw: any = {};
	try {
		raw = JSON.parse(fs.readFileSync(configPath(), "utf8"));
	} catch {
		/* new file */
	}
	const active: Array<{ name: string; value: string }> = Array.isArray(raw.keys) ? raw.keys : [];
	const disabled: Array<{ name: string; value: string }> = Array.isArray(raw.disabledKeys) ? raw.disabledKeys : [];
	raw.keys = active;
	raw.disabledKeys = disabled;

	if (action === "add") {
		const upstreamFlag = flagValue(args, "--upstream") ?? flagValue(args, "--group");
		const plaintextFlag = hasFlag(args, "--plaintext");
		const positionals: string[] = [];
		for (let i = 1; i < args.length; i++) {
			const a = args[i];
			if (a === "--upstream" || a === "--group") {
				i += 1;
				continue;
			}
			if (a === "--plaintext") continue;
			if (a.startsWith("--upstream=") || a.startsWith("--group=")) continue;
			positionals.push(a);
		}
		if (!positionals.length) {
			console.error("用法：pool-gate keys add <name> [--upstream <upstream-name>] [--plaintext]（执行后交互或 stdin 输入 key，不放在命令行）");
			return 2;
		}
		if (positionals.length > 1) {
			console.error("不要把 key 写在命令行参数里（会进 shell 历史）；运行后按提示输入，或用 stdin 管道传入");
			return 2;
		}
		const name = positionals[0];
		let value = await readSecret();
		if (value.startsWith("$")) value = process.env[value.replace(/^\$/, "").replace(/^\{|\}$/g, "")] || "";
		if (!value) {
			console.error("key value 为空（也支持 $ENV 变量）");
			return 2;
		}
		let storedValue = value;
		let inKeyring = false;
		if (!plaintextFlag) {
			const ref = {
				service: process.env.POOL_GATE_KEYRING_SERVICE || DEFAULT_KEYRING_SERVICE,
				account: name,
			};
			if (keyringStore(ref, value, `pool-gate key ${name}`)) {
				storedValue = keyringRef(ref.service, ref.account);
				inKeyring = true;
			} else {
				console.error("提示：keyring（secret-tool）不可用，回退为明文写入 0600 配置文件；安装 libsecret-tools 后可重新 add 迁移");
			}
		}
		const hitA = findNamed(active, name);
		const hitD = findNamed(disabled, name);
		const dropOldKeyring = (oldEntry: any) => {
			const oldRef = parseKeyringRef(oldEntry?.value);
			if (oldRef && oldEntry.value !== storedValue) keyringClear(oldRef);
		};
		const applyUpstream = (entry: any) => {
			if (upstreamFlag) entry.upstream = upstreamFlag;
		};
		const where = inKeyring ? `（keyring: ${storedValue.slice("keyring:".length)}）` : "";
		if (hitA) {
			dropOldKeyring(hitA);
			hitA.value = storedValue;
			applyUpstream(hitA);
			console.log(`已更新 ${hitA.name}${where}${upstreamFlag ? ` group=${upstreamFlag}` : ""} → ${configPath()}`);
		} else if (hitD) {
			dropOldKeyring(hitD);
			hitD.value = storedValue;
			applyUpstream(hitD);
			disabled.splice(disabled.indexOf(hitD), 1);
			active.push(hitD);
			console.log(`已启用并更新 ${hitD.name}${where}${upstreamFlag ? ` group=${upstreamFlag}` : ""} → ${configPath()}`);
		} else {
			const entry: any = { name, value: storedValue };
			applyUpstream(entry);
			active.push(entry);
			console.log(`已加入 ${name}${where}${upstreamFlag ? ` group=${upstreamFlag}` : ""} → ${configPath()}`);
		}
		saveConfig(raw);
		notifyReload();
		return 0;
	}
	if (action === "rm" || action === "remove" || action === "del") {
		if (args.length < 2) {
			console.error("用法：pool-gate keys rm <name>");
			return 2;
		}
		const hitA = findNamed(active, args[1]);
		const hitD = findNamed(disabled, args[1]);
		if (!hitA && !hitD) {
			console.error(`没有名为 ${args[1]} 的 key`);
			return 2;
		}
		for (const entry of [hitA, hitD]) {
			const ref = parseKeyringRef(entry?.value);
			if (ref) keyringClear(ref);
		}
		if (hitA) active.splice(active.indexOf(hitA), 1);
		if (hitD) disabled.splice(disabled.indexOf(hitD), 1);
		saveConfig(raw);
		console.log(`已删除 ${args[1]} → ${configPath()}`);
		notifyReload();
		return 0;
	}
	// enable / disable
	if (args.length < 2) {
		console.error(`用法：pool-gate keys ${action} <name>`);
		return 2;
	}
	const hitA = findNamed(active, args[1]);
	const hitD = findNamed(disabled, args[1]);
	if (action === "disable") {
		if (hitD && !hitA) {
			console.log(`${hitD.name} 已经是停用状态`);
			return 0;
		}
		if (!hitA) {
			console.error(`没有名为 ${args[1]} 的启用 key`);
			return 2;
		}
		active.splice(active.indexOf(hitA), 1);
		disabled.push(hitA);
		saveConfig(raw);
		console.log(`${hitA.name} 已停用 → ${configPath()}`);
	} else {
		if (hitA && !hitD) {
			console.log(`${hitA.name} 已经是启用状态`);
			return 0;
		}
		if (!hitD) {
			console.error(`没有名为 ${args[1]} 的停用 key`);
			return 2;
		}
		disabled.splice(disabled.indexOf(hitD), 1);
		active.push(hitD);
		saveConfig(raw);
		console.log(`${hitD.name} 已启用 → ${configPath()}`);
	}
	notifyReload();
	return 0;
}

// ---------------------------------------------------------------------------
// signal
// ---------------------------------------------------------------------------

function httpGetJson(url: string, timeoutMs: number): Promise<any> {
	return new Promise((resolve, reject) => {
		const req = http.get(url, { agent: false, signal: AbortSignal.timeout(timeoutMs) }, (res) => {
			if (res.statusCode !== 200) {
				res.destroy();
				reject(new Error("status unavailable"));
				return;
			}
			const chunks: Buffer[] = [];
			res.on("data", (c: Buffer) => chunks.push(c));
			res.on("end", () => {
				try {
					resolve(JSON.parse(Buffer.concat(chunks).toString("utf8")));
				} catch (e) {
					reject(e);
				}
			});
			res.on("error", reject);
		});
		req.on("error", reject);
	});
}

async function cmdSignal(args: string[]): Promise<number> {
	const group = flagValue(args, "--group");
	if (group && group !== "default") {
		console.error(`unknown group: ${group}`);
		return 2;
	}
	const cfg = loadConfig();
	const [host, port] = listenerAddr(cfg);
	let payload: any = null;
	try {
		payload = await httpGetJson(`http://${host}:${port}/pool/status`, 1500);
	} catch {
		try {
			payload = JSON.parse(fs.readFileSync(signalPath(), "utf8"));
		} catch {
			payload = null;
		}
	}
	if (payload == null) {
		console.error("signal unavailable: gateway not running and no signal file");
		return 1;
	}
	if (hasFlag(args, "--json")) {
		const out = { ...payload };
		delete out.keys;
		console.log(JSON.stringify(out));
	} else {
		console.log(`state=${payload.state} confidence=${payload.confidence}`);
		console.log(payload.summary ?? "");
		for (const k of payload.keys ?? []) console.log(`  ${k.name}: ${k.state}`);
	}
	return 0;
}

export async function main(argv: string[] = process.argv.slice(2)): Promise<number> {
	if (argv.includes("-h") || argv.includes("--help")) return printHelp();
	const { cmd, rest } = parseArgs(argv);
	if (cmd === "serve") return cmdServe(rest);
	if (cmd === "reload") return cmdReload(rest);
	if (cmd === "budget") return cmdBudget(rest);
	if (cmd === "keys") return cmdKeys(rest);
	if (cmd === "signal") return cmdSignal(rest);
	return 2;
}
