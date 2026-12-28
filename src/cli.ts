import fs from "node:fs";
import http from "node:http";
import readline from "node:readline";

import { loadConfig, saveConfig, listenerAddr, configPath, pidPath, signalPath, stateDir } from "./config.ts";
import { createGatewayServer } from "./server.ts";
import { Pool } from "./pool.ts";
import { isoFromMs, parseIsoMs, budgetExhaustedUntil, blockReason, type Bucket, type KeyState } from "./core.ts";

function parseArgs(argv: string[]): { cmd: string; rest: string[] } {
	if (!argv.length) return { cmd: "budget", rest: [] };
	const [head, ...rest] = argv;
	if (head.startsWith("-")) return { cmd: "budget", rest: argv };
	if (["serve", "budget", "keys", "signal"].includes(head)) return { cmd: head, rest };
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

// ---------------------------------------------------------------------------
// serve
// ---------------------------------------------------------------------------

async function cmdServe(args: string[]): Promise<number> {
	const cfg = loadConfig();
	let [host, port] = listenerAddr(cfg);
	host = flagValue(args, "--host") ?? host;
	const p = flagValue(args, "--port");
	if (p != null) port = Number(p);

	const pool = new Pool(cfg);
	const gateway = createGatewayServer(pool);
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
	try {
		fs.mkdirSync(stateDir(), { recursive: true });
		fs.writeFileSync(pidPath(), `${JSON.stringify({ pid: process.pid, listen: `${boundHost}:${boundPort}` }, null, 2)}\n`, {
			mode: 0o644,
		});
	} catch {
		/* pid 文件失败不影响服务 */
	}
	pool.startBackground();

	const shutdown = (sig: string) => {
		console.log(`[pool-gate] signal ${sig}, shutting down`);
		pool.stop();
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
		pool.upstreams.length <= 1
			? pool.upstreams[0]?.url || cfg.upstream
			: pool.upstreams.map((u) => `${u.name}(${u.weight ?? 1})`).join(",");
	console.log(
		`[pool-gate] listening on ${boundHost}:${boundPort} upstreams=${upstreamDesc} keys=${pool.enabledCount()}`,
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

function bar(spend: number | null, limit: number | null): string {
	if (!limit || spend == null) return "";
	const pct = Math.max(0, Math.min(1.2, spend / limit));
	const width = 10;
	const filled = Math.round(pct * width);
	const color = pct >= 1 ? "\x1b[31m" : pct >= 0.8 ? "\x1b[33m" : "\x1b[32m";
	const body = "#".repeat(Math.min(filled, width)) + ".".repeat(width - Math.min(filled, width));
	return `${color}[${body}${"!".repeat(Math.max(0, filled - width))}]\x1b[0m`;
}

function pctStr(spend: number | null, limit: number | null): string {
	if (!limit || spend == null) return "";
	return `${((spend / limit) * 100).toFixed(1).padStart(5)}%`;
}

async function cmdBudget(args: string[]): Promise<number> {
	const cfg = loadConfig();
	const pool = new Pool(cfg);
	if (!pool.keys.size) {
		console.error("没有找到 keys（检查 ~/.config/pool-signal/keys.json）");
		return 1;
	}
	await pool.refreshAll();
	const now = Date.now();
	const states = [...pool.keys.values()];
	const rows = states.map((k) => ({
		name: k.name,
		disabled: k.disabled,
		buckets: Object.fromEntries(
			Object.entries(k.buckets).map(([dur, b]) => [dur, bucketOut(b)]),
		),
		h24: bucketOut(k.h24),
		rpm: k.rpmLimit,
		error: k.infoError,
	}));
	if (hasFlag(args, "--json")) {
		console.log(JSON.stringify(rows, null, 2));
		return 0;
	}
	console.log(`${"key".padEnd(5)} ${"3h (used/limit)".padEnd(28)} ${"12h (used/limit)".padEnd(28)} ${"24h (used/limit)".padEnd(28)} rpm  reset`);
	console.log("-".repeat(118));
	for (const r of rows) {
		if (r.disabled) {
			console.log(`${r.name.padEnd(5)} (disabled)`);
			continue;
		}
		if (r.error) console.log(`${r.name.padEnd(5)} WARN: ${r.error.slice(0, 90)}`);
		const b3 = r.buckets["3h"] ?? {};
		const b12 = r.buckets["12h"] ?? {};
		const h24 = r.h24 ?? {};
		const cell = (b: any) => {
			if (!b || b.spend == null) return "-";
			const sp = b.spend;
			const lim = b.limit;
			const star = b.stale ? "*" : " ";
			if (lim == null) return `~${String(sp.toFixed(2)).padStart(6)}/?   ${bar(sp, null)}${star}`;
			return `${String(sp.toFixed(2)).padStart(6)}/${lim.toFixed(1).padEnd(5)} ${bar(sp, lim)} ${pctStr(sp, lim)}${star}`;
		};
		const resetCell = (b: any) => (b?.reset ? `@${fmtDur(parseIsoMs(b.reset), now)}` : "");
		const resets = [resetCell(b3), resetCell(b12), resetCell(h24)].filter(Boolean).join(" ");
		console.log(
			`${r.name.padEnd(5)} ${cell(b3).padEnd(28)} ${cell(b12).padEnd(28)} ${cell(h24).padEnd(28)} ${String(r.rpm || "-").padEnd(4)} ${resets}`,
		);
	}
	console.log("\n* 上游读数还是上一窗口的；~ = max_budget 在用户层，按 12h 桶本地拼接估计");
	return 0;
}

function bucketOut(b: Bucket) {
	return {
		limit: b.limit,
		spend: b.spend,
		raw_spend: b.rawSpend ?? b.spend,
		reset: isoFromMs(b.reset),
		stale: b.stale,
		...(b.derived ? { derived: true } : {}),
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

async function readSecret(): Promise<string> {
	if (process.stdin.isTTY) process.stderr.write("API key: ");
	const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
	for await (const line of rl) {
		rl.close();
		return line.trim();
	}
	return "";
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
		const positionals: string[] = [];
		for (let i = 1; i < args.length; i++) {
			const a = args[i];
			if (a === "--upstream" || a === "--group") {
				i += 1;
				continue;
			}
			if (a.startsWith("--upstream=") || a.startsWith("--group=")) continue;
			positionals.push(a);
		}
		if (!positionals.length) {
			console.error("用法：pool-gate keys add <name> [<value>] [--upstream <upstream-name>]");
			return 2;
		}
		const name = positionals[0];
		let value = positionals[1] ?? (await readSecret());
		if (value.startsWith("$")) value = process.env[value.replace(/^\$/, "").replace(/^\{|\}$/g, "")] || "";
		if (!value) {
			console.error("key value 为空（也支持 $ENV 变量）");
			return 2;
		}
		const hitA = findNamed(active, name);
		const hitD = findNamed(disabled, name);
		const applyUpstream = (entry: any) => {
			if (upstreamFlag) entry.upstream = upstreamFlag;
		};
		if (hitA) {
			hitA.value = value;
			applyUpstream(hitA);
			console.log(`已更新 ${hitA.name}${upstreamFlag ? ` group=${upstreamFlag}` : ""} → ${configPath()}`);
		} else if (hitD) {
			hitD.value = value;
			applyUpstream(hitD);
			disabled.splice(disabled.indexOf(hitD), 1);
			active.push(hitD);
			console.log(`已启用并更新 ${hitD.name}${upstreamFlag ? ` group=${upstreamFlag}` : ""} → ${configPath()}`);
		} else {
			const entry: any = { name, value };
			applyUpstream(entry);
			active.push(entry);
			console.log(`已加入 ${name}${upstreamFlag ? ` group=${upstreamFlag}` : ""} → ${configPath()}`);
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
		const req = http.get(url, { timeout: timeoutMs }, (res) => {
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
		req.on("timeout", () => req.destroy(new Error("timeout")));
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
	const { cmd, rest } = parseArgs(argv);
	if (cmd === "serve") return cmdServe(rest);
	if (cmd === "budget") return cmdBudget(rest);
	if (cmd === "keys") return cmdKeys(rest);
	if (cmd === "signal") return cmdSignal(rest);
	return 2;
}
