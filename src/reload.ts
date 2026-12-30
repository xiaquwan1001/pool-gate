/** 固定监听器 + 进程内蓝绿。只加载当前安装目录的可信代码，不接受客户端路径。 */
import { createHash } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { controlPath, localRequest } from "./control.ts";
import { SCHEMA } from "./core.ts";
import * as initial from "./generation.ts";
import { createListener } from "./listener.ts";
import type { Pool } from "./pool.ts";

const root = fileURLToPath(new URL("../", import.meta.url));
const shell = new Set(["main.ts", "cli.ts", "reload.ts", "control.ts", "listener.ts", "paths.ts"]);
const MAX_IMPORTS = 32; // Node 不会卸载已经导入的 ESM 模块，失败的导入也计入。
type Code = typeof initial;
type Generation = ReturnType<Code["generation"]>;
type Operation = "reload" | "rollback";

function snapshot() {
	const sources = new Map<string, Buffer>();
	const fixed = createHash("sha256");
	const data = createHash("sha256");
	for (const folder of ["bin", "src"]) {
		const dir = path.join(root, folder);
		for (const name of fs.readdirSync(dir).sort()) {
			if (!name.endsWith(folder === "src" ? ".ts" : ".mjs")) continue;
			const file = path.join(dir, name);
			if (!fs.lstatSync(file).isFile()) throw new Error("unexpected_source");
			const bytes = fs.readFileSync(file);
			const hash = folder === "bin" || shell.has(name) ? fixed : data;
			hash.update(name).update("\0").update(bytes).update("\0");
			// 数据面的静态依赖中也包括 listener 和 paths，其内容须与固定外壳一致。
			if (folder === "src" && (hash === data || name === "listener.ts" || name === "paths.ts")) sources.set(name, bytes);
		}
	}
	return { sources, id: data.digest("hex"), shellId: fixed.digest("hex") };
}

async function loadGraph(sources: Map<string, Buffer>): Promise<Code> {
	// import("./generation.ts?v=...") 只刷新入口，子依赖仍会命中 Node 缓存。
	// 每代私有目录只写源码；数据面必须静态导入，导入结束即删除目录。
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), "pool-gate-code-"));
	let timer: NodeJS.Timeout | undefined;
	try {
		fs.writeFileSync(path.join(dir, "package.json"), '{"type":"module"}');
		for (const [name, bytes] of sources) fs.writeFileSync(path.join(dir, name), bytes);
		return await Promise.race([
			import(pathToFileURL(path.join(dir, "generation.ts")).href),
			new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error("timeout")), 5000); }),
		]);
	} finally {
		clearTimeout(timer);
		fs.rmSync(dir, { recursive: true, force: true });
	}
}

/** 仅允许两个只读路由。候选没有启动定时器，也不写 pid、绑定或额度快照。 */
async function ready(next: Generation, expectedKeys: number) {
	const socket = controlPath(process.pid) + ".check";
	const probe = http.createServer((req, res) => {
		if (req.method !== "GET" || !["/healthz", "/pool/status"].includes(req.url ?? "")) {
			res.writeHead(404).end();
			return;
		}
		try { next.handle(req, res); } catch { res.destroy(); }
	});
	async function get(route: string) {
		const { status, body } = await localRequest(socket, "GET", route, 2000);
		if (status !== 200) throw new Error("probe_failed");
		return JSON.parse(body);
	}
	try {
		probe.listen(socket);
		await once(probe, "listening");
		const health = await get("/healthz");
		const status = await get("/pool/status");
		if (health?.ok !== true || health.service !== "pool-gate" || status?.schema !== SCHEMA ||
			status?.data_sources?.keys !== expectedKeys) throw new Error("probe_failed");
	} finally {
		probe.closeAllConnections();
		if (probe.listening) await new Promise<void>(resolve => probe.close(() => resolve()));
	}
}

// 对外只报固定阶段码；异常正文可能含候选源码或配置。
class Rejected extends Error {}

export function createLiveGateway(pool: Pool) {
	let active = initial.generation(pool);
	const gateway = createListener((req, res) => active.handle(req, res), () => active.auditSnapshot());
	let current = { id: "", code: initial };
	let previous: typeof current | undefined;
	let shellId: string;
	let busy = false;
	let closing = false;
	let imports = 0;

	async function change(op: Operation): Promise<string> {
		if (busy || closing) throw new Rejected("busy");
		busy = true;
		const cfg = active.pool.cfg;
		let stage = "snapshot_failed";
		try {
			let target = previous;
			if (op === "reload") {
				const disk = snapshot();
				if (disk.shellId !== shellId) throw new Rejected("shell_restart_required");
				if (disk.id === current.id) return `unchanged ${disk.id.slice(0, 12)}`;
				if (disk.id !== previous?.id) {
					if (imports >= MAX_IMPORTS) throw new Rejected("import_limit_restart_required");
					imports++;
					stage = "import_failed";
					target = { id: disk.id, code: await loadGraph(disk.sources) };
				}
			}
			if (!target) throw new Rejected("no_previous_generation");
			if (target.code.GENERATION_ABI !== initial.GENERATION_ABI) throw new Rejected("abi_restart_required");
			stage = "incompatible_generation";
			const { next, attach } = active.pool.stageGeneration(target.code.candidate);
			stage = "probe_failed";
			await ready(next, active.pool.keys.size);
			stage = "source_or_config_changed";
			if (closing || active.pool.cfg !== cfg) throw new Rejected(stage);
			if (op === "reload") {
				const disk = snapshot();
				if (disk.id !== target.id || disk.shellId !== shellId) throw new Rejected(stage);
			}
			// 没有 await 的提交段。旧请求持有原 handler / Pool，共享状态，直到自身结算。
			stage = "activation_failed";
			try {
				next.pool.startBackground(false);
				attach();
				active.pool.pauseBackground();
			} catch (err) {
				next.pool.pauseBackground();
				throw err;
			}
			const from = current.id;
			// 回滚只消费一次，操作结果不明时重试不能把故障版本再切回来。
			previous = op === "rollback" ? undefined : current;
			current = target;
			active = next;
			return `${op} ${from.slice(0, 12)} -> ${current.id.slice(0, 12)}`;
		} catch (err) {
			throw err instanceof Rejected ? err : new Rejected(stage);
		} finally {
			busy = false;
		}
	}

	const control = http.createServer(async (req, res) => {
		if (req.method !== "POST" || (req.url !== "/reload" && req.url !== "/rollback")) {
			res.writeHead(404).end();
			return;
		}
		const op = req.url === "/reload" ? "reload" : "rollback";
		try {
			const result = await change(op);
			console.log(`[pool-gate] code ${result}`);
			res.end(result);
		} catch (err) {
			const reason = err instanceof Rejected ? err.message : "failed";
			console.error(`[pool-gate] code ${op} rejected: ${reason}; active=${current.id.slice(0, 12)}`);
			res.writeHead(409).end(reason);
		}
	});
	return {
		gateway,
		get pool() { return active.pool; },
		async listenControl() {
			const start = snapshot();
			current.id = start.id;
			shellId = start.shellId;
			const socket = controlPath(process.pid, true);
			control.listen(socket);
			await once(control, "listening");
			try { fs.chmodSync(socket, 0o600); }
			catch (err) { control.close(); throw err; }
		},
		stop() {
			closing = true;
			if (control.listening) control.close();
			control.closeAllConnections();
			active.pool.stop();
		},
	};
}
