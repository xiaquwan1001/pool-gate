import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { appendFileSync, chmodSync, cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";

const run = promisify(execFile);
const json = (res, status = 200, message = "busy") => {
	res.writeHead(status, { "content-type": "application/json" });
	res.end(JSON.stringify(status === 200 ? { ok: true } : { error: { message } }));
};
const read = file => readFileSync(file, "utf8");
const options = { timeout: 30_000, skip: process.platform === "win32" };

// Exercise the installed bin + loader, including replacement of its transitive .ts dependencies.
async function fixture(t, serve, { unsafeDir = false } = {}) {
	const dir = mkdtempSync(join(tmpdir(), "pg-"));
	const pkg = join(dir, "node_modules", "pool-gate");
	const bin = join(pkg, "bin", "pool-gate.mjs");
	const src = name => join(pkg, "src", name);
	const env = {
		HOME: dir, TMPDIR: dir, NODE_NO_WARNINGS: "1", POOL_SIGNAL_STATE_DIR: dir,
		POOL_SIGNAL_CONFIG: join(dir, "config.json"), POOL_SIGNAL_CACHE: join(dir, "cache.json"),
		POOL_SIGNAL_SESSION_KEYS: join(dir, "bindings.json"),
	};
	const control = join(dir, "reload");
	const pidFile = join(dir, "gateway.pid");
	const hits = [];
	const mock = http.createServer((req, res) => {
		req.resume();
		req.on("end", () => {
			const id = req.headers["x-test-id"];
			const key = ["Bearer fake-a", "Bearer fake-b"].indexOf(req.headers.authorization);
			hits.push({ id, key, generation: req.headers["x-test-generation"] });
			serve(res, id, hits.length);
		});
	});
	let child;
	let logs = "";
	const signal = sig => {
		// Only the still-live child we spawned; never signal a PID read from disk.
		assert.equal(child.spawnfile, process.execPath);
		assert.equal(child.spawnargs[1], bin);
		assert.equal(child.exitCode ?? child.signalCode, null);
		assert.ok(child.kill(sig));
	};
	t.after(async () => {
		if (child?.pid && child.exitCode === null && child.signalCode === null) {
			const exited = once(child, "exit");
			signal("SIGTERM");
			await exited;
		}
		mock.closeAllConnections();
		await new Promise(resolve => mock.close(resolve));
		rmSync(dir, { recursive: true, force: true });
	});
	mkdirSync(pkg, { recursive: true });
	for (const part of ["src", "bin", "package.json"]) cpSync(new URL(`../${part}`, import.meta.url), join(pkg, part), { recursive: true });
	if (unsafeDir) {
		mkdirSync(control);
		chmodSync(control, 0o755);
	}
	mock.listen(0, "127.0.0.1");
	await once(mock, "listening");
	const cfg = {
		models: ["test"], max_attempts: 2, timeout_s: 20,
		upstreams: [{ name: "p", url: `http://127.0.0.1:${mock.address().port}`, key_info: false,
			key_binding: "session", concurrency_only_limit: 32 }],
		keys: [{ name: "a", value: "fake-a" }, { name: "b", value: "fake-b" }],
	};
	const save = () => writeFileSync(env.POOL_SIGNAL_CONFIG, JSON.stringify(cfg), { mode: 0o600 });
	save();
	child = spawn(process.execPath, [bin, "serve", "--host", "127.0.0.1", "--port", "0"], { cwd: dir, env });
	for (const stream of [child.stdout, child.stderr]) stream.on("data", chunk => { logs += chunk; });
	const pidInfo = () => JSON.parse(read(pidFile));
	await t.waitFor(() => assert.equal(pidInfo().pid, child.pid), { timeout: 5000 });
	const addr = `http://${pidInfo().listen}`;
	const socket = join(control, `${child.pid}.sock`);
	if (!unsafeDir) {
		assert.equal(statSync(control).mode & 0o077, 0);
		assert.equal(statSync(socket).mode & 0o777, 0o600);
	}
	async function reload(args = [], code = 0) {
		const result = await run(process.execPath, [bin, "reload", ...args], { cwd: dir, env, timeout: 15_000 })
			.then(out => ({ ...out, code: 0 }), error => error);
		assert.equal(result.code, code, `${result.stdout}\n${result.stderr}\n${logs}`);
		return `${result.stdout}${result.stderr}`;
	}
	const post = (id, session = id, stream = false) => fetch(`${addr}/v1/chat/completions`, {
		method: "POST", headers: { "content-type": "application/json", "x-session-affinity": session, "x-test-id": id },
		body: JSON.stringify({ model: "test", stream, messages: [] }), signal: AbortSignal.timeout(20_000),
	});
	const get = async route => (await fetch(addr + route, { signal: AbortSignal.timeout(3000) })).json();
	const status = () => get("/pool/status");
	const group = async () => (await status()).signal.upstream.groups.p;
	const server = src("server.ts");
	const green = read(server)
		.replace('const url = new URL(req.url', 'res.setHeader("x-generation", "green");\n\tconst url = new URL(req.url')
		.replace('const baseHeaders: Record<string, string> = {};', 'const baseHeaders: Record<string, string> = { "x-test-generation": "green" };');
	return { addr, dir, env, src, hits, reload, post, get, status, group, cfg, save, signal, pidInfo, server, green, logs: () => logs };
}

test("CLI: one keep-alive listener, continuous old SSE, 32 shared slots and FIFO across reload and rollback", options, async t => {
	const held = new Map();
	const first = 'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n';
	const end = "data: [DONE]\n\n";
	const g = await fixture(t, (res, id) => {
		if (id === "stream") {
			res.writeHead(200, { "content-type": "text/event-stream" });
			res.write(first);
		} else if (id === "old-queued" || id === "after-rollback") return json(res);
		held.set(id, res);
	});
	const agent = new http.Agent({ keepAlive: true, maxSockets: 1 });
	t.after(() => agent.destroy());
	let socket;
	const health = () => new Promise((resolve, reject) => {
		http.get(g.addr + "/healthz", { agent }, res => {
			const current = res.socket;
			res.resume();
			res.once("end", () => {
				if (socket && socket !== current) return reject(new Error("keep-alive connection replaced"));
				socket = current;
				resolve(res.headers["x-generation"]);
			});
		}).on("error", reject);
	});
	const original = g.pidInfo();
	assert.equal(await health(), undefined);
	const stream = await g.post("stream", "a", true);
	const reader = stream.body.getReader();
	assert.equal(Buffer.from((await reader.read()).value).toString(), first);
	const batch = Promise.all(Array.from({ length: 31 }, (_, i) => g.post(`hold${i}`, "b").then(r => r.json())));
	await t.waitFor(() => assert.equal(held.size, 32));
	const oldQueued = g.post("old-queued", "b");
	await t.waitFor(async () => assert.equal((await g.group()).queued, 1));
	// A new pool re-reading bindings from disk would assign session b to the wrong account.
	rmSync(g.env.POOL_SIGNAL_SESSION_KEYS);
	writeFileSync(g.server, g.green);
	assert.match(await g.reload(), /code reload [a-f0-9]{12} -> [a-f0-9]{12}/);
	assert.equal(await health(), "green");
	assert.deepEqual((await g.status()).keys.map(k => k.active_sessions), [1, 1]);
	const green = g.post("green", "b");
	await t.waitFor(async () => assert.equal((await g.group()).queued, 2));
	assert.equal((await g.group()).inflight, 32);
	assert.equal(g.hits.length, 32);
	held.get("stream").end(end);
	let tail = "";
	for (;;) {
		const chunk = await reader.read();
		if (chunk.done) break;
		tail += Buffer.from(chunk.value).toString();
	}
	assert.equal(tail, end);
	assert.equal((await oldQueued).status, 200);
	await t.waitFor(() => assert.ok(held.has("green")));
	assert.deepEqual(g.hits.slice(32), [
		{ id: "old-queued", key: 1, generation: undefined },
		{ id: "green", key: 1, generation: "green" },
	]);
	assert.equal(g.hits[1].key, 1);
	assert.match(await g.reload(["--rollback"]), /code rollback/);
	assert.equal(await health(), undefined);
	const rolled = g.post("after-rollback", "b");
	await t.waitFor(async () => assert.equal((await g.group()).queued, 1));
	assert.equal(g.hits.length, 34);
	json(held.get("green"));
	assert.equal((await green).headers.get("x-generation"), "green");
	assert.equal((await rolled).status, 200);
	assert.deepEqual(g.hits.at(-1), { id: "after-rollback", key: 1, generation: undefined });
	for (let i = 0; i < 31; i++) json(held.get(`hold${i}`));
	assert.ok((await batch).every(row => row.ok));
	assert.equal((await g.group()).inflight, 0);
	assert.equal((await g.group()).queued, 0);
	assert.equal(g.hits.length, 35);
	assert.deepEqual((await g.status()).keys.map(k => k.active_sessions), [0, 0]);
	assert.deepEqual(g.pidInfo(), original);
});

test("CLI: rejects bad candidates without losing budget, active code or rollback, even with broken source on disk", options, async t => {
	const g = await fixture(t, res => json(res, 429, "ExceededBudget"));
	const version = async () => (await fetch(g.addr + "/healthz")).headers.get("x-generation");
	assert.match(await g.reload(["--rollback"], 1), /no_previous_generation/);
	assert.match(await g.reload(["--unknown"], 2), /reload/);
	assert.equal((await fetch(g.addr + "/reload", { method: "POST" })).status, 404);
	assert.equal((await g.post("blocked")).status, 429);
	const budget = (await g.status()).keys[0].exhausted_until;
	assert.ok(budget > Date.now() / 1000);
	writeFileSync(g.server, g.green);
	assert.match(await g.reload(), /code reload/);
	assert.equal(await version(), "green");
	assert.match(await g.reload(), /unchanged/);
	assert.equal((await g.post("blocked")).status, 429);
	// 第一次失败请求不落盘绑定；下一次请求按可用 key 重新选到另一把并同样耗尽。
	assert.equal(g.hits.length, 2);
	const entry = g.src("generation.ts");
	const original = read(entry);
	writeFileSync(entry, original.replace(/GENERATION_ABI = \d+/, "GENERATION_ABI = -1"));
	assert.match(await g.reload([], 1), /abi_restart_required/);
	writeFileSync(entry, original.replace("previous.cfg, {}, previous", "previous.cfg, {}"));
	assert.match(await g.reload([], 1), /incompatible_generation/);
	writeFileSync(entry, original);
	// Even an accidentally destructive candidate probe can only corrupt the private preview.
	writeFileSync(g.server, g.green.replace('if (path === "/healthz") {', 'if (path === "/healthz") { pool.keys.clear();')
		.replace('ok: true, service: "pool-gate"', 'ok: false, service: "pool-gate"'));
	assert.match(await g.reload([], 1), /probe_failed/);
	assert.equal((await g.status()).keys[0].exhausted_until, budget);
	writeFileSync(g.server, g.green + '\nthrow new Error("do-not-echo-candidate");');
	const bad = await g.reload([], 1);
	assert.match(bad, /import_failed/);
	assert.doesNotMatch(bad + g.logs(), /do-not-echo-candidate/);
	writeFileSync(g.server, "export const invalid = ;");
	assert.match(await g.reload([], 1), /import_failed/);
	assert.equal(await version(), "green");
	assert.match(await g.reload(["--rollback"]), /code rollback/);
	assert.match(await g.reload(["--rollback"], 1), /no_previous_generation/);
	assert.equal(await version(), null);
	assert.equal((await g.status()).keys[0].exhausted_until, budget);
	assert.equal((await g.post("blocked")).status, 429);
	assert.equal(g.hits.length, 2);
	writeFileSync(g.server, g.green);
	appendFileSync(g.src("cli.ts"), "\n// changed fixed shell\n");
	assert.match(await g.reload([], 1), /shell_restart_required/);
	assert.equal(await version(), null);
	assert.deepEqual(readdirSync(g.dir).filter(s => s.startsWith("pool-gate-code-")), []);
});

test("CLI: a retry stays on its old handler and binding, SIGHUP affects only config and survives rollback", options, async t => {
	let attempt;
	const g = await fixture(t, (res, id, n) => {
		if (n === 1) attempt = res;
		else json(res);
	});
	const pending = g.post("original");
	await t.waitFor(() => assert.ok(attempt));
	writeFileSync(g.server, g.green);
	g.cfg.models = ["changed"];
	g.save();
	await g.reload();
	const model = async () => (await g.get("/v1/models")).data[0].id;
	assert.equal(await model(), "test");
	attempt.setHeader("retry-after", "1");
	json(attempt, 503);
	assert.equal((await pending).status, 200);
	assert.equal((await g.post("original")).status, 200);
	assert.deepEqual(g.hits.map(h => [h.key, h.generation]), [[0, undefined], [0, undefined], [0, "green"]]);
	g.signal("SIGHUP");
	await t.waitFor(async () => assert.equal(await model(), "changed"));
	await g.reload(["--rollback"]);
	assert.equal(await model(), "changed");
});

test("CLI: concurrent operation and mid-check source changes fail closed", options, async t => {
	const g = await fixture(t, res => json(res));
	const started = join(g.dir, "loading");
	const proceed = join(g.dir, "continue");
	writeFileSync(g.server, g.green + `
		import fs from "node:fs";
		fs.writeFileSync(${JSON.stringify(started)}, "");
		while (!fs.existsSync(${JSON.stringify(proceed)})) await new Promise(r => setTimeout(r, 10));
	`);
	const loading = g.reload([], 1);
	await t.waitFor(() => assert.ok(existsSync(started)), { timeout: 3000 });
	assert.match(await g.reload([], 1), /busy/);
	assert.equal((await fetch(g.addr + "/healthz")).headers.get("x-generation"), null);
	writeFileSync(g.server, g.green);
	writeFileSync(proceed, "");
	assert.match(await loading, /source_or_config_changed/);
	assert.match(await g.reload(["--rollback"], 1), /no_previous_generation/);
	assert.match(await g.reload(), /code reload/);
});

test("CLI: a settlement during private readiness survives promotion; a config change aborts it", options, async t => {
	const g = await fixture(t, res => json(res, 429, "ExceededBudget"));
	const probe = async (id, expected, during) => {
		const started = join(g.dir, "start-" + id);
		const proceed = join(g.dir, "continue-" + id);
		const marker = 'if (path === "/healthz") {';
		writeFileSync(g.server, 'import fs from "node:fs";\n' + g.green.replace(marker, `${marker}
			fs.writeFileSync(${JSON.stringify(started)}, "");
			while (!fs.existsSync(${JSON.stringify(proceed)})) await new Promise(r => setTimeout(r, 10));
		`));
		const pending = g.reload([], expected);
		await t.waitFor(() => assert.ok(existsSync(started)), { timeout: 3000 });
		await during();
		writeFileSync(proceed, "");
		return pending;
	};
	assert.match(await probe("config", 1, async () => {
		g.cfg.models = ["during-probe"];
		g.save();
		g.signal("SIGHUP");
		await t.waitFor(async () => assert.equal((await g.get("/v1/models")).data[0].id, "during-probe"));
	}), /source_or_config_changed/);
	assert.match(await probe("settlement", 0, async () => {
		assert.equal((await g.post("during-probe")).status, 429);
		assert.equal(g.hits[0].generation, undefined);
	}), /code reload/);
	assert.equal((await g.status()).keys[0].state, "exhausted");
	assert.equal((await g.post("during-probe")).status, 429);
	// 首次失败不绑定：后续请求改选另一把 key，共两次上游调用；两把都耗尽后不再打上游。
	assert.equal(g.hits.length, 2);
});

test("CLI: unsafe control directory disables code reload without stopping the gateway or signalling its PID", options, async t => {
	const g = await fixture(t, res => json(res), { unsafeDir: true });
	assert.match(await g.reload([], 1), /未确认成功/);
	chmodSync(join(g.dir, "reload"), 0o700); // Now a valid directory but no control socket, like an old service.
	assert.match(await g.reload([], 1), /未确认成功/);
	assert.equal((await g.get("/healthz")).ok, true);
	assert.doesNotMatch(g.logs(), /SIGHUP/);
	assert.deepEqual(readdirSync(join(g.dir, "reload")), []);
});
