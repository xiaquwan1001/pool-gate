import assert from "node:assert/strict";
import { once } from "node:events";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { Pool, createGatewayServer } from "../src/api.ts";
import { loadConfig, validateConfigObject } from "../src/config.ts";
import { candidate } from "../src/generation.ts";
import { normalizeUpstreams } from "../src/upstreams.ts";
import { requestWorkspace, workspaceAllowed } from "../src/workspace.ts";

const policy = { allow: ["/code"], deny: ["/code/vendor", "/code/fixtures"] };
const cwd = path => `<cwd>\n${path}\n</cwd>`;
const chat = path => ({ messages: [{ role: "developer", content: `instructions\n${cwd(path)}\nmore` }] });
const headers = { "x-session-affinity": "one" };
const restricted = { name: "recording", workspace_policy: policy };

test("workspace policies are strict, idempotent and compare directories, not path prefixes", () => {
	const upstream = { url: "http://example.invalid" };
	for (const workspace_policy of [null, false, {}, { other: [] }, { allow: [] }, { deny: "x" },
		{ allow: [null] }, { allow: ["relative"] }, { deny: ["/dir/*"] }, { allow: ["/dir\n"] }]) {
		const upstreams = [{ ...upstream, workspace_policy }];
		assert.throws(() => validateConfigObject({ upstreams }), /upstreams\[0\].workspace_policy/);
		assert.throws(() => normalizeUpstreams(upstreams), /workspace_policy/);
	}
	for (const extra of [{ key_binding: "session", session_header: "X-Pool-Workspace" }, { headers: { "X-Pool-Workspace": "x" } }]) {
		const upstreams = [{ ...upstream, ...extra }];
		assert.throws(() => validateConfigObject({ upstreams }));
		assert.throws(() => normalizeUpstreams(upstreams));
	}
	const [u] = normalizeUpstreams([{ ...upstream, workspace_policy: { allow: ["/code/./"], deny: ["/code/vendor/", "/code/fixtures"] } }]);
	assert.deepEqual(u.workspace_policy, policy);
	assert.deepEqual(normalizeUpstreams([u]), [u]);
	for (const path of ["/code", "/code/fixtures-old", "/code/project/src"]) assert.ok(workspaceAllowed(policy, path));
	for (const path of [undefined, null, "code", "/code-old", "/code/../else", "/code/project/../vendor", "/code//fixtures/sub"]) {
		assert.equal(workspaceAllowed(policy, path), false);
	}
	assert.equal(workspaceAllowed({ deny: ["/vendor"] }, undefined), false);
	assert.equal(workspaceAllowed({ allow: ["/"] }, "/dir"), true);
	assert.equal(workspaceAllowed(undefined, null), true);
});

test("only instruction fields or the private header can identify a workspace; disagreements fail closed", () => {
	const at = (a, b = a, h) => requestWorkspace(h, a, b);
	const path = "/code/项目, 1";
	assert.equal(at({}, {}, encodeURIComponent(path)), path);
	assert.equal(at({ instructions: cwd(path) }), path);
	assert.equal(at({ input: [{ role: "developer", content: [{ type: "input_text", text: cwd(path) }] }] }), path);
	assert.equal(at({ messages: [{ role: "system", content: [{ type: "text", text: "<cwd>\r\n/code\r\n</cwd>\r\n" }] }] }), "/code");
	assert.equal(at(chat(path), chat(path + "/"), encodeURIComponent(path)), path);
	for (const role of ["tool", "assistant", "user"]) {
		assert.equal(at({ messages: [{ role, content: cwd(path) }], input: cwd(path), metadata: { cwd: path } }), null);
	}
	for (const header of ["relative", "/code, /code", "/code%", "/code%00", ["/code", "/code"], "/other"]) {
		assert.equal(at(chat("/code"), chat("/code"), header), null);
	}
	assert.equal(at(chat(path), chat("/other")), null);
	assert.equal(at({ instructions: "<cwd>\n/code/fixtures" }, undefined, "/code"), null);
	assert.equal(at({ instructions: cwd(path) + "\n" + cwd("/other") }), null);
	assert.equal(requestWorkspace("/code", {}, undefined), null);
});

async function fixture(t, upstreams, options = {}) {
	const dir = mkdtempSync(join(tmpdir(), "pool-workspace-"));
	const paths = { POOL_SIGNAL_STATE_DIR: dir, POOL_SIGNAL_CONFIG: join(dir, "cfg.json"),
		POOL_SIGNAL_SESSION_KEYS: join(dir, "bindings.json"), POOL_SIGNAL_CACHE: join(dir, "cache.json") };
	const previous = Object.keys(paths).map(k => [k, process.env[k]]);
	Object.assign(process.env, paths);
	const hits = [];
	const mock = createServer(async (req, res) => {
		let body = "";
		for await (const chunk of req) body += chunk;
		hits.push({ path: req.url, header: req.headers["x-pool-workspace"], body: JSON.parse(body) });
		const status = options.respond?.(hits.length) ?? 200;
		res.writeHead(status, { "content-type": "application/json" });
		res.end(JSON.stringify(status === 200 ? { ok: true } : { error: { message: "busy" } }));
	});
	mock.listen(0, "127.0.0.1");
	await once(mock, "listening");
	const cfg = {
		upstreams: upstreams.map(u => ({ url: `http://127.0.0.1:${mock.address().port}/${u.name}`, key_info: false, models: ["m"], ...u })),
		keys: upstreams.map(({ name }) => ({ name, upstream: name, value: `fake-${name}` })),
		audit: true, models: ["m"], timeout_s: 4,
	};
	const save = () => writeFileSync(paths.POOL_SIGNAL_CONFIG, JSON.stringify(cfg));
	save();
	const pool = new Pool(loadConfig());
	const gateway = createGatewayServer(pool, options);
	gateway.server.listen(0, "127.0.0.1");
	await once(gateway.server, "listening");
	t.after(async () => {
		pool.stop();
		await gateway.close(0);
		mock.closeAllConnections();
		await new Promise(resolve => mock.close(resolve));
		for (const [key, value] of previous) {
			if (value === undefined) delete process.env[key];
			else process.env[key] = value;
		}
		rmSync(dir, { recursive: true, force: true });
	});
	const post = (data, extra = {}, route = "chat/completions") => fetch(`http://127.0.0.1:${gateway.server.address().port}/v1/${route}`, {
		method: "POST", headers: { "content-type": "application/json", ...extra }, signal: AbortSignal.timeout(5000),
		body: JSON.stringify({ model: "m", ...data }),
	});
	return { post, pool, cfg, hits, gateway, bindings: paths.POOL_SIGNAL_SESSION_KEYS, reload() { save(); return pool.reload(); } };
}

async function blocked(response) {
	assert.equal(response.status, 400);
	assert.equal(response.headers.get("x-pool-error"), "workspace_restricted");
	assert.equal(response.headers.get("retry-after"), null);
	const { error } = await response.json();
	assert.equal(error.code, "workspace_restricted");
	assert.doesNotMatch(error.message, /\/code|recording|start a new session/i);
}

test("blocked work never forwards, binds, queues, takes slots or records paths, including transformed requests", async t => {
	const f = await fixture(t, [{ ...restricted, key_binding: "session" }, { name: "other", models: ["different"] }], {
		transformRequest(body) { return JSON.parse(body).replace ? { model: "m", ...chat("/code/good") } : body; },
	});
	await blocked(await f.post(chat("/code/vendor/a"), headers));
	await blocked(await f.post({ ...chat("/code/vendor/a"), replace: true }, headers));
	await blocked(await f.post({ messages: [{ role: "user", content: cwd("/code") }] }, headers));
	await blocked(await f.post({ instructions: cwd("/code/fixtures") }, headers, "responses"));
	await blocked(await f.post(chat("/code/good"), { ...headers, "x-pool-workspace": "/code/vendor" }));
	assert.deepEqual(f.hits, []);
	assert.equal(existsSync(f.bindings), false);
	assert.ok([...f.pool.keys.values()].every(k => !k.lastUsed && !k.rpmTimes.length && !k.inflight && !k.failCount));
	const audit = f.gateway.auditSnapshot();
	assert.equal(audit.length, 5);
	assert.ok(audit.every(row => row.terminal === "workspace_restricted" && row.retries === 0));
	assert.doesNotMatch(JSON.stringify([audit, f.pool.computeSignal()]), /\/code/);
});

test("pre-filter before weighted selection; no failover to forbidden group, including degraded routes", async t => {
	const f = await fixture(t, [restricted, { name: "private" }], { respond: n => n === 2 ? 503 : 200 });
	const h = { "x-pool-workspace": encodeURIComponent("/code/vendor/项目") };
	assert.equal((await f.post({ input: "task" }, h, "responses")).status, 200);
	assert.deepEqual(f.hits[0], { path: "/private/v1/responses", header: undefined, body: { model: "m", input: "task" } });
	f.pool.markUpstreamFailure(f.pool.upstreams[0]);
	assert.equal((await f.post(chat("/code/vendor"))).status, 429);
	assert.equal(f.hits.length, 2);
	assert.ok(f.hits.every(hit => hit.path.startsWith("/private/")));
	assert.equal(f.pool.keys.get("recording").lastUsed, 0);
	assert.deepEqual(Object.keys(f.pool.computeSignal(undefined, "m", {}, "/code/vendor").signal.upstream.groups), ["private"]);
	assert.equal(Object.keys(f.pool.computeSignal().signal.upstream.groups).length, 2);
});

test("a header alone can declare an allowed path; the header stays private even with the policy off", async t => {
	const f = await fixture(t, [restricted]);
	const h = { "X-Pool-Workspace": encodeURIComponent("/code/项目") };
	assert.equal((await f.post({ input: "task" }, h, "responses")).status, 200);
	delete f.cfg.upstreams[0].workspace_policy;
	f.reload();
	assert.equal((await f.post({}, h)).status, 200);
	assert.equal((await f.post({})).status, 200);
	assert.equal(f.hits.length, 3);
	assert.ok(f.hits.every(hit => hit.header === undefined));
});

test("a bound session cannot migrate when policy tightens; a new session can use the other group", async t => {
	const f = await fixture(t, [{ ...restricted, key_binding: "session", protocol: "openai-responses" }, { name: "private" }]);
	const task = chat("/code/good");
	assert.equal((await f.post(task, headers)).status, 200);
	assert.equal(f.hits[0].path, "/recording/v1/responses");
	assert.equal(f.hits[0].body.instructions, task.messages[0].content);
	const bindings = readFileSync(f.bindings, "utf8");
	assert.doesNotMatch(bindings, /\/code/);
	f.cfg.upstreams[0].workspace_policy = { deny: ["/code"] };
	assert.deepEqual(f.reload().changedUpstreams, ["recording"]);
	await blocked(await f.post(task, headers));
	assert.equal(f.pool.acquireRoute(new Set(), { model: "m", headers, workspace: "/code/good" }), null);
	assert.equal(readFileSync(f.bindings, "utf8"), bindings);
	assert.equal(f.hits.length, 1);
	assert.equal((await f.post(task, { "x-session-affinity": "new" })).status, 200);
	assert.equal(f.hits[1].path, "/private/v1/chat/completions");
});

test("queued requests recheck new workspace policy before acquiring a slot", async t => {
	const f = await fixture(t, [{ name: "recording", concurrency_only_limit: 1 }]);
	const held = f.pool.acquireRoute();
	const pending = f.post(chat("/code/vendor"));
	await t.waitFor(() => assert.equal(f.pool.computeSignal().signal.upstream.groups.recording.queued, 1));
	f.cfg.upstreams[0].workspace_policy = policy;
	f.reload();
	await blocked(await pending);
	f.pool.releaseKey(held.key);
	assert.equal(f.pool.acquireKey(), null);
	const route = f.pool.acquireRoute(new Set(), { workspace: "/code/good" });
	f.pool.releaseKey(route.key);
	assert.equal(f.pool.acquireRoute(new Set(), { pinned: route, workspace: "/code/vendor" }), null);
	assert.deepEqual(f.hits, []);
});

test("retired content probes are rejected before reload, binding or forwarding", async t => {
	const f = await fixture(t, [{ ...restricted, key_binding: "session" }]);
	const before = f.pool.cfg;
	const target = f.cfg.upstreams[0];
	for (const value of [true, "yes", null]) {
		target.probe_before_content = value;
		assert.throws(() => f.reload(), /upstreams\[0\]\.probe_before_content/);
		assert.throws(() => normalizeUpstreams([target]), /probe_before_content/);
		assert.equal(f.pool.cfg, before);
	}
	await blocked(await f.post(chat("/code/vendor"), headers));
	assert.deepEqual(f.hits, []);
	assert.equal(existsSync(f.bindings), false);
	target.probe_before_content = false;
	assert.deepEqual(f.reload().changedUpstreams, []);
	assert.equal((await f.post(chat("/code/good"), headers)).status, 200);
	assert.deepEqual(f.hits.map(hit => hit.body), [{ model: "m", ...chat("/code/good") }]);
	assert.equal(f.pool.state.sessionBindings.size, 1);
});

test("equivalent normalized routes retain identity; real changes fence old attempts", async t => {
	const f = await fixture(t, [{ ...restricted, key_binding: "session", headers: { a: "a", b: "b" } }]);
	const [original] = f.pool.upstreams;
	const target = f.cfg.upstreams[0];
	Object.assign(target, { headers: { b: "b", a: "a" }, session_header: "X-Session-Affinity", concurrency_only_limit: false });
	assert.deepEqual(f.reload().changedUpstreams, []);
	assert.equal(f.pool.upstreams[0], original);
	assert.doesNotThrow(() => f.pool.stageGeneration(candidate));
	const prior = f.pool.cfg.upstreams[0].headers.b;
	f.pool.cfg.upstreams[0].headers.b = "drift";
	assert.throws(() => f.pool.stageGeneration(candidate), /incompatible_config/);
	f.pool.cfg.upstreams[0].headers.b = prior;
	target.headers.b = "changed";
	assert.deepEqual(f.reload().changedUpstreams, [original.name]);
	assert.notEqual(f.pool.upstreams[0], original);
});

test("a legacy custom route requesting a probe never receives content instead", async t => {
	const f = await fixture(t, [restricted]);
	const acquire = f.pool.acquireRoute.bind(f.pool);
	f.pool.acquireRoute = (exclude, opts) => {
		const route = acquire(exclude, { ...opts, preflight: undefined });
		return { ...route, upstream: { ...route.upstream, probe_before_content: true } };
	};
	assert.equal((await f.post(chat("/code/good"))).status, 400);
	assert.deepEqual(f.hits, []);
	assert.equal(f.pool.keys.get("recording").inflight, 0);
});
