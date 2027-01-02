import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { loadConfig, validateConfigObject } from "../src/config.ts";
import { Pool } from "../src/pool.ts";
import { createGatewayServer } from "../src/server.ts";
import { normalizeUpstreams, usesLocalBudget } from "../src/upstreams.ts";
import { cstNextMidnightMs } from "../src/core.ts";
import { poolError } from "../src/upstream-error.ts";

const json = (res, status = 200, message = "busy", headers = {}) => {
	res.writeHead(status, { "content-type": "application/json", ...headers });
	res.end(JSON.stringify(status === 200 ? { ok: true } : { error: { message } }));
};

test("Pirten admission is upstream-managed and stable across config normalization", () => {
	const base = { name: "p", url: "https://api.pirten.com/v1/", key_info: false };
	const [preset] = normalizeUpstreams([base]);
	assert.equal(preset.concurrency_only_limit, undefined);
	assert.equal(preset.retry_policy, "same_key");
	assert.equal(usesLocalBudget(preset), true);
	assert.equal(usesLocalBudget({ ...preset, local_budget: false }), false);
	assert.equal(usesLocalBudget({ ...preset, key_info: true }), false);
	for (const invalid of [{ local_budget: 1 }, { local_budget: true, key_info: true }]) {
		const upstreams = [{ ...base, ...invalid }];
		assert.throws(() => validateConfigObject({ upstreams }), /local_budget/);
		assert.throws(() => normalizeUpstreams(upstreams), /local_budget/);
	}
	assert.deepEqual(normalizeUpstreams([preset]), [preset]);
	for (const limit of [false, 8]) {
		const [u] = normalizeUpstreams([{ ...base, concurrency_only_limit: limit }]);
		assert.equal(normalizeUpstreams([u])[0].concurrency_only_limit, undefined);
		const [local] = normalizeUpstreams([{ ...base, url: "https://local.example", concurrency_only_limit: limit }]);
		assert.equal(normalizeUpstreams([local])[0].concurrency_only_limit, limit);
	}
	for (const url of ["https://api.pirten.com.example.org", "https://api.llm.ustc.edu.cn", "http://test.local"]) {
		const [u] = normalizeUpstreams([{ ...base, name: "pirten", url }]);
		assert.equal(u.concurrency_only_limit, undefined);
		assert.equal(u.retry_policy, undefined);
		assert.equal(usesLocalBudget(u), false);
		assert.equal(usesLocalBudget(normalizeUpstreams([{ ...u, local_budget: true }])[0]), true);
	}
	for (const bad of [0, -1, 0.5, true, "32", null]) {
		const invalid = [{ ...base, activity_window_s: bad }];
		assert.throws(() => validateConfigObject({ upstreams: invalid }), /activity_window_s/);
		assert.throws(() => normalizeUpstreams(invalid), /activity_window_s/);
		const upstreams = [{ ...base, concurrency_only_limit: bad }];
		assert.throws(() => validateConfigObject({ upstreams }), /concurrency_only_limit/);
		assert.throws(() => normalizeUpstreams(upstreams), /concurrency_only_limit/);
	}
});

/** Use only loopback, fake credentials, and a private signal/session directory. */
async function fixture(t, serve, { limit = 1, keys = 1, attempts = 1, keyConfig = [], activity_window_s } = {}) {
	const dir = mkdtempSync(join(tmpdir(), "pool-concurrency-"));
	const paths = { POOL_SIGNAL_STATE_DIR: dir, POOL_SIGNAL_CONFIG: join(dir, "cfg.json"),
		POOL_SIGNAL_SESSION_KEYS: join(dir, "bindings.json"), POOL_SIGNAL_CACHE: join(dir, "cache.json") };
	const previous = Object.keys(paths).map(k => [k, process.env[k]]);
	Object.assign(process.env, paths);
	const hits = [];
	const mock = http.createServer((req, res) => {
		req.resume();
		req.once("end", () => {
			const session = req.headers["x-session-affinity"];
			hits.push({ session, key: req.headers.authorization, time: Date.now() });
			serve(res, session, hits.length);
		});
	});
	mock.listen(0, "127.0.0.1");
	await once(mock, "listening");
	const config = {
		upstreams: [{ name: "p", url: `http://127.0.0.1:${mock.address().port}`, key_info: false,
			key_binding: "session", activity_window_s, concurrency_only_limit: limit, models: ["test"] }],
		keys: Array.from({ length: keys }, (_, i) => ({ name: `k${i}`, value: `fake${i}`, ...(keyConfig[i] || {}) })),
		max_attempts: attempts, timeout_s: 5,
	};
	const save = () => writeFileSync(paths.POOL_SIGNAL_CONFIG, JSON.stringify(config));
	save();
	const pool = new Pool(loadConfig());
	const gateway = createGatewayServer(pool);
	gateway.server.listen(0, "127.0.0.1");
	await once(gateway.server, "listening");
	t.after(async () => {
		pool.stop();
		await gateway.close(0);
		mock.closeAllConnections();
		await new Promise(resolve => mock.close(resolve));
		for (const [k, v] of previous) {
			if (v === undefined) delete process.env[k];
			else process.env[k] = v;
		}
		rmSync(dir, { recursive: true, force: true });
	});
	const call = async (id, signal) => {
		const res = await fetch(`http://127.0.0.1:${gateway.server.address().port}/v1/responses`, {
			method: "POST", signal: signal ?? AbortSignal.timeout(8000),
			headers: { "content-type": "application/json", "x-session-affinity": id },
			body: JSON.stringify({ model: "test", input: id }),
		});
		return { status: res.status, headers: res.headers, text: await res.text() };
	};
	const group = () => pool.computeSignal().signal.upstream.groups.p;
	return { pool, call, hits, group, config, reload: () => { save(); return pool.reload(); } };
}

test("32 slots are shared across keys; request 33 waits and resumes on the first release", async t => {
	const held = [];
	const { call, hits, group, pool } = await fixture(t, (res, id) => {
		if (id === "33") json(res);
		else held.push(res);
	}, { limit: 32, keys: 2 });
	const batch = Promise.all(Array.from({ length: 32 }, (_, i) => call(String(i + 1))));
	await t.waitFor(() => assert.equal(held.length, 32));
	const extra = call("33");
	await t.waitFor(() => assert.equal(group().queued, 1));
	assert.equal(hits.length, 32);
	assert.equal(new Set(hits.map(h => h.key)).size, 2);
	assert.equal(group().concurrency_limit, 32);
	assert.equal(group().inflight, 32);
	assert.equal(pool.acquireKey(), null);
	json(held.shift());
	assert.equal((await extra).status, 200);
	assert.equal(group().inflight, 31);
	assert.equal(group().queued, 0);
	for (const res of held) json(res);
	assert.ok((await batch).every(r => r.status === 200));
	assert.equal(group().inflight, 0);
	for (const k of pool.keys.values()) assert.deepEqual(k.rpmTimes, []);
});

test("signal distinguishes attempts, distinct active sessions and committed bindings without exposing IDs", async t => {
	const held = [];
	const { call, pool, group } = await fixture(t, res => held.push(res), {
		limit: 4, keyConfig: [{ max_parallel: 3 }],
	});
	const stats = () => {
		const signal = pool.computeSignal();
		assert.doesNotMatch(JSON.stringify(signal), /private-|fake0/);
		const k = signal.keys[0];
		assert.equal(k.max_parallel, 3);
		return [k.inflight, k.active_sessions, k.bound_sessions];
	};
	const first = call("private-a");
	await t.waitFor(() => assert.equal(held.length, 1));
	assert.deepEqual(stats(), [1, 1, 0]);
	json(held.shift());
	assert.equal((await first).status, 200);
	assert.deepEqual(stats(), [0, 0, 1]);
	const batch = Promise.all([call("private-a"), call("private-a"), call("private-b")]);
	await t.waitFor(() => assert.equal(held.length, 3));
	assert.deepEqual(stats(), [3, 2, 1]);
	const extra = call("private-queued");
	await t.waitFor(() => assert.equal(group().queued, 1));
	assert.deepEqual(stats(), [3, 2, 1]);
	for (const res of held.splice(0)) json(res);
	await batch;
	await t.waitFor(() => assert.equal(held.length, 1));
	assert.deepEqual(stats(), [1, 1, 2]);
	json(held.shift(), 429, "并发额度已满");
	assert.equal((await extra).status, 429);
	assert.deepEqual(stats(), [0, 0, 2]);
	assert.equal(pool.computeSignal().keys[0].exhausted_until, null);
});

test("rate limits and truncated streams remain visible after recovery; HTTP failures are not stream interruptions", async t => {
	const { call, pool } = await fixture(t, (res, id) => {
		if (id === "busy") return json(res, 429, "Too many concurrent tasks");
		if (id === "unavailable") return json(res, 503);
		if (id === "cut") {
			res.writeHead(200, { "content-type": "text/event-stream" });
			return res.end('data: {"type":"response.created"}\n\n');
		}
		json(res);
	}, { activity_window_s: 600 });
	const row = () => pool.computeSignal().keys[0];
	assert.equal((await call("busy")).status, 429);
	const rate = row().last_rate_limit_at;
	assert.ok(rate > 0);
	assert.equal(row().exhausted_until, null);
	assert.equal((await call("unavailable")).status, 503);
	assert.equal(row().last_stream_interruption_at, null);
	await call("cut").catch(() => {}); // Already committed SSE can close without a response body.
	const cut = row().last_stream_interruption_at;
	assert.ok(cut >= rate);
	assert.equal((await call("next")).status, 200);
	assert.equal(row().last_rate_limit_at, rate);
	assert.equal(row().last_stream_interruption_at, cut);
	assert.equal(row().state, "ok");
	const expired = pool.computeSignal(Date.now() + 600_000).keys[0];
	assert.equal(expired.last_rate_limit_at, null);
	assert.equal(expired.last_stream_interruption_at, null);
});

test("queued cancellation is removed without sending or consuming the next free slot", async t => {
	let held;
	const { call, group, hits } = await fixture(t, (res, id) => {
		if (id === "hold") held = res;
		else json(res);
	});
	const first = call("hold");
	await t.waitFor(() => assert.ok(held));
	const controller = new AbortController();
	const cancelled = call("cancelled", controller.signal);
	await t.waitFor(() => assert.equal(group().queued, 1));
	const next = call("next");
	await t.waitFor(() => assert.equal(group().queued, 2));
	controller.abort();
	await assert.rejects(cancelled, { name: "AbortError" });
	await t.waitFor(() => assert.equal(group().queued, 1));
	json(held);
	assert.deepEqual((await Promise.all([first, next])).map(r => r.status), [200, 200]);
	assert.deepEqual(hits.map(h => h.session), ["hold", "next"]);
	assert.equal(group().inflight, 0);
});

test("three concurrent 503s do not synthesize a fourth pool 429; connection loss also stays local", async t => {
	const held = [];
	const { call, hits, pool, group } = await fixture(t, (res, session) => {
		if (session === "other") return json(res);
		if (session === "disconnect") return res.destroy();
		held.push(res);
		if (held.length === 3) for (const r of held) json(r, 503);
	}, { limit: 32 });
	const failed = await Promise.all(["a", "b", "c"].map(s => call(s)));
	assert.deepEqual(failed.map(r => r.status), [503, 503, 503]);
	assert.equal(pool.computeSignal().state, "healthy");
	assert.equal((await call("other")).status, 200);
	assert.equal((await call("disconnect")).status, 502);
	assert.equal(group().fail_count, 0);
	assert.equal(group().inflight, 0);
	assert.equal(group().unavailable_until, null);
	assert.equal(pool.keys.get("k0").cooldownUntil, 0);
	assert.equal(pool.keys.get("k0").failCount, 0);
	assert.equal(hits.length, 5);
});

test("a 429 waits only for this request's Retry-After, then rejoins the queue with its original key", async t => {
	let held;
	const { call, hits, group, pool } = await fixture(t, (res, id, index) => {
		if (index === 1) return json(res, 429, "Too many concurrent tasks", { "retry-after": "1" });
		if (id === "other") held = res;
		else json(res);
	}, { attempts: 2 });
	const first = call("first");
	await t.waitFor(() => assert.ok(hits.length === 1 && group().inflight === 0));
	assert.equal(pool.keys.get("k0").cooldownUntil, 0);
	assert.equal(pool.computeSignal().keys[0].active_sessions, 0);
	const other = call("other");
	await t.waitFor(() => assert.ok(held));
	await t.waitFor(() => assert.equal(group().queued, 1), { timeout: 3000 });
	assert.equal(hits.length, 2);
	json(held);
	assert.deepEqual((await Promise.all([first, other])).map(r => r.status), [200, 200]);
	assert.deepEqual(hits.map(h => h.session), ["first", "other", "first"]);
	assert.equal(hits[0].key, hits[2].key);
	assert.ok(hits[2].time - hits[0].time >= 990);
	assert.equal(group().inflight, 0);
});

test("credential 429 releases the slot without binding, unbinding, forwarding Retry-After or replaying", async t => {
	let held;
	const { call, hits, group, pool } = await fixture(t, (res, id, n) => {
		if (n === 1) held = res;
		else if (n === 2) json(res);
		else deny(res);
	}, { keys: 2, attempts: 2 });
	function deny(res) {
		json(res, 429, "Request blocked before forwarding. Check the conversation and tool output for the following possible issue — API key or access token.",
			{ "retry-after": "1" });
	}
	function checkRefusal(r) {
		assert.equal(r.status, 400);
		assert.equal(r.headers.get("x-pool-error"), "credential_risk");
		assert.equal(r.headers.get("retry-after"), null);
		assert.deepEqual(JSON.parse(r.text), poolError("credential_risk"));
	}
	const first = call("fresh");
	await t.waitFor(() => assert.ok(held));
	const queued = call("other");
	await t.waitFor(() => assert.equal(group().queued, 1));
	deny(held);
	checkRefusal(await first);
	assert.equal((await queued).status, 200);
	// Upstream success establishes a binding; neither a rejected new request nor a
	// rejected follow-up may change it.
	const bindings = structuredClone([...pool.state.sessionBindings.values()]);
	assert.deepEqual(bindings.map(b => b.session), ["other"]);
	checkRefusal(await call("other"));
	assert.deepEqual([...pool.state.sessionBindings.values()], bindings);
	assert.deepEqual(hits.map(h => h.session), ["fresh", "other", "other"]);
	assert.equal(hits[1].key, hits[2].key);
	assert.equal(group().queued, 0);
	assert.equal(group().inflight, 0);
	assert.equal(group().available_keys, 2);
	assert.ok([...pool.keys.values()].every(k => !k.failCount && !k.lastError));
});

test("rolling allowance holds the last key and wakes queued requests to return local quota state", async t => {
	let held;
	const { call, hits, group, pool } = await fixture(t, (res, id, n) => {
		if (n === 1) held = res;
		else json(res);
	}, { attempts: 2 });
	const first = call("first");
	await t.waitFor(() => assert.ok(held));
	const waiting = call("other");
	await t.waitFor(() => assert.equal(group().queued, 1));
	const before = Date.now();
	json(held, 429, "Your rolling allowance is too low.", { "retry-after": "420" });
	const [rejected, blocked] = await Promise.all([first, waiting]);
	assert.equal(rejected.status, 429);
	assert.equal(rejected.headers.get("retry-after"), "420");
	assert.equal(blocked.status, 429);
	assert.equal(blocked.headers.get("x-pool-state"), "quota_cooldown");
	assert.equal(hits.length, 1);
	assert.equal(group().queued, 0);
	assert.equal(group().inflight, 0);
	assert.equal(pool.state.sessionBindings.size, 0);
	const key = pool.keys.get("k0");
	assert.ok(key.exhaustedUntil >= before + 420_000 && key.exhaustedUntil <= Date.now() + 420_000);
	assert.equal(pool.computeSignal().keys[0].quota_reason, "rolling_allowance");
	assert.equal(pool.computeSignal(key.exhaustedUntil).keys[0].state, "ok");
});

test("rolling allowance blocks only the affected binding, not other sessions or in-flight successes", async t => {
	let held;
	const { call, hits, group, pool } = await fixture(t, (res, id, n) => {
		if (n === 2) held = res;
		else if (n === 3) json(res, 429, "Your rolling allowance is too low.");
		else json(res);
	}, { limit: 2, keys: 2, attempts: 2 });
	assert.equal((await call("bound")).status, 200);
	const pending = call("bound");
	await t.waitFor(() => assert.ok(held));
	const before = Date.now();
	assert.equal((await call("bound")).status, 429);
	json(held);
	assert.equal((await pending).status, 200);
	const key = pool.keys.get([...pool.state.sessionBindings.values()][0].key);
	assert.ok(key.exhaustedUntil >= before + 300_000 && key.exhaustedUntil <= Date.now() + 300_000);
	assert.equal(group().available_keys, 1);
	const blocked = await call("bound");
	assert.equal(blocked.headers.get("x-pool-state"), "quota_cooldown");
	assert.equal((await call("other")).status, 200);
	assert.deepEqual(hits.map(h => h.session), ["bound", "bound", "bound", "other"]);
	assert.notEqual(hits[2].key, hits[3].key);
	assert.equal(group().inflight, 0);
});

test("per-key max_parallel queues bound sessions instead of hitting upstream concurrency", async t => {
	const held = [];
	let firstHeld = false;
	const { call, hits, group, pool } = await fixture(t, (res, id) => {
		if (id === "bound" && !firstHeld) {
			firstHeld = true;
			held.push(res);
			return;
		}
		json(res);
	}, { limit: 32, keys: 2, keyConfig: [{ max_parallel: 1 }, { max_parallel: 32 }] });
	assert.equal(pool.keys.get("k0").maxParallel, 1);
	pool.state.sessionBindings.set("p\0bound", { upstream: "p", session: "bound", key: "k0", at: Date.now() });
	const first = call("bound");
	await t.waitFor(() => assert.equal(held.length, 1));
	const second = call("bound"); // 同一绑定会话，k0 已达并发上限 1
	await t.waitFor(() => assert.equal(group().queued, 1));
	assert.equal(hits.length, 1);
	json(held.shift());
	assert.equal((await first).status, 200);
	assert.equal((await second).status, 200);
	assert.equal(hits.length, 2);
	assert.equal(hits[0].key, hits[1].key);
	assert.equal(group().queued, 0);
	assert.equal(group().inflight, 0);
});

test("403 account prerequisite stops this request and fences the key for future sessions", async t => {
	const { call, hits, pool, config, reload } = await fixture(t, (res, _, n) => {
		if (n !== 1) return json(res);
		res.writeHead(403, { "content-type": "application/json" });
		res.end(JSON.stringify({ code: "permission_error", type: "permission_error",
			message: "You have not accepted the current sample agreement." }));
	}, { keys: 2, attempts: 3 });
	assert.equal((await call("fresh")).status, 403);
	assert.equal(hits.length, 1);
	assert.equal(pool.state.sessionBindings.size, 0);
	const inactive = pool.keys.get("k0");
	assert.equal(inactive.disabled, true);
	assert.equal(inactive.lastError, "account_inactive");
	assert.equal(inactive.inflight, 0);
	assert.equal(pool.computeSignal().signal.upstream.groups.p.available_keys, 1);
	reload();
	assert.equal((await call("fresh")).status, 200);
	assert.equal((await call("handoff")).status, 200);
	assert.deepEqual(hits.map(h => h.key), ["Bearer fake0", "Bearer fake1", "Bearer fake1"]);
	config.disabledKeys = [config.keys.shift()];
	reload();
	config.keys.push(config.disabledKeys.pop());
	reload();
	assert.equal(inactive.disabled, false);
	assert.equal(inactive.lastError, "");
});

test("previously bound inactive account returns actionable 403 locally, not a retry loop or replay", async t => {
	const { call, hits } = await fixture(t, (res, _, n) => {
		if (n === 2) return json(res, 403, "Account is inactive");
		json(res);
	}, { keys: 2, attempts: 3 });
	assert.equal((await call("bound")).status, 200);
	assert.equal((await call("bound")).status, 403);
	const denied = await call("bound");
	assert.equal(denied.status, 403);
	assert.equal(JSON.parse(denied.text).error.code, "account_inactive");
	assert.equal(denied.headers.get("retry-after"), null);
	assert.equal(hits.length, 2);
	assert.equal((await call("next")).status, 200);
	assert.notEqual(hits[1].key, hits[2].key);
});

test("daily free quota 429 on unbound session does not replay in-request; next request uses another key", async t => {
	const { call, hits, pool } = await fixture(t, (res, session, index) => {
		if (index === 1) return json(res, 429, "You have used your daily free quota. It resets at midnight Beijing time.");
		json(res);
	}, { limit: 32, keys: 2, attempts: 2 });
	const first = await call("quota-session");
	assert.equal(first.status, 429);
	assert.equal(hits.length, 1);
	assert.equal(pool.state.sessionBindings.size, 0);
	const exhausted = [...pool.keys.values()].find(k => k.exhaustedUntil > Date.now());
	assert.ok(exhausted, "quota-rejected key must be marked exhausted");
	const reset = cstNextMidnightMs(Date.now());
	const row = pool.computeSignal().keys.find(k => k.name === exhausted.name);
	assert.equal(row.quota_reason, "daily_free_quota");
	assert.equal(row.exhausted_until, reset / 1000);
	assert.equal(row.active_sessions, 0);
	assert.equal(row.bound_sessions, 0);
	assert.equal(pool.computeSignal(reset).keys.find(k => k.name === exhausted.name).quota_reason, undefined);
	const second = await call("quota-session");
	assert.equal(second.status, 200);
	assert.equal(hits.length, 2);
	assert.notEqual(hits[0].key, hits[1].key);
	const binding = [...pool.state.sessionBindings.values()][0];
	assert.equal(binding.session, "quota-session");
	assert.equal(pool.keys.get(binding.key).value, hits[1].key.replace(/^Bearer\s+/, ""));
});

test("a 503 backs off per request without blocking new sessions; oversized Retry-After is not shortened", async t => {
	const { call, hits, group } = await fixture(t, (res, id, index) => {
		if (index === 1) return json(res, 503);
		if (id === "long") return json(res, 429, "busy", { "retry-after": "90" });
		json(res);
	}, { attempts: 2 });
	const retry = call("retry");
	await t.waitFor(() => assert.ok(hits.length === 1 && group().inflight === 0));
	const long = await call("long");
	assert.equal(long.status, 429);
	assert.equal(long.headers.get("retry-after"), "90");
	assert.equal(JSON.parse(long.text).error.message, "busy");
	assert.equal((await call("new")).status, 200);
	assert.equal((await retry).status, 200);
	assert.deepEqual(hits.map(h => h.session), ["retry", "long", "new", "retry"]);
	assert.ok(hits[3].time - hits[0].time >= 1990);
});

test("committed SSE truncation cannot replay or block another session", async t => {
	const { call, hits, group, pool } = await fixture(t, (res, id) => {
		if (id !== "stream") return json(res);
		res.writeHead(200, { "content-type": "text/event-stream" });
		res.write('data: {"type":"response.output_text.delta","delta":"hello"}\n\n');
		setTimeout(() => res.destroy(), 50);
	}, { attempts: 2 });
	await assert.rejects(call("stream"));
	assert.equal(pool.keys.get("k0").cooldownUntil, 0);
	assert.equal(group().fail_count, 0);
	assert.equal((await call("next")).status, 200);
	assert.equal(hits.length, 2);
});

for (const [status, message, reason] of [[401, "auth", "disabled"], [402, "payment", "cooldown"], [429, "ExceededBudget", "exhausted"]]) {
	test(`concurrency-only retains ${status} ${reason} and never replays it`, async t => {
		const { call, hits, pool } = await fixture(t, res => json(res, status, message), { attempts: 2 });
		assert.equal((await call("blocked")).status, status);
		assert.equal(pool.keyState(pool.keys.get("k0")), reason);
		assert.equal((await call("blocked")).status, 429);
		assert.equal(hits.length, 1);
	});
}

test("concurrency mode ignores RPM but does not change another group's rate or failure policy", async t => {
	const { pool, config, reload, group } = await fixture(t, res => json(res));
	config.upstreams[0].key_info = true;
	config.upstreams.push({ name: "ordinary", url: "https://example.test", models: ["other"] });
	config.keys.push({ name: "other", value: "dummy", upstream: "ordinary" });
	reload();
	pool.fetchImpl = async () => ({ ok: true, info: { rpm_limit: 1, max_parallel_requests: 2 } });
	await pool.refreshAll();
	const p = pool.keys.get("k0");
	const other = pool.keys.get("other");
	assert.equal(p.rpmLimit, null);
	assert.equal(p.maxParallel, null);
	assert.equal(other.rpmLimit, 1);
	assert.equal(other.maxParallel, 2);
	const route = pool.acquireRoute(new Set(), { model: "other" });
	assert.equal(route.key, other);
	await pool.noteFailure(other, "upstream");
	assert.ok(other.cooldownUntil > Date.now());
	assert.equal(other.rpmTimes.length, 1);
	assert.equal(group().inflight, 0);
	assert.equal(group().fail_count, 0);
});

test("full queue rejects overflow without a pool 429 and stop drains waiters", async t => {
	const { call, group, pool, hits } = await fixture(t, res => json(res));
	const key = pool.acquireKey();
	const waits = [];
	for (let i = 0; i < 256; i++) {
		const route = pool.acquireRoute(new Set(), { model: "test", headers: { "x-session-affinity": "queued" },
			queue: { signal: new AbortController().signal, wait: ready => waits.push(ready) } });
		assert.equal(route, null);
	}
	assert.equal(group().queued, 256);
	assert.equal((await call("overflow")).status, 503);
	assert.equal(hits.length, 0);
	pool.stop();
	assert.ok((await Promise.all(waits)).every(ready => !ready));
	assert.equal(group().queued, 0);
	pool.releaseKey(key);
});

test("removing a busy endpoint cannot reroute its queued session to another group", async t => {
	const { call, hits, config, reload, group, pool } = await fixture(t, res => json(res));
	assert.equal((await call("bound")).status, 200);
	const key = pool.acquireKey();
	const waiting = call("bound");
	await t.waitFor(() => assert.equal(group().queued, 1));
	config.upstreams[0].name = "replacement";
	reload();
	assert.equal((await waiting).status, 503);
	assert.equal(hits.length, 1);
	pool.releaseKey(key);
});

test("reload applies new capacity, accounts for retired in-flight keys and rechecks waiting requests", async t => {
	let held;
	const { call, hits, config, reload, group } = await fixture(t, (res, id) => {
		if (id === "held") held = res;
		else json(res);
	});
	const first = call("held");
	await t.waitFor(() => assert.ok(held));
	const next = call("new");
	await t.waitFor(() => assert.equal(group().queued, 1));
	config.keys[0].value = "replacement";
	reload();
	await t.waitFor(() => assert.equal(group().queued, 1));
	assert.equal(group().inflight, 1);
	config.upstreams[0].concurrency_only_limit = 2;
	assert.deepEqual(reload().changedUpstreams, ["p"]);
	assert.equal((await next).status, 200);
	assert.notEqual(hits[0].key, hits[1].key);
	json(held);
	assert.equal((await first).status, 200);
	assert.equal(group().inflight, 0);
});
