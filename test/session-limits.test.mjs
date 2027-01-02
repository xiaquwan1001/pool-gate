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
import { allowsNewSession, contextLimitFor, geminiLanes, normalizeUpstreams, sessionLimitsFor } from "../src/upstreams.ts";

const json = (res, status = 200, body = { ok: true }, headers = {}) => {
	res.writeHead(status, { "content-type": "application/json", ...headers });
	res.end(JSON.stringify(body));
};

test("official Pirten session limits and Gemini new-session gate are conservative and overridable", () => {
	const [gpt, gem, local] = normalizeUpstreams([
		{ name: "gpt", url: "https://api.pirten.com/v1", key_info: false, key_binding: "session", models: ["gpt"] },
		{ name: "gem", url: "https://api.pirten.com/v1beta", protocol: "gemini", models: ["gem"] },
		{ name: "local", url: "http://127.0.0.1:1", protocol: "gemini", models: ["local"] },
	]);
	assert.deepEqual(sessionLimitsFor(gpt), { maxTurns: 100, maxCalls: 100 });
	const stale = { ...gpt, maxContextTokens: 400000, maxConversationTurns: 130, session_limits: { maxTurns: 130, maxCalls: 140 } };
	assert.deepEqual(sessionLimitsFor(stale), { maxTurns: 100, maxCalls: 100 });
	assert.deepEqual(sessionLimitsFor({ ...stale, session_limits: false }), { maxTurns: 100, maxCalls: 100 });
	assert.equal(contextLimitFor(stale), 250000);
	assert.equal(contextLimitFor({ ...gpt, maxContextTokens: 120000 }), 120000);
	assert.deepEqual(sessionLimitsFor({ ...gpt, maxConversationTurns: 70 }), { maxTurns: 70, maxCalls: 100 });
	assert.deepEqual(sessionLimitsFor(gem), { maxTurns: 140, maxCalls: 140 });
	assert.equal(allowsNewSession(gpt), true);
	assert.equal(contextLimitFor(gpt), 250000);
	assert.equal(contextLimitFor(gem), 1000000);
	assert.equal(gem.concurrency_only_limit, 1);
	const [promoted] = normalizeUpstreams([{ name: "gem", url: gem.url, protocol: "gemini" }], undefined,
		[{ upstream: "gem", pirten_gemini: { judged: 3, pass_rate: 90 } }]);
	assert.equal(promoted.concurrency_only_limit, 2);
	assert.equal(allowsNewSession(gem, { gpt_tier: "other" }), false);
	assert.equal(allowsNewSession(gem, { gpt_tier: "S" }), true);
	assert.equal(allowsNewSession(gem, { gpt_tier: "A" }), true);
	assert.equal(sessionLimitsFor({ ...gem, session_limits: false }).maxCalls, 140);
	assert.equal(allowsNewSession({ ...gem, new_session_allowed: true }), true);
	assert.equal(sessionLimitsFor({ ...local }), undefined);
	const [custom] = normalizeUpstreams([{ ...gpt, session_limits: { maxTurns: 2, maxCalls: 3 } }]);
	assert.deepEqual(sessionLimitsFor(custom), { maxTurns: 2, maxCalls: 3 });
	for (const bad of [{ maxTurns: 0, maxCalls: 1 }, { maxTurns: 1 }, { maxTurns: 1, maxCalls: 1, extra: 1 }]) {
		assert.throws(() => validateConfigObject({ upstreams: [{ ...gpt, session_limits: bad }] }), /session_limits/);
		assert.throws(() => normalizeUpstreams([{ ...gpt, session_limits: bad }]), /session_limits/);
	}
	assert.throws(() => validateConfigObject({ upstreams: [{ ...gpt, new_session_allowed: "yes" }] }), /new_session_allowed/);
});

async function fixture(t, { serve, upstream = {}, max_attempts = 1, keys = 1, limit = undefined } = {}) {
	const dir = mkdtempSync(join(tmpdir(), "pool-session-limit-"));
	const paths = { POOL_SIGNAL_STATE_DIR: dir, POOL_SIGNAL_CONFIG: join(dir, "cfg.json"),
		POOL_SIGNAL_SESSION_KEYS: join(dir, "bindings.json"), POOL_SIGNAL_SESSION_USAGE: join(dir, "usage.json"),
		POOL_SIGNAL_CACHE: join(dir, "cache.json") };
	const previous = Object.keys(paths).map(k => [k, process.env[k]]);
	Object.assign(process.env, paths);
	const hits = [];
	const mock = http.createServer((req, res) => {
		let body = "";
		req.on("data", chunk => { body += chunk; });
		req.once("end", () => {
			const session = req.headers["x-session-affinity"];
			hits.push({ session, url: req.url });
			serve(req, res, session, hits.length, body);
		});
	});
	mock.listen(0, "127.0.0.1");
	await once(mock, "listening");
	const config = {
		upstreams: [{ name: "p", url: `http://127.0.0.1:${mock.address().port}`, key_info: false,
			key_binding: "session", models: ["test"], ...(limit ? { concurrency_only_limit: limit } : {}), ...upstream }],
		keys: Array.from({ length: keys }, (_, i) => ({ name: `k${i}`, value: `fake${i}` })),
		max_attempts, timeout_s: 5,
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
	const call = async (id, { gemini = false, headers = {}, contents = [] } = {}) => {
		const url = `http://127.0.0.1:${gateway.server.address().port}` +
			(gemini ? "/v1beta/models/test:generateContent" : "/v1/responses");
		const res = await fetch(url, {
			method: "POST", headers: { "content-type": "application/json", "x-session-affinity": id, ...headers }, signal: AbortSignal.timeout(6000),
			body: JSON.stringify(gemini ? { contents } : { model: "test", input: id }),
		});
		return { status: res.status, headers: res.headers, text: await res.text() };
	};
	return { pool, call, hits, config, reload: () => { save(); return pool.reload(); }, paths };
}

test("Gemini verdicts: promotion, either rate, streak and hard violation; no GPT coupling", () => {
	for (const [judged, pass_rate, amount_pass_rate, expected] of [[0, 100, 100, 1], [2, 100, 100, 1],
		[3, 89, 100, 1], [3, 90, 5, 2], [4, 20, 50, 1], [5, 85, 85, 1], [5, 90, 85, 2],
		[5, 84.99, 99, 0], [5, 100, 84.99, 0]]) {
		assert.equal(geminiLanes({ judged, pass_rate, amount_pass_rate }), expected);
	}
	for (const stop of [{ consecutive_losses: 2 }, { hard_violation: true }]) {
		assert.equal(geminiLanes({ ...stop, judged: 3, pass_rate: 100 }), 0);
	}
	for (const bad of [{ pass_rate: 101 }, { judged: -1 }, { gpt_tier: true }, { hard_violation: 1 }, { wrong: 1 }]) {
		assert.throws(() => validateConfigObject({ keys: [{ pirten_gemini: bad }] }), /pirten_gemini/);
	}
});

test("local Pi meter is private; checks resumed sessions before consuming calls", async t => {
	const { call, hits } = await fixture(t, { upstream: { maxContextTokens: 250000, maxConversationTurns: 100,
		session_limits: { maxTurns: 100, maxCalls: 100 } }, serve(req, res) {
		assert.equal(req.headers["x-pool-context-tokens"], undefined);
		assert.equal(req.headers["x-pool-prior-turns"], undefined);
		json(res, 200, {}, { "x-pool-session-calls": "999" });
	} });
	const ask = (tokens, turns) => call("resume", { headers: { "x-pool-context-tokens": tokens, "x-pool-prior-turns": turns } });
	assert.equal((await ask(250001, 5)).headers.get("x-pool-error"), "context_limit");
	assert.equal((await ask(250000, 100)).headers.get("x-pool-error"), "conversation_limit");
	assert.equal((await ask(250000, 99)).headers.get("x-pool-session-calls"), "100");
	assert.equal((await call("resume")).status, 400);
	assert.equal(hits.length, 1);
});

test("older native Gemini sessions seed usage from model turns, not parts or tool results", async t => {
	const { call, hits } = await fixture(t, { upstream: { protocol: "gemini", session_limits: { maxTurns: 2, maxCalls: 3 } }, serve: (_, res) => json(res) });
	const model = { role: "model", parts: [{ text: "a" }, { text: "b" }] };
	const response = await call("old", { gemini: true, contents: [model, { role: "user", parts: [] }] });
	assert.equal(response.headers.get("x-pool-session-calls"), "2");
	assert.equal((await call("old", { gemini: true })).status, 400);
	assert.equal((await call("full", { gemini: true, contents: [model, model] })).status, 400);
	assert.equal(hits.length, 1);
});

test("parallel request cannot spend the last remaining turn twice", async t => {
	const held = [];
	const { call, hits } = await fixture(t, { upstream: { session_limits: { maxTurns: 1, maxCalls: 3 } }, serve: (_, res) => held.push(res) });
	const last = call("one");
	await t.waitFor(() => assert.equal(held.length, 1));
	assert.equal((await call("one")).status, 400);
	json(held[0]);
	assert.equal((await last).status, 200);
	assert.equal(hits.length, 1);
});

test("per-key downgrade only blocks new sessions, circuit stops both and recovers on verdict update", async t => {
	const { call, hits, config, reload, pool } = await fixture(t, { upstream: { protocol: "gemini" }, limit: 2, serve: (_, res) => json(res) });
	const ask = id => call(id, { gemini: true });
	config.keys[0].pirten_gemini = { gpt_tier: "S" };
	reload();
	assert.equal(pool.keys.get("k0").maxParallel, 1);
	assert.equal((await ask("old")).status, 200);
	config.keys[0].pirten_gemini = { gpt_tier: "other", judged: 3, pass_rate: 90 };
	reload();
	assert.equal(pool.keys.get("k0").maxParallel, 2);
	assert.equal((await ask("new")).status, 403);
	assert.equal((await ask("old")).status, 200);
	config.keys[0].pirten_gemini.hard_violation = true;
	reload();
	assert.equal(pool.keys.get("k0").maxParallel, 0);
	assert.equal(pool.computeSignal().signal.upstream.groups.p.concurrency_limit, 0);
	assert.equal((await ask("old")).status, 403);
	assert.equal((await ask("new")).status, 403);
	assert.equal(hits.length, 2);
	config.keys[0].pirten_gemini = { gpt_tier: "A" };
	reload();
	assert.equal((await ask("old")).status, 200);
});

test("gateway enforces turns and calls per session, persists them, and leaves other sessions usable", async t => {
	const { call, hits } = await fixture(t, {
		upstream: { session_limits: { maxTurns: 2, maxCalls: 3 } },
		serve: (_req, res) => json(res),
	});
	assert.equal((await call("s1")).status, 200);
	assert.equal((await call("s1")).status, 200);
	const overTurns = await call("s1");
	assert.equal(overTurns.status, 400);
	assert.equal(overTurns.headers.get("x-pool-error"), "conversation_limit");
	assert.equal(hits.length, 2);
	const fresh = new Pool(loadConfig());
	t.after(() => fresh.stop());
	let limited = false;
	assert.equal(fresh.acquireRoute(new Set(), { model: "test", headers: { "x-session-affinity": "s1" },
		onSessionLimit: () => { limited = true; } }), null);
	assert.equal(limited, true);
	assert.equal((await call("s2")).status, 200);
	assert.equal((await call("s2")).status, 200);
	assert.equal((await call("s2")).headers.get("x-pool-error"), "conversation_limit");
});

test("gateway counts failed upstream attempts as calls and rejects the next request", async t => {
	const { call, hits } = await fixture(t, {
		limit: 1, upstream: { session_limits: { maxTurns: 5, maxCalls: 2 } },
		serve: (_req, res) => json(res, 500, { error: { message: "boom" } }),
	});
	assert.equal((await call("s1")).status, 500);
	assert.equal((await call("s1")).status, 500);
	const limited = await call("s1");
	assert.equal(limited.status, 400);
	assert.equal(limited.headers.get("x-pool-error"), "conversation_limit");
	assert.equal(hits.length, 2);
});

test("new-session policy blocks only unbound Gemini sessions; existing bound sessions continue", async t => {
	const { call, reload, config } = await fixture(t, {
		upstream: { protocol: "gemini", new_session_allowed: true, session_limits: false },
		serve: (_req, res) => json(res),
	});
	assert.equal((await call("old", { gemini: true })).status, 200);
	config.upstreams[0].new_session_allowed = false;
	reload();
	assert.equal((await call("old", { gemini: true })).status, 200);
	const denied = await call("new", { gemini: true });
	assert.equal(denied.status, 403);
	assert.match(denied.text, /new_session_not_allowed/);
});

test("new Gemini session returns upstream 429 once instead of retrying inside the request", async t => {
	const { call, hits } = await fixture(t, {
		upstream: { protocol: "gemini", new_session_allowed: true, session_limits: false },
		max_attempts: 4,
		serve: (_req, res) => json(res, 429, { error: { message: "busy" } }, { "retry-after": "7" }),
	});
	const res = await call("new", { gemini: true });
	assert.equal(res.status, 429);
	assert.equal(res.headers.get("retry-after"), "7");
	assert.equal(hits.length, 1);
});

test("tier rejection must not disable the key for continuations", async t => {
	const { call, pool } = await fixture(t, { upstream: { protocol: "gemini", new_session_allowed: true },
		serve: (_, res, id) => id === "old" ? json(res) : json(res, 403, { error: { message: "GPT S/A tier required" } }) });
	await call("old", { gemini: true });
	const denied = await call("new", { gemini: true });
	assert.equal(denied.headers.get("x-pool-error"), "gemini_new_session_requires_tier");
	assert.equal(pool.keys.get("k0").disabled, false);
	assert.equal((await call("old", { gemini: true })).status, 200);
});

test("bounded queue wakes continuation sessions before queued new sessions", async t => {
	const held = [];
	const { call, hits, pool } = await fixture(t, {
		upstream: { protocol: "gemini", new_session_allowed: true, session_limits: false },
		limit: 1,
		serve: (req, res, session, _n, body) => {
			if (session === "hold") held.push(res);
			else json(res);
		},
	});
	assert.equal((await call("old", { gemini: true })).status, 200);
	const hold = call("hold", { gemini: true });
	await t.waitFor(() => assert.equal(held.length, 1));
	const queued = () => pool.computeSignal().signal.upstream.groups.p.queued;
	const fresh = call("new", { gemini: true });
	await t.waitFor(() => assert.equal(queued(), 1));
	const continuation = call("old", { gemini: true });
	await t.waitFor(() => assert.equal(queued(), 2));
	json(held.shift());
	await Promise.all([hold, continuation, fresh]);
	assert.deepEqual(hits.map(h => h.session), ["old", "hold", "old", "new"]);
});
