import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { restoreBudgetHolds } from "../src/cli.ts";
import { cstNextMidnightMs } from "../src/core.ts";
import { Pool } from "../src/pool.ts";

// Offline scheduling only. Never send a model request or read production state.
function fixture(t, keys = 1, protocol = "openai-responses") {
	const dir = mkdtempSync(join(tmpdir(), "pool-activity-"));
	const paths = {
		POOL_SIGNAL_STATE_DIR: dir, POOL_SIGNAL_CONFIG: join(dir, "config.json"),
		POOL_SIGNAL_SESSION_KEYS: join(dir, "bindings.json"), POOL_SIGNAL_SESSION_USAGE: join(dir, "usage.json"),
		POOL_SIGNAL_CACHE: join(dir, "buckets.json"),
	};
	const saved = Object.keys(paths).map(k => [k, process.env[k]]);
	Object.assign(process.env, paths);
	t.after(() => {
		for (const [name, value] of saved) {
			if (value === undefined) delete process.env[name];
			else process.env[name] = value;
		}
		rmSync(dir, { recursive: true, force: true });
	});
	let now = Date.parse("2026-01-01T23:58:00+08:00");
	const cfg = {
		upstreams: [{ name: "renamed", url: "https://api.pirten.com/v1", protocol, key_info: false,
			key_binding: "session", concurrency_only_limit: 1, activity_window_s: 60 }],
		keys: Array.from({ length: keys }, (_, i) => ({ name: "k" + i, value: "fake" + i, max_parallel: i ? 32 : 1 })),
		disabledKeys: [{ name: "off", value: "fake-off", max_parallel: 1 }],
	};
	const fresh = () => new Pool(cfg, { now: () => now });
	const pool = fresh();
	const acquire = (id, p = pool) => {
		const headers = { "x-session-affinity": id };
		const route = p.acquireRoute(new Set(), { headers, wire: protocol === "gemini" ? "gemini" : "openai" });
		assert.ok(route);
		const end = p.trackSessionAttempt(route, headers);
		return { route, end, finish(success = true) {
			if (success) p.commitSessionBinding(route, headers);
			end();
			p.releaseKey(route.key, success);
		} };
	};
	return { cfg, fresh, pool, acquire, now: () => now, advance: ms => { now += ms; },
		reload: () => { writeFileSync(paths.POOL_SIGNAL_CONFIG, JSON.stringify(cfg)); pool.reload(); } };
}

for (const protocol of ["openai-responses", "gemini"]) {
	test(protocol + ": legacy numeric key and group caps do not gate, queue or weight official traffic", t => {
		const { pool, acquire, cfg, reload } = fixture(t, 2, protocol);
		const held = Array.from({ length: 35 }, (_, i) => acquire("private-" + i));
		cfg.keys[0].max_parallel = 3;
		reload();
		const status = pool.computeSignal();
		const group = status.signal.upstream.groups.renamed;
		assert.equal(group.inflight, 35);
		assert.equal(group.concurrency_limit, undefined);
		assert.equal(group.queued, undefined);
		assert.equal(group.available_keys, 2);
		assert.ok(status.keys.every(k => k.max_parallel === null));
		assert.deepEqual(status.keys.map(k => k.inflight), [18, 17, 0]);
		assert.doesNotMatch(JSON.stringify(status), /private-|fake/);
		for (const h of held) h.finish();
		const next = acquire("new");
		assert.equal(next.route.key.name, "k1");
		next.finish();
		assert.deepEqual(pool.computeSignal().keys.map(k => k.bound_sessions), [18, 18, 0]);
	});
}

test("simultaneous first attempts for one session share a key but do not commit a failed binding", t => {
	const { pool, acquire } = fixture(t, 2);
	const a = acquire("pending");
	const b = acquire("pending");
	const c = acquire("independent");
	assert.equal(a.route.key, b.route.key);
	assert.notEqual(a.route.key, c.route.key);
	assert.deepEqual(pool.computeSignal().keys.map(k => k.active_sessions), [1, 1, 0]);
	for (const call of [a, b, c]) call.finish(false);
	assert.deepEqual(pool.computeSignal().keys.map(k => k.bound_sessions), [0, 0, 0]);
});

test("idle and previous-day bindings release their load, in-flight and resumed sessions keep affinity", t => {
	const { pool, fresh, acquire, advance, now } = fixture(t, 2);
	const counts = p => p.computeSignal().keys.map(k => k.bound_sessions);
	const session = "private-session";
	acquire(session).finish();
	advance(50_000);
	acquire(session).finish();
	advance(20_000);
	const restart = fresh();
	assert.deepEqual(counts(restart), [1, 0, 0]); // renewed, not the first request's timestamp
	advance(40_000);
	assert.deepEqual(counts(pool), [0, 0, 0]);
	pool.writeSignal();
	const saved = readFileSync(process.env.POOL_SIGNAL_SESSION_KEYS, "utf8");
	assert.deepEqual(JSON.parse(saved).bindings, []);
	assert.ok(!saved.includes(session));
	const a = acquire(session);
	const b = acquire(session);
	assert.equal(a.route.key.name, "k0");
	assert.equal(b.route.key.name, "k0");
	assert.deepEqual(counts(pool), [1, 0, 0]);
	acquire("temporary").finish();
	assert.deepEqual(counts(pool), [1, 1, 0]);
	advance(cstNextMidnightMs(now()) - now());
	assert.deepEqual(counts(pool), [1, 0, 0]);
	advance(80_000);
	assert.deepEqual(counts(pool), [1, 0, 0]);
	a.finish(false);
	b.finish(false);
	assert.deepEqual(counts(pool), [0, 0, 0]);
	const afterIdle = fresh();
	acquire("different", afterIdle).finish(); // a fresh unbound session would now choose k1
	const resumed = acquire(session, afterIdle);
	assert.equal(resumed.route.key.name, "k0");
	resumed.finish();
	assert.deepEqual(counts(fresh()), [2, 0, 0]);
});

test("transient observations survive a fresh snapshot but neither reserve slots nor shadow a daily hold", async t => {
	const { pool, fresh, acquire, advance, now } = fixture(t);
	const fail = async (kind, body) => {
		const { route, end } = acquire("tmp");
		end();
		await pool.noteFailure(route.key, kind, { body, upstream: route.upstream });
	};
	await fail("rpm", "busy");
	const observed = now();
	advance(10_000);
	const resumed = fresh();
	restoreBudgetHolds(resumed, pool.computeSignal(), now());
	const row = resumed.computeSignal().keys[0];
	assert.equal(row.state, "ok");
	assert.equal(row.last_rate_limit_at, observed / 1000);
	assert.equal(row.inflight, 0);
	assert.equal(row.bound_sessions, 0);
	assert.equal(row.exhausted_until, null);
	const success = acquire("ok");
	await fail("budget", "daily free quota exhausted");
	success.finish();
	advance(50_000);
	const held = pool.computeSignal().keys[0];
	assert.equal(held.last_rate_limit_at, null);
	assert.equal(held.quota_reason, "daily_free_quota");
	assert.equal(held.exhausted_until, cstNextMidnightMs(now()) / 1000);
	assert.equal(pool.computeSignal(cstNextMidnightMs(now())).keys[0].quota_reason, undefined);
});
