import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, utimesSync, writeFileSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { cstNextMidnightMs, isoFromMs, SCHEMA } from "../src/core.ts";

const run = promisify(execFile);
const bin = fileURLToPath(new URL("../bin/pool-gate.mjs", import.meta.url));

async function fixture(t, overrides = {}) {
	const dir = mkdtempSync(join(tmpdir(), "pool-local-budget-"));
	const env = { HOME: dir, PATH: dir, POOL_SIGNAL_CONFIG: join(dir, "config.json"), POOL_SIGNAL_STATE_DIR: dir };
	const save = (path, value) => writeFileSync(path, JSON.stringify(value), { mode: 0o600 });
	const calls = [];
	let live;
	const server = http.createServer((req, res) => {
		calls.push([req.url, !!req.headers.authorization]);
		res.setHeader("content-type", "application/json");
		if (req.url === "/pool/status" && live) return res.end(JSON.stringify(live));
		if (req.url === "/remote/key/info") return res.end(JSON.stringify({ info: { max_budget: 80, spend: 4 } }));
		res.writeHead(503).end();
	});
	server.listen(0, "127.0.0.1");
	await once(server, "listening");
	t.after(() => { server.close(); rmSync(dir, { recursive: true, force: true }); });
	const listen = `127.0.0.1:${server.address().port}`;
	const cfg = {
		listen,
		upstreams: [
			{ name: "default", url: `http://${listen}/remote` },
			{ name: "p", url: `http://${listen}/local`, key_info: false, local_budget: true,
				key_binding: "session", concurrency_only_limit: 4, ...overrides },
		],
		keys: [
			{ name: "r", value: "fake-remote" },
			{ name: "one", value: "$ABSENT_FOR_LOCAL", upstream: "p", max_parallel: 3 },
			{ name: "two", value: "fake-local", group: "p" },
		],
		disabledKeys: [{ name: "off", value: "fake-disabled", upstream: "p" }],
	};
	save(env.POOL_SIGNAL_CONFIG, cfg);
	const now = Date.now();
	const reset = cstNextMidnightMs(now);
	const snapshot = {
		schema: SCHEMA, ts: Math.floor(now / 1000),
		signal: { upstream: { groups: { p: { inflight: 2, concurrency_limit: 4, queued: 1 } } } },
		keys: [
			{ name: "one", upstream: "p", inflight: 2, active_sessions: 1, bound_sessions: 7, last_error: "private-detail" },
			{ name: "two", upstream: "p", inflight: 0, active_sessions: 0, bound_sessions: 2,
				exhausted_until: reset / 1000, quota_reason: "daily_free_quota", info_error: "private-detail" },
		],
	};
	const budget = async (...args) => {
		const { stdout, stderr } = await run(process.execPath, [bin, ...args], { env, cwd: dir, timeout: 5000 });
		assert.doesNotMatch(stdout + stderr, /fake-|private-|ABSENT_FOR_LOCAL/);
		return stdout;
	};
	return {
		budget, calls, reset, snapshot, configPath: env.POOL_SIGNAL_CONFIG,
		json: async () => JSON.parse(await budget("budget", "--group=p", "--json")),
		live: data => { live = data; },
		file: data => save(join(dir, "signal.json"), data),
		bindings: data => save(join(dir, "session-keys.json"), { version: 1, bindings: data }),
	};
}

test("budget --group reads only loopback counts; mixed view keeps remote windows", async t => {
	const f = await fixture(t);
	f.file({ ...f.snapshot, keys: [] });
	f.live(f.snapshot);
	const [one, two, off] = await f.json();
	assert.equal(one.source, "live");
	assert.equal(one.quota_state, "unknown");
	assert.deepEqual([one.inflight, one.max_parallel, one.active_sessions, one.bound_sessions], [2, 3, 1, 7]);
	assert.deepEqual([one.group_inflight, one.concurrency_limit, one.queued], [2, 4, 1]);
	assert.equal(two.quota_state, "exhausted");
	assert.equal(two.quota_reason, "daily_free_quota");
	assert.equal(two.exhausted_until, isoFromMs(f.reset));
	assert.equal(two.h24.spend, null);
	assert.equal(two.h24.limit, null);
	assert.equal(off.quota_state, "disabled");
	const text = await f.budget("budget", "--group", "p");
	assert.match(text, /\[p · 本地实时\] 1\/2 把已耗尽，组并发 2\/4，排队 1/);
	assert.match(text, /one\s+未见耗尽\s+2\/3\s+1\s+7/);
	assert.match(text, /two\s+已耗尽.*今日免费额度耗尽，预计至 .* 00:00 CST/);
	assert.doesNotMatch(text, /3h|不提供额度查询/);
	assert.deepEqual(f.calls, [["/pool/status", false], ["/pool/status", false]]);
	const mixed = await f.budget();
	assert.match(mixed, /\[default\] 0\/1 把已耗尽/);
	assert.match(mixed, /4\.00\/80\.0/);
	assert.match(mixed, /\[p · 本地实时\]/);
	assert.deepEqual(f.calls.slice(2), [["/remote/key/info", true], ["/pool/status", false]]);
});

test("official budget shows recent observations and opt-in local bindings, not old caps or total counts", async t => {
	const f = await fixture(t, { url: "https://api.pirten.com/v1", activity_window_s: 300 });
	const { snapshot } = f;
	const { ts } = snapshot;
	f.bindings([
		{ upstream: "p", key: "one", session: "active-id", at: Date.now() },
		{ upstream: "p", key: "one", session: "private-old", at: (ts - 400) * 1000 },
		{ upstream: "another", key: "one", session: "private-other", at: Date.now() },
	]);
	Object.assign(snapshot.keys[0], { last_rate_limit_at: ts - 12, last_stream_interruption_at: ts - 5 });
	Object.assign(snapshot.keys[1], { last_rate_limit_at: ts + 600, last_stream_interruption_at: ts - 301 });
	f.live(snapshot);
	const [one, two] = await f.json();
	assert.equal(one.max_parallel, null);
	assert.equal(one.concurrency_limit, null);
	assert.equal(one.queued, null);
	assert.equal(one.bound_sessions, 1);
	assert.equal(one.local_session_ids, undefined);
	assert.equal(one.last_rate_limit_at, isoFromMs((ts - 12) * 1000));
	assert.equal(one.last_stream_interruption_at, isoFromMs((ts - 5) * 1000));
	assert.equal(two.last_rate_limit_at, null);
	assert.equal(two.last_stream_interruption_at, null);
	const text = await f.budget("--group=p");
	assert.doesNotMatch(text, /上限|排队|active-id|已绑会话|2\/3/);
	assert.match(text, /活跃绑定/);
	assert.match(text, /one.*限流 .*断流 /);
	const [details] = JSON.parse(await f.budget("--group=p", "--sessions", "--json"));
	assert.deepEqual(details.local_session_ids, ["active-id"]);
	assert.deepEqual(f.calls, Array(3).fill(["/pool/status", false]));
});

test("older gateway snapshot: count unique persisted bindings, not active sessions or concurrent rejections", async t => {
	const f = await fixture(t);
	const { snapshot } = f;
	f.bindings([
		{ upstream: "p", key: "one", session: "private-old" },
		{ upstream: "p", key: "one", session: "private-old" },
		{ upstream: "default", key: "one", session: "private-other" },
		{ upstream: "p", key: "one", session: "private-second" },
	]);
	f.live({ ...snapshot, keys: snapshot.keys.map(k => ({ ...k, upstream: "other" })) });
	f.file({ ...snapshot, keys: [
		{ name: "one", upstream: "p", inflight: 1, state: "parallel", last_error: "concurrency" },
		{ name: "two", upstream: "p", inflight: 0, exhausted_until: f.reset / 1000, quota_reason: "private-detail" },
	] });
	const [one, two] = await f.json();
	assert.equal(one.source, "snapshot");
	assert.equal(one.sampled_at, isoFromMs(snapshot.ts * 1000));
	assert.equal(one.quota_state, "unknown");
	assert.equal(one.bound_sessions, 2);
	assert.equal(one.active_sessions, null);
	assert.equal(one.inflight, 1);
	assert.equal(two.quota_reason, "budget");
	assert.equal(two.quota_state, "exhausted");
	assert.equal(two.bound_sessions, 0);
	const text = await f.budget("--group=p");
	assert.match(text, /本地快照/);
	assert.doesNotMatch(text, /今日免费额度耗尽/);
});

test("bad group or malformed config never falls through to a remote query or prints config excerpts", async t => {
	const f = await fixture(t);
	await assert.rejects(f.budget("budget", "--group"), { code: 2 });
	await assert.rejects(f.budget("budget", "--group", "missing"), { code: 2 });
	writeFileSync(f.configPath, '{"keys": [private-detail]}');
	await assert.rejects(f.json(), error => error.code === 1 && !/private-detail/.test(error.stderr));
	assert.deepEqual(f.calls, []);
});

test("stale, pre-config or unrelated signals cannot assert quota or zero load; midnight ends the hold", async t => {
	const f = await fixture(t);
	const { snapshot } = f;
	for (const invalid of [
		{ ...snapshot, ts: snapshot.ts - 100 }, { ...snapshot, ts: snapshot.ts + 60 },
		{ ...snapshot, keys: snapshot.keys.map(k => ({ ...k, upstream: "other" })) },
		{ ...snapshot, schema: "unrelated" },
	]) {
		f.file(invalid);
		const [, two] = await f.json();
		assert.equal(two.source, "unavailable");
		assert.equal(two.quota_state, "unknown");
		assert.equal(two.inflight, null);
		assert.equal(two.group_inflight, null);
		assert.equal(two.active_sessions, null);
		assert.equal(two.quota_reason, null);
	}
	f.file({ ...snapshot, keys: snapshot.keys.map(k => ({ ...k, exhausted_until: snapshot.ts - 1 })) });
	const [, expired] = await f.json();
	assert.equal(expired.source, "snapshot");
	assert.equal(expired.quota_state, "unknown");
	assert.equal(expired.quota_reason, null);
	f.file(snapshot);
	utimesSync(f.configPath, snapshot.ts, snapshot.ts + 2);
	const text = await f.budget("--group=p");
	assert.match(text, /本地状态不可用.*额度未确认/);
	assert.doesNotMatch(text, /今日免费额度耗尽|未见耗尽|0\/2 把已耗尽/);
});
