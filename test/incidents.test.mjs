import assert from "node:assert/strict";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { incidentRecorder, readIncidents, summarize } from "../src/incidents.ts";
import { idle, sync } from "../scripts/triage.mjs";

function fixture(t) {
	const root = mkdtempSync(join(tmpdir(), "pool-incidents-"));
	t.after(() => rmSync(root, { recursive: true, force: true }));
	const dir = join(root, "incidents");
	return { dir, file: join(dir, "types.json"), ...incidentRecorder(dir) };
}

const account = { code: "permission_error", message: "You have not accepted the current sample agreement." };

test("incident types: opt-in, bounded, no raw errors, semantic distinction even at identical status/code", t => {
	const { dir, file, record, flush } = fixture(t);
	const tag = `tag-${Math.random()}`;
	const first = summarize("http", 403, "request", { ...account, message: account.message + tag, metadata: { message: "balance" } }, false, false, "pirten");
	assert.deepEqual(first.hints, ["permission_error", "not", "accepted", "current", "agreement"]);
	record(first); flush();
	assert.throws(() => statSync(file), { code: "ENOENT" });
	mkdirSync(dir); chmodSync(dir, 0o755);
	record(first); flush();
	assert.throws(() => statSync(file), { code: "ENOENT" });
	chmodSync(dir, 0o700);
	record(first); flush();
	record(summarize("http", 403, "request", account, false, false, "pirten"));
	record(summarize("http", 403, "request", { ...account, message: "unsupported client" }, false, false, "pirten"));
	record(summarize("sse", 200, "credential_risk", account, false, false, "pirten"));
	record(summarize("sse", 200, tag, { code: tag, input: "balance" }, false, false, "pirten"));
	flush();
	assert.equal(statSync(file).mode & 0o777, 0o600);
	assert.ok(!readFileSync(file, "utf8").includes(tag));
	const rows = readIncidents(dir);
	assert.equal(rows.length, 4);
	assert.equal(rows.find(r => r.hints.includes("agreement")).count, 2);
	assert.ok(rows.every(r => r.upstream === "pirten"));
	record(summarize("http", 403, "request", account, false, false, "default"));
	flush();
	assert.equal(readIncidents(dir).length, 5);
	record(summarize("http", 403, "request", account, false, false, "pirten"));
	record(summarize("http", 403, "request", { ...account, message: "unsupported client" }, false, false, "pirten"));
	record(summarize("sse", 200, "credential_risk", account, false, false, "pirten"));
	record(summarize("sse", 200, tag, { code: tag, input: "balance" }, false, false, "pirten"));
	flush();
	assert.equal(readIncidents(dir).length, 5);
	assert.deepEqual(rows.filter(r => r.phase === "sse").map(r => r.hints), [[], []]);
	assert.deepEqual(readIncidents(dir, Date.now() + 8 * 86400000), []);
	writeFileSync(file, JSON.stringify([{ ...rows[0], hints: [tag] }]));
	assert.deepEqual(readIncidents(dir), []);
	for (let i = 400; i < 600; i++) record(summarize("http", i, "request", null));
	flush();
	assert.equal(readIncidents(dir).length, 128);
});

test("triage requires fresh, healthy, idle groups and no waiters", () => {
	const now = Date.now();
	const g = { inflight: 0, queued: 0, available_keys: 1, status: "healthy" };
	const s = { schema: "pool-signal/1", state: "healthy", ts: now / 1000, signal: { upstream: { inflight: 0, groups: { a: g } } } };
	assert.ok(idle(s, now));
	assert.ok(!idle(null, now));
	assert.ok(!idle(s, now + 15_000));
	assert.ok(!idle({ ...s, state: "flaky" }, now));
	for (const change of [{ queued: 1 }, { inflight: 1 }, { available_keys: 0 }, { status: "degraded" }]) {
		s.signal.upstream.groups.a = { ...g, ...change };
		assert.ok(!idle(s, now));
	}
});

test("triage: one draft per type, busy deferral, explicit one-at-a-time dispatch, no unrelated task or retry", t => {
	const { dir, record, flush } = fixture(t);
	mkdirSync(dir, { mode: 0o700 });
	record(summarize("http", 403, "account_inactive", account));
	record(summarize("sse", 200, "upstream_stream_error", null, false, true));
	flush();
	const rows = readIncidents(dir);
	const tasks = [];
	const config = { auto_dispatch: 0, enabled: 1 };
	const model = "sample/reviewer";
	let calls = 0;
	function run(action, ...args) {
		const value = flag => args[args.indexOf(flag) + 1];
		if (action === "config") return { config };
		if (action === "list") return { tasks: [...tasks] };
		if (action === "create") {
			assert.ok(args.includes("--draft"));
			assert.equal(value("--max-attempts"), "1");
			const task = { id: `t${tasks.length}`, state: "new", title: args[0], spec: value("--spec"), acceptance: value("--acceptance"),
				cwd: value("--cwd"), role: value("--role"), idem_key: value("--key"), attempt: 0,
				max_attempts: 1, locks: [{ resource: value("--lock"), amount: 1 }] };
			tasks.push(task);
			return { task };
		}
		if (action === "promote") { tasks.find(t => t.id === args[0]).state = "todo"; return {}; }
		assert.equal(action, "dispatch");
		assert.equal(value("--transport"), "headless");
		assert.equal(value("--model"), model);
		assert.equal(value("--limit"), "1");
		const task = tasks.find(t => t.state === "todo");
		Object.assign(task, { state: "doing", attempt: 1 });
		calls++;
		return { dispatched: [task] };
	}
	const opts = { run, model, canDispatch: () => true };
	assert.deepEqual(sync(rows, { run }), { created: 2, dispatched: 0 });
	assert.deepEqual(sync(rows, { run, model }), { created: 0, dispatched: 0 });
	assert.ok(tasks.every(t => t.state === "new"));
	// Changing the brief must not implicitly authorize an earlier or edited task.
	const original = tasks.map(t => t.acceptance);
	for (const task of tasks) task.acceptance = "edited";
	assert.deepEqual(sync(rows, opts), { created: 0, dispatched: 0 });
	assert.ok(tasks.every(t => t.state === "new" && t.acceptance === "edited"));
	tasks.forEach((t, i) => { t.acceptance = original[i]; });
	assert.equal(sync(rows, opts).dispatched, 1);
	assert.equal(sync(rows, opts).dispatched, 0);
	tasks[0].state = "failed";
	tasks.push({ state: "todo" });
	assert.equal(sync(rows, opts).dispatched, 0);
	tasks.pop();
	assert.equal(sync(rows, opts).dispatched, 1);
	assert.equal(calls, 2);
	config.auto_dispatch = 1;
	assert.throws(() => sync(rows, opts));
});

test("triage: a healthy explicit reviewer can examine past errors from its own upstream", t => {
	const { dir, record, flush } = fixture(t);
	mkdirSync(dir, { mode: 0o700 });
	record(summarize("http", 429, "budget", { code: "rate_limit_error", message: "Your rolling allowance is too low." }, false, false, "pirten"));
	flush();
	const rows = readIncidents(dir);
	assert.equal(rows[0].upstream, "pirten");
	assert.ok(rows[0].hints.includes("rolling") && rows[0].hints.includes("allowance"));
	const tasks = [];
	const created = [];
	function run(action, ...args) {
		const value = flag => args[args.indexOf(flag) + 1];
		if (action === "config") return { config: { auto_dispatch: 0, enabled: 1 } };
		if (action === "list") return { tasks: [...tasks] };
		if (action === "create") {
			const task = { id: `t${tasks.length}`, state: "new", title: args[0], spec: value("--spec"), acceptance: value("--acceptance"),
				cwd: value("--cwd"), role: value("--role"), idem_key: value("--key"), attempt: 0,
				max_attempts: 1, locks: [{ resource: value("--lock"), amount: 1 }] };
			tasks.push(task);
			return { task };
		}
		if (action === "promote") { tasks.find(t => t.id === args[0]).state = "todo"; return {}; }
		assert.equal(action, "dispatch");
		created.push(value("--model"));
		const task = tasks.find(t => t.state === "todo");
		Object.assign(task, { state: "doing", attempt: 1 });
		return { dispatched: [task] };
	}
	const model = "custom.ustc-pool/gpt-6.3-astra";
	const prev = process.env.POOL_SIGNAL_CONFIG;
	process.env.POOL_SIGNAL_CONFIG = join(dir, "config.json");
	t.after(() => {
		if (prev === undefined) delete process.env.POOL_SIGNAL_CONFIG;
		else process.env.POOL_SIGNAL_CONFIG = prev;
	});
	writeFileSync(process.env.POOL_SIGNAL_CONFIG, JSON.stringify({ upstreams: [{ name: "pirten", models: ["gpt-6.3-astra"] }] }));
	assert.deepEqual(sync(rows, { run, model }), { created: 1, dispatched: 0 });
	assert.equal(tasks[0].state, "new");
	assert.deepEqual(sync(rows, { run, model, canDispatch: () => true }), { created: 0, dispatched: 1 });
	assert.equal(tasks[0].state, "doing");
	assert.deepEqual(created, [model]);
	assert.match(tasks[0].title, /@pirten/);
	assert.match(tasks[0].spec, /rolling.*allowance/);
	assert.doesNotMatch(tasks[0].spec, /不得使用该上游|次工具调用/);
});
