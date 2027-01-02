import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { gzipSync } from "node:zlib";
import { Pool } from "../src/pool.ts";
import { normalizeUpstreams } from "../src/upstreams.ts";
import { createGatewayServer } from "../src/server.ts";
import { MAX_BUFFER_BYTES } from "../src/response-stream.ts";
import { poolError } from "../src/upstream-error.ts";

const marker = () => `invalid fixture ${Math.random()}`;
const event = (obj, name = "") => (name ? `event: ${name}\r\n` : "") + `data: ${JSON.stringify(obj)}\r\n\r\n`;
const chat = "/v1/chat/completions";
const responses = "/v1/responses";
const delta = event({ choices: [{ delta: { content: "hi" } }] });
const tool = event({ choices: [{ delta: { tool_calls: [{ index: 0, function: { name: "sample", arguments: "{}" } }] } }] });
const done = "data: [DONE]\r\n\r\n";
const start = (res) => res.writeHead(200, { "Content-Type": "text/event-stream" });
const json = (res, status, body) => {
	res.writeHead(status, { "Content-Type": "application/json" });
	res.end(JSON.stringify(body));
};

async function fixture(t, serve, { retry = "rotate", buffer = false, convert = false, single = false, policy, idle = 1, hook, onIncident } = {}) {
	const dir = mkdtempSync(join(tmpdir(), "pool-stream-"));
	for (const [k, v] of Object.entries({ POOL_SIGNAL_STATE_DIR: dir, POOL_SIGNAL_CACHE: join(dir, "cache"), POOL_SIGNAL_CONFIG: join(dir, "config") })) {
		const prev = process.env[k];
		process.env[k] = v;
		t.after(() => { if (prev === undefined) delete process.env[k]; else process.env[k] = prev; });
	}
	const stats = { upstream: 0, client: 0, tools: 0, releases: 0, failures: 0 };
	const server = http.createServer((req, res) => {
		req.resume();
		req.once("end", () => {
			Promise.resolve(serve(res, ++stats.upstream)).catch(() => res.destroy());
		});
	});
	server.listen(0, "127.0.0.1");
	await once(server, "listening");
	const names = single ? ["primary"] : ["primary", "secondary"];
	const pool = new Pool({
		upstreams: names.map((name) => ({
			name, url: `http://127.0.0.1:${server.address().port}/${name}`, key_info: false,
			protocol: convert ? "openai-responses" : "openai-chat", stream_buffer: buffer, retry_policy: retry,
		})),
		keys: names.map((name) => ({ name, upstream: name, value: marker() })),
		disabledKeys: [], max_attempts: 2, timeout_s: 3, first_byte_timeout_s: 1, stream_idle_timeout_s: idle,
	}, { policy });
	const release = pool.releaseKey.bind(pool);
	pool.releaseKey = (...args) => { stats.releases++; return release(...args); };
	const fail = pool.noteFailure.bind(pool);
	pool.noteFailure = (...args) => { stats.failures++; return fail(...args); };
	const gateway = createGatewayServer(pool, { transformResponse: hook, onIncident });
	gateway.server.listen(0, "127.0.0.1");
	await once(gateway.server, "listening");
	t.after(async () => {
		await gateway.close(0);
		server.closeAllConnections();
		await new Promise((resolve) => server.close(resolve));
		pool.stop();
		rmSync(dir, { recursive: true, force: true });
	});
	const call = ({ path = chat, stream = true, signal, onData, tools } = {}) => new Promise((resolve) => {
		stats.client++;
		let tail = "";
		const req = http.request({
			hostname: "127.0.0.1", port: gateway.server.address().port, method: "POST", path, signal,
			headers: { "Content-Type": "application/json" },
		}, (res) => {
			res.setEncoding("utf8");
			res.on("data", (chunk) => {
				tail = (tail + chunk).slice(-16384);
				onData?.();
			});
			const finish = (aborted) => {
				// A minimal consumer executes only complete tool calls, never an unfinished turn.
				if (!aborted && tail.includes("[DONE]") && tail.includes('"tool_calls"') && !tail.includes('"error"')) stats.tools++;
				resolve({ aborted, headers: res.headers, status: res.statusCode, tail });
			};
			res.once("end", () => finish(false));
			res.once("error", () => finish(true));
		});
		req.once("error", () => resolve({ aborted: true, headers: {}, tail }));
		req.end(JSON.stringify({ model: "test", stream, tools, ...(path === chat ? { messages: [] } : { input: "hi" }) }));
	});
	const inflight = () => [...pool.keys.values()].reduce((sum, key) => sum + key.inflight, 0);
	const check = (requests = 1, failures = 0, tools = 0) => {
		assert.equal(stats.client, requests);
		assert.equal(stats.upstream, requests);
		assert.equal(stats.tools, tools);
		assert.equal(stats.releases, requests - failures);
		assert.equal(stats.failures, failures);
		assert.equal(inflight(), 0);
		if (!failures) {
			assert.ok([...pool.keys.values()].every((k) => !k.disabled && !k.cooldownUntil && !k.failCount));
			assert.ok(pool.upstreams.every((u) => pool.upstreamState(u.name).healthy));
		}
	};
	return { call, check, inflight, pool, stats };
}

function terminal(result, code, partial = false) {
	assert.equal(result.aborted, false);
	assert.equal(result.status, 400);
	assert.ok(result.headers["x-pool-error"] === code);
	assert.ok(result.tail === JSON.stringify(poolError(code, partial)));
}

const forwardingBlock = {
	type: "invalid_request_error", code: "invalid_request_error",
	message: "Request blocked before forwarding. Check the conversation and tool output for the following possible issue:\n" +
		"- API key or access token\nRemove or redact it and retry, or start a new session.",
};

// Run the fixed-key matrix only if the installed scheduler actually supports it.
const fixed = normalizeUpstreams([{ url: "http://127.0.0.1:1", retry_policy: "same_key" }])[0].retry_policy === "same_key";
for (const retry of fixed ? ["rotate", "same_key"] : ["rotate"]) {
	test(`${retry}: pre-forward credential warnings are sanitized before retry or rotation`, async t => {
		const cases = [
			["HTTP flat", 400, forwardingBlock],
			["HTTP nested", 400, { error: forwardingBlock }],
			["HTTP rate limit", 429, forwardingBlock],
			["HTTP nested rate limit", 429, { error: forwardingBlock }],
			["HTTP unavailable", 503, { error: forwardingBlock }],
			["JSON embedded", 200, { error: forwardingBlock }],
			["JSON flat", 200, forwardingBlock],
			["SSE error", 200, { ...forwardingBlock, type: "error" }],
			["SSE failed", 200, { type: "response.failed", response: { error: forwardingBlock } }],
			["SSE flat", 200, forwardingBlock],
		];
		for (const [label, status, body] of cases) await t.test(label, async t => {
			const stream = label.startsWith("SSE");
			const incidents = [];
			const g = await fixture(t, res => {
				if (status === 429) res.setHeader("Retry-After", "1");
				if (!stream) return json(res, status, body);
				start(res);
				res.end(event(body));
			}, { retry, onIncident: e => incidents.push(e) });
			const result = await g.call({ stream });
			terminal(result, "credential_risk");
			assert.equal(result.headers["retry-after"], undefined);
			g.check();
			assert.deepEqual(incidents.map(e => [e.reason, e.hints]), [["credential_risk", []]]);
		});
	});

	test(`${retry}: HTTP and embedded JSON refusals outrank custom policy, context and content refusal`, async (t) => {
		const tag = marker();
		const message = `请求中疑似包含凭据，已在转发前拦截 ${tag}`;
		const error = { code: "content_policy_violation", message };
		let classified = 0;
		const g = await fixture(t, (res, i) => {
			res.setHeader("X-Fixture", tag);
			if (i === 1) return json(res, 503, { error });
			if (i === 2) return json(res, 200, { status: "failed", error });
			if (i === 3) return json(res, 400, { error: { code: "credential_risk", message: tag } });
			if (i === 4) return json(res, 200, { type: "response.failed", response: { error } });
			if (i === 5) {
				res.writeHead(200, { "Content-Encoding": "gzip", "Content-Type": "application/json" });
				return res.end(gzipSync(JSON.stringify({ error })));
			}
			if (i === 6) return json(res, 413, { error: { code: "context_length_exceeded" } });
			res.writeHead(400, { "x-pool-error": "credential_risk" });
			res.end(tag);
		}, { retry, convert: true, policy: { classifyResponse() { classified++; return "upstream"; } } });
		for (let i = 1; i <= 7; ++i) {
			const r = await g.call({ stream: i % 2 === 0, path: i === 4 ? responses : chat });
			if (i === 6) {
				assert.equal(r.status, 413);
				assert.ok(r.headers["x-pool-error"] === "context_limit");
			} else {
				terminal(r, "credential_risk");
				assert.ok(!JSON.stringify(r.headers).includes(tag));
			}
			g.check(i);
		}
		assert.equal(classified, 0);
		assert.ok(!JSON.stringify(g.pool.computeSignal()).includes(tag));
	});

	for (const buffer of [false, true]) {
		test(`${retry}, buffer=${buffer}: split SSE errors and event-name-only failures are checked before conversion`, async (t) => {
			const tag = marker();
			const error = { code: "content_filter", message: `请求中疑似包含凭据，已在转发前拦截 ${tag}` };
			const g = await fixture(t, async (res, i) => {
				start(res);
				const frame = Buffer.from(i === 1 ? event(error, "error") : event({ response: { error } }, "response.failed"));
				const at = frame.indexOf("凭") + 1;
				res.write(frame.subarray(0, at));
				await delay(5);
				res.end(frame.subarray(at));
			}, { retry, buffer, convert: true });
			for (const path of [responses, chat]) terminal(await g.call({ path }), "credential_risk");
			g.check(2);
		});

		test(`${retry}, buffer=${buffer}: no replay after tool output on transport loss or error events`, async (t) => {
			for (const mode of ["abort", "event", "idle"]) await t.test(mode, async (t) => {
				const g = await fixture(t, async (res) => {
					start(res);
					res.write(mode === "event" ? event({ type: "response.function_call_arguments.delta", delta: "{}" }) : tool);
					await delay(10);
					if (mode === "abort") res.destroy();
					if (mode === "event") res.end(event({ type: "error", message: "transport error" }));
				}, { retry, buffer, idle: 0.15, convert: mode === "event" });
				const result = await g.call();
				if (buffer) terminal(result, "stream_interrupted");
				else {
					assert.ok(!result.aborted && !result.headers["x-pool-error"]);
					assert.ok(result.tail.includes('"code":"stream_interrupted"') && result.tail.includes('"partial_output":true'));
					assert.ok(!result.tail.includes("[DONE]"));
				}
				g.check(1, 1);
			});
		});

		test(`${retry}, buffer=${buffer}: clean EOF without a terminal frame is not completion`, async (t) => {
			const g = await fixture(t, (res) => { start(res); res.end(delta); }, { retry, buffer });
			const result = await g.call();
			if (buffer && retry === "same_key") {
				assert.equal(result.status, 502);
				assert.equal(result.headers["x-pool-error"], "upstream_unavailable");
				assert.equal(g.stats.upstream, 2);
				assert.equal(g.stats.failures, 2);
				assert.equal(g.inflight(), 0);
				return;
			}
			if (buffer) terminal(result, "stream_interrupted");
			else assert.equal(result.aborted, true);
			assert.ok(!result.tail.includes("[DONE]"));
			g.check(1, 1);
		});
	}
}

const functions = [{ type: "function", function: { name: "sample" } }];
const proposal = event({ type: "response.output_item.added", item: { type: "function_call", id: "lost", name: "sample" } });
const bridged = { retry: "same_key", convert: true, buffer: true };

test("rolling allowance 429 never rotates even when another endpoint is available", async t => {
	const g = await fixture(t, res => json(res, 429, {
		code: "rate_limit_error", message: "Your rolling allowance is too low. Check the dashboard for review progress and account status.",
	}));
	const r = await g.call({ stream: false });
	assert.equal(r.status, 429);
	assert.match(r.tail, /rolling allowance/);
	g.check(1, 1);
	assert.equal(g.pool.computeSignal().keys.filter(k => k.quota_reason === "rolling_allowance").length, 1);
});

test("buffered Chat bridge: discard an undelivered local proposal, same key retry delivers one complete call", async t => {
	const g = await fixture(t, async (res, i) => {
		start(res);
		if (i === 1) {
			res.write(proposal + event({ type: "response.function_call_arguments.delta", item_id: "lost", delta: "{" }));
			await delay(20);
			return res.destroy();
		}
		res.end(proposal.replace("lost", "kept") + event({ type: "response.completed", response: { status: "completed" } }));
	}, bridged);
	const r = await g.call({ tools: functions });
	assert.equal(r.status, 200);
	assert.ok(r.tail.includes("kept") && !r.tail.includes("lost"));
	assert.deepEqual(g.stats, { upstream: 2, client: 1, tools: 1, releases: 1, failures: 1 });
	assert.equal(g.pool.keys.get("primary").rpmTimes.length, 2);
	assert.equal(g.inflight(), 0);
});

test("buffered same-key native Chat and Responses retry undelivered client function proposals", async t => {
	const cases = [
		{ path: chat, convert: false, tools: functions, first: tool, second: tool + done, expect: "tool_calls" },
		{ path: responses, convert: false, tools: [{ type: "function", name: "sample" }], first: proposal,
			second: proposal.replace("lost", "kept") + event({ type: "response.completed", response: { status: "completed" } }), expect: "kept" },
	];
	for (const c of cases) await t.test(c.path, async t => {
		const g = await fixture(t, async (res, i) => {
			start(res);
			if (i === 1) {
				res.write(c.first);
				await delay(20);
				return res.destroy();
			}
			res.end(c.second);
		}, { retry: "same_key", buffer: true, convert: c.convert, single: true });
		const r = await g.call({ path: c.path, tools: c.tools });
		assert.equal(r.status, 200);
		assert.ok(r.tail.includes(c.expect));
		assert.equal(g.stats.upstream, 2);
		assert.equal(g.stats.failures, 1);
	});
});

test("buffered bridge: no proposal retry with hosted tools, hooks, incomplete error fragments or refusals", async t => {
	for (const mode of ["hosted", "mixed", "unknown", "orphan", "hook", "cut", "refusal"]) await t.test(mode, async t => {
		const g = await fixture(t, res => {
			start(res);
			res.write(mode === "unknown" ? proposal.replace("sample", "undeclared") : proposal);
			if (mode === "orphan") res.write(event({ type: "response.function_call_arguments.delta", item_id: "missing", delta: "{" }));
			if (mode === "hosted") res.write(event({ type: "response.output_item.added", item: { type: "web_search_call" } }));
			if (mode === "refusal") res.write(event({ type: "error", code: "credential_risk" }));
			if (mode === "cut") res.write('data: {"error":{');
			res.end();
		}, { ...bridged, hook: mode === "hook" ? s => s : undefined });
		const result = await g.call({ tools: mode === "mixed" ? [...functions, { type: "web_search" }] : functions });
		terminal(result, mode === "refusal" ? "credential_risk" : "stream_interrupted");
		g.check(1, mode === "refusal" ? 0 : 1);
	});
});

test("observer sees only error vocabulary; callback failures never change HTTP or SSE settlement", async t => {
	const events = [];
	const g = await fixture(t, (res, n) => {
		if (n === 1) return json(res, 403, { error: { code: "permission_error", message: "unsupported client " + marker() } });
		start(res);
		res.end(delta + event({ type: "error", code: "credential_risk", message: "account " + marker() }));
	}, { buffer: true, onIncident(e) { events.push(e); throw new Error("observer offline"); } });
	assert.equal((await g.call()).status, 403);
	terminal(await g.call(), "credential_risk");
	assert.deepEqual(events, [
		{ phase: "http", status: 403, reason: "request", hints: ["permission_error", "unsupported", "client", "invalid"], committed: false, tool: false, upstream: "primary" },
		{ phase: "sse", status: 200, reason: "credential_risk", hints: [], committed: false, tool: false, upstream: "secondary" },
	]);
	g.check(2);
});

test("ordinary parameter and authentication errors keep their own policy; success text is never classified", async (t) => {
	const g = await fixture(t, (res, i) => {
		if (i === 1) return json(res, 400, {
			error: { message: "invalid parameter", detail: "wrong type" }, metadata: { code: "credential_risk", error: forwardingBlock },
		});
		if (i === 2) return json(res, 200, {
			choices: [{ message: { content: "讨论密钥管理、请求中疑似包含凭据，转发前拦截 " + forwardingBlock.message } }],
		});
		if (i === 3) {
			start(res);
			return res.end(event({ choices: [{ delta: { content: "credential_risk " + forwardingBlock.message } }] }) + done);
		}
		return json(res, 401, { error: { type: "authentication_error", message: "invalid credentials" } });
	});
	// Observe one authentication result without retrying another key.
	g.pool.cfg.max_attempts = 1;
	for (const [i, status] of [400, 200, 200, 401].entries()) {
		const r = await g.call({ stream: i === 2 });
		assert.equal(r.status, status);
		assert.ok(!r.headers["x-pool-error"]);
	}
	assert.equal([...g.pool.keys.values()].filter((k) => k.disabled).length, 1);
	g.check(4, 1);
});

test("Responses bridge and native forwarding agree on CR-only SSE frames, BOM and terminal boundary", async t => {
	const frames = "\uFEFFevent: response.output_text.delta\rdata: {\rdata: \"delta\":\"一段\"}\r\r" +
		"event: response.completed\rdata: {}\r\r";
	const g = await fixture(t, res => {
		start(res);
		res.end(frames + event({ type: "response.output_text.delta", delta: "after-terminal" }));
	}, { convert: true });
	assert.equal((await g.call({ path: responses })).tail, frames);
	const r = await g.call();
	assert.equal(r.status, 200);
	assert.match(r.tail, /一段/);
	assert.doesNotMatch(r.tail, /after-terminal/);
	assert.equal(r.tail.split("[DONE]").length, 2);
	g.check(2);
});

test("a non-Responses end marker is not a successful Chat conversion", async t => {
	const g = await fixture(t, res => { start(res); res.end(event({ done: true })); }, bridged);
	terminal(await g.call(), "stream_interrupted");
	g.check(1, 1);
});

test("Chat hooks see translated incomplete events but no sensitive error frames", async t => {
	const tag = marker();
	const seen = [];
	const g = await fixture(t, (res, n) => {
		start(res);
		res.end(n === 1 ? event({ response: { error: { code: "credential_risk", message: tag } } }, "response.failed") + done
			: event({ response: { incomplete_details: { reason: "max_output_tokens" } } }, "response.incomplete"));
	}, { convert: true, hook(stream) { stream.on("data", chunk => seen.push(chunk)); return stream; } });
	terminal(await g.call(), "credential_risk");
	assert.equal(seen.length, 0);
	const result = await g.call();
	assert.equal(result.status, 200);
	assert.match(result.tail, /"finish_reason":"length"/);
	assert.equal(Buffer.concat(seen).toString(), result.tail);
	g.check(2);
});

test("late credential refusal outranks an earlier generic error, even on a cut event without a trailing blank line", async (t) => {
	const tag = marker();
	const g = await fixture(t, async (res) => {
		start(res);
		res.write(event({ error: { code: "500" } }) + event({ type: "error", code: "credential_risk", message: tag }).trimEnd());
		await delay(10);
		res.destroy();
	}, { buffer: true });
	terminal(await g.call(), "credential_risk");
	g.check();
});

test("truncated JSON at clean EOF never echoes an error prefix or rotates", async (t) => {
	const tag = marker();
	const g = await fixture(t, (res) => {
		res.writeHead(200, { "Content-Type": "application/json" });
		res.end(JSON.stringify({ error: { message: tag } }).slice(0, -2));
	});
	terminal(await g.call({ stream: false }), "stream_interrupted");
	g.check(1, 1);
});

test("a failed JSON response with tool output cannot be replayed", async (t) => {
	const g = await fixture(t, (res) => json(res, 200, {
		status: "failed", error: { message: "unknown" }, output: [{ type: "function_call" }],
	}));
	terminal(await g.call({ stream: false }), "stream_interrupted");
	g.check(1, 1);
});

test("conversation limit in the protocol error is terminal, not a transient failure", async (t) => {
	const g = await fixture(t, res => json(res, 503, { error: { message: "Conversation turn limit reached" } }));
	terminal(await g.call({ stream: false }), "conversation_limit");
	g.check();
});

const turnLimit = {
	code: "invalid_request_error", type: "invalid_request_error",
	message: "This session has reached its limit of 100 turns. Start a new session to continue. Completed turns are unaffected.",
};

test("session turn exhaustion is terminal for flat/nested HTTP 400 and failed SSE, without key penalties", async (t) => {
	const g = await fixture(t, (res, i) => {
		if (i < 3) return json(res, 400, i === 1 ? turnLimit : { error: turnLimit });
		start(res);
		res.end(event({ type: "response.failed", response: { error: turnLimit } }));
	});
	for (const stream of [false, false, true]) {
		const r = await g.call({ stream });
		terminal(r, "conversation_limit");
		assert.match(r.tail, /conversation limit/i);
		assert.doesNotMatch(r.tail, /Start a new session|100 turns|Completed turns/);
	}
	g.check(3);
});

test("quoting a turn limit in assistant output does not fail the request", async (t) => {
	const g = await fixture(t, res => {
		start(res);
		res.end(event({ choices: [{ delta: { content: turnLimit.message } }] }) + done);
	});
	const r = await g.call();
	assert.ok(!r.aborted && r.tail.includes(turnLimit.message) && r.tail.includes("[DONE]"));
	g.check();
});

test("a truncated JSON error frame is not forwarded piecemeal", async (t) => {
	const tag = marker();
	const g = await fixture(t, (res) => {
		start(res);
		res.end(event({ error: { message: tag } }).slice(0, -6));
	});
	terminal(await g.call(), "stream_interrupted");
	g.check(1, 1);
});

test("cross-chunk Chat and Responses terminals; explicit incomplete is not an interruption", async (t) => {
	const g = await fixture(t, async (res, i) => {
		start(res);
		const frame = i === 1 ? done : event({ type: i === 2 ? "response.completed" : "response.incomplete", response: { status: i === 2 ? "completed" : "incomplete" } });
		const split = Math.floor(frame.length / 2);
		res.write((i === 1 ? tool : "") + frame.slice(0, split));
		await delay(5);
		res.end(frame.slice(split));
	});
	for (const [path, token] of [[chat, "[DONE]"], [responses, "response.completed"], [responses, "response.incomplete"]]) {
		const r = await g.call({ path });
		assert.ok(!r.aborted && r.tail.includes(token));
	}
	g.check(3, 0, 1);
});

test("post-commit risk emits only a safe error event, no raw frame, late header or success sentinel", async (t) => {
	const tag = marker();
	const g = await fixture(t, async (res) => {
		start(res);
		res.write(delta);
		await delay(10);
		res.end(event({ type: "error", code: "credential_risk", message: tag }) + done);
	});
	for (const path of [chat, responses]) {
		const r = await g.call({ path });
		assert.ok(!r.aborted && !r.headers["x-pool-error"]);
		assert.ok(!r.tail.includes(tag) && !r.tail.includes("[DONE]"));
		assert.ok(r.tail.includes('"code":"credential_risk"') && r.tail.includes('"partial_output":true'));
		assert.ok(path !== responses || r.tail.includes("event: error"));
	}
	g.check(2);
});

test("post-commit pre-forward credential warning ends a tool stream without replay or a success marker", async t => {
	const g = await fixture(t, res => {
		start(res);
		res.end(tool + event({ error: forwardingBlock }) + done);
	});
	const r = await g.call();
	assert.equal(r.status, 200);
	assert.ok(!r.aborted && !r.headers["x-pool-error"]);
	assert.equal(r.tail, tool + "data: " + JSON.stringify(poolError("credential_risk", true)) + "\n\n");
	g.check();
});

test("client cancellation before headers, mid-stream and during buffering releases without penalty", async (t) => {
	for (const mode of ["headers", "mid", "buffer"]) await t.test(mode, async (t) => {
		const controller = new AbortController();
		const g = await fixture(t, (res) => {
			if (mode !== "headers") { start(res); res.write(delta); }
			if (mode !== "mid") setTimeout(() => controller.abort(), 10);
		}, { buffer: mode === "buffer" });
		const r = await g.call({ signal: controller.signal, onData: () => controller.abort() });
		assert.ok(r.aborted);
		for (let i = 0; i < 100 && g.inflight(); ++i) await delay(5);
		g.check();
	});
});

test("concurrent streams: a failed stream cannot consume the other stream's slot", async (t) => {
	const ready = Promise.withResolvers();
	const finish = Promise.withResolvers();
	const g = await fixture(t, async (res, i) => {
		start(res);
		res.write(delta);
		if (i === 1) { await finish.promise; res.end(done); }
		else { await delay(10); res.destroy(); }
	}, { single: true });
	const first = g.call({ onData: ready.resolve });
	await ready.promise;
	assert.equal(g.inflight(), 1);
	const second = await g.call();
	assert.ok(second.aborted);
	assert.equal(g.inflight(), 1);
	finish.resolve();
	assert.ok(!(await first).aborted);
	g.check(2, 1);
});

test("stream_buffer overflow keeps inspection, backpressure and exactly one settlement", async (t) => {
	const tag = marker();
	const frame = ":" + " ".repeat(64 * 1024 - 3) + "\n\n";
	const g = await fixture(t, async (res) => {
		start(res);
		for (let i = 0; i <= MAX_BUFFER_BYTES / frame.length; i++) {
			if (!res.write(frame)) await once(res, "drain");
		}
		res.end(event({ error: { code: "credential_risk", message: tag } }));
	}, { buffer: true, retry: fixed ? "same_key" : "rotate", idle: 5 });
	const r = await g.call();
	assert.ok(!r.aborted && !r.headers["x-pool-error"]);
	assert.ok(!r.tail.includes(tag) && r.tail.includes('"code":"credential_risk"'));
	g.check();
});
