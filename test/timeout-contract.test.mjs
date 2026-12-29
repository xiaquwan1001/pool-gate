import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import http from "node:http";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { Pool } from "../src/pool.ts";
import { createGatewayServer } from "../src/server.ts";

const chat = "/v1/chat/completions";
const defaultKeys = [
	{ name: "k1", value: "key1value123" },
	{ name: "k2", value: "key2value123" },
];
const sse = (text) => `data: {"choices":[{"delta":{"content":${JSON.stringify(text)}}}]}\n\ndata: [DONE]\n\n`;

/** Minimal fake upstream that records attempts, aborted responses and owned timers. */
async function startUpstream(t, handler) {
	const timers = new Set();
	const hits = [];
	let aborted = 0;
	const server = http.createServer((req, res) => {
		req.resume();
		res.on("close", () => {
			if (!res.writableEnded) aborted += 1;
		});
		req.on("end", () => {
			const key = (req.headers.authorization || "").replace("Bearer ", "");
			hits.push(key);
			Promise.resolve(handler(res, hits.length, key)).catch(() => res.destroy());
		});
	});
	const later = (fn, ms) => {
		const timer = setTimeout(() => {
			timers.delete(timer);
			try {
				fn();
			} catch {
				/* response already gone */
			}
		}, ms);
		timers.add(timer);
		return timer;
	};
	server.listen(0, "127.0.0.1");
	await once(server, "listening");
	t.after(async () => {
		for (const timer of timers) clearTimeout(timer);
		server.closeAllConnections?.();
		await new Promise((resolve) => server.close(resolve));
	});
	return {
		url: `http://127.0.0.1:${server.address().port}`,
		hits,
		later,
		aborted: () => aborted,
	};
}

/** Gateway fixture with temp state, real Pool/release/noteFailure counters and a raw client call. */
async function startGateway(t, upstreamUrl, opts = {}) {
	const dir = mkdtempSync(join(tmpdir(), "pool-timeout-"));
	const saved = new Map();
	for (const [name, value] of Object.entries({
		POOL_SIGNAL_STATE_DIR: dir,
		POOL_SIGNAL_CACHE: join(dir, "cache.json"),
		POOL_SIGNAL_CONFIG: join(dir, "keys.json"),
		POOL_SIGNAL_SESSION_KEYS: join(dir, "session-keys.json"),
	})) {
		saved.set(name, process.env[name]);
		process.env[name] = value;
	}
	const upstreamFields = {
		...(opts.retryPolicy ? { retry_policy: opts.retryPolicy } : {}),
		key_info: false,
	};
	const pool = new Pool({
		...(opts.retryPolicy
			? { upstreams: [{ name: "default", url: upstreamUrl, ...upstreamFields }] }
			: { upstream: upstreamUrl }),
		listen: "127.0.0.1:0",
		models: ["test-model"],
		keys: opts.keys ?? defaultKeys,
		disabledKeys: [],
		max_attempts: 2,
		timeout_s: 5,
		first_byte_timeout_s: 1,
		stream_idle_timeout_s: 1,
		...(opts.config ?? {}),
	});
	const stats = { releases: 0, failures: 0 };
	const release = pool.releaseKey.bind(pool);
	pool.releaseKey = (...args) => {
		stats.releases += 1;
		return release(...args);
	};
	const fail = pool.noteFailure.bind(pool);
	pool.noteFailure = (...args) => {
		stats.failures += 1;
		return fail(...args);
	};
	const gateway = createGatewayServer(pool);
	gateway.server.listen(0, "127.0.0.1");
	await once(gateway.server, "listening");
	t.after(async () => {
		await gateway.close(0).catch(() => {});
		pool.stop();
		for (const [name, value] of saved) {
			if (value === undefined) delete process.env[name];
			else process.env[name] = value;
		}
		rmSync(dir, { recursive: true, force: true });
	});
	const call = ({ signal, stream = true } = {}) => new Promise((resolve) => {
		const req = http.request({
			hostname: "127.0.0.1",
			port: gateway.server.address().port,
			path: chat,
			method: "POST",
			headers: { "Content-Type": "application/json" },
			signal,
		}, (res) => {
			const chunks = [];
			res.on("data", (chunk) => chunks.push(chunk));
			res.on("end", () => resolve({
				aborted: false,
				status: res.statusCode,
				headers: res.headers,
				body: Buffer.concat(chunks).toString("utf8"),
			}));
			res.on("error", () => resolve({ aborted: true, status: res.statusCode, headers: res.headers, body: "" }));
		});
		req.on("error", () => resolve({ aborted: true, status: 0, headers: {}, body: "" }));
		req.end(JSON.stringify({
			model: "test-model",
			stream,
			messages: [{ role: "user", content: "hi" }],
		}));
	});
	const inflight = () => [...pool.keys.values()].reduce((sum, key) => sum + key.inflight, 0);
	return { pool, gateway, stats, call, inflight };
}

async function until(predicate, timeoutMs = 1500) {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (predicate()) return true;
		await delay(5);
	}
	return predicate();
}

test("late response headers time out per attempt under timeout_s and rotate", async (t) => {
	const upstream = await startUpstream(t, (res) => {
		// Deliberately later than timeout_s; it must never reach the client.
		upstream.later(() => {
			if (res.destroyed) return;
			res.writeHead(200, { "Content-Type": "text/event-stream" });
			res.end(sse("late"));
		}, 600);
	});
	const g = await startGateway(t, upstream.url, {
		config: { timeout_s: 0.08, first_byte_timeout_s: 0.2, stream_idle_timeout_s: 0.2 },
	});
	const started = Date.now();
	const result = await g.call();
	const elapsed = Date.now() - started;
	assert.equal(result.status, 429);
	assert.equal(JSON.parse(result.body).error.type, "pool_unavailable");
	assert.equal(upstream.hits.length, 2, "each attempt must time out while waiting for headers");
	assert.notEqual(upstream.hits[0], upstream.hits[1], "header timeout rotates keys");
	assert.ok(elapsed < 500, `must not wait for the delayed headers (${elapsed}ms)`);
	assert.ok(elapsed >= 120, `two attempt timeouts should be observable (${elapsed}ms)`);
	assert.equal(g.inflight(), 0);
	assert.equal(g.stats.failures, 2);
	assert.equal(g.stats.releases, 0, "noteFailure consumes the acquired slot");
	for (const key of g.pool.keys.values()) {
		assert.ok(key.cooldownUntil > Date.now(), `${key.name} should be cooled after timeout`);
		assert.equal(key.failCount, 1);
	}
	assert.equal(g.pool.upstreamState("default").healthy, false);
	await until(() => upstream.aborted() === 2);
	assert.equal(upstream.aborted(), 2, "timed-out upstream requests must be aborted");
});

test("header wait and first-byte timeout are separate budgets after headers", async (t) => {
	let headersResolve;
	const headersSent = new Promise((resolve) => { headersResolve = resolve; });
	const upstream = await startUpstream(t, (res) => {
		upstream.later(() => {
			if (res.destroyed) return;
			res.writeHead(200, { "Content-Type": "text/event-stream" });
			res.flushHeaders();
			headersResolve();
			upstream.later(() => {
				if (res.destroyed) return;
				res.end(sse("hi"));
			}, 200);
		}, 200);
	});
	const g = await startGateway(t, upstream.url, {
		config: { timeout_s: 2, first_byte_timeout_s: 0.3, stream_idle_timeout_s: 0.5 },
	});
	const started = Date.now();
	const result = await g.call();
	const elapsed = Date.now() - started;
	await headersSent;
	assert.equal(result.status, 200, "each phase is under its own budget");
	assert.match(result.body, /"content":"hi"/);
	assert.equal(upstream.hits.length, 1, "the first attempt must succeed");
	assert.ok(elapsed > 320, `total elapsed (${elapsed}ms) exceeds first_byte_timeout_s`);
	assert.equal(g.inflight(), 0);
	assert.equal(g.stats.releases, 1);
	assert.equal(g.stats.failures, 0);
	for (const key of g.pool.keys.values()) {
		assert.equal(key.failCount, 0);
		assert.equal(key.cooldownUntil, 0);
	}
});

test("late first body byte beyond first_byte_timeout_s rotates without forwarding it", async (t) => {
	const upstream = await startUpstream(t, (res, attempt) => {
		if (attempt === 1) {
			res.writeHead(200, { "Content-Type": "text/event-stream" });
			res.flushHeaders();
			upstream.later(() => {
				if (res.destroyed) return;
				res.end(sse("late"));
			}, 500);
			return;
		}
		res.writeHead(200, { "Content-Type": "text/event-stream" });
		res.end(sse("retry"));
	});
	const g = await startGateway(t, upstream.url, {
		config: { timeout_s: 2, first_byte_timeout_s: 0.1, stream_idle_timeout_s: 0.5 },
	});
	const started = Date.now();
	const result = await g.call();
	const elapsed = Date.now() - started;
	assert.equal(result.status, 200);
	assert.match(result.body, /"content":"retry"/);
	assert.doesNotMatch(result.body, /"content":"late"/, "timed-out first attempt must not leak bytes");
	assert.equal(upstream.hits.length, 2);
	assert.notEqual(upstream.hits[0], upstream.hits[1], "first-byte timeout rotates keys");
	assert.ok(elapsed < 400, `must not wait for the late first chunk (${elapsed}ms)`);
	const first = [...g.pool.keys.values()].find((key) => key.value === upstream.hits[0]);
	assert.ok(first && first.failCount >= 1 && first.cooldownUntil > Date.now());
	assert.equal(g.inflight(), 0);
	assert.equal(g.stats.releases, 1, "the successful retry releases exactly once");
	assert.equal(g.stats.failures, 1, "the first-byte timeout is recorded once");
	await until(() => upstream.aborted() === 1);
	assert.equal(upstream.aborted(), 1, "the timed-out attempt's upstream connection is closed");
});

test("timeout_s is a socket inactivity timeout, not a hard cap on total header wait", async (t) => {
	let bodySeen = false;
	const server = net.createServer((socket) => {
		let pending = "";
		socket.on("data", (chunk) => {
			pending += chunk.toString("latin1");
			if (bodySeen) return;
			const headEnd = pending.indexOf("\r\n\r\n");
			if (headEnd < 0) return;
			const match = /\r\ncontent-length:\s*(\d+)/i.exec(pending.slice(0, headEnd));
			const length = match ? Number(match[1]) : 0;
			if (pending.length - (headEnd + 4) < length) return;
			bodySeen = true;
			// Every gap (100ms) is below timeout_s (250ms), but total header wait
			// is 300ms: an ordinary inactivity timeout is refreshed by each chunk.
			socket.write("HTTP/1.1 200 OK\r\n");
			setTimeout(() => socket.write("Content-Type: text/event-stream\r\n"), 100);
			setTimeout(() => socket.write("X-Slow-Drip: 1\r\n"), 200);
			setTimeout(() => {
				socket.write("Connection: close\r\n\r\n");
				socket.end(sse("drip"));
			}, 300);
		});
		socket.on("error", () => {});
	});
	server.listen(0, "127.0.0.1");
	await once(server, "listening");
	t.after(async () => {
		server.closeAllConnections?.();
		await new Promise((resolve) => server.close(resolve));
	});
	const g = await startGateway(t, `http://127.0.0.1:${server.address().port}`, {
		config: { timeout_s: 0.25, first_byte_timeout_s: 1, stream_idle_timeout_s: 1 },
	});
	const started = Date.now();
	const result = await g.call();
	const elapsed = Date.now() - started;
	assert.equal(result.status, 200, "slow-dripping headers reset the socket inactivity timer");
	assert.match(result.body, /"content":"drip"/);
	assert.ok(elapsed > 260, `total header wait (${elapsed}ms) exceeded timeout_s`);
	assert.equal(g.inflight(), 0);
	assert.equal(g.stats.releases, 1);
	assert.equal(g.stats.failures, 0);
});

test("client disconnect while waiting for headers releases once and aborts upstream", async (t) => {
	const upstream = await startUpstream(t, () => {
		// Never respond; the client leaves during the header wait.
	});
	const g = await startGateway(t, upstream.url, {
		config: { timeout_s: 0.08, first_byte_timeout_s: 0.2, stream_idle_timeout_s: 0.2 },
	});
	const controller = new AbortController();
	const pending = g.call({ signal: controller.signal });
	await until(() => upstream.hits.length === 1);
	controller.abort();
	assert.equal((await pending).aborted, true);
	assert.ok(await until(() => g.inflight() === 0), "slot must be released after client disconnect");
	await until(() => upstream.aborted() === 1);
	assert.equal(upstream.aborted(), 1, "upstream header wait must be cancelled");
	await delay(180);
	assert.equal(upstream.hits.length, 1, "cancelled request must not retry after timeout_s");
	assert.equal(g.stats.releases, 1, "release exactly once");
	assert.equal(g.stats.failures, 0, "client cancellation is not an upstream failure");
	assert.equal(g.inflight(), 0);
	for (const key of g.pool.keys.values()) {
		assert.equal(key.failCount, 0);
		assert.equal(key.cooldownUntil, 0);
	}
	assert.equal(g.pool.upstreamState("default").healthy, true);
});

test("client disconnect after upstream headers but before first byte releases without penalty", async (t) => {
	let headersResolve;
	const headersSent = new Promise((resolve) => { headersResolve = resolve; });
	const upstream = await startUpstream(t, (res) => {
		res.writeHead(200, { "Content-Type": "text/event-stream" });
		res.flushHeaders();
		headersResolve();
	});
	const g = await startGateway(t, upstream.url, {
		config: { timeout_s: 2, first_byte_timeout_s: 0.5, stream_idle_timeout_s: 0.5 },
	});
	const controller = new AbortController();
	const pending = g.call({ signal: controller.signal });
	await headersSent;
	controller.abort();
	assert.equal((await pending).aborted, true);
	assert.ok(await until(() => g.inflight() === 0), "slot must be released");
	await until(() => upstream.aborted() === 1);
	assert.equal(upstream.aborted(), 1, "pending upstream response must be destroyed");
	await delay(100);
	assert.equal(upstream.hits.length, 1, "client cancellation must not retry");
	assert.equal(g.stats.releases, 1);
	assert.equal(g.stats.failures, 0);
	for (const key of g.pool.keys.values()) {
		assert.equal(key.failCount, 0);
		assert.equal(key.cooldownUntil, 0);
	}
	assert.equal(g.pool.upstreamState("default").healthy, true);
});

test("client disconnect cancels retry backoff without holding a slot", async (t) => {
	let respondedResolve;
	const responded = new Promise((resolve) => { respondedResolve = resolve; });
	const upstream = await startUpstream(t, (res) => {
		const body = Buffer.from(JSON.stringify({ error: { message: "rate limit exceeded" } }));
		res.writeHead(429, {
			"Content-Type": "application/json",
			"Content-Length": body.length,
			"Retry-After": "1",
		});
		res.end(body);
		respondedResolve();
	});
	const g = await startGateway(t, upstream.url, {
		retryPolicy: "same_key",
		keys: [{ name: "only", value: "onlykeyvalue123" }],
		config: { timeout_s: 2, first_byte_timeout_s: 0.5, stream_idle_timeout_s: 0.5 },
	});
	const controller = new AbortController();
	const pending = g.call({ signal: controller.signal });
	await responded;
	await delay(30);
	controller.abort();
	assert.equal((await pending).aborted, true);
	assert.ok(await until(() => g.inflight() === 0), "noteFailure consumes the slot before backoff");
	await delay(150);
	assert.equal(upstream.hits.length, 1, "no replay after the client is gone");
	assert.equal(g.stats.releases, 0);
	assert.equal(g.stats.failures, 1);
	assert.equal(g.inflight(), 0);
});

test("shutdown cleanup grace is separate from the request timeout budget", async (t) => {
	const upstream = await startUpstream(t, () => {
		// Header wait would otherwise last timeout_s (5s).
	});
	const g = await startGateway(t, upstream.url, {
		config: { timeout_s: 5, first_byte_timeout_s: 1, stream_idle_timeout_s: 1 },
	});
	const pending = g.call();
	await until(() => upstream.hits.length === 1);
	const started = Date.now();
	await g.gateway.close(80);
	const elapsed = Date.now() - started;
	assert.ok(elapsed >= 60 && elapsed < 1000, `cleanup grace should finish promptly (${elapsed}ms)`);
	assert.equal((await pending).aborted, true, "forced cleanup closes the in-flight client");
	assert.ok(await until(() => g.inflight() === 0), "in-flight slot is released on cleanup");
	await until(() => upstream.aborted() === 1);
	assert.equal(upstream.aborted(), 1, "in-flight upstream connection is closed");
	assert.equal(g.stats.releases, 1, "cleanup releases exactly once");
	assert.equal(g.stats.failures, 0, "shutdown cleanup is not an upstream failure");
	for (const key of g.pool.keys.values()) {
		assert.equal(key.failCount, 0);
		assert.equal(key.cooldownUntil, 0);
	}
});
