import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { Transform } from "node:stream";
import { spawnSync } from "node:child_process";
import { budgetRow, restoreBudgetHolds } from "../src/cli.ts";

import {
	isUpstreamAvailable,
	markUpstreamFailure,
	markUpstreamSuccess,
	normalizeUpstreams,
	upstreamBackoffMs,
} from "../src/upstreams.ts";
import {
	classifyFailure,
	classifyResponse,
	computeSignal,
	cstNextMidnightMs,
	derive24h,
	failureCooldownMs,
	makeKeyState,
	normalizeInfo,
	parseBuckets,
	parseRetryAfterSeconds,
	pickKey,
	parseIsoMs,
	resolveBudgetUntil,
	rpmBlocked,
	SCHEMA,
	trimRpmTimes,
} from "../src/core.ts";
import { keyringRef, parseKeyringRef } from "../src/keyring.ts";
import { Pool } from "../src/pool.ts";
import {
	CONFIG_VERSION,
	DEFAULT_UPSTREAM,
	loadConfig,
	validateConfigObject,
} from "../src/config.ts";

// ---------------------------------------------------------------------------
// 纯函数用例
// ---------------------------------------------------------------------------

test("daily free quota 429 is budget: matches BUDGET_RE and resolves to CST midnight", () => {
	const body = JSON.stringify({
		code: "rate_limit_error",
		message: "You have used your daily free quota. It resets at midnight Beijing time.",
		type: "rate_limit_error",
	});
	assert.equal(classifyResponse(429, body), "budget");
	const now = Date.parse("2026-12-30T10:00:00Z");
	const k = makeKeyState("k", "v");
	assert.equal(resolveBudgetUntil(k, now, body), cstNextMidnightMs(now));
});

test("classifyFailure/classifyResponse cover the error matrix", () => {
	// 凭证问题：冷却/停用 key 并轮换
	assert.equal(classifyResponse(401, ""), "auth");
	assert.equal(classifyResponse(403, ""), "auth");
	assert.equal(classifyResponse(402, "Payment required"), "payment");
	assert.equal(classifyResponse(429, "ExceededBudget over 12h"), "budget");
	assert.equal(classifyResponse(429, "Rate limit exceeded for api_key"), "rpm");
	assert.equal(classifyResponse(422, "ExceededBudget: Spend=$70 Limit=$70"), "budget");
	assert.equal(classifyResponse(500, ""), "upstream");
	assert.equal(classifyResponse(503, "overloaded"), "upstream");

	// 请求问题：requestScoped，原样返回，不连累健康 key
	const requestMatrix = [
		[400, '{"error":{"message":"invalid parameter"}}', "invalid_request"],
		[400, '{"error":{"message":"maximum context length exceeded"}}', "context_too_large"],
		[404, '{"error":{"message":"model not found"}}', "model_not_found"],
		[404, '{"error":{"message":"no such path"}}', "not_found"],
		[410, '{"error":{"message":"model has been removed"}}', "model_gone"],
		[413, '{"error":{"message":"payload too large"}}', "payload_too_large"],
		[422, '{"error":{"message":"unprocessable entity"}}', "unprocessable_entity"],
		[422, '{"error":{"message":"prompt is too long"}}', "context_too_large"],
	];
	for (const [status, body, reason] of requestMatrix) {
		const c = classifyFailure(status, body);
		assert.equal(c.kind, "request", `HTTP ${status} kind`);
		assert.equal(c.reason, reason, `HTTP ${status} reason`);
		assert.equal(c.requestScoped, true, `HTTP ${status} requestScoped`);
		assert.equal(c.credential, false, `HTTP ${status} credential`);
		assert.equal(classifyResponse(status, body), "request");
	}

	const credentialMatrix = [
		[401, "", "auth", "auth"],
		[402, "Payment required", "payment", "payment_required"],
		[429, "rate limit exceeded", "rpm", "rate_limit"],
		[429, "ExceededBudget", "budget", "budget"],
		[503, "overloaded", "upstream", "upstream_error"],
	];
	for (const [status, body, kind, reason] of credentialMatrix) {
		const c = classifyFailure(status, body);
		assert.equal(c.kind, kind, `HTTP ${status} kind`);
		assert.equal(c.reason, reason, `HTTP ${status} reason`);
		assert.equal(c.credential, true, `HTTP ${status} credential`);
		assert.equal(c.requestScoped, false, `HTTP ${status} requestScoped`);
	}
});

test("403 permission errors: explicit inactive account vs client policy vs refusal", () => {
	const classify = (message, extra = {}) => classifyFailure(403, JSON.stringify({
		error: { code: "permission_error", message, ...extra }, metadata: { message: "account deactivated" },
	}));
	for (const message of ["account is inactive", "API key disabled", "未签署当前协议", "agreement_not_accepted"]) {
		assert.equal(classify(message).kind, "account_inactive");
	}
	assert.equal(classify("Unsupported client").reason, "client_not_allowed");
	assert.equal(classify("permission denied").reason, "client_not_allowed");
	assert.equal(classify("account disabled", { type: "content_filter" }).reason, "content_refusal");
	assert.equal(classify("account disabled", { type: "credential_risk" }).kind, "credential_risk");
});

test("content/privacy refusals classify as request-scoped and never touch credentials", () => {
	const refusals = [
		[400, '{"error":{"message":"content_policy_violation: sensitive content"}}'],
		[403, '{"error":{"message":"请求包含隐私敏感信息，已被安全策略拒绝"}}'],
		[422, '{"error":{"code":"content_filter","message":"blocked by moderation"}}'],
		[450, '{"error":{"message":"blocked by privacy policy"}}'],
		[500, '{"error":{"message":"safety filter triggered"}}'],
	];
	for (const [status, body] of refusals) {
		const c = classifyFailure(status, body);
		assert.equal(c.kind, "request", `HTTP ${status} kind`);
		assert.equal(c.reason, "content_refusal", `HTTP ${status} reason`);
		assert.equal(c.requestScoped, true, `HTTP ${status} requestScoped`);
		assert.equal(c.credential, false, `HTTP ${status} credential`);
	}
	// 正常的 403 鉴权失败与普通 400 不被误判为内容拒绝
	assert.equal(classifyFailure(403, '{"error":{"message":"invalid api key"}}').kind, "auth");
	assert.equal(classifyFailure(400, '{"error":{"message":"invalid parameter"}}').reason, "invalid_request");
});

test("failure routing uses upstream error fields, not echoed prompts, metadata or session terms", () => {
	const echo = {
		messages: [{ role: "user", content: "content_policy_violation; 额度" }],
		metadata: { quality: "privacy policy", status: "failed" },
	};
	for (const [status, message, kind] of [
		[403, "invalid api key", "auth"],
		[429, "rate limit exceeded", "rpm"],
		[503, "privacy service unavailable", "upstream"],
		[503, "会话质量服务超时", "upstream"],
	]) {
		const body = JSON.stringify({ error: { message, input: echo }, ...echo });
		assert.equal(classifyFailure(status, body).kind, kind);
	}
	assert.equal(classifyFailure(403, "blocked by privacy policy").reason, "content_refusal");
	assert.equal(classifyFailure(403, '{"error":{"type":"permission_error","code":"content_filter"}}').reason, "content_refusal");
});

test("parseBuckets marks stale windows and normalizes spend", () => {
	const now = Date.parse("2026-12-27T02:00:00Z");
	const info = {
		budget_limits: [
			{ budget_duration: "3h", max_budget: 10, reset_at: "2026-12-27T12:00:00+08:00" },
			{ budget_duration: "12h", max_budget: 70, reset_at: "2026-12-26T00:00:00+08:00" },
		],
		budget_limits_usage: {
			"3h": { current_spend: 4.5 },
			"12h": { current_spend: 70 },
		},
	};
	const buckets = parseBuckets(info, now);
	assert.equal(buckets["3h"].spend, 4.5);
	assert.equal(buckets["3h"].stale, false);
	assert.equal(buckets["12h"].spend, 0);
	assert.equal(buckets["12h"].rawSpend, 70);
	assert.equal(buckets["12h"].stale, true);
});

test("derive24h stitches previous 12h windows within CST day", () => {
	const now = Date.parse("2026-12-27T02:00:00Z"); // 10:00 CST
	const buckets = {
		"12h": {
			limit: 70,
			spend: 10,
			rawSpend: 10,
			reset: parseIsoMs("2026-12-27T20:00:00+08:00"),
			stale: false,
		},
	};
	const cache = {
		// 与当前窗口重叠 CST 当天凌晨
		"2026-12-27T08:00:00+08:00": 5,
		// 昨天的窗口不重叠
		"2026-12-25T08:00:00+08:00": 100,
	};
	const total = derive24h(buckets, cache, now);
	assert.equal(total, 15);
});

test("normalizeInfo uses max_budget when present, else derived 24h", () => {
	const now = Date.parse("2026-12-27T02:00:00Z");
	const info = {
		budget_limits: [{ budget_duration: "12h", max_budget: 70, reset_at: "2026-12-27T20:00:00+08:00" }],
		budget_limits_usage: { "12h": { current_spend: 12.5 } },
		rpm_limit: 20,
		max_parallel_requests: 10,
	};
	const norm = normalizeInfo(info, "k1", {}, now);
	assert.equal(norm.rpm, 20);
	assert.equal(norm.parallel, 10);
	assert.equal(norm.h24.derived, true);
	assert.equal(norm.h24.limit, null);
	assert.equal(norm.h24.spend, 12.5);
	assert.equal(norm.cacheEntry.k1["2026-12-27T20:00:00+08:00"], 12.5);
});

test("budget distinguishes daily key spend, explicit 24h buckets and USTC user estimates", () => {
	const now = Date.parse("2026-12-28T12:30:00Z");
	const reset = "2026-12-29T00:00:00+08:00";
	const endpoint = { name: "default", url: DEFAULT_UPSTREAM };
	const k = makeKeyState("demo", "fake");
	const info = {
		max_budget: null, spend: 4749,
		budget_limits: [{ budget_duration: "12h", max_budget: 70, reset_at: reset }],
		budget_limits_usage: { "12h": { current_spend: 52 } },
	};
	Object.assign(k, normalizeInfo(info, k.name, {}, now));
	const estimated = budgetRow(k, endpoint, now);
	assert.equal(estimated.quota_state, "estimated");
	assert.equal(estimated.h24.limit, 100);
	assert.equal(estimated.h24.spend, 52);
	assert.equal(k.h24.limit, null, "display must not affect scheduling");
	assert.equal(budgetRow(k, { name: "other", url: "https://example.org" }, now).h24.limit, null);
	k.exhaustedUntil = cstNextMidnightMs(now);
	const exhausted = budgetRow(k, endpoint, now);
	assert.equal(exhausted.quota_state, "exhausted");
	assert.equal(exhausted.exhausted_until, reset);
	assert.equal(exhausted.h24.spend, null);
	assert.equal(exhausted.h24.estimated_spend, 52);
	assert.equal(exhausted.buckets["12h"].spend, 52);
	k.exhaustedUntil = 0;
	info.budget_limits.push({ budget_duration: "24h", max_budget: 100, reset_at: reset });
	info.budget_limits_usage["24h"] = { current_spend: 100.01 };
	Object.assign(k, normalizeInfo(info, k.name, {}, now));
	assert.equal(budgetRow(k, endpoint, now).h24.spend, 100.01);
	assert.equal(budgetRow(k, endpoint, now).quota_state, "exhausted");
});

test("pickKey prefers remaining ratio, then lower inflight, then least recently used", () => {
	const now = Date.now();
	const mk = (name, spend, inflight, lastUsed) => {
		const k = makeKeyState(name, name);
		k.buckets["3h"] = { limit: 10, spend, reset: now + 3600_000, stale: false };
		k.inflight = inflight;
		k.lastUsed = lastUsed;
		return k;
	};
	const a = mk("a", 8, 0, 1); // ratio .2
	const b = mk("b", 2, 1, 1); // ratio .8, inflight 1
	const c = mk("c", 2, 0, 5); // ratio .8, inflight 0, more recent
	const d = mk("d", 2, 0, 2); // ratio .8, inflight 0, older
	const picked = pickKey([a, b, c, d], now);
	assert.equal(picked.name, "d");

	const excluded = pickKey([a, b, c, d], now, new Set(["d"]));
	assert.equal(excluded.name, "c");

	const disabled = mk("e", 0, 0, 0);
	disabled.disabled = true;
	assert.notEqual(pickKey([disabled], now)?.name, "e");
});

test("computeSignal covers healthy / exhausted / disabled states", () => {
	const now = Date.now();
	const k1 = makeKeyState("k1", "v");
	k1.buckets["3h"] = { limit: 10, spend: 2, reset: now + 3600_000, stale: false };
	const k2 = makeKeyState("k2", "v");
	k2.buckets["3h"] = { limit: 10, spend: 2, reset: now + 3600_000, stale: false };
	let s = computeSignal([k1, k2], now, now);
	assert.equal(s.schema, SCHEMA);
	assert.equal(s.state, "healthy");
	assert.equal(s.signal.quota.binding, "3h");
	assert.equal(s.data_sources.enabled, 2);

	k2.buckets["3h"].spend = 10;
	s = computeSignal([k1, k2], now, now);
	assert.equal(s.state, "flaky");
	assert.deepEqual(s.signal.quota.exhausted_keys, ["k2"]);

	k1.buckets["3h"].spend = 10;
	s = computeSignal([k1, k2], now, now);
	assert.equal(s.state, "quota_cooldown");
	assert.equal(s.retry.reason, "quota-reset");

	k1.disabled = true;
	k2.disabled = true;
	s = computeSignal([k1, k2], now, now);
	assert.equal(s.state, "quota_cooldown");
	assert.equal(s.summary, "all keys disabled");

	s = computeSignal([], now, now);
	assert.equal(s.state, "unknown");
	assert.equal(s.confidence, "degraded");
});

test("rpm window helpers are pure and enforce the 60s window", () => {
	const now = 10_000_000;
	const times = [now - 61_000, now - 59_000, now - 1_000];
	const trimmed = trimRpmTimes(times, now);
	assert.deepEqual(trimmed, [now - 59_000, now - 1_000]);
	assert.equal(times.length, 3, "input array must not be mutated");

	const k = makeKeyState("k", "v");
	k.rpmLimit = 2;
	k.rpmTimes = [now - 61_000, now - 59_000, now - 1_000];
	assert.equal(rpmBlocked(k, now), true);
	assert.equal(k.rpmTimes.length, 3, "rpmBlocked must not mutate rpmTimes");
});

test("failure helpers are deterministic", () => {
	assert.equal(parseRetryAfterSeconds("7"), 7);
	assert.equal(parseRetryAfterSeconds("0"), null);
	assert.equal(parseRetryAfterSeconds("bogus"), null);
	assert.equal(parseRetryAfterSeconds(new Date(5000).toUTCString(), 1000), 4);
	assert.equal(failureCooldownMs("rpm", 0, null), 2000);
	assert.equal(failureCooldownMs("rpm", 0, "120"), 60_000);
	assert.equal(failureCooldownMs("rpm", 0, "0.2"), 1000);
	assert.equal(failureCooldownMs("upstream", 0), 2000);
	assert.equal(failureCooldownMs("upstream", 1), 4000);
	assert.equal(failureCooldownMs("upstream", 99), 30_000);
});

test("resolveBudgetUntil picks explicit bucket reset, h24 reset, or CST midnight", () => {
	const now = Date.parse("2026-12-27T02:00:00Z"); // 10:00 CST
	const k = makeKeyState("k", "v");
	k.buckets["12h"] = { limit: 70, spend: 70, reset: now + 7_200_000, stale: false };
	assert.equal(resolveBudgetUntil(k, now, "over 12h budget"), now + 7_200_000);

	const k2 = makeKeyState("k2", "v");
	k2.h24 = { limit: 100, spend: 100, reset: now + 3_600_000, stale: false };
	assert.equal(resolveBudgetUntil(k2, now, "budget exceeded"), now + 3_600_000);

	const k3 = makeKeyState("k3", "v");
	assert.equal(resolveBudgetUntil(k3, now, "budget exceeded"), cstNextMidnightMs(now));
	assert.ok(resolveBudgetUntil(k3, now, "") > now);
});

test("computeSignal aggregates per-upstream group status and available key counts", () => {
	const now = Date.parse("2026-12-27T02:00:00Z");
	const upstreams = [
		{ name: "a", url: "http://a.test", weight: 1 },
		{ name: "b", url: "http://b.test", weight: 1 },
	];
	const a1 = makeKeyState("a1", "v");
	const a2 = makeKeyState("a2", "v");
	a2.buckets["3h"] = { limit: 10, spend: 10, reset: now + 3_600_000, stale: false };
	const b1 = makeKeyState("b1", "v");
	const health = new Map([
		["a", markUpstreamSuccess(undefined)],
		["b", markUpstreamFailure(undefined, now, "ECONNREFUSED")],
	]);
	const keyGroups = new Map([
		["a1", "a"],
		["a2", "a"],
		["b1", "b"],
	]);
	const s = computeSignal([a1, a2, b1], now, now, { upstreams, keyGroups, upstreamHealth: health });
	assert.equal(s.schema, SCHEMA);
	assert.equal(s.signal.upstream.groups.a.status, "degraded");
	assert.equal(s.signal.upstream.groups.a.healthy, true);
	assert.equal(s.signal.upstream.groups.a.available_keys, 1);
	assert.equal(s.signal.upstream.groups.a.enabled_keys, 2);
	assert.equal(s.signal.upstream.groups.b.status, "unavailable");
	assert.equal(s.signal.upstream.groups.b.healthy, false);
	assert.equal(s.signal.upstream.groups.b.available_keys, 1);
	assert.equal(s.signal.upstream.groups.b.available_keys, 1);
	assert.equal(s.signal.upstream.groups.b.fail_count, 1);
	assert.equal(s.signal.upstream.groups.b.last_error, "ECONNREFUSED");
	assert.ok(s.signal.upstream.groups.b.unavailable_until > Math.floor(now / 1000));
	assert.deepEqual(s.signal.upstream.degraded_groups, ["b"]);
	assert.equal(s.signal.rpm.available_keys, 2);

	// 没有 context 时保持旧字段形态（groups 为空对象，向后兼容）
	const legacy = computeSignal([a1, a2, b1], now, now);
	assert.deepEqual(legacy.signal.upstream.groups, {});
});

test("config schema validates version and unknown fields while keeping legacy keys.json compatible", () => {
	const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "pool-gate-config-"));
	const file = path.join(tmp, "keys.json");
	const prev = process.env.POOL_SIGNAL_CONFIG;
	process.env.POOL_SIGNAL_CONFIG = file;
	try {
		const legacy = {
			upstream: "http://legacy.test/",
			listen: "127.0.0.1:4100",
			models: ["deepseek-flash"],
			keys: [{ name: "k1", value: "v1", group: "default" }],
			disabledKeys: [],
		};
		fs.writeFileSync(file, JSON.stringify(legacy));
		const cfg = loadConfig();
		assert.equal(cfg.version, CONFIG_VERSION);
		assert.equal(cfg.upstream, "http://legacy.test");
		assert.equal(cfg.listen, "127.0.0.1:4100");
		assert.equal(cfg.keys.length, 1);
		assert.equal(cfg.keys[0].upstream, "default");

		fs.writeFileSync(file, JSON.stringify({ version: CONFIG_VERSION, ...legacy }));
		assert.equal(loadConfig().version, CONFIG_VERSION);

		const badConfigs = [
			[{ upstreams: [{ name: "a", url: "http://a.test", retry_policy: "same_keyy" }] }, /retry_policy/],
			[{ ...legacy, unknownTop: 1 }, /未知字段 "unknownTop"/],
			[{ ...legacy, keys: [{ name: "k1", value: "v1", typoField: true }] }, /keys\[0\] 未知字段 "typoField"/],
			[
				{
					upstreams: [{ name: "a", url: "http://a.test", typo: 1 }],
					keys: [],
				},
				/upstreams\[0\] 未知字段 "typo"/,
			],
			[
				{
					upstreams: [
						{ name: "a", url: "http://a.test", health_check: { interval_s: 10, typo: 1 } },
					],
					keys: [],
				},
				/health_check 未知字段 "typo"/,
			],
		];
		for (const [bad, re] of badConfigs) {
			fs.writeFileSync(file, JSON.stringify(bad));
			assert.throws(() => loadConfig(), re);
		}
		assert.throws(
			() => validateConfigObject({ version: 2, keys: [] }),
			/不支持的 version=2/,
		);
		assert.throws(() => validateConfigObject([]), /顶层必须是 JSON 对象/);
	} finally {
		if (prev === undefined) delete process.env.POOL_SIGNAL_CONFIG;
		else process.env.POOL_SIGNAL_CONFIG = prev;
		fs.rmSync(tmp, { recursive: true, force: true });
	}
});

// ---------------------------------------------------------------------------
// 网关 e2e（假上游）
// ---------------------------------------------------------------------------

class FakeUpstream {
	constructor() {
		this.calls = [];
		this.mode = "budget_then_ok";
		this.server = http.createServer((req, res) => this.handle(req, res));
	}
	start() {
		return new Promise((resolve) => {
			this.server.listen(0, "127.0.0.1", () => {
				this.port = this.server.address().port;
				resolve(this.port);
			});
		});
	}
	keySpend(key) {
		return key.endsWith("k1value") ? 70.0 : 10.0;
	}
	chatCalls() {
		return this.calls.filter((c) => c[0] === "chat");
	}
	handle(req, res) {
		if (req.method === "GET" && req.url.startsWith("/key/info")) {
			const key = (req.headers.authorization || "").replace("Bearer ", "");
			this.calls.push(["keyinfo", key, null]);
			const info = {
				budget_limits: [
					{
						budget_duration: "12h",
						max_budget: 70.0,
						reset_at: "2030-01-01T00:00:00+08:00",
					},
				],
				budget_limits_usage: { "12h": { current_spend: this.keySpend(key) } },
				max_budget: 70.0,
				spend: this.keySpend(key),
				budget_reset_at: "2030-01-01T00:00:00+08:00",
				rpm_limit: 20,
				max_parallel_requests: 10,
			};
			const body = Buffer.from(JSON.stringify({ info }));
			res.writeHead(200, { "Content-Type": "application/json", "Content-Length": body.length });
			res.end(body);
			return;
		}
		const chunks = [];
		req.on("data", (c) => chunks.push(c));
		req.on("end", () => {
			const body = Buffer.concat(chunks);
			const key = (req.headers.authorization || "").replace("Bearer ", "");
			this.calls.push(["chat", key, body]);
			const idx = this.chatCalls().length;
			const mode = this.mode;
			if (mode === "budget_then_ok" && idx === 1) {
				this.json(res, 422, {
					message: "ExceededBudget: Key over 12h budget. Spend=$70.00, Limit=$70.00",
					type: "budget_exceeded",
				});
				return;
			}
			if (mode === "passthrough_400") {
				this.json(res, 400, { error: { message: "context window exceeded" } });
				return;
			}
			if (mode === "not_found") {
				this.json(res, 404, { error: { message: "model not found" } });
				return;
			}
			if (mode === "responses_502_once") {
				if (idx === 1) return this.json(res, 502, { error: { message: "bad gateway" } });
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				res.write('data: {"type":"response.output_text.delta","delta":"replayed"}\n\n');
				res.end('data: {"type":"response.completed","response":{"status":"completed"}}\n\n');
				return;
			}
			if (mode === "rpm_once" && idx === 1) {
				res.setHeader("Retry-After", "1");
				return this.json(res, 429, { error: { message: "rate limit exceeded" } });
			}
			if (mode === "daily_free_quota_once" && idx === 1) {
				return this.json(res, 429, {
					code: "rate_limit_error",
					message: "You have used your daily free quota. It resets at midnight Beijing time.",
					type: "rate_limit_error",
				});
			}
			if (mode === "concurrent_503" && idx <= 2) {
				// Both requests must hold a slot before either failure cools the key.
				if (idx === 1) {
					this.pending503 = res;
					return;
				}
				const busy = { error: { message: "upstream overloaded" } };
				this.json(this.pending503, 503, busy);
				setTimeout(() => this.json(res, 503, busy), 50);
				return;
			}
			if (mode === "server_error") {
				this.json(res, 503, { error: { message: "upstream overloaded" } });
				return;
			}
			if (mode.startsWith("status_")) {
				this.json(res, Number(mode.slice(7)), { error: { message: "request rejected", type: "invalid_request_error" } });
				return;
			}
			if (mode === "sse") {
				res.writeHead(200, { "Content-Type": "text/event-stream", Connection: "close" });
				res.write('data: {"delta":"hi"}\n\n');
				setTimeout(() => {
					res.end('data: {"done":true}\n\n');
				}, 30);
				return;
			}
			if (mode === "sse_error_once" || mode === "sse_error_always") {
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				if (mode === "sse_error_once" && idx !== 1) {
					res.write('data: {"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":null}]}\n\n');
					res.end('data: [DONE]\n\n');
					return;
				}
				res.write('data: {"choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}\n\n');
				res.write('data: {"choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":null}]}\n\n');
				setTimeout(() => {
					res.write(
						'data: {"error":{"message":"litellm.APIConnectionError: APIConnectionError: OpenAIException - Response payload is not completed: <TransferEncodingError: 400>","type":null,"param":null,"code":"500"}}\n\n',
					);
					res.end();
				}, 20);
				return;
			}
			if (mode === "sse_error_mid_always") {
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				res.write('data: {"choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}\n\n');
				setTimeout(() => {
					res.write('data: {"choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":null}]}\n\n');
					setTimeout(() => {
						res.write('data: {"error":{"message":"litellm.APIConnectionError: boom","code":"500"}}\n\n');
						res.end();
					}, 20);
				}, 20);
				return;
			}
			if (mode === "native_failed" || mode === "native_failed_cut") {
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				const event = { type: "response.failed", response: {
					status: "failed", error: { code: "content_policy_violation", message: "request blocked" },
				} };
				res.write(`event: response.failed\ndata: ${JSON.stringify(event)}\n\n`);
				if (mode === "native_failed_cut") setTimeout(() => res.destroy(), 20);
				else res.end();
				return;
			}
			if (mode === "refuse_400_once" && idx === 1) {
				this.json(res, 400, {
					error: {
						message: "Your request was rejected because it contains privacy-sensitive content",
						type: "content_policy_violation",
						code: "content_policy_violation",
					},
				});
				return;
			}
			if (mode === "refuse_403_once" && idx === 1) {
				this.json(res, 403, {
					error: { message: "请求包含隐私敏感信息，已被安全策略拒绝" },
				});
				return;
			}
			if (mode === "refuse_sse_once" && idx === 1) {
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				res.end(
					'data: {"error":{"message":"content policy: sensitive content blocked","type":"content_policy_violation"}}\n\n',
				);
				return;
			}
			if (mode === "refuse_sse_mid_once" && idx === 1) {
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				res.write('data: {"choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":null}]}\n\n');
				setTimeout(() => {
					res.write(
						'data: {"error":{"message":"privacy filter blocked the request","code":"content_filter"}}\n\n',
					);
					res.end();
				}, 15);
				return;
			}
			if (mode === "refuse_json_once" && idx === 1) {
				this.json(res, 200, {
					error: {
						message: "Request blocked by privacy/safety policy",
						type: "content_policy_violation",
						code: "content_policy_violation",
					},
				});
				return;
			}
			if (mode === "json_error_once") {
				if (idx === 1) {
					this.json(res, 200, {
						error: {
							message: "litellm.APIConnectionError: APIConnectionError: OpenAIException - boom",
							type: null,
							code: "500",
						},
					});
					return;
				}
				this.json(res, 200, {
					id: "cmpl-ok",
					object: "chat.completion",
					choices: [{ index: 0, message: { role: "assistant", content: "ok" }, finish_reason: "stop" }],
				});
				return;
			}
			if (mode === "truncate_first" && idx === 1) {
				// 200 头已发出但一字节正文都没有就断流：网关应换 key 重试
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				res.flushHeaders();
				setTimeout(() => res.destroy(), 10);
				return;
			}
			if (mode === "truncate_nonstream" && idx === 1) {
				// 非流式 200 响应正文中途截断：网关缓冲整包应能换 key 重试
				res.writeHead(200, { "Content-Type": "application/json" });
				res.write('{"id":"cmpl-partial","choices":[');
				setTimeout(() => res.destroy(), 10);
				return;
			}
			if (mode === "truncate_mid") {
				// 已透传一块数据后上游断流
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				res.write('data: {"delta":"hi"}\n\n');
				setTimeout(() => res.destroy(), 15);
				return;
			}
			if (mode === "hang_first") {
				// 200 头后永不吐数据（配合 first_byte_timeout_s）
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				res.flushHeaders();
				return;
			}
			if (mode === "stall_mid") {
				// 透传一块后静默（配合 stream_idle_timeout_s）
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				res.write('data: {"delta":"hi"}\n\n');
				return;
			}
			this.json(res, 200, {
				id: "cmpl-test",
				object: "chat.completion",
				choices: [{ index: 0, message: { role: "assistant", content: "ok" } }],
			});
		});
	}
	json(res, status, obj) {
		const body = Buffer.from(JSON.stringify(obj));
		res.writeHead(status, { "Content-Type": "application/json", "Content-Length": body.length });
		res.end(body);
	}
	stop() {
		this.server.closeAllConnections?.();
		return new Promise((resolve) => this.server.close(() => resolve()));
	}
}

class GatewayHarness {
	constructor(upstreamPort, keys, policy, overrides = {}, serverOptions = {}) {
		const { Pool } = this._mods.pool;
		const { createGatewayServer } = this._mods.server;
		this.tmp = fs.mkdtempSync(path.join(os.tmpdir(), "pool-gate-test-"));
		this.cfgPath = path.join(this.tmp, "keys.json");
		this.stateDir = path.join(this.tmp, "state");
		keys = keys || [
			{ name: "k1", value: "k1value" },
			{ name: "k2", value: "k2value" },
		];
		fs.writeFileSync(
			this.cfgPath,
			JSON.stringify({
				upstream: `http://127.0.0.1:${upstreamPort}`,
				listen: "127.0.0.1:0",
				models: ["deepseek-flash"],
				keys,
				disabledKeys: [],
				timeout_s: 5,
				...overrides,
			}),
		);
		process.env.POOL_SIGNAL_CONFIG = this.cfgPath;
		process.env.POOL_SIGNAL_STATE_DIR = this.stateDir;
		process.env.POOL_SIGNAL_CACHE = path.join(this.tmp, "buckets.json");
		this.pool = new Pool(this._mods.config.loadConfig(), policy ? { policy } : {});
		this.gateway = createGatewayServer(this.pool, serverOptions);
		this.server = this.gateway.server;
	}
	async start() {
		await new Promise((resolve) => this.server.listen(0, "127.0.0.1", resolve));
		this.port = this.server.address().port;
		return this;
	}
	request(method, reqPath, body, headers = {}) {
		return new Promise((resolve, reject) => {
			const data = body !== undefined ? Buffer.from(JSON.stringify(body)) : null;
			const req = http.request(
				{
					hostname: "127.0.0.1",
					port: this.port,
					path: reqPath,
					method,
					headers: { "Content-Type": "application/json", ...headers },
				},
				(res) => {
					const chunks = [];
					res.on("data", (c) => chunks.push(c));
					res.on("end", () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }));
					res.on("aborted", () => reject(new Error("client response aborted")));
					res.on("error", reject);
				},
			);
			req.on("error", reject);
			if (data) req.write(data);
			req.end();
		});
	}
	async stop() {
		this.pool.stop();
		await new Promise((resolve) => this.server.close(resolve));
		fs.rmSync(this.tmp, { recursive: true, force: true });
	}
}

// 延迟加载 src/*.ts（在环境变量设置前不碰 IO）
GatewayHarness.prototype._mods = {
	pool: await import("../src/pool.ts"),
	server: await import("../src/server.ts"),
	config: await import("../src/config.ts"),
};

function assertPoolKeysHealthy(g, label) {
	for (const k of g.pool.keys.values()) {
		assert.equal(k.cooldownUntil, 0, `${label}: ${k.name} must not cool`);
		assert.equal(k.exhaustedUntil, 0, `${label}: ${k.name} must not exhaust`);
		assert.equal(k.disabled, false, `${label}: ${k.name} must not disable`);
		assert.equal(k.failCount, 0, `${label}: ${k.name} must not count failure`);
		assert.equal(g.pool.keyState(k), "ok", `${label}: ${k.name} stays healthy`);
	}
}

test("user rejection survives refresh/restart but not stale signals, other groups or the next day", async (t) => {
	const g = new GatewayHarness(0);
	t.after(() => g.stop());
	const reset = cstNextMidnightMs(Date.now());
	g.pool.fetchImpl = async () => ({ ok: true, info: { spend: 4749, max_budget: null } });
	const k = g.pool.acquireKey();
	await g.pool.noteFailure(k, "budget", { body: JSON.stringify({
		error: { message: "ExceededBudget: User=test-account exceeded budget. Spend=100.38, Budget=100.0" },
	}) });
	await g.pool.refreshAll();
	const snapshot = g.pool.computeSignal();
	assert.ok(!JSON.stringify(snapshot).includes("test-account"));
	assert.equal(k.h24.spend, 100.38);
	assert.equal(k.exhaustedUntil, reset);
	const now = Date.now();
	const fresh = new g.pool.constructor(loadConfig());
	const other = fresh.keys.get(k.name);
	restoreBudgetHolds(fresh, { ...snapshot, ts: snapshot.ts - 100 }, now);
	restoreBudgetHolds(fresh, { ...snapshot, keys: snapshot.keys.map((r) => ({ ...r, upstream: "other" })) }, now);
	restoreBudgetHolds(fresh, { ...snapshot, ts: reset / 1000 }, reset);
	assert.equal(other.exhaustedUntil, 0);
	restoreBudgetHolds(fresh, snapshot, now);
	const row = budgetRow(other, fresh.upstreamForKey(other), now);
	assert.equal(row.h24.user_reported, true);
	assert.equal(row.h24.spend, 100.38);
	assert.equal(row.quota_state, "exhausted");
});

test("unavailable reports only matching model keys, not a different healthy group or earlier 3h reset", async (t) => {
	const g = await new GatewayHarness(0, [
		{ name: "k", value: "fake" }, { name: "alt", value: "other", upstream: "alt" },
	], null, { upstreams: [
		{ name: "default", url: "http://127.0.0.1:1", models: ["a"] },
		{ name: "alt", url: "http://127.0.0.1:1", models: ["b"] },
	] }).start();
	t.after(() => g.stop());
	const k = g.pool.keys.get("k");
	const now = Date.now();
	k.buckets["3h"] = { spend: 30, limit: 30, reset: now + 120_000 };
	k.exhaustedUntil = now + 3600_000;
	assert.equal(g.pool.computeSignal().state, "flaky");
	assert.equal(g.pool.computeSignal(now, "a").retry.until_in_s, 3600);
	const r = await g.request("POST", "/v1/chat/completions", { model: "a" });
	assert.equal(r.status, 429);
	assert.equal(r.headers["x-pool-state"], "quota_cooldown");
	assert.ok(Number(r.headers["retry-after"]) > 3590);
});

async function sameKeyGateway(t, mode, options = {}) {
	const up = new FakeUpstream();
	up.mode = mode;
	await up.start();
	const g = await new GatewayHarness(up.port, options.keys, null, {
		max_attempts: 2,
		upstreams: [{ name: "p", url: "http://127.0.0.1:" + up.port, key_info: false,
			retry_policy: "same_key", protocol: options.protocol, key_binding: options.keyBinding }],
	}).start();
	t.after(async () => { await g.stop(); await up.stop(); });
	return { g, up };
}

test("same_key: 502 then Responses SSE success replays identical bytes with original key", async (t) => {
	const { g, up } = await sameKeyGateway(t, "responses_502_once", { protocol: "openai-responses" });
	const r = await g.request("POST", "/v1/chat/completions", {
		model: "gpt-test", stream: true, messages: [{ role: "user", content: "hello" }],
	});
	assert.equal(r.status, 200);
	assert.match(r.body.toString(), /replayed/);
	const calls = up.chatCalls();
	assert.equal(calls.length, 2);
	assert.deepEqual(calls[0], calls[1]);
	assert.equal(JSON.parse(calls[0][2]).input[0].content[0].text, "hello");
	assert.equal([...g.pool.keys.values()].reduce((sum, k) => sum + k.rpmTimes.length, 0), 2);
	assertPoolKeysHealthy(g, "recovered");
	assert.equal(g.pool.upstreamState("p").failCount, 0);
});

test("same_key: concurrent 503s extend cooldown without spending a slot, RPM or attempt", async (t) => {
	const { g, up } = await sameKeyGateway(t, "concurrent_503", {
		keys: [{ name: "only", value: "fake" }], keyBinding: "session",
	});
	const key = g.pool.keys.get("only");
	const acquire = g.pool.acquireRoute.bind(g.pool);
	const waiting = [];
	t.mock.method(g.pool, "acquireRoute", (exclude, opts) => {
		const route = acquire(exclude, opts);
		if (!route && opts.pinned) waiting.push([key.inflight, key.rpmTimes.length]);
		return route;
	});
	const sessions = ["a", "b"];
	const results = await Promise.all(sessions.map(input => g.request("POST", "/v1/responses",
		{ model: "gpt-test", input }, { "x-session-affinity": input })));
	assert.deepEqual(results.map(r => r.status), [200, 200]);
	assert.ok(waiting.length > 0);
	for (const snapshot of waiting) assert.deepEqual(snapshot, [0, 2]);
	const calls = up.chatCalls();
	assert.deepEqual(calls.map(c => c[1]), Array(4).fill("fake"));
	for (const session of sessions) {
		const pair = calls.filter(c => JSON.parse(c[2]).input === session);
		assert.equal(pair.length, 2);
		assert.deepEqual(pair[0], pair[1]);
	}
	assert.equal(key.rpmTimes.length, 4);
	assert.equal(key.inflight, 0);
});

test("same_key: extension shares the 60s wait budget with the first backoff", { timeout: 8000 }, async (t) => {
	const { g, up } = await sameKeyGateway(t, "server_error");
	const acquire = g.pool.acquireRoute.bind(g.pool);
	let extended = false;
	t.mock.method(g.pool, "acquireRoute", (exclude, opts) => {
		// After the first 2s, another 59s would fit a per-wait cap, but not the request budget.
		if (opts.pinned && !extended) {
			opts.pinned.key.cooldownUntil = Date.now() + 59_000;
			extended = true;
		}
		return acquire(exclude, opts);
	});
	const r = await g.request("POST", "/v1/responses", {});
	assert.equal(r.status, 503);
	assert.match(r.body.toString(), /upstream overloaded/);
	assert.equal(up.chatCalls().length, 1);
	assert.equal(g.pool.acquireRoute.mock.callCount(), 2);
});

test("same_key: long Retry-After returns the upstream error without replay", { timeout: 5000 }, async (t) => {
	const { g, up } = await sameKeyGateway(t, "server_error");
	up.server.prependListener("request", (_, res) => res.setHeader("Retry-After", "61"));
	const r = await g.request("POST", "/v1/responses", {});
	assert.equal(r.status, 503);
	assert.equal(r.headers["retry-after"], "61");
	assert.equal(up.chatCalls().length, 1);
});

test("same_key: a single key still retries; last HTTP 502 is not rewritten to pool 429", async (t) => {
	const { g, up } = await sameKeyGateway(t, "status_502", { keys: [{ name: "only", value: "fake" }] });
	const r = await g.request("POST", "/v1/responses", { model: "gpt-test" });
	assert.equal(r.status, 502);
	assert.match(r.body.toString(), /rejected/);
	assert.equal(up.chatCalls().length, 2);
	assert.equal(g.pool.keys.get("only").inflight, 0);
	assert.equal(g.pool.keys.get("only").failCount, 2);
});

test("same_key: RPM waits for Retry-After and retries rather than rotating", async (t) => {
	const { g, up } = await sameKeyGateway(t, "rpm_once");
	const started = Date.now();
	const r = await g.request("POST", "/v1/responses", {});
	assert.equal(r.status, 200);
	assert.ok(Date.now() - started >= 990);
	assert.equal(up.chatCalls().length, 2);
	assert.deepEqual(...up.chatCalls());
});

test("same_key: connection loss before headers retries on the original endpoint, not a healthy alternate", async (t) => {
	const up = new FakeUpstream();
	const alt = new FakeUpstream();
	await up.start();
	await alt.start();
	let disconnected = false;
	up.server.prependListener("request", (req, res) => {
		if (disconnected) return;
		disconnected = true;
		res.destroy();
	});
	up.mode = "ok";
	const g = await new GatewayHarness(up.port, [
		{ name: "first", value: "first-value", upstream: "first" },
		{ name: "other", value: "other-value", upstream: "other" },
	], null, { upstreams: [
		{ name: "first", url: "http://127.0.0.1:" + up.port, retry_policy: "same_key" },
		{ name: "other", url: "http://127.0.0.1:" + alt.port },
	] }).start();
	t.after(async () => { await g.stop(); await up.stop(); await alt.stop(); });
	const r = await g.request("POST", "/v1/responses", { model: "x" });
	assert.equal(r.status, 200);
	assert.equal(g.pool.keys.get("first").rpmTimes.length, 2);
	assert.equal(alt.calls.length, 0);
});

test("same_key: no fallback or replay on terminal errors", async (t) => {
	for (const [mode, status] of [["refuse_400_once", 400], ["status_401", 401], ["status_402", 402], ["budget_then_ok", 422]]) {
		await t.test(mode, async (t) => {
			const { g, up } = await sameKeyGateway(t, mode);
			const r = await g.request("POST", "/v1/responses", {});
			assert.equal(r.status, status);
			assert.equal(up.chatCalls().length, 1);
		});
	}
});

test("same_key: cooldown cannot mask other blockers or a changed route", async (t) => {
	const { g } = await sameKeyGateway(t, "status_502");
	const route = g.pool.acquireRoute();
	const { key } = route;
	g.pool.releaseKey(key);
	function assertBlocked(reason) {
		let block;
		assert.equal(g.pool.acquireRoute(new Set(), { pinned: route, onPinnedBlocked: b => { block = b; } }), null);
		assert.equal(block?.reason, reason);
	}
	key.cooldownUntil = Date.now() + 30_000;
	key.lastError = "upstream";
	assertBlocked("cooldown");
	key.rpmLimit = 1;
	assertBlocked("rpm");
	key.rpmLimit = null;
	key.inflight = key.maxParallel = 1;
	assertBlocked("parallel");
	key.inflight = 0;
	key.exhaustedUntil = key.cooldownUntil;
	assertBlocked("exhausted");
	key.exhaustedUntil = 0;
	key.lastError = "payment";
	assertBlocked("payment");
	key.lastError = "rpm";
	assertBlocked("cooldown");
	key.buckets["3h"] = { spend: 10, limit: 10, reset: key.cooldownUntil };
	assertBlocked("budget");
	delete key.buckets["3h"];
	const custom = t.mock.method(g.pool.policy, "blockReason", () => "untrusted policy detail");
	assertBlocked("policy");
	custom.mock.restore();
	key.disabled = true;
	assertBlocked("disabled");
	const cfg = JSON.parse(fs.readFileSync(g.cfgPath));
	cfg.keys.find((k) => k.name === key.name).value = "new";
	fs.writeFileSync(g.cfgPath, JSON.stringify(cfg));
	g.pool.reload();
	assertBlocked("key_changed");
	cfg.upstreams[0].url += "/changed";
	fs.writeFileSync(g.cfgPath, JSON.stringify(cfg));
	g.pool.reload();
	assertBlocked("upstream_changed");
});

test("budget 422 rotates key and writes pool-signal/1 signal", async () => {
	const up = new FakeUpstream();
	await up.start();
	const g = await new GatewayHarness(up.port).start();
	try {
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 200);
		assert.equal(JSON.parse(r.body.toString()).choices[0].message.content, "ok");
		const calls = up.chatCalls();
		assert.equal(calls.length, 2);
		assert.notEqual(calls[0][1], calls[1][1]);
		const sigPath = path.join(process.env.POOL_SIGNAL_STATE_DIR, "signal.json");
		const payload = JSON.parse(fs.readFileSync(sigPath, "utf8"));
		assert.equal(payload.schema, "pool-signal/1");
		assert.ok(payload.signal.quota.exhausted_keys.length > 0);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("400 passthrough does not rotate", async () => {
	const up = new FakeUpstream();
	up.mode = "passthrough_400";
	await up.start();
	const g = await new GatewayHarness(up.port).start();
	try {
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 400);
		assert.match(r.body.toString(), /context window exceeded/);
		assert.equal(up.chatCalls().length, 1);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("all exhausted returns 429 + Retry-After + x-pool-state", async () => {
	const up = new FakeUpstream();
	await up.start();
	const g = await new GatewayHarness(up.port, [{ name: "k1", value: "k1value" }]).start();
	try {
		await g.pool.refreshAll();
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 429);
		assert.equal(r.headers["x-pool-state"], "quota_cooldown");
		assert.ok(Number(r.headers["retry-after"]) >= 1);
		assert.equal(JSON.parse(r.body.toString()).error.type, "pool_unavailable");
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("truncated non-stream response is retried transparently (buffered)", async () => {
	const up = new FakeUpstream();
	up.mode = "truncate_nonstream";
	await up.start();
	const g = await new GatewayHarness(up.port).start();
	try {
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 200);
		assert.equal(JSON.parse(r.body.toString()).choices[0].message.content, "ok");
		const calls = up.chatCalls();
		assert.equal(calls.length, 2);
		assert.notEqual(calls[0][1], calls[1][1]);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("truncated upstream before first byte rotates key and retries", async () => {
	const up = new FakeUpstream();
	up.mode = "truncate_first";
	await up.start();
	const g = await new GatewayHarness(up.port).start();
	try {
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 200);
		assert.equal(JSON.parse(r.body.toString()).choices[0].message.content, "ok");
		const calls = up.chatCalls();
		assert.equal(calls.length, 2);
		assert.notEqual(calls[0][1], calls[1][1], "重试应换 key");
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("first_byte_timeout rotates key when upstream sends headers but no body", async () => {
	const up = new FakeUpstream();
	up.mode = "hang_first";
	await up.start();
	const g = await new GatewayHarness(up.port, undefined, undefined, { first_byte_timeout_s: 0.1 }).start();
	try {
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			stream: true,
			messages: [{ role: "user", content: "hi" }],
		});
		// 两次都 hang（同 mode）：轮换完两个 key 后全池不可用返回 429
		assert.equal(r.status, 429);
		assert.equal(JSON.parse(r.body.toString()).error.type, "pool_unavailable");
		const calls = up.chatCalls();
		assert.equal(calls.length, 2);
		assert.notEqual(calls[0][1], calls[1][1]);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("mid-stream truncation marks upstream/key failure and closes client with error", async () => {
	const up = new FakeUpstream();
	up.mode = "truncate_mid";
	await up.start();
	const g = await new GatewayHarness(up.port).start();
	try {
		await assert.rejects(
			() =>
				g.request("POST", "/v1/chat/completions", {
					model: "deepseek-flash",
					stream: true,
					messages: [{ role: "user", content: "hi" }],
				}),
			/aborted|socket hang up|ECONNRESET/i,
		);
		await new Promise((r) => setTimeout(r, 60));
		const health = g.pool.upstreamState("default");
		assert.equal(health.healthy, false);
		assert.match(health.lastError, /aborted|premature_close|truncated|stream/i);
		const k = g.pool.keys.get(up.chatCalls()[0][1].endsWith("k1value") ? "k1" : "k2");
		assert.ok(k.cooldownUntil > Date.now(), "断流 key 应进入短冷却");
		assert.ok(k.failCount >= 1);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("stream_idle_timeout aborts stalled stream and marks failure", async () => {
	const up = new FakeUpstream();
	up.mode = "stall_mid";
	await up.start();
	const g = await new GatewayHarness(up.port, undefined, undefined, { stream_idle_timeout_s: 0.1 }).start();
	try {
		await assert.rejects(
			() =>
				g.request("POST", "/v1/chat/completions", {
					model: "deepseek-flash",
					stream: true,
					messages: [{ role: "user", content: "hi" }],
				}),
			/aborted|socket hang up|ECONNRESET/i,
		);
		await new Promise((r) => setTimeout(r, 60));
		const health = g.pool.upstreamState("default");
		assert.equal(health.healthy, false);
		assert.match(health.lastError, /stream_idle_timeout/);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("stream_buffer: 200 SSE error event is retried transparently on another key", async () => {
	const up = new FakeUpstream();
	up.mode = "sse_error_once";
	await up.start();
	const g = await new GatewayHarness(up.port, undefined, undefined, { stream_buffer: true }).start();
	try {
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			stream: true,
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 200);
		const text = r.body.toString();
		assert.match(text, /"content":"ok"/);
		assert.match(text, /\[DONE\]/);
		assert.doesNotMatch(text, /APIConnectionError/);
		const calls = up.chatCalls();
		assert.equal(calls.length, 2);
		assert.notEqual(calls[0][1], calls[1][1]);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("stream_buffer 关闭时仍识别 SSE error event，记账并冷却 key", async () => {
	const up = new FakeUpstream();
	up.mode = "sse_error_mid_always";
	await up.start();
	const g = await new GatewayHarness(up.port).start();
	try {
		await assert.rejects(
			() =>
				g.request("POST", "/v1/chat/completions", {
					model: "deepseek-flash",
					stream: true,
					messages: [{ role: "user", content: "hi" }],
				}),
			/aborted|socket hang up|ECONNRESET/i,
		);
		await new Promise((r) => setTimeout(r, 60));
		const health = g.pool.upstreamState("default");
		assert.equal(health.healthy, false);
		assert.equal(health.lastError, "upstream_error_event");
		assert.doesNotMatch(JSON.stringify(g.pool.computeSignal()), /APIConnectionError|boom/);
		const keys = [...g.pool.keys.values()];
		assert.ok(keys.some((k) => k.cooldownUntil > Date.now()), "应冷却该 key");
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("非流式 200 JSON error body is treated as failure and retried", async () => {
	const up = new FakeUpstream();
	up.mode = "json_error_once";
	await up.start();
	const g = await new GatewayHarness(up.port).start();
	try {
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			stream: false,
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 200);
		assert.match(r.body.toString(), /cmpl-ok/);
		assert.equal(up.chatCalls().length, 2);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("successful GPT messages pass through without quality rules or conversation data in pool signals", async (t) => {
	const up = new FakeUpstream();
	up.mode = "ok";
	await up.start();
	t.after(() => up.stop());
	const g = await new GatewayHarness(up.port).start();
	t.after(() => g.stop());
	const body = {
		model: "gpt-test",
		messages: [
			{ role: "system", content: "session-marker: handoff" },
			{ role: "user", content: "content_policy_violation / 隐私 / 会话质量" },
		],
		metadata: { session_id: "session-marker", turns: 999 },
	};
	const r = await g.request("POST", "/v1/chat/completions", body);
	assert.equal(r.status, 200);
	assert.equal(r.headers["x-pool-error"], undefined);
	assert.equal(up.chatCalls().length, 1);
	assert.deepEqual(JSON.parse(up.chatCalls()[0][2]), body);
	assert.doesNotMatch(JSON.stringify(g.pool.computeSignal()), /session-marker|会话质量|content_policy_violation/);
});

test("a streaming Chat request receiving a Responses JSON refusal is not converted to an empty success", async (t) => {
	const up = new FakeUpstream();
	up.mode = "refuse_json_once";
	await up.start();
	t.after(() => up.stop());
	const g = await new GatewayHarness(up.port, undefined, undefined, {
		upstreams: [{ name: "default", url: "http://127.0.0.1:" + up.port, protocol: "openai-responses" }],
	}).start();
	t.after(() => g.stop());
	const r = await g.request("POST", "/v1/chat/completions", { model: "gpt-test", stream: true, messages: [] });
	assert.equal(r.status, 400);
	assert.equal(r.headers["x-pool-error"], "content_refusal");
	assert.equal(JSON.parse(r.body).error.code, "content_policy_violation");
	assert.equal(up.chatCalls().length, 1);
	assertPoolKeysHealthy(g, "JSON instead of SSE");
});

test("native Responses SSE keeps response.failed and stops replay even if the buffered connection breaks", async (t) => {
	for (const mode of ["native_failed", "native_failed_cut"]) {
		const up = new FakeUpstream();
		up.mode = mode;
		await up.start();
		t.after(() => up.stop());
		const g = await new GatewayHarness(up.port, undefined, undefined, { stream_buffer: true }).start();
		t.after(() => g.stop());
		const r = await g.request("POST", "/v1/responses", { model: "gpt-test", stream: true, input: "hello" });
		assert.equal(up.chatCalls().length, 1, mode);
		assert.equal(r.headers["x-pool-error"], "content_refusal", mode);
		assert.match(r.body.toString(), /event: response\.failed/);
		assertPoolKeysHealthy(g, mode);
		assert.equal(g.pool.upstreamState("default").healthy, true);
	}
});

test("HTTP 4xx content/privacy refusal is request-scoped and next request can retry", async () => {
	const up = new FakeUpstream();
	up.mode = "refuse_400_once";
	await up.start();
	const g = await new GatewayHarness(up.port, [
		{ name: "k1", value: "v1" },
		{ name: "k2", value: "v2" },
	]).start();
	try {
		await g.pool.refreshAll();
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "sensitive" }],
		});
		assert.equal(r.status, 400);
		assert.equal(r.headers["x-pool-error"], "content_refusal");
		assert.match(r.body.toString(), /privacy-sensitive/);
		assert.equal(up.chatCalls().length, 1, "refusal must not rotate keys or replay the request");
		assertPoolKeysHealthy(g, "HTTP refusal");
		const health = g.pool.upstreamState("default");
		assert.equal(health.healthy, true);
		assert.equal(health.failCount, 0);
		const sig = g.pool.computeSignal();
		assert.equal(sig.state, "healthy");
		assert.equal(sig.signal.rpm.available_keys, 2);
		// 下一次请求不被冷却阻塞，可立即重试并成功
		const r2 = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "normal" }],
		});
		assert.equal(r2.status, 200);
		assert.equal(JSON.parse(r2.body.toString()).choices[0].message.content, "ok");
		assert.equal(up.chatCalls().length, 2);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("HTTP 403 privacy refusal does not disable the key as auth failure", async () => {
	const up = new FakeUpstream();
	up.mode = "refuse_403_once";
	await up.start();
	const g = await new GatewayHarness(up.port).start();
	try {
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "sensitive" }],
		});
		assert.equal(r.status, 403);
		assert.equal(r.headers["x-pool-error"], "content_refusal");
		assert.equal(up.chatCalls().length, 1);
		assertPoolKeysHealthy(g, "403 refusal");
		assert.equal(g.pool.upstreamState("default").healthy, true);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("2xx SSE content/privacy refusal returns SSE error without rotating (stream_buffer off/on)", async () => {
	for (const streamBuffer of [false, true]) {
		const up = new FakeUpstream();
		up.mode = "refuse_sse_once";
		await up.start();
		const g = await new GatewayHarness(
			up.port,
			[
				{ name: "k1", value: "v1" },
				{ name: "k2", value: "v2" },
			],
			undefined,
			{ stream_buffer: streamBuffer },
		).start();
		try {
			await g.pool.refreshAll();
			const r = await g.request("POST", "/v1/chat/completions", {
				model: "deepseek-flash",
				stream: true,
				messages: [{ role: "user", content: "sensitive" }],
			});
			assert.equal(r.status, 200, `stream_buffer=${streamBuffer} status`);
			assert.match(String(r.headers["content-type"]), /text\/event-stream/);
			assert.equal(r.headers["x-pool-error"], "content_refusal");
			assert.match(r.body.toString(), /content_policy_violation/);
			assert.match(r.body.toString(), /\[DONE\]/);
			assert.equal(up.chatCalls().length, 1, `stream_buffer=${streamBuffer} must not rotate`);
			assertPoolKeysHealthy(g, `SSE refusal stream_buffer=${streamBuffer}`);
			const health = g.pool.upstreamState("default");
			assert.equal(health.healthy, true);
			assert.equal(health.failCount, 0);
			const r2 = await g.request("POST", "/v1/chat/completions", {
				model: "deepseek-flash",
				messages: [{ role: "user", content: "normal" }],
			});
			assert.equal(r2.status, 200);
		} finally {
			await g.stop();
			await up.stop();
		}
	}
});

test("2xx non-streaming JSON privacy error body returns 400 refusal without rotating", async () => {
	const up = new FakeUpstream();
	up.mode = "refuse_json_once";
	await up.start();
	const g = await new GatewayHarness(up.port, [
		{ name: "k1", value: "v1" },
		{ name: "k2", value: "v2" },
	]).start();
	try {
		await g.pool.refreshAll();
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			stream: false,
			messages: [{ role: "user", content: "sensitive" }],
		});
		assert.equal(r.status, 400);
		assert.equal(r.headers["x-pool-error"], "content_refusal");
		assert.match(r.body.toString(), /privacy\/safety policy/);
		assert.equal(up.chatCalls().length, 1);
		assertPoolKeysHealthy(g, "JSON refusal");
		assert.equal(g.pool.upstreamState("default").healthy, true);
		const r2 = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "normal" }],
		});
		assert.equal(r2.status, 200);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("mid-stream privacy SSE error ends stream cleanly without penalizing key/upstream", async () => {
	const up = new FakeUpstream();
	up.mode = "refuse_sse_mid_once";
	await up.start();
	const g = await new GatewayHarness(up.port, [
		{ name: "k1", value: "v1" },
		{ name: "k2", value: "v2" },
	]).start();
	try {
		await g.pool.refreshAll();
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			stream: true,
			messages: [{ role: "user", content: "sensitive" }],
		});
		assert.equal(r.status, 200);
		assert.match(r.body.toString(), /privacy filter blocked the request/);
		assert.equal(up.chatCalls().length, 1);
		assertPoolKeysHealthy(g, "mid-stream refusal");
		const health = g.pool.upstreamState("default");
		assert.equal(health.healthy, true);
		assert.equal(health.failCount, 0);
		assert.equal(g.pool.computeSignal().state, "healthy");
		const r2 = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "normal" }],
		});
		assert.equal(r2.status, 200);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("privacy refusal on one upstream is not replayed to another upstream", async () => {
	const a = new FakeUpstream();
	const b = new FakeUpstream();
	a.mode = "refuse_sse_once";
	b.mode = "ok";
	await a.start();
	await b.start();
	const g = await new GatewayHarness(
		0,
		[
			{ name: "k1", value: "v1", upstream: "a" },
			{ name: "k2", value: "v2", upstream: "b" },
		],
		undefined,
		{
			upstreams: [
				{ name: "a", url: `http://127.0.0.1:${a.port}`, weight: 1 },
				{ name: "b", url: `http://127.0.0.1:${b.port}`, weight: 1 },
			],
		},
	).start();
	try {
		await g.pool.refreshAll();
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			stream: true,
			messages: [{ role: "user", content: "sensitive" }],
		});
		assert.equal(r.status, 200);
		assert.equal(r.headers["x-pool-error"], "content_refusal");
		assert.equal(a.chatCalls().length, 1, "refusal upstream called once");
		assert.equal(b.chatCalls().length, 0, "sensitive request must not be replayed to upstream b");
		assert.equal(g.pool.upstreamState("a").healthy, true);
		assert.equal(g.pool.upstreamState("a").failCount, 0);
		for (const k of g.pool.keys.values()) {
			assert.equal(k.cooldownUntil, 0);
			assert.equal(k.failCount, 0);
			assert.equal(k.disabled, false);
		}
	} finally {
		await g.stop();
		await a.stop();
		await b.stop();
	}
});

test("2xx truncation still retries safely and the next request can proceed", async () => {
	const up = new FakeUpstream();
	up.mode = "truncate_mid";
	await up.start();
	const g = await new GatewayHarness(up.port).start();
	try {
		await assert.rejects(
			() =>
				g.request("POST", "/v1/chat/completions", {
					model: "deepseek-flash",
					stream: true,
					messages: [{ role: "user", content: "hi" }],
				}),
			/aborted|socket hang up|ECONNRESET/i,
		);
		await new Promise((r) => setTimeout(r, 40));
		// 断流仍按既有语义短冷却 key / 退避端点，但不会永久封死整池
		assert.ok([...g.pool.keys.values()].some((k) => k.cooldownUntil > Date.now()));
		up.mode = "ok";
		const r2 = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "normal" }],
		});
		assert.equal(r2.status, 200);
		assert.equal(JSON.parse(r2.body.toString()).choices[0].message.content, "ok");
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("SSE streaming is passed through", async () => {
	const up = new FakeUpstream();
	up.mode = "sse";
	await up.start();
	const g = await new GatewayHarness(up.port).start();
	try {
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			stream: true,
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 200);
		const text = r.body.toString();
		assert.match(text, /"delta":"hi"/);
		assert.match(text, /"done":true/);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("models and healthz endpoints", async () => {
	const up = new FakeUpstream();
	await up.start();
	const g = await new GatewayHarness(up.port).start();
	try {
		const models = await g.request("GET", "/v1/models");
		assert.equal(models.status, 200);
		assert.equal(JSON.parse(models.body.toString()).data[0].id, "deepseek-flash");
		const health = await g.request("GET", "/healthz");
		assert.equal(health.status, 200);
		assert.equal(JSON.parse(health.body.toString()).ok, true);
		const status = await g.request("GET", "/pool/status");
		assert.equal(JSON.parse(status.body.toString()).schema, "pool-signal/1");
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("multi-upstream config normalization, legacy compat and health backoff", () => {
	const legacy = normalizeUpstreams(undefined, "http://example.test/");
	assert.deepEqual(legacy, [{ name: "default", url: "http://example.test", weight: 1 }]);

	const multi = normalizeUpstreams(
		[
			{ name: "a", url: "http://a.test/", weight: 3, health_check: { interval_s: 30, timeout_s: 5 } },
			{ name: "b", url: "http://b.test" },
			{ name: "bad", url: "" },
		],
		"http://legacy.test",
	);
	assert.equal(multi.length, 2);
	assert.equal(multi[0].name, "a");
	assert.equal(multi[0].weight, 3);
	assert.deepEqual(multi[0].health_check, { interval_s: 30, timeout_s: 5 });
	assert.equal(multi[1].weight, 1);

	assert.equal(upstreamBackoffMs(0), 2000);
	assert.equal(upstreamBackoffMs(1), 4000);
	assert.equal(upstreamBackoffMs(99), 60_000);
	assert.equal(isUpstreamAvailable(undefined, 1000), true);
	let h = markUpstreamFailure(undefined, 1000, "ECONNREFUSED");
	assert.equal(h.healthy, false);
	assert.equal(h.unavailableUntil, 3000);
	assert.equal(isUpstreamAvailable(h, 2999), false);
	assert.equal(isUpstreamAvailable(h, 3000), true, "expired backoff allows half-open retry");
	h = markUpstreamFailure(h, 3000, "ECONNREFUSED");
	assert.equal(h.failCount, 2);
	assert.equal(h.unavailableUntil, 7000);
	h = markUpstreamSuccess(h);
	assert.equal(h.healthy, true);
	assert.equal(h.failCount, 0);
	assert.equal(isUpstreamAvailable(h, 3000), true);
});

test("health_check normalization defaults and active probe throttle/failure/recovery", async () => {
	const defaults = normalizeUpstreams([{ name: "a", url: "http://a.test", health_check: {} }]);
	assert.deepEqual(defaults[0].health_check, { interval_s: 30, timeout_s: 5 });

	const { probeUpstreamHealth } = await import("../src/upstream.ts");
	const probeServer = http.createServer((req, res) => {
		if (req.url === "/fail") {
			res.writeHead(503);
			res.end("down");
			return;
		}
		res.writeHead(404);
		res.end("not found");
	});
	await new Promise((resolve) => probeServer.listen(0, "127.0.0.1", resolve));
	const probePort = probeServer.address().port;
	try {
		const reachable = await probeUpstreamHealth(`http://127.0.0.1:${probePort}/`, 2);
		assert.equal(reachable.ok, true, "任何 <500 的 HTTP 响应都算可达");
		assert.equal(reachable.status, 404);
		const unhealthy = await probeUpstreamHealth(`http://127.0.0.1:${probePort}/fail`, 2);
		assert.equal(unhealthy.ok, false);
		assert.equal(unhealthy.status, 503);
	} finally {
		await new Promise((resolve) => probeServer.close(resolve));
	}

	const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "pool-gate-probe-"));
	const prevCfg = process.env.POOL_SIGNAL_CONFIG;
	const prevState = process.env.POOL_SIGNAL_STATE_DIR;
	const prevCache = process.env.POOL_SIGNAL_CACHE;
	process.env.POOL_SIGNAL_CONFIG = path.join(tmp, "keys.json");
	process.env.POOL_SIGNAL_STATE_DIR = path.join(tmp, "state");
	process.env.POOL_SIGNAL_CACHE = path.join(tmp, "buckets.json");
	fs.writeFileSync(
		process.env.POOL_SIGNAL_CONFIG,
		JSON.stringify({
			upstreams: [
				{ name: "a", url: "http://a.test", health_check: { interval_s: 10, timeout_s: 2 } },
				{ name: "b", url: "http://b.test" },
			],
			keys: [
				{ name: "k1", value: "v1", upstream: "a" },
				{ name: "k2", value: "v2", upstream: "b" },
			],
		}),
	);
	try {
		const { loadConfig } = await import("../src/config.ts");
		const { Pool } = await import("../src/pool.ts");
		let now = 1_000_000;
		let ok = false;
		const calls = [];
		const pool = new Pool(loadConfig(), {
			now: () => now,
			probeUpstream: async (u, timeoutMs) => {
				calls.push([u.name, timeoutMs]);
				return ok ? { ok: true } : { ok: false, error: "ECONNREFUSED" };
			},
		});
		await pool.probeUpstreamsOnce();
		assert.deepEqual(calls, [["a", 2000]], "只有配置了 health_check 的端点会被探测");
		assert.equal(pool.upstreamState("a").healthy, false);
		assert.equal(pool.upstreamState("a").lastError, "ECONNREFUSED");
		assert.equal(pool.upstreamState("b").healthy, true);

		now += 5000;
		await pool.probeUpstreamsOnce();
		assert.equal(calls.length, 1, "未到 interval_s 不重复探测");

		now += 6000;
		ok = true;
		await pool.probeUpstreamsOnce();
		assert.equal(calls.length, 2, "到 interval_s 后再次探测");
		assert.equal(pool.upstreamState("a").healthy, true, "探测成功清零失败并恢复");
		assert.equal(pool.upstreamState("a").failCount, 0);
		pool.stop();
	} finally {
		if (prevCfg === undefined) delete process.env.POOL_SIGNAL_CONFIG;
		else process.env.POOL_SIGNAL_CONFIG = prevCfg;
		if (prevState === undefined) delete process.env.POOL_SIGNAL_STATE_DIR;
		else process.env.POOL_SIGNAL_STATE_DIR = prevState;
		if (prevCache === undefined) delete process.env.POOL_SIGNAL_CACHE;
		else process.env.POOL_SIGNAL_CACHE = prevCache;
		fs.rmSync(tmp, { recursive: true, force: true });
	}
});

test("legacy single-upstream config still behaves as one default group", async () => {
	const up = new FakeUpstream();
	up.mode = "ok";
	await up.start();
	const g = await new GatewayHarness(up.port).start();
	try {
		assert.equal(g.pool.upstreams.length, 1);
		assert.equal(g.pool.upstreams[0].name, "default");
		assert.equal(g.pool.upstreams[0].url, `http://127.0.0.1:${up.port}`);
		assert.equal(g.pool.upstreamForKey("k1").name, "default");
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 200);
		assert.equal(up.chatCalls().length, 1);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("two upstreams round-robin, group keys, and refresh /key/info by target upstream", async () => {
	const a = new FakeUpstream();
	const b = new FakeUpstream();
	a.mode = "ok";
	b.mode = "ok";
	await a.start();
	await b.start();
	const g = await new GatewayHarness(
		0,
		[
			{ name: "k1", value: "v1", upstream: "a" },
			{ name: "k2", value: "v2", group: "b" },
		],
		undefined,
		{
			upstreams: [
				{ name: "a", url: `http://127.0.0.1:${a.port}`, weight: 1 },
				{ name: "b", url: `http://127.0.0.1:${b.port}`, weight: 1 },
			],
		},
	).start();
	try {
		for (let i = 0; i < 4; i++) {
			const r = await g.request("POST", "/v1/chat/completions", {
				model: "deepseek-flash",
				messages: [{ role: "user", content: "hi" }],
			});
			assert.equal(r.status, 200);
		}
		assert.equal(a.chatCalls().length, 2);
		assert.equal(b.chatCalls().length, 2);
		assert.ok(a.chatCalls().every((c) => c[1] === "v1"));
		assert.ok(b.chatCalls().every((c) => c[1] === "v2"));

		await g.pool.refreshAll();
		const infoA = a.calls.filter((c) => c[0] === "keyinfo");
		const infoB = b.calls.filter((c) => c[0] === "keyinfo");
		assert.equal(infoA.length, 1);
		assert.equal(infoB.length, 1);
		assert.equal(infoA[0][1], "v1");
		assert.equal(infoB[0][1], "v2");
	} finally {
		await g.stop();
		await a.stop();
		await b.stop();
	}
});

test("weighted round-robin distributes traffic by weight", async () => {
	const a = new FakeUpstream();
	const b = new FakeUpstream();
	a.mode = "ok";
	b.mode = "ok";
	await a.start();
	await b.start();
	const g = await new GatewayHarness(
		0,
		[
			{ name: "k1", value: "v1", upstream: "a" },
			{ name: "k2", value: "v2", upstream: "b" },
		],
		undefined,
		{
			upstreams: [
				{ name: "a", url: `http://127.0.0.1:${a.port}`, weight: 3 },
				{ name: "b", url: `http://127.0.0.1:${b.port}`, weight: 1 },
			],
		},
	).start();
	try {
		for (let i = 0; i < 8; i++) {
			const r = await g.request("POST", "/v1/chat/completions", {
				model: "deepseek-flash",
				messages: [{ role: "user", content: "hi" }],
			});
			assert.equal(r.status, 200);
		}
		assert.equal(a.chatCalls().length, 6);
		assert.equal(b.chatCalls().length, 2);
	} finally {
		await g.stop();
		await a.stop();
		await b.stop();
	}
});

test("single endpoint 5xx marks unhealthy and fails over to the other upstream", async () => {
	const a = new FakeUpstream();
	const b = new FakeUpstream();
	a.mode = "server_error";
	b.mode = "ok";
	await a.start();
	await b.start();
	const g = await new GatewayHarness(
		0,
		[
			{ name: "k1", value: "v1", upstream: "a" },
			{ name: "k2", value: "v2", upstream: "b" },
		],
		undefined,
		{
			upstreams: [
				{ name: "a", url: `http://127.0.0.1:${a.port}`, weight: 1 },
				{ name: "b", url: `http://127.0.0.1:${b.port}`, weight: 1 },
			],
		},
	).start();
	try {
		const r1 = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r1.status, 200);
		assert.equal(a.chatCalls().length, 1);
		assert.equal(b.chatCalls().length, 1);
		const healthA = g.pool.upstreamState("a");
		assert.equal(healthA.healthy, false);
		assert.equal(healthA.failCount, 1);
		assert.ok(healthA.unavailableUntil > Date.now());
		const sig = g.pool.computeSignal();
		assert.equal(sig.signal.upstream.groups.a.status, "unavailable");
		assert.equal(sig.signal.upstream.groups.a.available_keys, 0);
		assert.equal(sig.signal.upstream.groups.a.enabled_keys, 1);
		assert.equal(sig.signal.upstream.groups.b.status, "healthy");
		assert.equal(sig.signal.upstream.groups.b.available_keys, 1);
		assert.deepEqual(sig.signal.upstream.degraded_groups, ["a"]);

		const r2 = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r2.status, 200);
		assert.equal(a.chatCalls().length, 1, "unhealthy upstream is skipped during backoff");
		assert.equal(b.chatCalls().length, 2);
	} finally {
		await g.stop();
		await a.stop();
		await b.stop();
	}
});

test("invalid upstream URL releases the acquired key and fails over", async (t) => {
	const up = new FakeUpstream();
	up.mode = "ok";
	await up.start();
	t.after(() => up.stop());
	const g = await new GatewayHarness(0, [
		{ name: "first", value: "v1", upstream: "broken" },
		{ name: "second", value: "v2", upstream: "good" },
	], undefined, {
		upstreams: [
			{ name: "broken", url: "not-a-url" },
			{ name: "good", url: `http://127.0.0.1:${up.port}` },
		],
	}).start();
	t.after(() => g.stop());
	const r = await g.request("POST", "/v1/chat/completions", { model: "deepseek-flash", messages: [] });
	assert.equal(g.pool.keys.get("first").inflight, 0);
	assert.equal(g.pool.upstreamState("broken").healthy, false);
	assert.equal(r.status, 200);
	assert.equal(up.chatCalls().length, 1);
});

test("network error fails over to the other upstream", async () => {
	const dead = new FakeUpstream();
	const live = new FakeUpstream();
	live.mode = "ok";
	await dead.start();
	const deadPort = dead.port;
	await dead.stop();
	await live.start();
	const g = await new GatewayHarness(
		0,
		[
			{ name: "k1", value: "v1", upstream: "dead" },
			{ name: "k2", value: "v2", upstream: "live" },
		],
		undefined,
		{
			upstreams: [
				{ name: "dead", url: `http://127.0.0.1:${deadPort}`, weight: 1 },
				{ name: "live", url: `http://127.0.0.1:${live.port}`, weight: 1 },
			],
		},
	).start();
	try {
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 200);
		assert.equal(live.chatCalls().length, 1);
		const health = g.pool.upstreamState("dead");
		assert.equal(health.healthy, false);
		assert.equal(health.failCount, 1);
	} finally {
		await g.stop();
		await live.stop();
	}
});

test("application 400/404 do not retry or switch upstream", async () => {
	for (const [mode, status] of [
		["passthrough_400", 400],
		["not_found", 404],
	]) {
		const a = new FakeUpstream();
		const b = new FakeUpstream();
		a.mode = mode;
		b.mode = "ok";
		await a.start();
		await b.start();
		const g = await new GatewayHarness(
			0,
			[
				{ name: "k1", value: "v1", upstream: "a" },
				{ name: "k2", value: "v2", upstream: "b" },
			],
			undefined,
			{
				upstreams: [
					{ name: "a", url: `http://127.0.0.1:${a.port}`, weight: 1 },
					{ name: "b", url: `http://127.0.0.1:${b.port}`, weight: 1 },
				],
			},
		).start();
		try {
			const r = await g.request("POST", "/v1/chat/completions", {
				model: "deepseek-flash",
				messages: [{ role: "user", content: "hi" }],
			});
			assert.equal(r.status, status);
			assert.equal(a.chatCalls().length, 1);
			assert.equal(b.chatCalls().length, 0, `HTTP ${status} must not switch upstream`);
			const health = g.pool.upstreamState("a");
			assert.equal(health.healthy, true);
			assert.equal(health.failCount, 0);
		} finally {
			await g.stop();
			await a.stop();
			await b.stop();
		}
	}
});

test("custom policy overrides scheduling functions without touching the shell", async () => {
	const up = new FakeUpstream();
	await up.start();
	const g = await new GatewayHarness(
		up.port,
		[
			{ name: "k1", value: "k1value" },
			{ name: "k2", value: "k2value" },
		],
		{
			pickKey(keys, nowMs, exclude = new Set()) {
				return [...keys].find((k) => !exclude.has(k.name)) ?? null;
			},
			computeSignal(keys, lastRefresh, nowMs) {
				return { schema: "custom/1", state: "healthy", custom: true, ts: Math.floor(nowMs / 1000) };
			},
		},
	).start();
	try {
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 200);
		assert.equal(up.chatCalls()[0][1], "k1value");
		const status = await g.request("GET", "/pool/status");
		const payload = JSON.parse(status.body.toString());
		assert.equal(payload.schema, "custom/1");
		assert.equal(payload.custom, true);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("custom routes and onRequest hook work alongside built-in routes", async () => {
	const up = new FakeUpstream();
	up.mode = "ok";
	await up.start();
	const seen = [];
	const g = await new GatewayHarness(
		up.port,
		undefined,
		undefined,
		{},
		{
			onRequest(req, res, ctx) {
				seen.push(`${ctx.method} ${ctx.path}`);
			},
			routes: {
				"GET /metrics": (req, res, ctx) => {
					const body = Buffer.from(JSON.stringify({ route: "metrics", path: ctx.path, method: ctx.method }));
					res.writeHead(200, { "Content-Type": "application/json", "Content-Length": body.length });
					res.end(body);
				},
				"/custom-echo": (req, res, ctx) => {
					res.end(`echo:${ctx.path}`);
				},
			},
		},
	).start();
	try {
		const metrics = await g.request("GET", "/metrics");
		assert.equal(metrics.status, 200);
		assert.deepEqual(JSON.parse(metrics.body.toString()), {
			route: "metrics",
			path: "/metrics",
			method: "GET",
		});
		const echo = await g.request("GET", "/custom-echo");
		assert.equal(echo.status, 200);
		assert.equal(echo.body.toString(), "echo:/custom-echo");
		const health = await g.request("GET", "/healthz");
		assert.equal(health.status, 200);
		assert.deepEqual(seen, ["GET /metrics", "GET /custom-echo", "GET /healthz"]);
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("transformRequest rewrites one proxied request and transformResponse rewrites response stream", async () => {
	const up = new FakeUpstream();
	up.mode = "ok";
	await up.start();
	let reqCalls = 0;
	let resCalls = 0;
	let resCtx;
	const g = await new GatewayHarness(
		up.port,
		undefined,
		undefined,
		{},
		{
			transformRequest(body, ctx) {
				reqCalls += 1;
				assert.equal(ctx.path, "/v1/chat/completions");
				const obj = JSON.parse(body.toString());
				obj.gateway_rewritten = true;
				return obj;
			},
			transformResponse(stream, ctx) {
				resCalls += 1;
				resCtx = ctx;
				const out = new Transform({
					transform(chunk, _enc, cb) {
						cb(null, Buffer.from(chunk.toString().replace('"ok"', '"rewritten-by-hook"')));
					},
				});
				stream.pipe(out);
				return out;
			},
		},
	).start();
	try {
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 200);
		assert.equal(JSON.parse(r.body.toString()).choices[0].message.content, "rewritten-by-hook");
		assert.equal(reqCalls, 1);
		assert.equal(resCalls, 1);
		const sent = JSON.parse(up.chatCalls()[0][2].toString());
		assert.equal(sent.gateway_rewritten, true);
		assert.equal(resCtx.status, 200);
		assert.equal(resCtx.key.value, up.chatCalls()[0][1]);
		assert.equal(resCtx.upstream.name, "default");
	} finally {
		await g.stop();
		await up.stop();
	}
});


test("request-scoped errors pass through without cooling healthy keys or rotating", async () => {
	for (const status of [400, 404, 410, 413, 422]) {
		const up = new FakeUpstream();
		up.mode = `status_${status}`;
		await up.start();
		const g = await new GatewayHarness(up.port, [
			{ name: "k1", value: "v1" },
			{ name: "k2", value: "v2" },
		]).start();
		try {
			await g.pool.refreshAll();
			const r = await g.request("POST", "/v1/chat/completions", {
				model: "deepseek-flash",
				messages: [{ role: "user", content: "hi" }],
			});
			assert.equal(r.status, status, `HTTP ${status} passthrough status`);
			assert.equal(up.chatCalls().length, 1, `HTTP ${status} must not rotate`);
			for (const k of g.pool.keys.values()) {
				assert.equal(k.cooldownUntil, 0, `HTTP ${status} must not cool key ${k.name}`);
				assert.equal(k.exhaustedUntil, 0, `HTTP ${status} must not exhaust key ${k.name}`);
				assert.equal(k.disabled, false, `HTTP ${status} must not disable key ${k.name}`);
				assert.equal(k.failCount, 0, `HTTP ${status} must not count failure on ${k.name}`);
				assert.equal(g.pool.keyState(k), "ok", `HTTP ${status} key ${k.name} stays healthy`);
			}
			const sig = g.pool.computeSignal();
			assert.equal(sig.signal.rpm.available_keys, 2, `HTTP ${status} keeps all keys available`);
			assert.equal(sig.state, "healthy");
		} finally {
			await g.stop();
			await up.stop();
		}
	}
});

test("credential 402 cools key and rotates to another key", async () => {
	const up = new FakeUpstream();
	up.mode = "status_402";
	await up.start();
	const g = await new GatewayHarness(up.port, [
		{ name: "k1", value: "v1" },
		{ name: "k2", value: "v2" },
	]).start();
	try {
		await g.pool.refreshAll();
		const r = await g.request("POST", "/v1/chat/completions", {
			model: "deepseek-flash",
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(r.status, 402);
		assert.equal(up.chatCalls().length, 2, "402 rotates across both keys");
		const cooling = [...g.pool.keys.values()].filter((k) => k.cooldownUntil > Date.now());
		assert.equal(cooling.length, 2);
		for (const k of cooling) assert.equal(k.lastError, "payment");
	} finally {
		await g.stop();
		await up.stop();
	}
});

test("session key_binding config validates fields and requires session header", () => {
	const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "pool-gate-session-"));
	const file = path.join(tmp, "keys.json");
	const prev = process.env.POOL_SIGNAL_CONFIG;
	process.env.POOL_SIGNAL_CONFIG = file;
	const base = () => ({
		upstreams: [{ name: "p", url: "http://p.test", models: ["m1"], key_info: false }],
		keys: [{ name: "k1", value: "v1", upstream: "p" }],
	});
	try {
		const ok = base();
		ok.upstreams[0].key_binding = "session";
		ok.upstreams[0].session_header = "X-Session-Affinity";
		fs.writeFileSync(file, JSON.stringify(ok));
		const cfg = loadConfig();
		const up = cfg.upstreams.find((u) => u.name === "p");
		assert.equal(up.key_binding, "session");
		assert.equal(up.session_header, "x-session-affinity");

		const badBinding = base();
		badBinding.upstreams[0].key_binding = "model";
		fs.writeFileSync(file, JSON.stringify(badBinding));
		assert.throws(() => loadConfig(), /key_binding/);

		const badHeader = base();
		badHeader.upstreams[0].session_header = "x-session-affinity";
		fs.writeFileSync(file, JSON.stringify(badHeader));
		assert.throws(() => loadConfig(), /需要配合 key_binding/);

		const invalidName = base();
		invalidName.upstreams[0].key_binding = "session";
		invalidName.upstreams[0].session_header = "bad header";
		fs.writeFileSync(file, JSON.stringify(invalidName));
		assert.throws(() => loadConfig(), /session_header/);
	} finally {
		if (prev === undefined) delete process.env.POOL_SIGNAL_CONFIG;
		else process.env.POOL_SIGNAL_CONFIG = prev;
		fs.rmSync(tmp, { recursive: true, force: true });
	}
});

test("session binding: same Pi session sticks to one key across turns and models; other sessions spread", async (t) => {
	const up = new FakeUpstream();
	up.mode = "ok";
	await up.start();
	const g = await new GatewayHarness(up.port, [
		{ name: "k1", value: "k1value" },
		{ name: "k2", value: "k2value" },
	], null, {
		models: ["gpt-a", "gpt-b"],
		upstreams: [{
			name: "p", url: "http://127.0.0.1:" + up.port, key_info: false,
			models: ["gpt-a", "gpt-b"],
			key_binding: "session", session_header: "x-session-affinity",
		}],
	}).start();
	t.after(async () => { await g.stop(); await up.stop(); });
	const now = Date.now();
	// 让默认 pickKey 更偏好 k2，确保会话绑定不是碰巧选中 k1。
	g.pool.keys.get("k1").buckets["3h"] = { limit: 100, spend: 90, reset: now + 3_600_000, stale: false };
	g.pool.keys.get("k2").buckets["3h"] = { limit: 100, spend: 0, reset: now + 3_600_000, stale: false };

	const request = (model, session) => g.request("POST", "/v1/chat/completions",
		{ model, messages: [{ role: "user", content: "hi" }] }, { "x-session-affinity": session });
	assert.equal((await request("gpt-a", "sess-1")).status, 200);
	assert.equal((await request("gpt-a", "sess-1")).status, 200);
	assert.equal((await request("gpt-b", "sess-1")).status, 200);
	const sess1Keys = up.chatCalls().slice(0, 3).map((c) => c[1]);
	assert.equal(new Set(sess1Keys).size, 1, `session-1 must use one key: ${sess1Keys}`);
	// 新会话会被分摊到另一把 key，而不是把两把 key 混进同一个会话。
	assert.equal((await request("gpt-a", "sess-2")).status, 200);
	assert.equal((await request("gpt-a", "sess-2")).status, 200);
	const calls = up.chatCalls();
	assert.equal(calls.length, 5);
	const s2 = calls.slice(3).map((c) => c[1]);
	assert.equal(new Set(s2).size, 1, `session-2 must use one key: ${s2}`);
	assert.notEqual(sess1Keys[0], s2[0], "two sessions should spread over both keys");

	// 绑定 key 消耗完：该会话明确 429，不切到另一把健康 key。
	const boundKey = [...g.pool.keys.values()].find((k) => k.value === sess1Keys[0]);
	boundKey.buckets["3h"] = { limit: 100, spend: 100, reset: now + 3_600_000, stale: false };
	const before = up.chatCalls().length;
	const blocked = await request("gpt-a", "sess-1");
	assert.equal(blocked.status, 429);
	assert.equal(blocked.headers["x-pool-state"], "quota_cooldown");
	assert.equal(up.chatCalls().length, before);
});

test("session binding: missing header fails closed; failed first request does not bind a key", async (t) => {
	const up = new FakeUpstream();
	up.mode = "status_502";
	await up.start();
	const g = await new GatewayHarness(up.port, [
		{ name: "k1", value: "k1value" },
		{ name: "k2", value: "k2value" },
	], null, {
		models: ["m-a"],
		max_attempts: 1,
		upstreams: [{
			name: "p", url: "http://127.0.0.1:" + up.port, key_info: false,
			models: ["m-a"], key_binding: "session",
		}],
	}).start();
	t.after(async () => { await g.stop(); await up.stop(); });
	// 没带默认 x-session-affinity 头：网关不选路、不到上游。
	const missing = await g.request("POST", "/v1/responses", { model: "m-a" });
	assert.equal(missing.status, 400);
	assert.equal(JSON.parse(missing.body.toString()).error.code, "session_header_required");
	assert.equal(up.chatCalls().length, 0);
	// 第一次带会话头：使用分配给该会话的 key，502 失败不落盘绑定。
	const first = await g.request("POST", "/v1/responses", { model: "m-a" }, { "x-session-affinity": "sess-502" });
	assert.equal(first.status, 502);
	const firstKey = up.chatCalls()[0][1];
	assert.equal(g.pool.state.sessionBindings.size, 0);
	// 同一会话的下一次请求仍可轮换到另一把可用 key，而不是被失败的首次绑定锁死。
	await g.request("POST", "/v1/responses", { model: "m-a" }, { "x-session-affinity": "sess-502" });
	assert.equal(up.chatCalls().length, 2);
	assert.notEqual(up.chatCalls()[1][1], firstKey);
});

test("session binding: successful first request binds; later bound failure does not rotate account", async (t) => {
	const up = new FakeUpstream();
	up.mode = "ok";
	await up.start();
	const g = await new GatewayHarness(up.port, [
		{ name: "k1", value: "k1value" },
		{ name: "k2", value: "k2value" },
	], null, {
		models: ["m-a"],
		max_attempts: 2,
		upstreams: [{
			name: "p", url: "http://127.0.0.1:" + up.port, key_info: false,
			models: ["m-a"], key_binding: "session",
		}],
	}).start();
	t.after(async () => { await g.stop(); await up.stop(); });
	const first = await g.request("POST", "/v1/responses", { model: "m-a" }, { "x-session-affinity": "sess-bound" });
	assert.equal(first.status, 200);
	const boundKey = up.chatCalls()[0][1];
	assert.equal(g.pool.state.sessionBindings.size, 1);
	up.mode = "status_502";
	const failed = await g.request("POST", "/v1/responses", { model: "m-a" }, { "x-session-affinity": "sess-bound" });
	assert.equal(failed.status, 502);
	assert.equal(up.chatCalls().length, 3);
	assert.deepEqual(up.chatCalls().slice(1).map((c) => c[1]), [boundKey, boundKey]);
});

test("session binding: daily free quota fails the first request without binding; next request selects another key", async (t) => {
	const up = new FakeUpstream();
	up.mode = "daily_free_quota_once";
	await up.start();
	const g = await new GatewayHarness(up.port, [
		{ name: "k1", value: "k1value", max_parallel: 1 },
		{ name: "k2", value: "k2value", max_parallel: 32 },
	], null, {
		models: ["m-a"],
		max_attempts: 2,
		upstreams: [{
			name: "p", url: "http://127.0.0.1:" + up.port, key_info: false,
			models: ["m-a"], key_binding: "session", concurrency_only_limit: 32,
		}],
	}).start();
	t.after(async () => { await g.stop(); await up.stop(); });
	// 首个请求内不跨账号重放：返回上游 429，失败 key 标 exhausted，不落盘绑定。
	const first = await g.request("POST", "/v1/responses", { model: "m-a" }, { "x-session-affinity": "sess-quota" });
	assert.equal(first.status, 429);
	assert.equal(up.chatCalls().length, 1);
	const keysByName = new Map([...g.pool.keys.values()].map((k) => [k.value, k]));
	const failed = keysByName.get(up.chatCalls()[0][1]);
	assert.ok(failed.exhaustedUntil > Date.now(), "quota key must be exhausted until reset");
	assert.equal(failed.lastStatus, "exhausted");
	assert.equal(g.pool.state.sessionBindings.size, 0);
	// 下一次请求仍是未绑定会话，按可用 key 重新选路并绑定到实际成功的 key。
	const second = await g.request("POST", "/v1/responses", { model: "m-a" }, { "x-session-affinity": "sess-quota" });
	assert.equal(second.status, 200);
	const calls = up.chatCalls();
	assert.equal(calls.length, 2);
	assert.notEqual(calls[0][1], calls[1][1]);
	assert.equal(g.pool.state.sessionBindings.size, 1);
	const binding = [...g.pool.state.sessionBindings.values()][0];
	assert.equal(binding.session, "sess-quota");
	assert.equal(binding.key, keysByName.get(calls[1][1]).name);
});

test("per-key max_parallel config survives concurrency-only mode and guides new session placement", async (t) => {
	const up = new FakeUpstream();
	up.mode = "ok";
	await up.start();
	const g = await new GatewayHarness(up.port, [
		{ name: "small", value: "small-value", max_parallel: 1 },
		{ name: "big", value: "big-value", max_parallel: 32 },
	], null, {
		models: ["m-a"],
		upstreams: [{
			name: "p", url: "http://127.0.0.1:" + up.port, key_info: false,
			models: ["m-a"], key_binding: "session", concurrency_only_limit: 32,
		}],
	}).start();
	t.after(async () => { await g.stop(); await up.stop(); });
	assert.equal(g.pool.keys.get("small").maxParallel, 1);
	assert.equal(g.pool.keys.get("big").maxParallel, 32);
	// 已有 5 个小 key 绑定 vs 20 个大 key 绑定：按 绑定数/并发上限，新会话仍应落到大 key。
	for (let i = 0; i < 5; i++) g.pool.state.sessionBindings.set(`p\0old-small-${i}`, {
		upstream: "p", session: `old-small-${i}`, key: "small", at: Date.now(),
	});
	for (let i = 0; i < 20; i++) g.pool.state.sessionBindings.set(`p\0old-big-${i}`, {
		upstream: "p", session: `old-big-${i}`, key: "big", at: Date.now(),
	});
	assert.equal((await g.request("POST", "/v1/responses", { model: "m-a" }, { "x-session-affinity": "fresh" })).status, 200);
	assert.equal(up.chatCalls().at(-1)[1], "big-value");
	// 小 key 在并发上限（1）时，新会话不会选中它。
	g.pool.keys.get("small").inflight = 1;
	assert.equal((await g.request("POST", "/v1/responses", { model: "m-a" }, { "x-session-affinity": "fresh-2" })).status, 200);
	assert.equal(up.chatCalls().at(-1)[1], "big-value");
});

test("max_parallel config validation accepts positive integers and rejects invalid values", () => {
	const base = () => ({
		upstreams: [{ name: "p", url: "http://p.test", models: ["m1"], key_info: false }],
		keys: [{ name: "k1", value: "v1", upstream: "p", max_parallel: 2 }],
	});
	assert.doesNotThrow(() => validateConfigObject(base()));
	for (const bad of [0, -1, 1.5, "2", true]) {
		const cfg = base();
		cfg.keys[0].max_parallel = bad;
		assert.throws(() => validateConfigObject(cfg), /max_parallel/);
	}
});

test("probe_before_content: unbound session probes candidate keys before sending user content", async (t) => {
	const calls = [];
	const upstream = http.createServer((req, res) => {
		const chunks = [];
		req.on("data", (c) => chunks.push(c));
		req.on("end", () => {
			const body = Buffer.concat(chunks).toString("utf8");
			const key = (req.headers.authorization || "").replace("Bearer ", "");
			const session = req.headers["x-session-affinity"];
			const parsed = JSON.parse(body);
			const isProbe = parsed.input === "ping" && parsed.max_output_tokens === 1;
			calls.push({ key, session, body, isProbe });
			if (isProbe && key === "k1value") {
				res.writeHead(429, { "content-type": "application/json" });
				res.end(JSON.stringify({ error: { code: "rate_limit_error", message: "You have used your daily free quota. It resets at midnight Beijing time.", type: "rate_limit_error" } }));
				return;
			}
			res.writeHead(200, { "content-type": "application/json" });
			res.end(JSON.stringify({ id: "resp", object: "response", status: "completed", output: [] }));
		});
	});
	await new Promise((resolve) => upstream.listen(0, "127.0.0.1", resolve));
	const port = upstream.address().port;
	const g = await new GatewayHarness(port, [
		{ name: "k1", value: "k1value" },
		{ name: "k2", value: "k2value" },
	], null, {
		models: ["m-a"],
		upstreams: [{
			name: "p", url: "http://127.0.0.1:" + port, key_info: false,
			models: ["m-a"], key_binding: "session", retry_policy: "same_key",
			protocol: "openai-responses", probe_before_content: true,
		}],
	}).start();
	t.after(async () => {
		await g.stop();
		await new Promise((resolve) => upstream.close(resolve));
	});
	const r = await g.request("POST", "/v1/responses",
		{ model: "m-a", input: "user secret content" }, { "x-session-affinity": "sess-probe" });
	assert.equal(r.status, 200);
	assert.equal(calls.length, 3);
	assert.deepEqual(calls.map((c) => [c.key, c.isProbe]), [
		["k1value", true],
		["k2value", true],
		["k2value", false],
	]);
	assert.equal(calls[0].session, undefined, "probe must not carry the client session header");
	assert.equal(calls[1].session, undefined, "probe must not carry the client session header");
	assert.equal(calls[2].session, "sess-probe");
	assert.match(calls[2].body, /user secret content/);
	assert.doesNotMatch(calls[0].body, /user secret content/);
	assert.doesNotMatch(calls[1].body, /user secret content/);
	const binding = [...g.pool.state.sessionBindings.values()][0];
	assert.equal(binding.session, "sess-probe");
	assert.equal(binding.key, "k2");
	assert.ok(g.pool.keys.get("k1").exhaustedUntil > Date.now());
	// 已绑定后的下一轮不再探测，直接使用绑定 key。
	assert.equal((await g.request("POST", "/v1/responses",
		{ model: "m-a", input: "next turn" }, { "x-session-affinity": "sess-probe" })).status, 200);
	assert.equal(calls.length, 4);
	assert.equal(calls[3].key, "k2value");
	assert.equal(calls[3].isProbe, false);
});

test("probe_before_content: probe failure never sends content; request-scoped probe error returns upstream", async (t) => {
	const calls = [];
	const upstream = http.createServer((req, res) => {
		const chunks = [];
		req.on("data", (c) => chunks.push(c));
		req.on("end", () => {
			const body = Buffer.concat(chunks).toString("utf8");
			const parsed = JSON.parse(body);
			const isProbe = parsed.input === "ping" && parsed.max_output_tokens === 1;
			calls.push({ key: (req.headers.authorization || "").replace("Bearer ", ""), isProbe, body });
			if (isProbe && parsed.model === "bad-model") {
				res.writeHead(400, { "content-type": "application/json" });
				res.end(JSON.stringify({ error: { message: "model not found" } }));
				return;
			}
			res.writeHead(200, { "content-type": "application/json" });
			res.end(JSON.stringify({ id: "resp", object: "response", status: "completed", output: [] }));
		});
	});
	await new Promise((resolve) => upstream.listen(0, "127.0.0.1", resolve));
	const port = upstream.address().port;
	const g = await new GatewayHarness(port, [
		{ name: "k1", value: "k1value" },
		{ name: "k2", value: "k2value" },
	], null, {
		models: ["m-a"],
		upstreams: [{
			name: "p", url: "http://127.0.0.1:" + port, key_info: false,
			models: ["m-a", "bad-model"], key_binding: "session", retry_policy: "same_key",
			protocol: "openai-responses", probe_before_content: true,
		}],
	}).start();
	t.after(async () => {
		await g.stop();
		await new Promise((resolve) => upstream.close(resolve));
	});
	const bad = await g.request("POST", "/v1/responses",
		{ model: "bad-model", input: "should not be sent" }, { "x-session-affinity": "sess-bad" });
	assert.equal(bad.status, 400);
	assert.equal(calls.length, 1);
	assert.equal(calls[0].isProbe, true);
	assert.doesNotMatch(calls[0].body, /should not be sent/);
	assert.equal(g.pool.state.sessionBindings.size, 0);
	assert.equal(g.pool.keys.get("k1").disabled, false);
	assert.equal(g.pool.keys.get("k1").cooldownUntil, 0);
});

test("probe_before_content config validates boolean", () => {
	const base = () => ({
		upstreams: [{ name: "p", url: "http://p.test", models: ["m1"], key_info: false, probe_before_content: true }],
		keys: [{ name: "k1", value: "v1", upstream: "p" }],
	});
	assert.doesNotThrow(() => validateConfigObject(base()));
	const bad = base();
	bad.upstreams[0].probe_before_content = "yes";
	assert.throws(() => validateConfigObject(bad), /probe_before_content/);
});

test("session binding persists across gateway restart for the same Pi session", async (t) => {
	const up = new FakeUpstream();
	up.mode = "ok";
	await up.start();
	const keys = [
		{ name: "k1", value: "k1value" },
		{ name: "k2", value: "k2value" },
	];
	const overrides = {
		models: ["m-a"],
		upstreams: [{
			name: "p", url: "http://127.0.0.1:" + up.port, key_info: false,
			models: ["m-a"], key_binding: "session",
		}],
	};
	const g1 = await new GatewayHarness(up.port, keys, null, overrides).start();
	const stateDir = process.env.POOL_SIGNAL_STATE_DIR;
	const cfgPath = process.env.POOL_SIGNAL_CONFIG;
	const cachePath = process.env.POOL_SIGNAL_CACHE;
	const r1 = await g1.request("POST", "/v1/chat/completions", { model: "m-a" }, { "x-session-affinity": "resume-me" });
	assert.equal(r1.status, 200);
	const used = up.chatCalls().at(-1)[1];
	g1.pool.stop();
	await new Promise((resolve) => g1.server.close(resolve));
	// 复用同一 state/config/cache 目录重建网关，模拟进程重启。
	process.env.POOL_SIGNAL_STATE_DIR = stateDir;
	process.env.POOL_SIGNAL_CONFIG = cfgPath;
	process.env.POOL_SIGNAL_CACHE = cachePath;
	const { Pool } = GatewayHarness.prototype._mods.pool;
	const { createGatewayServer } = GatewayHarness.prototype._mods.server;
	const pool2 = new Pool(GatewayHarness.prototype._mods.config.loadConfig());
	const gw2 = createGatewayServer(pool2);
	await new Promise((resolve) => gw2.server.listen(0, "127.0.0.1", resolve));
	const port2 = gw2.server.address().port;
	const req2 = (body, headers) => new Promise((resolve, reject) => {
		const data = JSON.stringify(body);
		const req = http.request({ hostname: "127.0.0.1", port: port2, path: "/v1/chat/completions", method: "POST",
			headers: { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(data), ...headers } }, (res) => {
			res.resume(); res.on("end", () => resolve(res.statusCode));
		});
		req.on("error", reject); req.end(data);
	});
	assert.equal(await req2({ model: "m-a" }, { "x-session-affinity": "resume-me" }), 200);
	assert.equal(up.chatCalls().at(-1)[1], used);
	pool2.stop();
	await new Promise((resolve) => gw2.server.close(resolve));
	fs.rmSync(g1.tmp, { recursive: true, force: true });
	await up.stop();
});


test("keyring refs parse and keys add stores the secret in keyring instead of config", () => {
	assert.deepEqual(parseKeyringRef(keyringRef("pool-gate", "k9")), { service: "pool-gate", account: "k9" });
	assert.equal(parseKeyringRef("sk-plain"), null);
	assert.equal(parseKeyringRef("keyring:no-slash"), null);

	const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "pool-gate-keyring-"));
	const storeFile = path.join(tmp, "store.json");
	const fakeDir = path.join(tmp, "bin");
	fs.mkdirSync(fakeDir);
	const fake = path.join(fakeDir, "secret-tool");
	fs.writeFileSync(
		fake,
		`#!/usr/bin/env node
const fs = require("node:fs");
const file = process.env.FAKE_KEYRING_FILE;
const load = () => { try { return JSON.parse(fs.readFileSync(file, "utf8")); } catch { return {}; } };
const args = process.argv.slice(2);
const cmd = args[0];
const attrs = {};
for (let i = 1; i < args.length; i++) {
  if (args[i].startsWith("--")) continue;
  attrs[args[i]] = args[i + 1];
  i++;
}
const id = attrs.service + "/" + attrs.account;
if (cmd === "lookup") {
  const all = load();
  if (!(id in all)) process.exit(1);
  process.stdout.write(all[id] + "\\n");
} else if (cmd === "store") {
  const all = load();
  all[id] = fs.readFileSync(0, "utf8").replace(/\\n$/, "");
  fs.writeFileSync(file, JSON.stringify(all));
} else if (cmd === "clear") {
  const all = load();
  delete all[id];
  fs.writeFileSync(file, JSON.stringify(all));
  process.exit(0);
}
`,
	);
	fs.chmodSync(fake, 0o755);
	const cfgFile = path.join(tmp, "keys.json");
	fs.writeFileSync(cfgFile, JSON.stringify({ version: 1, keys: [], disabledKeys: [] }));
	const env = {
		...process.env,
		PATH: `${fakeDir}:${process.env.PATH}`,
		FAKE_KEYRING_FILE: storeFile,
		POOL_SIGNAL_CONFIG: cfgFile,
		POOL_SIGNAL_STATE_DIR: path.join(tmp, "state"),
	};
	const bin = path.join(path.dirname(new URL(import.meta.url).pathname), "..", "bin", "pool-gate.mjs");
	const secret = "sk-test-secret-value-123456";
	const res = spawnSync(process.execPath, [bin, "keys", "add", "k9"], { env, input: `${secret}\n`, encoding: "utf8" });
	assert.equal(res.status, 0, res.stderr);
	const raw = JSON.parse(fs.readFileSync(cfgFile, "utf8"));
	assert.equal(raw.keys.length, 1);
	assert.equal(raw.keys[0].value, "keyring:pool-gate/k9");
	assert.ok(!fs.readFileSync(cfgFile, "utf8").includes(secret));
	assert.equal(JSON.parse(fs.readFileSync(storeFile, "utf8"))["pool-gate/k9"], secret);
	const prevCfg = process.env.POOL_SIGNAL_CONFIG;
	process.env.POOL_SIGNAL_CONFIG = cfgFile;
	process.env.PATH = env.PATH;
	process.env.FAKE_KEYRING_FILE = storeFile;
	try {
		const cfg = loadConfig();
		assert.equal(cfg.keys[0].value, secret);
	} finally {
		if (prevCfg === undefined) delete process.env.POOL_SIGNAL_CONFIG;
		else process.env.POOL_SIGNAL_CONFIG = prevCfg;
		delete process.env.FAKE_KEYRING_FILE;
	}
	const bad = spawnSync(process.execPath, [bin, "keys", "add", "k10", secret], { env, encoding: "utf8" });
	assert.equal(bad.status, 2);
	assert.match(bad.stderr, /不要把 key 写在命令行/);
	const rm = spawnSync(process.execPath, [bin, "keys", "rm", "k9"], { env, encoding: "utf8" });
	assert.equal(rm.status, 0, rm.stderr);
	assert.equal(JSON.parse(fs.readFileSync(storeFile, "utf8"))["pool-gate/k9"], undefined);
	fs.rmSync(tmp, { recursive: true, force: true });
});


test("hot reload isolates upstream generation: stale in-flight health/probe writes are dropped", async () => {
	const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "pool-gate-reload-"));
	const file = path.join(tmp, "keys.json");
	const prev = {
		cfg: process.env.POOL_SIGNAL_CONFIG,
		state: process.env.POOL_SIGNAL_STATE_DIR,
		cache: process.env.POOL_SIGNAL_CACHE,
	};
	process.env.POOL_SIGNAL_CONFIG = file;
	process.env.POOL_SIGNAL_STATE_DIR = path.join(tmp, "state");
	process.env.POOL_SIGNAL_CACHE = path.join(tmp, "cache.json");
	const write = (obj) => fs.writeFileSync(file, JSON.stringify(obj));
	try {
		const base = {
			version: 1,
			upstreams: [
				{ name: "a", url: "http://a.test", health_check: { interval_s: 30, timeout_s: 1 } },
				{ name: "b", url: "http://b.test" },
			],
			keys: [],
		};
		write(base);
		let resolveProbe;
		const probeCalls = [];
		const pool = new Pool(loadConfig(), {
			probeUpstream: (u) => {
				probeCalls.push(u.name);
				return new Promise((resolve) => {
					resolveProbe = resolve;
				});
			},
		});
		const oldA = pool.upstreams.find((u) => u.name === "a");
		const oldB = pool.upstreams.find((u) => u.name === "b");

		// 新增无关上游：未变更的 a/b 必须复用原对象，在途健康写入仍然有效。
		write({ ...base, upstreams: [...base.upstreams, { name: "c", url: "http://c.test" }] });
		const diffAdd = pool.reload();
		assert.deepEqual(diffAdd.addedUpstreams, ["c"]);
		assert.equal(pool.upstreams.find((u) => u.name === "a"), oldA);
		pool.markUpstreamFailure(oldA, "HTTP 500");
		assert.equal(pool.upstreamState("a").failCount, 1);

		// 启动旧代 a 的探测，然后在探测返回前改掉 a 的 URL。
		const probePromise = pool.probeUpstreamsOnce();
		await Promise.resolve();
		assert.deepEqual(probeCalls, ["a"]);
		write({
			version: 1,
			upstreams: [
				{ name: "a", url: "http://a2.test", health_check: { interval_s: 30, timeout_s: 1 } },
				{ name: "c", url: "http://c.test" },
			],
			keys: [],
		});
		const diffChange = pool.reload();
		assert.deepEqual(diffChange.changedUpstreams, ["a"]);
		assert.deepEqual(diffChange.removedUpstreams, ["b"]);
		assert.notEqual(pool.upstreams.find((u) => u.name === "a"), oldA);
		assert.equal(pool.upstreamState("a").failCount, 0);
		// 旧探测失败结果不得污染新代 a，也不得复活已移除 b。
		resolveProbe({ ok: false, error: "stale-timeout" });
		await probePromise;
		assert.equal(pool.upstreamState("a").failCount, 0);
		assert.equal(pool.upstreamState("a").healthy, true);
		pool.markUpstreamFailure(oldA, "stale-request");
		pool.markUpstreamFailure(oldB, "stale-request");
		assert.equal(pool.upstreamState("a").failCount, 0);
		assert.equal(pool.upstreamHealth.has("b"), false);
		assert.equal(pool.upstreamHealth.has("a2"), false);

		// 新代 a 仍可正常发起探测（旧探测的 finally 不能误删新在途标记）。
		resolveProbe = null;
		const nextProbe = pool.probeUpstreamsOnce();
		await Promise.resolve();
		assert.deepEqual(probeCalls, ["a", "a"]);
		resolveProbe({ ok: true });
		await nextProbe;
	} finally {
		if (prev.cfg === undefined) delete process.env.POOL_SIGNAL_CONFIG;
		else process.env.POOL_SIGNAL_CONFIG = prev.cfg;
		if (prev.state === undefined) delete process.env.POOL_SIGNAL_STATE_DIR;
		else process.env.POOL_SIGNAL_STATE_DIR = prev.state;
		if (prev.cache === undefined) delete process.env.POOL_SIGNAL_CACHE;
		else process.env.POOL_SIGNAL_CACHE = prev.cache;
		fs.rmSync(tmp, { recursive: true, force: true });
	}
});
