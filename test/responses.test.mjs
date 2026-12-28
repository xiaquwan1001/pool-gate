import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import {
	chatToResponsesRequest,
	createResponsesToChatStream,
	responsesToChatResponse,
} from "../src/responses.ts";
import { classifyFailure } from "../src/core.ts";
import { validateConfigObject } from "../src/config.ts";
import { Pool } from "../src/pool.ts";
import { createGatewayServer, findJsonBodyError } from "../src/server.ts";

test("chatToResponsesRequest converts messages, tools, tool history and limits", () => {
	const out = chatToResponsesRequest({
		model: "gpt-test",
		messages: [
			{ role: "system", content: "be brief" },
			{ role: "user", content: [{ type: "text", text: "look" }, { type: "image_url", image_url: { url: "https://img.test/a.png" } }] },
			{ role: "assistant", content: "ok", tool_calls: [{ id: "call_1", type: "function", function: { name: "read", arguments: '{"path":"a"}' } }] },
			{ role: "tool", tool_call_id: "call_1", content: "file body" },
			{ role: "user", content: "thanks" },
		],
		tools: [{ type: "function", function: { name: "read", description: "read a file", parameters: { type: "object", properties: {} } } }],
		tool_choice: { type: "function", function: { name: "read" } },
		max_tokens: 128,
		temperature: 0.2,
		reasoning_effort: "high",
		stream: true,
	});
	assert.equal(out.model, "gpt-test");
	assert.equal(out.instructions, "be brief");
	assert.equal(out.max_output_tokens, 128);
	assert.equal(out.temperature, 0.2);
	assert.equal(out.stream, true);
	assert.deepEqual(out.tool_choice, { type: "function", name: "read" });
	assert.deepEqual(out.reasoning, { effort: "high" });
	assert.equal(out.tools[0].type, "function");
	assert.equal(out.tools[0].name, "read");
	assert.deepEqual(out.input[0], {
		role: "user",
		content: [
			{ type: "input_text", text: "look" },
			{ type: "input_image", image_url: "https://img.test/a.png" },
		],
	});
	assert.deepEqual(out.input[1], { role: "assistant", content: "ok" });
	assert.deepEqual(out.input[2], {
		type: "function_call",
		call_id: "call_1",
		name: "read",
		arguments: '{"path":"a"}',
	});
	assert.deepEqual(out.input[3], {
		type: "function_call_output",
		call_id: "call_1",
		output: "file body",
	});
	assert.equal(out.input[4].role, "user");
});

test("responsesToChatResponse maps text, reasoning, tool calls and usage", () => {
	const chat = responsesToChatResponse({
		id: "resp_1",
		model: "gpt-test",
		created_at: 123,
		status: "completed",
		output: [
			{ type: "reasoning", summary: [{ type: "summary_text", text: "think" }] },
			{ type: "message", role: "assistant", content: [{ type: "output_text", text: "hello" }] },
			{ type: "function_call", call_id: "call_9", name: "run", arguments: '{"x":1}' },
		],
		usage: {
			input_tokens: 10,
			output_tokens: 4,
			total_tokens: 14,
			input_tokens_details: { cached_tokens: 2 },
			output_tokens_details: { reasoning_tokens: 1 },
		},
	});
	assert.equal(chat.object, "chat.completion");
	assert.equal(chat.id, "resp_1");
	assert.equal(chat.model, "gpt-test");
	assert.equal(chat.choices[0].message.content, "hello");
	assert.equal(chat.choices[0].message.reasoning_content, "think");
	assert.equal(chat.choices[0].message.tool_calls[0].id, "call_9");
	assert.equal(chat.choices[0].message.tool_calls[0].function.arguments, '{"x":1}');
	assert.equal(chat.choices[0].finish_reason, "tool_calls");
	assert.deepEqual(chat.usage, {
		prompt_tokens: 10,
		completion_tokens: 4,
		total_tokens: 14,
		prompt_tokens_details: { cached_tokens: 2 },
		completion_tokens_details: { reasoning_tokens: 1 },
	});

	const incomplete = responsesToChatResponse({
		id: "resp_2",
		status: "incomplete",
		incomplete_details: { reason: "max_output_tokens" },
		output: [{ type: "message", content: [{ type: "output_text", text: "part" }] }],
	});
	assert.equal(incomplete.choices[0].finish_reason, "length");
});

test("responses SSE events translate into chat.completion.chunk stream", async () => {
	const transformer = createResponsesToChatStream({ model: "gpt-test", includeUsage: true });
	const chunks = [];
	transformer.on("data", (c) => chunks.push(c.toString("utf8")));
	const done = new Promise((resolve) => transformer.on("end", resolve));
	const events = [
		["response.created", { type: "response.created", response: { id: "resp_s", model: "gpt-test", created_at: 111 } }],
		["response.reasoning_summary_text.delta", { type: "response.reasoning_summary_text.delta", delta: "why" }],
		["response.output_text.delta", { type: "response.output_text.delta", delta: "hel" }],
		["response.output_text.delta", { type: "response.output_text.delta", delta: "lo" }],
		["response.output_item.added", { type: "response.output_item.added", item: { type: "function_call", id: "fc_1", call_id: "call_1", name: "read" } }],
		["response.function_call_arguments.delta", { type: "response.function_call_arguments.delta", item_id: "fc_1", delta: '{"a":' }],
		["response.function_call_arguments.delta", { type: "response.function_call_arguments.delta", item_id: "fc_1", delta: "1}" }],
		["response.completed", {
			type: "response.completed",
			response: {
				id: "resp_s",
				model: "gpt-test",
				status: "completed",
				output: [{ type: "function_call", id: "fc_1", call_id: "call_1", name: "read", arguments: '{"a":1}' }],
				usage: { input_tokens: 5, output_tokens: 3, total_tokens: 8 },
			},
		}],
	];
	for (const [ev, payload] of events) {
		transformer.write(`event: ${ev}\ndata: ${JSON.stringify(payload)}\n\n`);
	}
	transformer.end();
	await done;
	const text = chunks.join("");
	const dataLines = text.split("\n").filter((l) => l.startsWith("data: ")).map((l) => l.slice(6));
	assert.equal(dataLines[dataLines.length - 1], "[DONE]");
	const parsed = dataLines.slice(0, -1).map((l) => JSON.parse(l));
	assert.equal(parsed[0].choices[0].delta.role, "assistant");
	assert.ok(parsed.some((p) => p.choices?.[0]?.delta?.reasoning_content === "why"));
	const content = parsed.map((p) => p.choices?.[0]?.delta?.content ?? "").join("");
	assert.equal(content, "hello");
	const args = parsed
		.flatMap((p) => p.choices?.[0]?.delta?.tool_calls ?? [])
		.map((t) => t.function?.arguments ?? "")
		.join("");
	assert.equal(args, '{"a":1}');
	const finish = parsed.find((p) => p.choices?.[0]?.finish_reason);
	assert.equal(finish.choices[0].finish_reason, "tool_calls");
	const usageChunk = parsed.find((p) => p.usage);
	assert.equal(usageChunk.usage.prompt_tokens, 5);
});

test("Responses SSE preserves multi-byte text across transport chunk boundaries", async () => {
	const stream = createResponsesToChatStream();
	const chunks = [];
	stream.on("data", (chunk) => chunks.push(chunk));
	const done = new Promise((resolve) => stream.once("end", resolve));
	const data = Buffer.from('data: {"type":"response.output_text.delta","delta":"你好"}\n\ndata: [DONE]\n\n');
	const split = data.indexOf("你") + 1;
	stream.write(data.subarray(0, split));
	stream.end(data.subarray(split));
	await done;
	assert.match(Buffer.concat(chunks).toString(), /你好/);
});

test("Responses SSE EOF without a terminal event never invents a completed assistant turn", async () => {
	const stream = createResponsesToChatStream();
	const chunks = [];
	stream.on("data", (chunk) => chunks.push(chunk));
	const result = new Promise((resolve) => {
		stream.once("error", resolve);
		stream.once("end", () => resolve(null));
	});
	stream.end('data: {"type":"response.output_text.delta","delta":"partial"}\n\n');
	assert.match((await result)?.message ?? "", /incomplete_responses_stream/);
	assert.doesNotMatch(Buffer.concat(chunks).toString(), /"finish_reason":"stop"|\[DONE\]/);
});

test("createResponsesToChatStream emits an SSE error event for response.failed", async () => {
	const transformer = createResponsesToChatStream({ model: "gpt-test" });
	const chunks = [];
	transformer.on("data", (c) => chunks.push(c.toString("utf8")));
	const done = new Promise((resolve) => transformer.on("end", resolve));
	transformer.write(
		`event: response.created\ndata: ${JSON.stringify({ type: "response.created", response: { id: "r1", model: "gpt-test", created_at: 1 } })}\n\n`,
	);
	transformer.write(
		`event: response.failed\ndata: ${JSON.stringify({
			type: "response.failed",
			response: {
				id: "r1",
				status: "failed",
				error: { code: "content_policy_violation", message: "blocked by privacy policy" },
			},
		})}\n\n`,
	);
	transformer.end();
	await done;
	const text = chunks.join("");
	assert.match(text, /"error"/);
	assert.match(text, /content_policy_violation/);
	assert.match(text, /\[DONE\]/);
	assert.doesNotMatch(text, /"finish_reason":"stop"/, "failed response must not look like a normal completion");
});

test("findJsonBodyError detects Responses status:failed error payloads", () => {
	const msg = findJsonBodyError(
		Buffer.from(JSON.stringify({
			id: "resp_x",
			status: "failed",
			error: { code: "content_policy_violation", message: "blocked by privacy policy" },
		})),
	);
	assert.ok(msg);
	assert.equal(msg.code, "content_policy_violation");
	assert.match(msg.message, /privacy/);
	assert.equal(
		findJsonBodyError(
			Buffer.from(JSON.stringify({ id: "resp_ok", status: "completed", error: null, output: [] })),
		),
		null,
	);
});

test("classifyFailure treats client-fingerprint 403 as request-scoped and quota 429 as budget", () => {
	const c = classifyFailure(403, '{"error":{"code":"permission_error","message":"请使用受支持的编程客户端调用，不支持脚本或中转转发"}}');
	assert.equal(c.kind, "request");
	assert.equal(c.reason, "client_not_allowed");
	assert.equal(c.requestScoped, true);
	assert.equal(c.credential, false);

	const quota = classifyFailure(429, '{"error":{"code":"rate_limit_error","message":"你今日的免费额度已用完，北京时间零点恢复"}}');
	assert.equal(quota.kind, "budget");
	assert.equal(quota.credential, true);
});

test("config accepts protocol/models/key_info/headers and rejects invalid protocol", () => {
	const cfg = validateConfigObject({
		version: 1,
		upstreams: [
			{
				name: "responses",
				url: "https://responses.example.org",
				protocol: "openai-responses",
				models: ["gpt-test"],
				key_info: false,
				headers: { "X-Project": "example" },
			},
		],
		keys: [],
	});
	assert.equal(cfg.upstreams[0].protocol, "openai-responses");
	assert.throws(
		() => validateConfigObject({ upstreams: [{ name: "x", url: "http://x", protocol: "bogus" }], keys: [] }),
		/protocol 仅支持/,
	);
	assert.throws(
		() => validateConfigObject({ upstreams: [{ name: "x", url: "http://x", models: "gpt" }], keys: [] }),
		/models 必须是字符串数组/,
	);
	assert.throws(
		() => validateConfigObject({ upstreams: [{ name: "x", url: "http://x", key_info: "no" }], keys: [] }),
		/key_info 必须是布尔值/,
	);
});

test("gateway translates chat/completions to responses upstream and routes by model", async () => {
	const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "pool-gate-responses-"));
	const calls = { chat: 0, responses: [], keyinfo: [] };
	const mkServer = (handler) => {
		const server = http.createServer(handler);
		return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve(server)));
	};
	const chatServer = await mkServer((req, res) => {
		const chunks = [];
		req.on("data", (c) => chunks.push(c));
		req.on("end", () => {
			if (req.method === "GET" && req.url.startsWith("/key/info")) {
				calls.keyinfo.push(req.url);
				res.writeHead(200, { "Content-Type": "application/json" });
				res.end(JSON.stringify({ info: {} }));
				return;
			}
			calls.chat += 1;
			res.writeHead(200, { "Content-Type": "application/json" });
			res.end(JSON.stringify({
				id: "chat-1",
				object: "chat.completion",
				choices: [{ index: 0, message: { role: "assistant", content: "from-chat" }, finish_reason: "stop" }],
			}));
		});
	});
	const responsesServer = await mkServer((req, res) => {
		const chunks = [];
		req.on("data", (c) => chunks.push(c));
		req.on("end", () => {
			if (req.method === "GET" && req.url.startsWith("/key/info")) {
				calls.keyinfo.push(req.url);
				res.writeHead(500);
				res.end();
				return;
			}
			const body = Buffer.concat(chunks);
			calls.responses.push({ url: req.url, headers: req.headers, body });
			if (req.url !== "/v1/responses") {
				res.writeHead(404);
				res.end("not found");
				return;
			}
			const parsed = JSON.parse(body.toString("utf8"));
			if (parsed.stream) {
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				const events = [
					["response.created", { type: "response.created", response: { id: "resp_live", model: "gpt-test", created_at: 222 } }],
					["response.output_text.delta", { type: "response.output_text.delta", delta: "stream-ok" }],
					["response.completed", {
						type: "response.completed",
						response: {
							id: "resp_live",
							model: "gpt-test",
							status: "completed",
							output: [{ type: "message", content: [{ type: "output_text", text: "stream-ok" }] }],
							usage: { input_tokens: 2, output_tokens: 2, total_tokens: 4 },
						},
					}],
				];
				for (const [ev, payload] of events) res.write(`event: ${ev}\ndata: ${JSON.stringify(payload)}\n\n`);
				res.end();
				return;
			}
			res.writeHead(200, { "Content-Type": "application/json" });
			res.end(JSON.stringify({
				id: "resp_1",
				model: "gpt-test",
				status: "completed",
				output: [{ type: "message", role: "assistant", content: [{ type: "output_text", text: "from-responses" }] }],
				usage: { input_tokens: 3, output_tokens: 2, total_tokens: 5 },
			}));
		});
	});
	const chatPort = chatServer.address().port;
	const responsesPort = responsesServer.address().port;
	const cfgPath = path.join(tmp, "keys.json");
	fs.writeFileSync(cfgPath, JSON.stringify({
		version: 1,
		listen: "127.0.0.1:0",
		models: ["deepseek-flash", "gpt-test"],
		upstreams: [
			{ name: "chat", url: `http://127.0.0.1:${chatPort}`, models: ["deepseek-flash"] },
			{
				name: "responses",
				url: `http://127.0.0.1:${responsesPort}`,
				protocol: "openai-responses",
				models: ["gpt-test"],
				key_info: false,
				headers: { "X-Project": "test" },
			},
		],
		keys: [
			{ name: "k-chat", value: "v-chat", upstream: "chat" },
			{ name: "k-resp", value: "v-resp", upstream: "responses" },
		],
	}));
	process.env.POOL_SIGNAL_CONFIG = cfgPath;
	process.env.POOL_SIGNAL_STATE_DIR = path.join(tmp, "state");
	process.env.POOL_SIGNAL_CACHE = path.join(tmp, "buckets.json");
	const pool = new Pool((await import("../src/config.ts")).loadConfig());
	await pool.refreshAll();
	assert.equal(calls.keyinfo.length, 1, "key_info:false upstream must not call /key/info");
	const gateway = createGatewayServer(pool);
	await new Promise((resolve) => gateway.server.listen(0, "127.0.0.1", resolve));
	const port = gateway.server.address().port;
	const request = (body) => new Promise((resolve, reject) => {
		const data = Buffer.from(JSON.stringify(body));
		const req = http.request({
			hostname: "127.0.0.1",
			port,
			path: "/v1/chat/completions",
			method: "POST",
			headers: { "Content-Type": "application/json", "Content-Length": data.length, "User-Agent": "client-test" },
		}, (res) => {
			const chunks = [];
			res.on("data", (c) => chunks.push(c));
			res.on("end", () => resolve({ status: res.statusCode, headers: res.headers, text: Buffer.concat(chunks).toString("utf8") }));
		});
		req.on("error", reject);
		req.end(data);
	});

	try {
		const r1 = await request({
			model: "gpt-test",
			messages: [{ role: "system", content: "sys" }, { role: "user", content: "hi" }],
		});
		assert.equal(r1.status, 200);
		assert.equal(JSON.parse(r1.text).choices[0].message.content, "from-responses");
		assert.equal(calls.responses.length, 1);
		assert.equal(calls.responses[0].url, "/v1/responses");
		assert.equal(calls.responses[0].headers.authorization, "Bearer v-resp");
		assert.equal(calls.responses[0].headers["user-agent"], "client-test");
		assert.equal(calls.responses[0].headers["x-project"], "test");
		const sent = JSON.parse(calls.responses[0].body.toString("utf8"));
		assert.equal(sent.instructions, "sys");
		assert.equal(sent.input[0].content[0].text, "hi");
		assert.equal(calls.chat, 0, "gpt model must not hit chat upstream");

		const rChat = await request({ model: "deepseek-flash", messages: [{ role: "user", content: "hi" }] });
		assert.equal(rChat.status, 200);
		assert.equal(JSON.parse(rChat.text).choices[0].message.content, "from-chat");
		assert.equal(calls.chat, 1);
		assert.equal(calls.responses.length, 1, "deepseek model must not hit responses upstream");

		const rStream = await request({
			model: "gpt-test",
			stream: true,
			stream_options: { include_usage: true },
			messages: [{ role: "user", content: "hi" }],
		});
		assert.equal(rStream.status, 200);
		assert.match(rStream.text, /chat\.completion\.chunk/);
		assert.match(rStream.text, /stream-ok/);
		assert.match(rStream.text, /data: \[DONE\]/);
	} finally {
		pool.stop();
		await new Promise((resolve) => gateway.server.close(resolve));
		chatServer.closeAllConnections?.();
		responsesServer.closeAllConnections?.();
		await new Promise((resolve) => chatServer.close(resolve));
		await new Promise((resolve) => responsesServer.close(resolve));
		fs.rmSync(tmp, { recursive: true, force: true });
	}
});


test("responses upstream privacy refusal is returned as SSE error without key rotation or replay", async () => {
	const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "pool-gate-resp-refusal-"));
	const prevCfg = process.env.POOL_SIGNAL_CONFIG;
	const prevState = process.env.POOL_SIGNAL_STATE_DIR;
	const prevCache = process.env.POOL_SIGNAL_CACHE;
	let calls = 0;
	const responsesServer = http.createServer((req, res) => {
		const chunks = [];
		req.on("data", (c) => chunks.push(c));
		req.on("end", () => {
			if (req.method === "GET" && req.url.startsWith("/key/info")) {
				res.writeHead(200, { "Content-Type": "application/json" });
				res.end(JSON.stringify({ info: {} }));
				return;
			}
			calls += 1;
			if (calls === 1) {
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				res.write(
					`event: response.created\ndata: ${JSON.stringify({ type: "response.created", response: { id: "r1", model: "gpt-test", created_at: 1 } })}\n\n`,
				);
				res.write(
					`event: response.failed\ndata: ${JSON.stringify({
						type: "response.failed",
						response: {
							id: "r1",
							status: "failed",
							error: { code: "content_policy_violation", message: "blocked by privacy policy" },
						},
					})}\n\n`,
				);
				res.end();
				return;
			}
			res.writeHead(200, { "Content-Type": "application/json" });
			res.end(JSON.stringify({
				id: "r2",
				model: "gpt-test",
				status: "completed",
				output: [{ type: "message", role: "assistant", content: [{ type: "output_text", text: "ok-after" }] }],
			}));
		});
	});
	await new Promise((resolve) => responsesServer.listen(0, "127.0.0.1", resolve));
	const cfgPath = path.join(tmp, "keys.json");
	fs.writeFileSync(cfgPath, JSON.stringify({
		version: 1,
		listen: "127.0.0.1:0",
		models: ["gpt-test"],
		upstreams: [
			{
				name: "responses",
				url: `http://127.0.0.1:${responsesServer.address().port}`,
				protocol: "openai-responses",
				models: ["gpt-test"],
				key_info: false,
			},
		],
		keys: [
			{ name: "k1", value: "v1", upstream: "responses" },
			{ name: "k2", value: "v2", upstream: "responses" },
		],
	}));
	process.env.POOL_SIGNAL_CONFIG = cfgPath;
	process.env.POOL_SIGNAL_STATE_DIR = path.join(tmp, "state");
	process.env.POOL_SIGNAL_CACHE = path.join(tmp, "buckets.json");
	const pool = new Pool((await import("../src/config.ts")).loadConfig());
	const gateway = createGatewayServer(pool);
	await new Promise((resolve) => gateway.server.listen(0, "127.0.0.1", resolve));
	const port = gateway.server.address().port;
	const request = (body) => new Promise((resolve, reject) => {
		const data = Buffer.from(JSON.stringify(body));
		const req = http.request({
			hostname: "127.0.0.1",
			port,
			path: "/v1/chat/completions",
			method: "POST",
			headers: { "Content-Type": "application/json", "Content-Length": data.length },
		}, (res) => {
			const chunks = [];
			res.on("data", (c) => chunks.push(c));
			res.on("end", () => resolve({ status: res.statusCode, headers: res.headers, text: Buffer.concat(chunks).toString("utf8") }));
		});
		req.on("error", reject);
		req.end(data);
	});
	try {
		const r1 = await request({ model: "gpt-test", stream: true, messages: [{ role: "user", content: "sensitive" }] });
		assert.equal(r1.status, 200);
		// 错误事件可能在上游已开始响应后到达（流式透传路径），此时响应头已发出，不再附加 x-pool-error。
		assert.match(r1.text, /content_policy_violation/);
		assert.match(r1.text, /\[DONE\]/);
		assert.equal(calls, 1, "privacy refusal must not rotate to the second key");
		for (const k of pool.keys.values()) {
			assert.equal(k.cooldownUntil, 0);
			assert.equal(k.failCount, 0);
			assert.equal(k.disabled, false);
		}
		assert.equal(pool.upstreamState("responses").healthy, true);
		const r2 = await request({ model: "gpt-test", messages: [{ role: "user", content: "normal" }] });
		assert.equal(r2.status, 200);
		assert.equal(JSON.parse(r2.text).choices[0].message.content, "ok-after");
		assert.equal(calls, 2);
	} finally {
		pool.stop();
		await new Promise((resolve) => gateway.server.close(resolve));
		responsesServer.closeAllConnections?.();
		await new Promise((resolve) => responsesServer.close(resolve));
		if (prevCfg === undefined) delete process.env.POOL_SIGNAL_CONFIG;
		else process.env.POOL_SIGNAL_CONFIG = prevCfg;
		if (prevState === undefined) delete process.env.POOL_SIGNAL_STATE_DIR;
		else process.env.POOL_SIGNAL_STATE_DIR = prevState;
		if (prevCache === undefined) delete process.env.POOL_SIGNAL_CACHE;
		else process.env.POOL_SIGNAL_CACHE = prevCache;
		fs.rmSync(tmp, { recursive: true, force: true });
	}
});

test("granular reload only touches changed upstream/keys and preserves unrelated runtime state", async () => {
	const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "pool-gate-reload-"));
	const cfgPath = path.join(tmp, "keys.json");
	const prevCfg = process.env.POOL_SIGNAL_CONFIG;
	const prevState = process.env.POOL_SIGNAL_STATE_DIR;
	const prevCache = process.env.POOL_SIGNAL_CACHE;
	const baseCfg = {
		version: 1,
		listen: "127.0.0.1:0",
		models: ["m-a", "m-b"],
		upstreams: [
			{ name: "a", url: "http://a.test", models: ["m-a"] },
			{ name: "b", url: "http://b.test", models: ["m-b"] },
		],
		keys: [
			{ name: "a1", value: "va1", upstream: "a" },
			{ name: "b1", value: "vb1", upstream: "b" },
		],
	};
	fs.writeFileSync(cfgPath, JSON.stringify(baseCfg));
	process.env.POOL_SIGNAL_CONFIG = cfgPath;
	process.env.POOL_SIGNAL_STATE_DIR = path.join(tmp, "state");
	process.env.POOL_SIGNAL_CACHE = path.join(tmp, "buckets.json");
	const { loadConfig } = await import("../src/config.ts");
	const fetched = [];
	const pool = new Pool(loadConfig(), {
		fetchKeyInfo: async (_cfg, key, _timeout, endpoint) => {
			fetched.push({ key, upstream: endpoint?.name });
			return { ok: true, info: { max_budget: 10, spend: 1, budget_reset_at: "2030-01-01T00:00:00+08:00" } };
		},
	});
	try {
		const b1 = pool.keys.get("b1");
		b1.disabled = true;
		b1.exhaustedUntil = 9_999_999_999_999;
		b1.cooldownUntil = 8_888_888_888_888;
		b1.inflight = 2;
		pool.markUpstreamFailure(pool.upstreams.find((u) => u.name === "b"), "ECONNREFUSED");
		pool.lastProbe.set("b", 123456);

		// 只给上游 a 增加第二把 key；上游 b 与 b1 的运行状态必须原样保留。
		fs.writeFileSync(cfgPath, JSON.stringify({
			...baseCfg,
			keys: [...baseCfg.keys, { name: "a2", value: "va2", upstream: "a" }],
		}));
		const diff = pool.reload();
		assert.deepEqual(diff.addedUpstreams, []);
		assert.deepEqual(diff.changedUpstreams, []);
		assert.deepEqual(diff.addedKeys, ["a2"]);
		assert.deepEqual(diff.refreshKeys, ["a2"]);
		assert.equal(pool.keys.get("b1"), b1, "unrelated key state object must be preserved");
		assert.equal(b1.disabled, true, "runtime-disabled key must stay disabled across reload");
		assert.equal(b1.exhaustedUntil, 9_999_999_999_999);
		assert.equal(b1.cooldownUntil, 8_888_888_888_888);
		assert.equal(b1.inflight, 2);
		const bHealth = pool.upstreamHealth.get("b");
		assert.equal(bHealth.healthy, false);
		assert.equal(bHealth.failCount, 1);
		assert.equal(pool.lastProbe.get("b"), 123456, "unchanged upstream probe throttle kept");
		assert.equal(pool.keys.get("a2").value, "va2");

		// 只刷新 diff 指定的 key，不去请求其他上游/其他 key。
		await pool.refreshKeys(diff.refreshKeys);
		assert.deepEqual(fetched, [{ key: "va2", upstream: "a" }]);

		// 显式启停和 401 运行期停用必须区分；恢复同一个 key 不得重置在途计数。
		const a1 = pool.keys.get("a1");
		a1.inflight = 1;
		fs.writeFileSync(cfgPath, JSON.stringify({
			...baseCfg, keys: [baseCfg.keys[1]], disabledKeys: [baseCfg.keys[0]],
		}));
		assert.deepEqual(pool.reload().updatedKeys, ["a1"]);
		assert.equal(a1.disabled, true);
		fs.writeFileSync(cfgPath, JSON.stringify(baseCfg));
		const enabled = pool.reload();
		assert.deepEqual(enabled.updatedKeys, ["a1"]);
		assert.deepEqual(enabled.refreshKeys, ["a1"]);
		assert.equal(pool.keys.get("a1"), a1);
		assert.equal(a1.disabled, false);
		assert.equal(a1.inflight, 1);
		assert.equal(b1.disabled, true);
	} finally {
		pool.stop();
		if (prevCfg === undefined) delete process.env.POOL_SIGNAL_CONFIG; else process.env.POOL_SIGNAL_CONFIG = prevCfg;
		if (prevState === undefined) delete process.env.POOL_SIGNAL_STATE_DIR; else process.env.POOL_SIGNAL_STATE_DIR = prevState;
		if (prevCache === undefined) delete process.env.POOL_SIGNAL_CACHE; else process.env.POOL_SIGNAL_CACHE = prevCache;
		fs.rmSync(tmp, { recursive: true, force: true });
	}
});


test("gateway.close(graceMs) force-closes stuck connections instead of hanging", async () => {
	const fakePool = {
		cfg: { models: [] },
		enabledCount: () => 0,
		acquireKey: () => null,
		acquireRoute: () => null,
		releaseKey() {},
		async noteFailure() {},
		computeSignal: () => ({ state: "healthy", signal: { rpm: { available_keys: 0 } } }),
		nextRetryAfter: () => 5,
		classifyResponse: () => "request",
		markUpstreamSuccess() {},
		markUpstreamFailure() {},
	};
	const gateway = createGatewayServer(fakePool, {
		routes: { "GET /slow": () => {} },
	});
	await new Promise((resolve) => gateway.server.listen(0, "127.0.0.1", resolve));
	const port = gateway.server.address().port;
	const req = http.get({ hostname: "127.0.0.1", port, path: "/slow" });
	req.on("error", () => {});
	await new Promise((resolve) => setTimeout(resolve, 30));
	const started = Date.now();
	await gateway.close(50);
	const elapsed = Date.now() - started;
	assert.ok(elapsed < 1000, `close should not hang (took ${elapsed}ms)`);
	req.destroy();
});
