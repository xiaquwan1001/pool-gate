import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import test from "node:test";
import { Pool, createGatewayServer, classifyFailure } from "../src/api.ts";
import { validateConfigObject } from "../src/config.ts";
import { guardRequest } from "../src/request-guard.ts";
import { chatToResponsesRequest } from "../src/responses.ts";
import { normalizeUpstreams } from "../src/upstreams.ts";

const text = { inputModalities: ["text"] };
const user = content => ({ role: "user", content });
const image = { type: "image_url", image_url: { url: "offline" } };
const chat = content => ({ messages: [user(content)] });
const guard = (a, b = a, c = b, target = text, opts = {}) => guardRequest(a, b, c, target, opts, true, []);

test("strict capability config, unknown metering never inferred from messages", () => {
	for (const raw of [{ credentialGuard: 1 }, ...[{ inputModalities: [] }, { inputModalities: ["text", "other"] },
		{ maxConversationTurns: 0 }, { maxContextTokens: 2.5 }].map(x => ({ upstreams: [x] }))]) assert.throws(() => validateConfigObject(raw));
	const limit = { ...text, maxContextTokens: 250000, maxConversationTurns: 100 };
	const [normalized] = normalizeUpstreams([{ ...limit, url: "http://127.0.0.1:1" }]);
	assert.equal(normalized.maxContextTokens, 250000);
	const long = { messages: Array.from({ length: 102 }, () => user("x")) };
	assert.equal(guard(long, long, long, limit), undefined);
	for (const stage of ["original", "transformed", "outbound"]) {
		assert.equal(guard(long, long, long, limit, { contextTokenCounter: (_, s) => s === stage ? 250001 : 250000 }), "context_limit");
		assert.equal(guard(long, long, long, limit, { conversationTurnCounter: (_, s) => s === stage ? 101 : 100 }), "conversation_limit");
	}
});

test("Pirten host meters respect official ceilings even with stale or missing explicit limits", () => {
	const payload = chat("work");
	const gpt = { url: "https://api.pirten.com/v1", protocol: "openai-responses" };
	for (const target of [gpt, { ...gpt, maxContextTokens: 400000, maxConversationTurns: 130 }]) {
		const check = (tokens, turns) => guard(payload, payload, payload, target, {
			contextTokenCounter: () => tokens, conversationTurnCounter: () => turns,
		});
		assert.equal(check(250000, 100), undefined);
		assert.equal(check(250001, 100), "context_limit");
		assert.equal(check(250000, 101), "conversation_limit");
	}
});

test("structured loss and unsupported content are checked across all three stages", () => {
	const plain = chat("image_url input_audio");
	const mixed = chat([{ type: "text", text: plain.messages[0].content }, image]);
	const vision = { inputModalities: ["text", "image"] };
	assert.equal(guard(plain), undefined);
	for (const args of [[mixed, plain], [plain, mixed], [plain, plain, mixed], [plain, mixed, plain, vision],
		[{ input: [{ type: "function_call_output", output: [{ type: "input_image", image_url: "offline" }] }] }],
		[{ input: [{ type: "message", content: [{ type: "input_file" }] }] }]]) assert.equal(guard(...args), "unsupported_modality");
	assert.equal(guard(mixed, mixed, chatToResponsesRequest(mixed), vision), undefined);
	const history = { messages: [{ role: "system", content: "one" }, { role: "developer", content: "two" },
		user("quotes: \" and newline\n"), { role: "tool", tool_call_id: "id", content: [{ type: "text", text: "a" }, { type: "text", text: "b" }] }] };
	assert.equal(guard(history, history, chatToResponsesRequest(history)), undefined);
});

test("a hook cannot silently substitute an image, tool arguments or call identity", () => {
	const vision = { inputModalities: ["text", "image"] };
	const mixed = chat([image]);
	const other = chat([{ ...image, image_url: { url: "different" } }]);
	assert.equal(guard(mixed, other, other, vision), "unsupported_modality");
	const call = { id: "call", type: "function", function: { name: "local", arguments: "{}" } };
	const history = { messages: [{ role: "assistant", tool_calls: [call] }, { role: "tool", tool_call_id: "call", content: "done" }] };
	const converted = chatToResponsesRequest(history);
	assert.equal(guard(history, history, converted), undefined);
	for (const [index, change] of [[0, { arguments: "null" }], [1, { call_id: "other" }]]) {
		const altered = structuredClone(converted);
		Object.assign(altered.input[index], change);
		assert.equal(guard(history, history, altered), "unsupported_modality");
	}
});

test("credential inspection covers nested serialized arguments and the actual outbound value", () => {
	const mark = randomUUID();
	const detector = { credentialDetector: (value, ctx) => ctx.location === "tool" && value === mark };
	const nested = { arguments: JSON.stringify({ field: mark }) };
	assert.equal(guard(nested, nested, nested, text, detector), "credential_risk");
	const raw = chat("safe");
	assert.equal(guard(raw, raw, { ...raw, metadata: nested }, text, detector), "credential_risk");
	assert.equal(guardRequest(nested, nested, nested, text, detector, false, []), undefined);
});

test("only protocol errors about credential interception are classified as risk", () => {
	const classify = (status, error) => classifyFailure(status, JSON.stringify({ error }));
	for (const error of [{ code: "credential_risk" }, { message: "请求中疑似包含凭据，已在转发前拦截" }, { message: "转发前疑似凭据拦截" }]) {
		const result = classify(400, error);
		assert.equal(result.reason, "credential_risk");
		assert.ok(result.requestScoped && !result.credential);
	}
	assert.equal(classify(400, { message: "discuss credentials" }).reason, "invalid_request");
	assert.equal(classify(401, { message: "Request contains an invalid API key" }).kind, "auth");
	assert.equal(classify(401, { type: "invalid_request_error", message: "Invalid API key" }).kind, "auth");
	assert.notEqual(classify(400, { message: "request contains too many tokens" }).reason, "credential_risk");
});

test("pre-forward credential warning requires both the interception template and the credential category", () => {
	const prefix = "Request blocked before forwarding. Check the conversation and tool output for the following possible issue";
	const error = message => ({ type: "invalid_request_error", code: "invalid_request_error", message });
	for (const message of [prefix + " — API key or access token", prefix + ":\n- API key / access token",
		prefix + ": access token", prefix + ": database password"]) {
		for (const body of [error(message), { error: error(message) }]) {
			const result = classifyFailure(400, JSON.stringify(body));
			assert.equal(result.kind, "credential_risk");
			assert.ok(result.requestScoped && !result.credential);
		}
	}
	for (const message of [prefix + ": unsupported parameter", "Request blocked before forwarding. Invalid API key or access token.",
		prefix + " — missing API key or access token", "Expected API key or access token"]) {
		assert.equal(classifyFailure(400, JSON.stringify(error(message))).reason, "invalid_request");
		assert.equal(classifyFailure(401, JSON.stringify(error(message))).kind, "auth");
	}
});

test("preflight before reservation: no rotation, hook mutation, failed detector, bad JSON, history and transformed output", async t => {
	const marker = randomUUID();
	let calls = 0;
	const upstream = createServer((req, res) => { calls++; req.resume(); res.end("{}"); });
	upstream.listen(0, "127.0.0.1");
	await once(upstream, "listening");
	t.after(() => upstream.close());
	const url = "http://127.0.0.1:" + upstream.address().port;
	const pool = new Pool({ models: [], credentialGuard: true, upstream: url, disabledKeys: [],
		keys: [{ name: "first", upstream: "a", value: marker }, { name: "second", upstream: "b", value: randomUUID() }],
		upstreams: [{ name: "a", url, ...text }, { name: "b", url, inputModalities: ["text", "image"] }] });
	let transform;
	const gateway = createGatewayServer(pool, {
		transformRequest(body) { return transform ? transform(body) : body; },
		credentialDetector(value) { if (value === "broken") throw new Error("detector unavailable"); return false; },
	});
	gateway.server.listen(0, "127.0.0.1");
	await once(gateway.server, "listening");
	t.after(async () => { await gateway.close(); pool.stop(); });
	const post = body => fetch("http://127.0.0.1:" + gateway.server.address().port + "/v1/chat/completions", { method: "POST", body });
	for (const [body, code, change] of [
		["{", "invalid_request"], [JSON.stringify(chat("broken")), "invalid_request"],
		[JSON.stringify({ messages: {} }), "invalid_request"],
		[JSON.stringify(chat([image])), "unsupported_modality"], [JSON.stringify(chat([image])), "unsupported_modality"],
		[JSON.stringify(chat(marker)), "credential_risk", b => { b.fill(32); return chat("clean"); }],
		[JSON.stringify(chat("clean")), "credential_risk", () => ({ ...chat("clean"), metadata: { nested: [marker] } })],
		[JSON.stringify(chat("clean")), "unsupported_modality", () => chat([image])],
	]) {
		transform = change;
		const response = await post(body);
		assert.equal(response.status, 400);
		assert.equal(response.headers.get("x-pool-error"), code);
		assert.equal((await response.text()).includes(marker), false);
	}
	assert.equal(calls, 0);
	assert.ok([...pool.keys.values()].every(k => !k.rpmTimes.length && !k.lastUsed && !k.inflight && !k.failCount));
	transform = undefined;
	const response = await post(JSON.stringify(chat("hello")));
	await response.text();
	assert.equal(response.status, 200);
	assert.equal(calls, 1);
	assert.equal(pool.keys.get("first").rpmTimes.length, 1);
	assert.equal(gateway.auditSnapshot().length, 0);
});
