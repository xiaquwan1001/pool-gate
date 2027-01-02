import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { Pool, createGatewayServer, classifyFailure } from "../src/api.ts";
import { validateConfigObject } from "../src/config.ts";
import { normalizeUpstreams } from "../src/upstreams.ts";

const model = "gemini-4-neon-high";
const base = "/v1beta/models/" + model;
const stream = base + ":streamGenerateContent?alt=sse";
const generate = base + ":generateContent";
const client = { "user-agent": "opencode/1.19.6 ai-sdk/provider-utils/4", "x-opencode-session-id": "dev-session", "x-session-affinity": "dev-session" };
const request = {
	systemInstruction: { parts: [{ text: "Review the JavaScript implementation." }] },
	contents: [{ role: "user", parts: [{ text: "Find the empty array bug in first(xs)." }] }],
	tools: [{ functionDeclarations: [{ name: "read", parameters: { type: "OBJECT" } }] }],
};
const call = { functionCall: { name: "read", args: { filePath: "src/first.js" } }, thoughtSignature: "opaque" };
const chunk = data => "data: " + JSON.stringify(data) + "\n\n";
const first = chunk({ candidates: [{ content: { role: "model", parts: [call] } }] });
const completed = first + chunk({ candidates: [{ index: 0, finishReason: "STOP" }] }) +
	chunk({ usageMetadata: { totalTokenCount: 80 } });

async function fixture(t, options = {}) {
	const tmp = mkdtempSync(join(tmpdir(), "pool-gemini-"));
	const old = process.env.POOL_SIGNAL_SESSION_KEYS;
	process.env.POOL_SIGNAL_SESSION_KEYS = join(tmp, "bindings.json");
	const hits = [];
	const mock = createServer(async (req, res) => {
		let body = "";
		for await (const bytes of req) body += bytes;
		hits.push({ path: req.url, headers: req.headers, body });
		if (options.respond) return options.respond(res);
		if (req.url.includes(":streamGenerateContent")) {
			res.writeHead(200, { "content-type": "text/event-stream" });
			res.write(completed.slice(0, 31));
			res.end(completed.slice(31));
		} else res.writeHead(200, { "content-type": "application/json" }).end('{"candidates":[{"finishReason":"STOP"}]}');
	});
	mock.listen(0, "127.0.0.1");
	await once(mock, "listening");
	const url = "http://127.0.0.1:" + mock.address().port;
	const gemini = { name: "neon", protocol: "gemini", url: url + "/proxy/v1beta/", models: [model],
		key_binding: "session", session_header: "x-session-affinity", inputModalities: ["text"],
		headers: { "User-Agent": "not-the-client" }, ...options.target };
	const pool = new Pool({ upstreams: [{ name: "other", url, ...(options.otherModels ? { models: options.otherModels } : {}) }, gemini], models: ["chat"], audit: true,
		keys: [{ name: "chat", value: "other", upstream: "other" }, ...["a", "b"].map(name => ({
			name, value: "fake-" + name, upstream: "neon",
		}))], disabledKeys: [], max_attempts: 2 });
	const gateway = createGatewayServer(pool);
	gateway.server.listen(0, "127.0.0.1");
	await once(gateway.server, "listening");
	t.after(async () => {
		await gateway.close();
		pool.stop();
		mock.close();
		if (old === undefined) delete process.env.POOL_SIGNAL_SESSION_KEYS;
		else process.env.POOL_SIGNAL_SESSION_KEYS = old;
		rmSync(tmp, { recursive: true, force: true });
	});
	const local = "http://127.0.0.1:" + gateway.server.address().port;
	const post = (path, data = request, headers = client) => fetch(local + path, {
		method: "POST", headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(data),
	});
	return { pool, gateway, local, post, hits };
}

test("Gemini config disables key info, rejects content probes and keeps client-limit classification", () => {
	const gemini = { url: "https://api.pirten.com/v1beta", protocol: "gemini", models: [model] };
	const [target] = normalizeUpstreams(validateConfigObject({ upstreams: [gemini] }).upstreams);
	assert.equal(target.protocol, "gemini");
	assert.equal(target.key_info, false);
	assert.equal(target.retry_policy, "same_key");
	assert.deepEqual(normalizeUpstreams([target]), [target]);
	for (const field of ["key_info", "probe_before_content"]) {
		assert.throws(() => validateConfigObject({ upstreams: [{ ...gemini, [field]: true }] }));
	}
	assert.equal(classifyFailure(403, '{"error":{"message":"Gemini 目前仅支持 OpenCode"}}').reason, "client_not_allowed");
});

test("OpenCode SSE passes function calls, signatures and final usage; query credentials never leave the gateway", async t => {
	const { local, post, hits, gateway, pool } = await fixture(t);
	const list = await (await fetch(local + "/v1beta/models")).json();
	assert.deepEqual(list.models.map(m => m.name), ["models/" + model]);
	assert.deepEqual((await (await fetch(local + "/v1/models")).json()).data.map(m => m.id), ["chat"]);
	const res = await post(stream + "&key=ignored&other=ignored", request, {
		...client, "x-goog-api-key": "placeholder", authorization: "Bearer ignored", cookie: "ignored", "x-api-key": "ignored",
	});
	assert.equal(res.status, 200);
	assert.equal(await res.text(), completed);
	assert.equal(hits.length, 1);
	assert.equal(hits[0].path, "/proxy" + stream);
	assert.equal(hits[0].body, JSON.stringify(request));
	assert.equal(hits[0].headers["user-agent"], "not-the-client");
	assert.equal(hits[0].headers["x-goog-api-key"], "fake-a");
	for (const name of ["authorization", "cookie", "x-api-key"]) assert.equal(hits[0].headers[name], undefined);
	const followup = { ...request, contents: [...request.contents, { role: "model", parts: [call] },
		{ role: "user", parts: [{ functionResponse: { name: "read", response: { output: "return xs[0].id" } } }] }] };
	const next = await post(generate + "?key=ignored", followup);
	assert.equal((await next.json()).candidates[0].finishReason, "STOP");
	assert.equal(hits[1].path, "/proxy" + generate);
	assert.equal(hits[1].headers["x-goog-api-key"], "fake-a");
	assert.equal(hits[1].body, JSON.stringify(followup));
	assert.equal(pool.sessionBindingCounts("neon").get("a"), 1);
	assert.equal(gateway.auditSnapshot()[0].protocol, "gemini");
	assert.equal(gateway.auditSnapshot()[0].modalities.text, 2);
});

test("wire isolation keeps native Gemini away from OpenAI wildcard while Chat bridges to OpenAI normally", async t => {
	const { post, pool, hits } = await fixture(t);
	for (const [path, data, headers, status] of [
		[generate, request, {}, 400], [generate, { ...request, model: "other" }, client, 400],
		[generate.replace(model, "chat"), request, client, 404], [base + ":embedContent", request, client, 404],
		[generate, { contents: [{ parts: [{ inlineData: { mimeType: "image/png", data: "unused" } }] }] }, client, 400],
		[generate, { contents: [{ parts: [{ functionResponse: { parts: [{ fileData: { fileUri: "unused" } }] } }] }] }, client, 400],
	]) assert.equal((await post(path, data, headers)).status, status);
	assert.equal(hits.length, 0);
	await (await post(generate)).text();
	await (await post("/v1/chat/completions", { model: "chat", messages: [{ role: "user", content: "hi" }] })).text();
	assert.equal(hits[0].path, "/proxy" + generate);
	assert.equal(hits[0].headers["x-goog-api-key"], "fake-a");
	assert.equal(hits[1].headers.authorization, "Bearer other");
	assert.equal(hits[1].headers["x-goog-api-key"], undefined);
	assert.deepEqual(Object.keys(pool.computeSignal(undefined, model, client, undefined, "gemini").signal.upstream.groups), ["neon"]);
	assert.equal(pool.computeSignal().data_sources.keys, 3);
});

test("Chat Completions bridge translates to Gemini stream, tool calls, signatures and usage", async t => {
	const { local, post, hits, gateway, pool } = await fixture(t, { otherModels: ["chat"] });
	const res = await post("/v1/chat/completions", {
		model,
		stream: true,
		stream_options: { include_usage: true },
		messages: [
			{ role: "system", content: "Review the code." },
			{ role: "user", content: "Find the bug." },
		],
		tools: [{ type: "function", function: {
			name: "read", description: "read a file",
			parameters: { type: "object", properties: { path: { type: "string" } }, additionalProperties: false },
		} }],
		tool_choice: { type: "function", function: { name: "read" } },
		max_completion_tokens: 512,
	}, { "content-type": "application/json", "x-session-affinity": "pi-session-1" });
	assert.equal(res.status, 200);
	const sse = await res.text();
	assert.equal(hits.length, 1);
	assert.equal(hits[0].path, "/proxy/v1beta/models/" + model + ":streamGenerateContent?alt=sse");
	assert.equal(hits[0].headers["x-goog-api-key"], "fake-a");
	assert.equal(hits[0].headers.authorization, undefined);
	const sent = JSON.parse(hits[0].body);
	assert.deepEqual(sent.systemInstruction, { parts: [{ text: "Review the code." }] });
	assert.deepEqual(sent.contents, [{ role: "user", parts: [{ text: "Find the bug." }] }]);
	assert.equal(sent.tools[0].functionDeclarations[0].name, "read");
	assert.equal(sent.tools[0].functionDeclarations[0].parameters.type, "OBJECT");
	assert.equal(sent.tools[0].functionDeclarations[0].parameters.additionalProperties, undefined);
	assert.deepEqual(sent.toolConfig, { functionCallingConfig: { mode: "ANY", allowedFunctionNames: ["read"] } });
	assert.equal(sent.generationConfig.maxOutputTokens, 512);

	const lines = sse.split("\n").filter(l => l.startsWith("data: ")).map(l => l.slice(6));
	assert.equal(lines[lines.length - 1], "[DONE]");
	const chunks = lines.slice(0, -1).map(JSON.parse);
	assert.match(sse, /"object":"chat\.completion\.chunk"/);
	const toolCall = chunks.flatMap(c => c.choices?.[0]?.delta?.tool_calls ?? [])[0];
	assert.equal(toolCall.function.name, "read");
	assert.deepEqual(JSON.parse(toolCall.function.arguments), { filePath: "src/first.js" });
	assert.equal(toolCall.function.arguments, '{"filePath":"src/first.js"}');
	const details = chunks.flatMap(c => c.choices?.[0]?.delta?.reasoning_details ?? []);
	assert.ok(details.some(d => d.type === "reasoning.encrypted" && d.id === "gemini:call:" + toolCall.id && d.data === "opaque"));
	const finish = chunks.find(c => c.choices?.[0]?.finish_reason);
	assert.equal(finish.choices[0].finish_reason, "tool_calls");
	const usage = chunks.find(c => c.usage);
	assert.equal(usage.usage.total_tokens, 80);
	assert.equal(pool.sessionBindingCounts("neon").get("a"), 1);

	const followup = await post("/v1/chat/completions", {
		model,
		messages: [
			{ role: "user", content: "Find the bug." },
			{ role: "assistant", content: null, tool_calls: [{
				id: toolCall.id, type: "function",
				function: { name: "read", arguments: toolCall.function.arguments },
			}], reasoning_details: details },
			{ role: "tool", tool_call_id: toolCall.id, content: "return xs[0]" },
		],
	}, { "content-type": "application/json", "x-session-affinity": "pi-session-1" });
	assert.equal((await followup.json()).choices[0].finish_reason, "stop");
	assert.equal(hits.length, 2);
	const second = JSON.parse(hits[1].body);
	assert.equal(second.contents[1].role, "model");
	const callPart = second.contents[1].parts.find(p => p.functionCall);
	assert.equal(callPart.functionCall.name, "read");
	assert.equal(callPart.functionCall.id, toolCall.id);
	assert.equal(callPart.thoughtSignature, "opaque");
	const responsePart = second.contents[2].parts.find(p => p.functionResponse);
	assert.equal(responsePart.functionResponse.name, "read");
	assert.equal(responsePart.functionResponse.id, toolCall.id);
	assert.doesNotMatch(hits[1].path, /streamGenerateContent/);
	assert.match(hits[1].path, /:generateContent$/);
	assert.equal(hits[1].headers["x-goog-api-key"], "fake-a");
	assert.equal(gateway.auditSnapshot()[1].protocol, "chat");
});

test("Chat Completions bridge converts non-stream Gemini JSON and enforces text-only guard", async t => {
	const { post, hits } = await fixture(t, {
		otherModels: ["chat"],
		target: { headers: { "User-Agent": "not-the-client" } },
		respond(res) {
			res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({
				responseId: "resp_json",
				modelVersion: model,
				candidates: [{ content: { role: "model", parts: [
					{ text: "thinking", thought: true, thoughtSignature: "think-sig" },
					{ text: "answer", thoughtSignature: "text-sig" },
					{ functionCall: { id: "fc_1", name: "read", args: { path: "a" } }, thoughtSignature: "call-sig" },
				] }, finishReason: "STOP" }],
				usageMetadata: { promptTokenCount: 7, candidatesTokenCount: 3, thoughtsTokenCount: 2, totalTokenCount: 12,
					cachedContentTokenCount: 1 },
			}));
		},
	});
	const res = await post("/v1/chat/completions", {
		model,
		messages: [{ role: "user", content: "hi" }],
	}, { "content-type": "application/json", "x-session-affinity": "s2" });
	assert.equal(res.status, 200);
	const body = await res.json();
	assert.equal(body.model, model);
	assert.equal(body.choices[0].message.content, "answer");
	assert.equal(body.choices[0].message.reasoning_content, "thinking");
	assert.equal(body.choices[0].message.tool_calls[0].id, "fc_1");
	assert.equal(body.choices[0].finish_reason, "tool_calls");
	assert.equal(body.usage.prompt_tokens, 7);
	assert.equal(body.usage.completion_tokens, 5);
	assert.equal(body.usage.prompt_tokens_details.cached_tokens, 1);
	assert.equal(body.usage.completion_tokens_details.reasoning_tokens, 2);
	const details = body.choices[0].message.reasoning_details;
	assert.ok(details.some(d => d.type === "reasoning.text" && d.id === "gemini:thought:0" && d.signature === "think-sig"));
	assert.ok(details.some(d => d.type === "reasoning.encrypted" && d.id === "gemini:text:0" && d.data === "text-sig"));
	assert.ok(details.some(d => d.type === "reasoning.encrypted" && d.id === "gemini:call:fc_1" && d.data === "call-sig"));
	assert.equal(hits.length, 1);

	const blocked = await post("/v1/chat/completions", {
		model,
		messages: [{ role: "user", content: [{ type: "image_url", image_url: { url: "data:image/png;base64,AAAA" } }] }],
	}, { "content-type": "application/json", "x-session-affinity": "s2" });
	assert.equal(blocked.status, 400);
	assert.equal(blocked.headers.get("x-pool-error"), "unsupported_modality");
	assert.equal(hits.length, 1);
});

test("Gemini tool output without a finish reason cannot be replayed", async t => {
	const { post, hits } = await fixture(t, { target: { stream_buffer: true }, respond(res) {
		res.writeHead(200, { "content-type": "text/event-stream" }).end(first);
	} });
	const res = await post(stream);
	assert.equal(res.headers.get("x-pool-error"), "stream_interrupted");
	assert.equal(hits.length, 1);
});

test("Gemini prompt blocks are native terminal frames, not a retryable dropped stream", async t => {
	const blocked = chunk({ promptFeedback: { blockReason: "SAFETY" } });
	const { post, hits } = await fixture(t, { target: { stream_buffer: true }, respond(res) {
		res.writeHead(200, { "content-type": "text/event-stream" }).end(blocked);
	} });
	assert.equal(await (await post(stream)).text(), blocked);
	assert.equal(hits.length, 1);
});
