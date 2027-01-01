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
const client = { "user-agent": "opencode/1.19.6 ai-sdk/provider-utils/4", "x-opencode-session-id": "dev-session" };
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
		key_binding: "session", session_header: "x-opencode-session-id", inputModalities: ["text"],
		headers: { "User-Agent": "not-the-client" }, ...options.target };
	const pool = new Pool({ upstreams: [{ name: "other", url }, gemini], models: ["chat"], audit: true,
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

test("Gemini is native only; no key info, no content probes and no client rejection penalty", () => {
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
	assert.equal(hits[0].headers["user-agent"], client["user-agent"]);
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

test("wire isolation applies to wildcard and bound routes, errors and signals", async t => {
	const { post, pool, hits } = await fixture(t);
	for (const [path, data, headers, status] of [
		[generate, request, {}, 400], [generate, { ...request, model: "other" }, client, 400],
		[generate.replace(model, "chat"), request, client, 404], [base + ":embedContent", request, client, 404],
		[generate, { contents: [{ parts: [{ inlineData: { mimeType: "image/png", data: "unused" } }] }] }, client, 400],
		[generate, { contents: [{ parts: [{ functionResponse: { parts: [{ fileData: { fileUri: "unused" } }] } }] }] }, client, 400],
	]) assert.equal((await post(path, data, headers)).status, status);
	assert.equal(hits.length, 0);
	await (await post(generate)).text();
	await (await post("/v1/chat/completions", { model, messages: [] })).text();
	assert.equal(hits[1].headers.authorization, "Bearer other");
	assert.equal(hits[1].headers["x-goog-api-key"], undefined);
	assert.deepEqual(Object.keys(pool.computeSignal(undefined, model, client, undefined, "gemini").signal.upstream.groups), ["neon"]);
	assert.equal(pool.computeSignal().data_sources.keys, 3);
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
