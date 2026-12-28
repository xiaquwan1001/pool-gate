import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { createServer } from "node:http";
import test from "node:test";
import { createAudit, noteAttempt, noteInput, noteTerminal } from "../src/audit.ts";
import { Pool, createGatewayServer } from "../src/api.ts";
import { validateConfigObject } from "../src/config.ts";

test("audit is opt-in, bounded by time and size, isolated and recorded once", () => {
	let now = 1;
	let config;
	const audit = createAudit(() => config, () => now);
	const marker = randomUUID();
	function record() {
		const res = new EventEmitter();
		audit.begin(res, "/v1/" + marker);
		noteInput(res, [marker], marker, { text: 1, image: 0, audio: 0, file: 0, extra: marker });
		noteAttempt(res, 3);
		noteTerminal(res, "stream_interrupted");
		res.headersSent = true;
		res.emit("finish");
		res.emit("close");
	}
	record();
	assert.equal(audit.snapshot().length, 0);
	config = { enabled: true, maxEntries: 2, ttlMs: 10 };
	record();
	assert.equal(audit.snapshot().length, 1);
	now++; record();
	now++; record();
	const rows = audit.snapshot();
	assert.deepEqual(rows.map(r => r.ts), [2, 3]);
	assert.equal(JSON.stringify(rows).includes(marker), false);
	assert.equal(rows[0].model, "model-0");
	assert.equal(rows[0].retries, 2);
	rows[0].modalities.text = 99;
	assert.equal(audit.snapshot()[0].modalities.text, 1);
	now = 12;
	assert.equal(audit.snapshot().length, 1);
	config = false;
	assert.equal(audit.snapshot().length, 0);
	config = true;
	for (let i = 0; i < 300; i++) record();
	assert.equal(audit.snapshot().length, 256);
	now += 86_400_000;
	assert.equal(audit.snapshot().length, 0);
	for (const audit of ["yes", { maxEntries: 0 }, { ttlMs: -1 }, { enabled: 1 }, { raw: true }]) {
		assert.throws(() => validateConfigObject({ audit }));
	}
});

test("gateway audit: no raw model/body, preflight vs one upstream refusal vs success", async t => {
	const marker = randomUUID();
	let upstream = 0;
	const server = createServer((req, res) => {
		req.resume();
		const reject = ++upstream === 1;
		res.writeHead(reject ? 400 : 200, { "content-type": "application/json" });
		res.end(JSON.stringify(reject ? { error: { code: "credential_risk", message: marker } } : { choices: [] }));
	});
	server.listen(0, "127.0.0.1");
	await once(server, "listening");
	t.after(() => server.close());
	const url = `http://127.0.0.1:${server.address().port}`;
	const pool = new Pool({ upstream: url, models: ["text"], keys: [{ name: "local", value: randomUUID() }], disabledKeys: [],
		upstreams: [{ name: "default", url, key_info: false, inputModalities: ["text"] }], audit: true });
	const gateway = createGatewayServer(pool);
	gateway.server.listen(0, "127.0.0.1");
	await once(gateway.server, "listening");
	t.after(async () => { await gateway.close(); pool.stop(); });
	for (const content of [[{ type: "image_url", image_url: { url: marker } }], marker, "safe"]) {
		const response = await fetch(`http://127.0.0.1:${gateway.server.address().port}/v1/chat/completions`, {
			method: "POST", body: JSON.stringify({ model: marker, messages: [{ role: "user", content }] }),
		});
		assert.equal((await response.text()).includes(marker), false);
	}
	assert.equal(upstream, 2);
	const rows = gateway.auditSnapshot();
	assert.equal(JSON.stringify(rows).includes(marker), false);
	assert.deepEqual(rows.map(r => r.terminal), ["unsupported_modality", "credential_risk", "ok"]);
	assert.equal(rows[0].modalities.image, 1);
	assert.ok(rows.every(r => r.model === null && r.protocol === "chat" && r.committed && r.retries === 0));
});
