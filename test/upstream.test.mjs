import assert from "node:assert/strict";
import http from "node:http";
import { once } from "node:events";
import test from "node:test";

import { fetchKeyInfo, keyInfoUrl, probeUpstreamHealth, upstreamParts } from "../src/upstream.ts";

test("IPv6 方括号只属于 URL，传给 http.request 的 hostname 不带括号", () => {
	assert.deepEqual(upstreamParts("http://[::1]:8080/proxy/v1/"), {
		scheme: "http", host: "::1", port: 8080, root: "/proxy", prefix: "/proxy/v1",
	});
	assert.equal(keyInfoUrl("http://[::1]:8080/proxy/v1/"), "http://[::1]:8080/proxy/key/info");
	assert.equal(keyInfoUrl("https://[::1]:443"), "https://[::1]/key/info");
	assert.equal(keyInfoUrl("http://localhost:9000/v1"), "http://localhost:9000/key/info");
	assert.equal(keyInfoUrl("https://example.org/sub"), "https://example.org/sub/key/info");
});

test("非 HTTP(S) 上游不能降级为 HTTP 探测或发送信息请求", async () => {
	const url = "ftp://127.0.0.1:1/proxy";
	assert.throws(() => upstreamParts(url), /protocol/i);
	assert.throws(() => keyInfoUrl(url), /protocol/i);
	for (const result of [await probeUpstreamHealth(url), await fetchKeyInfo(url, "")]) {
		assert.equal(result.ok, false);
		assert.match(result.error, /protocol/i);
	}
});

test("IPv6 回环：健康探测和信息请求使用相同的主机，保留子路径", async (t) => {
	const paths = [];
	const server = http.createServer((req, res) => {
		paths.push(req.url);
		res.end(JSON.stringify({ info: { ready: true } }));
	});
	server.listen(0, "::1");
	try {
		await once(server, "listening");
	} catch (error) {
		if (error.code === "EAFNOSUPPORT" || error.code === "EADDRNOTAVAIL") return t.skip("无 IPv6 回环接口");
		throw error;
	}
	t.after(() => server.close());
	const url = "http://[::1]:" + server.address().port + "/proxy/v1";
	assert.deepEqual(await probeUpstreamHealth(url, 2), { ok: true, status: 200 });
	assert.deepEqual(await fetchKeyInfo(url, "", 2), { ok: true, info: { ready: true } });
	assert.deepEqual(paths, ["/proxy/v1", "/proxy/key/info"]);
});
