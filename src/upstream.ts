import http from "node:http";
import https from "node:https";

export interface UpstreamParts {
	scheme: "http" | "https";
	host: string;
	port: number;
	root: string;
	prefix: string;
}

export function upstreamParts(cfg: { upstream?: string }): UpstreamParts {
	const u = new URL(cfg.upstream || "https://api.llm.ustc.edu.cn");
	const scheme = u.protocol === "http:" ? "http" : "https";
	const port = u.port ? Number(u.port) : scheme === "https" ? 443 : 80;
	const p = (u.pathname || "").replace(/\/+$/, "");
	if (p.endsWith("/v1")) return { scheme, host: u.hostname, port, root: p.slice(0, -3), prefix: p };
	return { scheme, host: u.hostname, port, root: p, prefix: `${p}/v1` };
}

export function keyInfoUrl(cfg: { upstream?: string }): string {
	const up = upstreamParts(cfg);
	const netloc =
		(up.port === 80 && up.scheme === "http") || (up.port === 443 && up.scheme === "https")
			? up.host
			: `${up.host}:${up.port}`;
	return `${up.scheme}://${netloc}${up.root}/key/info`;
}

export interface KeyInfoResult {
	ok: boolean;
	info?: any;
	error?: string;
}

/** 拉取 /key/info（不经过系统代理，直连上游）。 */
export function fetchKeyInfo(
	cfg: { upstream?: string },
	key: string,
	timeout = 8,
): Promise<KeyInfoResult> {
	return new Promise((resolve) => {
		let url: URL;
		try {
			url = new URL(keyInfoUrl(cfg));
		} catch (e: any) {
			resolve({ ok: false, error: String(e?.message || e) });
			return;
		}
		const mod = url.protocol === "https:" ? https : http;
		const req = mod.request(
			{
				hostname: url.hostname,
				port: url.port || (url.protocol === "https:" ? 443 : 80),
				path: url.pathname + url.search,
				method: "GET",
				headers: { Authorization: `Bearer ${key}`, Accept: "application/json" },
				agent: false,
			},
			(res) => {
				const chunks: Buffer[] = [];
				res.on("data", (c: Buffer) => chunks.push(c));
				res.on("end", () => {
					const text = Buffer.concat(chunks).toString("utf8");
					if ((res.statusCode ?? 0) < 200 || (res.statusCode ?? 0) >= 300) {
						resolve({ ok: false, error: `HTTP ${res.statusCode}: ${text.slice(0, 300)}` });
						return;
					}
					try {
						const data = JSON.parse(text);
						resolve({ ok: true, info: data?.info ?? data });
					} catch (e: any) {
						resolve({ ok: false, error: `parse: ${e?.message || e}` });
					}
				});
				res.on("error", (e) => resolve({ ok: false, error: String(e?.message || e) }));
			},
		);
		req.setTimeout(timeout * 1000, () => {
			req.destroy(new Error("timeout"));
		});
		req.on("error", (e) => resolve({ ok: false, error: String(e?.message || e) }));
		req.end();
	});
}
