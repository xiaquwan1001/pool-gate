import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import type { PoolConfig } from "./core.ts";
import {
	DEFAULT_UPSTREAM,
	normalizeUpstreams,
	type KeyEntry,
} from "./upstreams.ts";

export { DEFAULT_UPSTREAM };
export const DEFAULT_LISTEN = "127.0.0.1:4000";
export const DEFAULT_MODELS = [
	"deepseek-flash",
	"deepseek-flash-2",
	"glm-5.3-flash",
	"qwen3.8-flash-next",
];

export function homeDir(): string {
	return process.env.HOME || os.homedir();
}

export function configPath(env: NodeJS.ProcessEnv = process.env): string {
	return env.POOL_SIGNAL_CONFIG || path.join(homeDir(), ".config", "pool-signal", "keys.json");
}

export function stateDir(env: NodeJS.ProcessEnv = process.env): string {
	return env.POOL_SIGNAL_STATE_DIR || path.join(homeDir(), ".local", "state", "pool-signal");
}

export function signalPath(env: NodeJS.ProcessEnv = process.env): string {
	return path.join(stateDir(env), "signal.json");
}

export function cachePath(env: NodeJS.ProcessEnv = process.env): string {
	return env.POOL_SIGNAL_CACHE || path.join(homeDir(), ".cache", "pool-signal", "buckets.json");
}

export function pidPath(env: NodeJS.ProcessEnv = process.env): string {
	return path.join(stateDir(env), "gateway.pid");
}

export function expandSecret(val: unknown): string {
	if (typeof val === "string" && val.startsWith("$")) {
		const name = val.replace(/^\$/, "").replace(/^\{|\}$/g, "").trim();
		return process.env[name] || "";
	}
	return typeof val === "string" ? val : "";
}

function normalizeEntries(group: unknown): KeyEntry[] {
	const out: KeyEntry[] = [];
	for (const item of Array.isArray(group) ? group : []) {
		if (!item || typeof item !== "object") continue;
		const value = expandSecret((item as any).value);
		if (!value) continue;
		const entry: KeyEntry = {
			name: String((item as any).name || `key${out.length + 1}`),
			value,
		};
		const upstream = (item as any).upstream ?? (item as any).group;
		if (typeof upstream === "string" && upstream.trim()) entry.upstream = upstream.trim();
		out.push(entry);
	}
	return out;
}

export function loadConfig(): PoolConfig {
	const raw: any = {};
	try {
		Object.assign(raw, JSON.parse(fs.readFileSync(configPath(), "utf8")));
	} catch (e: any) {
		if (e?.code !== "ENOENT") throw new Error(`config 读取失败 ${configPath()}: ${e.message}`);
	}
	const upstreams = normalizeUpstreams(raw.upstreams, String(raw.upstream || DEFAULT_UPSTREAM));
	const defaultUpstream = upstreams.find((u) => u.name === "default") ?? upstreams[0];
	const cfg: PoolConfig = {
		upstream: defaultUpstream?.url ?? String(raw.upstream || DEFAULT_UPSTREAM).replace(/\/+$/, ""),
		upstreams,
		listen: String(raw.listen || DEFAULT_LISTEN),
		models: Array.isArray(raw.models) ? raw.models.map(String) : [...DEFAULT_MODELS],
		keys: normalizeEntries(raw.keys),
		disabledKeys: normalizeEntries(raw.disabledKeys),
		max_attempts: raw.max_attempts,
		timeout_s: raw.timeout_s,
	};
	return cfg;
}

export function saveConfig(cfg: Record<string, any>): void {
	writeJsonAtomic(configPath(), cfg, 0o600);
}

export function listenerAddr(cfg: { listen?: string }, env: NodeJS.ProcessEnv = process.env): [string, number] {
	const raw = String(cfg.listen || env.POOL_SIGNAL_LISTEN || DEFAULT_LISTEN);
	const idx = raw.lastIndexOf(":");
	if (idx >= 0) {
		const host = raw.slice(0, idx) || "127.0.0.1";
		const port = Number(raw.slice(idx + 1));
		if (Number.isFinite(port)) return [host, port];
	}
	return ["127.0.0.1", 4000];
}

export function writeJsonAtomic(file: string, data: unknown, mode = 0o600): void {
	fs.mkdirSync(path.dirname(file), { recursive: true });
	const tmp = `${file}.${process.pid}.tmp`;
	const body = `${JSON.stringify(data, null, 2)}\n`;
	const fd = fs.openSync(tmp, "w", mode);
	try {
		fs.writeFileSync(fd, body);
	} finally {
		fs.closeSync(fd);
	}
	try {
		fs.renameSync(tmp, file);
	} finally {
		try {
			fs.unlinkSync(tmp);
		} catch {
			/* renamed already */
		}
	}
}

export function readJson<T = any>(file: string, fallback: T): T {
	try {
		return JSON.parse(fs.readFileSync(file, "utf8")) as T;
	} catch {
		return fallback;
	}
}
