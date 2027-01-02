import fs from "node:fs";
import path from "node:path";
import { configPath, stateDir } from "./paths.ts";
import { normalizeWorkspacePolicy, WORKSPACE_HEADER } from "./workspace.ts";

import type { PoolConfig } from "./core.ts";
import { KEYRING_PREFIX, keyringLookup, parseKeyringRef } from "./keyring.ts";
import {
	DEFAULT_UPSTREAM,
	normalizeUpstreams,
	rejectContentProbe,
	validModalities,
	validateGeminiScore,
	type KeyEntry,
} from "./upstreams.ts";

export * from "./paths.ts";
export { DEFAULT_UPSTREAM };
export function sessionUsagePath(): string {
	return process.env.POOL_SIGNAL_SESSION_USAGE || path.join(stateDir(), "session-usage.json");
}
export const CONFIG_VERSION = 1;
export const DEFAULT_LISTEN = "127.0.0.1:4000";
export const DEFAULT_MODELS = [
	"deepseek-flash",
	"deepseek-flash-2",
	"glm-5.3-flash",
	"qwen3.8-flash-next",
];

export function expandSecret(val: unknown): string {
	if (typeof val === "string" && val.startsWith(KEYRING_PREFIX)) {
		const ref = parseKeyringRef(val);
		return ref ? keyringLookup(ref) ?? "" : "";
	}
	if (typeof val === "string" && val.startsWith("$")) {
		const name = val.replace(/^\$/, "").replace(/^\{|\}$/g, "").trim();
		return process.env[name] || "";
	}
	return typeof val === "string" ? val : "";
}

const TOP_LEVEL_FIELDS = new Set([
	"version",
	"upstream",
	"upstreams",
	"listen",
	"models",
	"keys",
	"disabledKeys",
	"max_attempts",
	"timeout_s",
	"first_byte_timeout_s",
	"stream_idle_timeout_s",
	"stream_buffer",
	"credentialGuard",
	"audit",
]);
const KEY_FIELDS = new Set(["name", "value", "upstream", "group", "max_parallel", "pirten_gemini"]);
const UPSTREAM_FIELDS = new Set([
	"name",
	"url",
	"base_url",
	"weight",
	"health_check",
	"protocol",
	"models",
	"workspace_policy",
	"key_info",
	"local_budget",
	"activity_window_s",
	"concurrency_only_limit",
	"retry_policy",
	"key_binding",
	"session_header",
	"headers",
	"stream_buffer",
	"probe_before_content",
	"inputModalities",
	"maxContextTokens",
	"maxConversationTurns",
	"session_limits",
	"new_session_allowed",
]);
const HEALTH_CHECK_FIELDS = new Set([
	"interval_s",
	"interval_seconds",
	"timeout_s",
	"timeout_seconds",
]);

function isPlainObject(v: unknown): v is Record<string, any> {
	return !!v && typeof v === "object" && !Array.isArray(v);
}

function rejectUnknownFields(
	obj: Record<string, any>,
	allowed: Set<string>,
	where: string,
	source: string,
): void {
	for (const key of Object.keys(obj)) {
		if (!allowed.has(key)) {
			throw new Error(`config ${source}: ${where} 未知字段 "${key}"`);
		}
	}
}

function validateKeyList(raw: unknown, field: string, source: string): void {
	if (raw === undefined) return;
	if (!Array.isArray(raw)) throw new Error(`config ${source}: ${field} 必须是数组`);
	raw.forEach((item, idx) => {
		if (!isPlainObject(item)) return;
		rejectUnknownFields(item, KEY_FIELDS, `${field}[${idx}]`, source);
		if (item.pirten_gemini !== undefined) validateGeminiScore(item.pirten_gemini);
		if (item.max_parallel !== undefined &&
			(!Number.isSafeInteger(item.max_parallel) || item.max_parallel <= 0)) {
			throw new Error(`config ${source}: ${field}[${idx}].max_parallel 必须是正整数`);
		}
	});
}

/**
 * 严格配置解码：校验顶层/嵌套字段名与 schema version。
 * 旧 keys.json 没有 version 自动按 version=1 兼容；未知字段直接报错（早于调度生效）。
 */
export function validateConfigObject(raw: unknown, source = configPath()): Record<string, any> {
	if (!isPlainObject(raw)) throw new Error(`config ${source}: 顶层必须是 JSON 对象`);
	rejectUnknownFields(raw, TOP_LEVEL_FIELDS, "顶层", source);
	if (raw.version !== undefined && raw.version !== CONFIG_VERSION) {
		throw new Error(
			`config ${source}: 不支持的 version=${JSON.stringify(raw.version)}（当前支持 ${CONFIG_VERSION}）`,
		);
	}
	validateKeyList(raw.keys, "keys", source);
	validateKeyList(raw.disabledKeys, "disabledKeys", source);
	if (raw.models !== undefined && !Array.isArray(raw.models)) {
		throw new Error(`config ${source}: models 必须是数组`);
	}
	if (raw.stream_buffer !== undefined && typeof raw.stream_buffer !== "boolean") {
		throw new Error(`config ${source}: stream_buffer 必须是布尔值`);
	}
	if (raw.credentialGuard !== undefined && typeof raw.credentialGuard !== "boolean") {
		throw new Error(`config ${source}: credentialGuard 必须是布尔值`);
	}
	if (raw.audit !== undefined && raw.audit !== true && raw.audit !== false && !isPlainObject(raw.audit)) {
		throw new Error(`config ${source}: audit 必须是布尔值或对象`);
	}
	if (isPlainObject(raw.audit)) {
		rejectUnknownFields(raw.audit, new Set(["enabled", "maxEntries", "ttlMs"]), "audit", source);
		if (raw.audit.enabled !== undefined && typeof raw.audit.enabled !== "boolean") throw new Error(`config ${source}: audit.enabled 必须是布尔值`);
		for (const field of ["maxEntries", "ttlMs"]) {
			if (raw.audit[field] !== undefined && (!Number.isSafeInteger(raw.audit[field]) || raw.audit[field] <= 0)) throw new Error(`config ${source}: audit.${field} 必须是正整数`);
		}
	}
	if (raw.upstreams !== undefined) {
		if (!Array.isArray(raw.upstreams)) throw new Error(`config ${source}: upstreams 必须是数组`);
		raw.upstreams.forEach((item, idx) => {
			if (!isPlainObject(item)) return;
			rejectUnknownFields(item, UPSTREAM_FIELDS, `upstreams[${idx}]`, source);
			normalizeWorkspacePolicy(item.workspace_policy, `config ${source}: upstreams[${idx}].workspace_policy`);
			if (item.health_check !== undefined) {
				if (!isPlainObject(item.health_check)) {
					throw new Error(`config ${source}: upstreams[${idx}].health_check 必须是对象`);
				}
				rejectUnknownFields(
					item.health_check,
					HEALTH_CHECK_FIELDS,
					`upstreams[${idx}].health_check`,
					source,
				);
			}
			if (item.protocol !== undefined && item.protocol !== "openai-chat" && item.protocol !== "openai-responses" && item.protocol !== "gemini") {
				throw new Error(
					`config ${source}: upstreams[${idx}].protocol 仅支持 "openai-chat"、"openai-responses" 或 "gemini"`,
				);
			}
			if (item.models !== undefined) {
				if (!Array.isArray(item.models) || item.models.some((m: unknown) => typeof m !== "string")) {
					throw new Error(`config ${source}: upstreams[${idx}].models 必须是字符串数组`);
				}
			}
			if (item.protocol === "gemini" && item.key_info === true) {
				throw new Error(`config ${source}: upstreams[${idx}] Gemini 不支持 /key/info`);
			}
			if (item.key_info !== undefined && typeof item.key_info !== "boolean") {
				throw new Error(`config ${source}: upstreams[${idx}].key_info 必须是布尔值`);
			}
			if (item.local_budget !== undefined && (typeof item.local_budget !== "boolean" || (item.local_budget && item.key_info !== false))) {
				throw new Error(`config ${source}: upstreams[${idx}].local_budget 必须为布尔值，启用时需要 key_info: false`);
			}
			if (item.activity_window_s !== undefined && (!Number.isSafeInteger(item.activity_window_s) || item.activity_window_s <= 0)) {
				throw new Error(`config ${source}: upstreams[${idx}].activity_window_s 必须是正整数`);
			}
			const cap = item.concurrency_only_limit;
			if (cap !== undefined && cap !== false && (!Number.isSafeInteger(cap) || cap <= 0)) {
				throw new Error(`config ${source}: upstreams[${idx}].concurrency_only_limit 必须是正整数或 false`);
			}
			if (item.retry_policy !== undefined && item.retry_policy !== "rotate" && item.retry_policy !== "same_key") {
				throw new Error(`config ${source}: upstreams[${idx}].retry_policy 仅支持 "rotate" 或 "same_key"`);
			}
			if (item.key_binding !== undefined && item.key_binding !== "rotate" && item.key_binding !== "session") {
				throw new Error(`config ${source}: upstreams[${idx}].key_binding 仅支持 "rotate" 或 "session"`);
			}
			if (item.session_header !== undefined) {
				if (typeof item.session_header !== "string" || !/^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/.test(item.session_header.trim())) {
					throw new Error(`config ${source}: upstreams[${idx}].session_header 必须是合法 HTTP 头名`);
				}
				if (item.session_header.trim().toLowerCase() === WORKSPACE_HEADER) {
					throw new Error(`config ${source}: upstreams[${idx}].session_header 不能使用保留的工作目录头`);
				}
				if (item.key_binding !== "session") {
					throw new Error(`config ${source}: upstreams[${idx}].session_header 需要配合 key_binding: "session"`);
				}
			}
			if (item.stream_buffer !== undefined && typeof item.stream_buffer !== "boolean") {
				throw new Error(`config ${source}: upstreams[${idx}].stream_buffer 必须是布尔值`);
			}
			rejectContentProbe(item.probe_before_content, `config ${source}: upstreams[${idx}]`);
			if (item.inputModalities !== undefined) {
				if (!validModalities(item.inputModalities)) {
					throw new Error(`config ${source}: upstreams[${idx}].inputModalities 必须是非空模态数组`);
				}
			}
			for (const field of ["maxContextTokens", "maxConversationTurns"]) {
				if (item[field] !== undefined && (!Number.isSafeInteger(item[field]) || item[field] <= 0)) throw new Error(`config ${source}: upstreams[${idx}].${field} 必须是正整数`);
			}
			if (item.session_limits !== undefined && item.session_limits !== false) {
				if (item.key_binding !== "session") throw new Error(`config ${source}: upstreams[${idx}].session_limits requires key_binding: session`);
				if (!isPlainObject(item.session_limits)) throw new Error(`config ${source}: upstreams[${idx}].session_limits 必须是对象或 false`);
				rejectUnknownFields(item.session_limits, new Set(["maxTurns", "maxCalls"]), `upstreams[${idx}].session_limits`, source);
				for (const field of ["maxTurns", "maxCalls"]) {
					if (!Number.isSafeInteger(item.session_limits[field]) || item.session_limits[field] <= 0) {
						throw new Error(`config ${source}: upstreams[${idx}].session_limits.${field} 必须是正整数`);
					}
				}
			}
			if (item.new_session_allowed !== undefined && typeof item.new_session_allowed !== "boolean") {
				throw new Error(`config ${source}: upstreams[${idx}].new_session_allowed 必须是布尔值`);
			}
			if (item.headers !== undefined) {
				if (!isPlainObject(item.headers)) {
					throw new Error(`config ${source}: upstreams[${idx}].headers 必须是对象`);
				}
				for (const [hk, hv] of Object.entries(item.headers)) {
					if (hk.toLowerCase() === WORKSPACE_HEADER) {
						throw new Error(`config ${source}: upstreams[${idx}].headers 不能设置保留的工作目录头`);
					}
					if (typeof hv !== "string") {
						throw new Error(`config ${source}: upstreams[${idx}].headers.${hk} 必须是字符串`);
					}
				}
			}
		});
	}
	return raw;
}

function normalizeEntries(group: unknown, resolveValue: (raw: unknown, upstream?: string) => string | undefined): KeyEntry[] {
	const out: KeyEntry[] = [];
	for (const item of Array.isArray(group) ? group : []) {
		if (!item || typeof item !== "object") continue;
		const name = item.upstream ?? item.group;
		const upstream = typeof name === "string" ? name.trim() || undefined : undefined;
		const value = resolveValue(item.value, upstream);
		if (value === undefined) continue;
		const entry: KeyEntry = { name: String(item.name || `key${out.length + 1}`), value };
		if (upstream) entry.upstream = upstream;
		if (item.pirten_gemini !== undefined) entry.pirten_gemini = item.pirten_gemini;
		if (Number.isSafeInteger((item as any).max_parallel) && (item as any).max_parallel > 0) {
			entry.max_parallel = (item as any).max_parallel;
		}
		out.push(entry);
	}
	return out;
}

export function loadConfig(): PoolConfig {
	return readConfig();
}

/** 仅供 budget 展示；不解析无须查询 /key/info 的凭据，不能拿来转发。 */
export function loadBudgetConfig(group?: string): PoolConfig {
	return readConfig({ group });
}

function readConfig(budget?: { group?: string }): PoolConfig {
	let raw: any = {};
	try {
		const parsed = JSON.parse(fs.readFileSync(configPath(), "utf8"));
		raw = validateConfigObject(parsed, configPath());
	} catch (e: any) {
		if (e?.code !== "ENOENT") throw new Error(`config 读取失败 ${configPath()}: ${e.message}`);
	}
	const upstreams = normalizeUpstreams(raw.upstreams, String(raw.upstream || DEFAULT_UPSTREAM), raw.keys);
	const defaultUpstream = upstreams.find((u) => u.name === "default") ?? upstreams[0];
	const resolveValue = (value: unknown, group?: string) => {
		if (budget) {
			const endpoint = upstreams.find(u => u.name === group) ?? defaultUpstream;
			// 筛组前先分配缺省 key 名，避免 key2 在单组视图中变成 key1。
			if ((budget.group && budget.group !== endpoint.name) || endpoint.key_info === false) {
				return typeof value === "string" && value ? "" : undefined;
			}
		}
		return expandSecret(value) || undefined;
	};
	const selected = (k: KeyEntry) => !budget?.group ||
		(upstreams.find(u => u.name === k.upstream) ?? defaultUpstream).name === budget.group;
	const keys = normalizeEntries(raw.keys, resolveValue).filter(selected);
	const disabledKeys = normalizeEntries(raw.disabledKeys, resolveValue).filter(selected);
	const cfg: PoolConfig = {
		version: CONFIG_VERSION,
		upstream: defaultUpstream?.url ?? String(raw.upstream || DEFAULT_UPSTREAM).replace(/\/+$/, ""),
		upstreams,
		listen: String(raw.listen || DEFAULT_LISTEN),
		models: Array.isArray(raw.models) ? raw.models.map(String) : [...DEFAULT_MODELS],
		keys,
		disabledKeys,
		max_attempts: raw.max_attempts,
		timeout_s: raw.timeout_s,
		first_byte_timeout_s: raw.first_byte_timeout_s,
		stream_idle_timeout_s: raw.stream_idle_timeout_s,
		stream_buffer: raw.stream_buffer,
		...(raw.audit !== undefined ? { audit: raw.audit } : {}),
		...(raw.credentialGuard !== undefined ? { credentialGuard: raw.credentialGuard } : {}),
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
