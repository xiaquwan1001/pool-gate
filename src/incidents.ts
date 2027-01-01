import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { readJson, stateDir, writeJsonAtomic } from "./config.ts";
import { errorText } from "./upstream-error.ts";

// Only constants are allowed across the review boundary. No upstream strings
// (including unknown codes), identifiers, error bodies, or request fields.
const reasons = new Set([
	"account_inactive", "auth", "budget", "payment", "rpm", "concurrency", "upstream", "request", "passthrough",
	"credential_risk", "content_refusal", "context_limit", "conversation_limit", "unsupported_modality", "request_cancelled",
	"stream_interrupted", "stream_missing_terminal", "upstream_unavailable", "upstream_error_event", "upstream_error_body",
	"unsupported_response_encoding", "upstream_stream_error", "first_byte_timeout", "stream_idle_timeout", "connection_error",
]);
const vocabulary = new Set((
	"permission_error authentication_error invalid_request_error server_error upstream_error invalid_api_key rate_limit_error " +
	"not no never required missing invalid inactive disabled suspended deactivated expired active accepted accept current agreement terms " +
	"permission unauthorized denied forbidden unsupported allowed client proxy relay account key subscription plan payment billing " +
	"balance credits insufficient budget exceeded exhausted quota free daily reset rate limit concurrent concurrency parallel tasks " +
	"rolling allowance dashboard review progress status low " +
	"capacity overload overloaded busy unavailable temporarily retry later timeout connection closed disconnected stream " +
	"interrupted incomplete failed error model input tool tools context tokens length maximum turns session " +
	"账号 账户 禁用 过期 未激活 失活 协议 未签署 未接受 客户端 中转 不支持 权限 余额 不足 额度 免费 每日 并发 限制 上限 限流 超时 重试 断开 连接 模型 工具 会话"
).split(" "));
const chinese = [...vocabulary].filter(word => /[\u4e00-\u9fff]/.test(word));
const MAX_TYPES = 128;
const WEEK = 7 * 86_400_000;

export type Phase = "probe" | "http" | "sse" | "json" | "connection";
export interface Incident {
	phase: Phase;
	status: number;
	reason: string;
	hints: string[];
	committed: boolean;
	tool: boolean;
	/** Configured upstream group that produced the failure; never a URL or key. */
	upstream: string;
}
export interface IncidentRow extends Incident {
	id: string;
	first: number;
	last: number;
	count: number;
}

const upstreamName = (value: unknown) => typeof value === "string" && /^[A-Za-z0-9._-]{1,40}$/.test(value) ? value : "";

export function summarize(phase: Phase, status: number, reason: string, error: unknown, committed = false, tool = false, upstream = ""): Incident {
	const text = reason === "credential_risk" ? "" : errorText(error).slice(0, 2048).toLowerCase();
	const hints = new Set<string>();
	for (const word of text.match(/[a-z0-9_-]+/g) ?? []) if (vocabulary.has(word)) hints.add(word);
	for (const word of chinese) if (text.includes(word)) hints.add(word);
	return { phase, status, reason: reasons.has(reason) ? reason : "unknown", hints: [...hints].slice(0, 16), committed, tool, upstream: upstreamName(upstream) };
}

function fingerprint(event: Incident): string {
	return createHash("sha256").update(JSON.stringify([
		event.phase, event.status, event.reason, event.hints, event.committed, event.tool, event.upstream,
	])).digest("hex").slice(0, 24);
}

export function incidentDir() { return path.join(stateDir(), "incidents"); }

// Revalidate at the consumer boundary as well. In particular, never interpolate
// arbitrary file contents into a task brief or a command line.
export function readIncidents(dir = incidentDir(), now = Date.now()): IncidentRow[] {
	const rows = readJson<IncidentRow[]>(path.join(dir, "types.json"), []);
	if (!Array.isArray(rows)) return [];
	return rows.slice(0, MAX_TYPES).filter(r => r && Object.keys(r).length === 11 && ["probe", "http", "sse", "json", "connection"].includes(r.phase) &&
		Number.isInteger(r.status) && r.status >= 0 && r.status <= 599 && (reasons.has(r.reason) || r.reason === "unknown") &&
		Array.isArray(r.hints) && r.hints.length <= 16 && r.hints.every((h: string) => vocabulary.has(h)) &&
		typeof r.committed === "boolean" && typeof r.tool === "boolean" &&
		typeof r.upstream === "string" && (r.upstream === "" || /^[A-Za-z0-9._-]{1,40}$/.test(r.upstream)) &&
		Number.isSafeInteger(r.count) && r.count > 0 &&
		Number.isSafeInteger(r.first) && Number.isSafeInteger(r.last) && r.first <= r.last && r.last <= now && r.last > now - WEEK &&
		r.id === fingerprint(r));
}

/** A single local gateway writes coalesced batches. No Pi dependency or subprocess. */
export function incidentRecorder(dir = incidentDir()) {
	const batch = new Map<string, IncidentRow>();
	let timer: NodeJS.Timeout | undefined;
	function flush() {
		clearTimeout(timer);
		timer = undefined;
		try {
			const stat = fs.lstatSync(dir, { throwIfNoEntry: false });
			if (!stat?.isDirectory() || (stat.mode & 0o077)) return;
			const rows = new Map(readIncidents(dir).map(row => [row.id, row]));
			for (const [id, row] of batch) {
				const prev = rows.get(id);
				rows.set(id, { ...row, first: prev?.first ?? row.first, count: (prev?.count ?? 0) + row.count });
			}
			writeJsonAtomic(path.join(dir, "types.json"), [...rows.values()].sort((a, b) => b.last - a.last).slice(0, MAX_TYPES));
		} catch {
			console.error("[pool-gate] incident snapshot unavailable");
		} finally { batch.clear(); }
	}
	function record(event: Incident) {
		const id = fingerprint(event);
		const now = Date.now();
		const prev = batch.get(id);
		if (prev) { prev.last = now; prev.count++; }
		else if (batch.size < MAX_TYPES) batch.set(id, { ...event, id, first: now, last: now, count: 1 });
		timer ??= setTimeout(flush, 500).unref();
	}
	return { record, flush };
}
