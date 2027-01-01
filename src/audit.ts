import type { ServerResponse } from "node:http";
import type { PoolConfig } from "./core.ts";
import type { ModalityCounts } from "./request-guard.ts";
import type { UpstreamErrorCode } from "./upstream-error.ts";

type Terminal = UpstreamErrorCode | "workspace_restricted" | "ok" | "invalid_request" | "incomplete" | "http_error";
export interface AuditRecord {
	ts: number;
	protocol: "chat" | "responses" | "gemini" | "other";
	model: `model-${number}` | null;
	modalities: ModalityCounts | null;
	usage: number | null;
	committed: boolean;
	terminal: Terminal;
	retries: number;
}

type Pending = Pick<AuditRecord, "modalities" | "model" | "retries"> & { terminal?: Terminal };
const pending = new WeakMap<ServerResponse, Pending>();
const MAX_RECORDS = 256;
const ONE_DAY = 86_400_000;

// No request, identifier, raw model name, header, caught exception or payload is retained.
// Use the configured model's ordinal, not a copy of even a supposedly trusted alias.
export function noteInput(res: ServerResponse, models: string[] | undefined, model: string | undefined, counts: ModalityCounts) {
	const state = pending.get(res);
	if (!state) return;
	const idx = model ? models?.indexOf(model) ?? -1 : -1;
	state.model = idx < 0 ? null : `model-${idx}`;
	const { text, image, audio, file } = counts;
	state.modalities = { text, image, audio, file };
}

export function noteAttempt(res: ServerResponse, attempts: number) {
	const state = pending.get(res);
	if (state) state.retries = Math.max(0, attempts - 1);
}

export function noteTerminal(res: ServerResponse, terminal: Terminal) {
	const state = pending.get(res);
	if (state) state.terminal = terminal;
}

/** Server-local audit; no HTTP endpoint. Read current limits on begin, finish and snapshot. */
export function createAudit(config: () => PoolConfig["audit"], clock = Date.now) {
	let records: AuditRecord[] = [];
	function prune(now: number) {
		const raw = config();
		const opts = typeof raw === "object" ? raw : undefined;
		if (raw !== true && !opts?.enabled) {
			records.length = 0;
			return 0;
		}
		const max = Math.min(MAX_RECORDS, opts?.maxEntries ?? MAX_RECORDS);
		const ttl = Math.min(ONE_DAY, opts?.ttlMs ?? ONE_DAY);
		records = records.filter(r => r.ts > now - ttl).slice(-max);
		return max;
	}
	return {
		begin(res: ServerResponse, path: string) {
			if (!prune(clock())) return;
			const protocol = path === "/v1/chat/completions" ? "chat" : path === "/v1/responses" ? "responses" :
				path.startsWith("/v1beta/models/") ? "gemini" : "other";
			pending.set(res, { model: null, modalities: null, retries: 0 });
			const finish = () => {
				const state = pending.get(res);
				if (!state) return;
				pending.delete(res);
				const ts = clock();
				const max = prune(ts);
				if (!max) return;
				const terminal = state.terminal ?? (!res.writableFinished ? "request_cancelled" : res.statusCode >= 400 ? "http_error" : "ok");
				records.push({ ts, protocol, ...state, usage: null, committed: res.headersSent, terminal });
				if (records.length > max) records.shift();
			};
			res.once("finish", finish);
			res.once("close", finish);
		},
		snapshot(): AuditRecord[] {
			prune(clock());
			return structuredClone(records);
		},
	};
}
