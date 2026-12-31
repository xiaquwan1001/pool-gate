import { posix } from "node:path";

export const WORKSPACE_HEADER = "x-pool-workspace";
export const WORKSPACE_ERROR = {
	status: 400,
	code: "workspace_restricted",
	message: "Workspace policy excludes this route. Check the workspace and start a new session with an approved model.",
} as const;

export interface WorkspacePolicy {
	allow?: string[];
	deny?: string[];
}

// Paths are client declarations, not permission to query the gateway's filesystem.
function directory(value: unknown): string | null {
	if (typeof value !== "string" || !posix.isAbsolute(value) || /[\0\r\n]/.test(value)) return null;
	return posix.resolve(value);
}

export function normalizeWorkspacePolicy(raw: unknown, where = "workspace_policy"): WorkspacePolicy | undefined {
	if (raw === undefined) return undefined;
	if (!raw || typeof raw !== "object" || Array.isArray(raw) || !Object.keys(raw).length ||
		Object.keys(raw).some(k => k !== "allow" && k !== "deny")) {
		throw new Error(`${where} 只支持 allow / deny，至少配置一项`);
	}
	const policy: WorkspacePolicy = {};
	for (const field of ["allow", "deny"] as const) {
		if (!Object.hasOwn(raw, field)) continue;
		const roots = (raw as WorkspacePolicy)[field];
		if (!Array.isArray(roots) || !roots.length) throw new Error(`${where}.${field} 必须是非空目录数组`);
		policy[field] = roots.map((root, i) => {
			const normalized = directory(root);
			if (!normalized || /[*?]/.test(root)) throw new Error(`${where}.${field}[${i}] 必须是绝对目录，不支持通配符`);
			return normalized;
		});
	}
	return policy;
}

export function workspaceAllowed(policy: WorkspacePolicy | undefined, workspace?: string | null): boolean {
	if (!policy) return true;
	const cwd = directory(workspace);
	if (!cwd) return false;
	const contains = (root: string) => root === "/" || cwd === root || cwd.startsWith(root + "/");
	return !policy.deny?.some(contains) && (!policy.allow || policy.allow.some(contains));
}

type Payload = Record<string, any>;

function text(content: unknown): string {
	if (typeof content === "string") return content;
	if (!Array.isArray(content)) return "";
	return content.map(part => typeof part === "string" ? part :
		(part?.type === "text" || part?.type === "input_text") && typeof part.text === "string" ? part.text : "").join("");
}

/** Only protocol instruction fields can supply Pi's cwd section. Never infer it from user/tool text. */
function* instructions(payload: Payload) {
	yield text(payload.instructions);
	for (const messages of [payload.messages, payload.input]) {
		if (!Array.isArray(messages)) continue;
		for (const msg of messages) {
			if (msg?.role === "system" || msg?.role === "developer") yield text(msg.content);
		}
	}
}

/** Missing, malformed or conflicting declarations are unknown, not a reason to pick a more permissive path. */
export function requestWorkspace(header: string | string[] | undefined, original: Payload | undefined, transformed: Payload | undefined): string | null {
	if (!original || !transformed) return null;
	let cwd: string | null = null;
	if (header !== undefined) {
		// Node folds duplicate custom headers with commas. Literal commas in paths must be encoded.
		if (typeof header !== "string" || header.includes(",")) return null;
		try { cwd = directory(decodeURIComponent(header)); } catch { return null; }
		if (!cwd) return null;
	}
	for (const payload of new Set([original, transformed])) {
		for (const content of instructions(payload)) {
			// Match a malformed opening too: a valid header must not mask a broken section.
			for (const match of content.matchAll(/^<cwd>(?:\r?\n)?([^<>\r\n]+)(?:\r?\n)?<\/cwd>\r?$|^<cwd>/gm)) {
				const candidate = directory(match[1]);
				if (!candidate || (cwd && candidate !== cwd)) return null;
				cwd = candidate;
			}
		}
	}
	return cwd;
}
