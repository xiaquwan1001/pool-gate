import { contextLimitFor, conversationLimitFor, INPUT_MODALITIES, type InputModality, type UpstreamConfig } from "./upstreams.ts";
import { poolError, type UpstreamErrorCode } from "./upstream-error.ts";

export type GuardErrorCode = Extract<UpstreamErrorCode, "credential_risk" | "unsupported_modality" | "context_limit" | "conversation_limit"> | "invalid_request";
export type ModalityCounts = Record<InputModality, number>;
type Json = Record<string, any>;
type Stage = "original" | "transformed" | "outbound";
type Location = "messages" | "input" | "tool" | "metadata" | "unknown";
export interface RequestGuardOptions {
	credentialDetector?: (value: string, context: { location: Location }) => boolean;
	conversationTurnCounter?: (payload: Json, stage: Stage) => number | undefined;
	contextTokenCounter?: (payload: Json, stage: Stage) => number | undefined;
}

export function safeGuardError(code: GuardErrorCode) {
	if (code === "invalid_request") return { error: { type: code, code, message: "Unable to inspect this request safely." } };
	if (code === "credential_risk") return { error: { type: "invalid_request", code,
		message: "Request blocked before forwarding because it may contain credentials. Review the input and history." } };
	return poolError(code);
}

export function isProtectedUpstream(upstream: UpstreamConfig, credentialGuard = false): boolean {
	return credentialGuard || !!upstream.inputModalities || upstream.maxContextTokens !== undefined || upstream.maxConversationTurns !== undefined;
}

const media = new Map<string, InputModality>([
	["image_url", "image"], ["input_image", "image"], ["image", "image"],
	["input_audio", "audio"], ["audio", "audio"],
	["input_file", "file"], ["file", "file"], ["file_url", "file"],
]);

/** Inspect protocol positions only. Compare complete logical text fields, not substrings of escaped JSON. */
export function inspectRequestPayload(payload: Json) {
	const modalities: ModalityCounts = { text: 0, image: 0, audio: 0, file: 0 };
	const text: string[] = [];
	const instructions: string[] = [];
	const structure: string[] = [];
	let unknown = false;
	function call(item: Json) {
		if (!item || typeof item !== "object") { unknown = true; return; }
		const fn = item.function ?? item;
		const args = typeof fn.arguments === "string" ? fn.arguments : JSON.stringify(fn.arguments ?? {});
		structure.push(JSON.stringify(["call", item.call_id ?? item.id ?? fn.id ?? "", fn.name ?? "", args]));
	}
	function content(value: unknown, system = false) {
		const parts: string[] = [];
		for (const part of Array.isArray(value) ? value : [value]) {
			if (part == null) continue;
			if (typeof part === "string") { parts.push(part); continue; }
			const kind = media.get(part.type);
			if (kind) {
				modalities[kind]++;
				// Chat and Responses use different wrappers for the same image URL.
				const url = part.image_url?.url ?? part.image_url;
				structure.push(JSON.stringify([kind, kind === "image" ? url ?? part.file_id ?? part : part]));
				continue;
			}
			if (["text", "input_text", "output_text"].includes(part.type) && typeof part.text === "string") parts.push(part.text);
			else if (part.type === "refusal" && typeof part.refusal === "string") parts.push(part.refusal);
			else unknown = true;
		}
		modalities.text += parts.length;
		if (parts.join("")) (system ? instructions : text).push(parts.join(""));
	}
	// Gemini puts the kind on each part rather than in a type field. Preserve
	// function arguments/results in the same logical shape as Chat/Responses so
	// the Chat → Gemini bridge can be checked across all three stages.
	function geminiParts(parts: unknown, system = false) {
		if (!Array.isArray(parts)) { unknown = true; return; }
		for (const part of parts) {
			if (!part || typeof part !== "object") { unknown = true; continue; }
			const media = part.inlineData ?? part.inline_data ?? part.fileData ?? part.file_data;
			if (media) {
				const mime = String(media.mimeType ?? media.mime_type ?? "").toLowerCase();
				const kind = mime.startsWith("image/") ? "image" : mime.startsWith("audio/") ? "audio" : "file";
				modalities[kind]++;
				structure.push(JSON.stringify([kind, media]));
			} else if (typeof part.text === "string") {
				content(part.text, system);
			} else if (part.functionCall || part.function_call) {
				const callPart = part.functionCall ?? part.function_call;
				call({ call_id: callPart.id ?? "", function: { name: callPart.name, arguments: callPart.args ?? {} } });
			} else if (part.functionResponse || part.function_response) {
				const result = part.functionResponse ?? part.function_response;
				structure.push(JSON.stringify(["result", result.id ?? result.name ?? ""]));
				const response = result.response;
				if (typeof response === "string") content(response);
				else if (Array.isArray(response)) content(response);
				else if (response && typeof response === "object") {
					if (typeof response.output === "string") content(response.output);
					else if (typeof response.content === "string") content(response.content);
					else if (typeof response.result === "string") content(response.result);
				}
				if (result.parts != null) geminiParts(result.parts);
			} else if (part.thoughtSignature != null || part.thought === true) {
				// Signatures/thought flags are metadata, not user-visible content.
			} else {
				unknown = true;
			}
		}
	}
	if (Array.isArray(payload.contents)) {
		for (const item of payload.contents) geminiParts(item?.parts);
		const system = payload.systemInstruction ?? payload.system_instruction;
		if (system != null) geminiParts(system.parts, true);
	}
	if (typeof payload.input === "string") content(payload.input);
	if (payload.instructions != null) content(payload.instructions, true);
	for (const items of [payload.messages, payload.input]) {
		if (!Array.isArray(items)) continue;
		for (const item of items) {
			if (item == null || typeof item !== "object") { unknown = true; continue; }
			if (media.has(item.type)) content(item);
			if (item.role === "tool" || item.type === "function_call_output") {
				structure.push(JSON.stringify(["result", item.tool_call_id ?? item.call_id ?? item.name ?? ""]));
			}
			if (Array.isArray(item.tool_calls)) item.tool_calls.forEach(call);
			else if (item.tool_calls != null) unknown = true;
			if (item.type === "function_call") call(item);
			if (item.function_call) call(item.function_call);
			if (item.audio) modalities.audio++;
			if (item.content != null) content(item.content, item.role === "system" || item.role === "developer");
			if (item.type === "function_call_output" || item.role === "tool") content(item.output);
		}
	}
	if (instructions.length) text.push(instructions.join("\n\n"));
	let tools = Array.isArray(payload.tools) ? payload.tools.length : 0;
	if (Array.isArray(payload.tools)) {
		const declarations = payload.tools.flatMap((tool: any) => {
			const list = tool?.functionDeclarations ?? tool?.function_declarations;
			return Array.isArray(list) ? list : [];
		});
		if (declarations.length) tools = declarations.length;
	}
	return { modalities, text, structure, unknown, tools };
}

type Inspection = ReturnType<typeof inspectRequestPayload>;
function losesContent(from: Inspection, to: Inspection): boolean {
	if (to.tools < from.tools) return true;
	// Extra items may be inserted, but substituting one call, result or medium for another
	// is not preservation, even if the modality and call counts happen to match.
	let cursor = 0;
	for (const item of to.structure) if (item === from.structure[cursor]) cursor++;
	if (cursor !== from.structure.length) return true;
	if (INPUT_MODALITIES.some(m => m !== "text" && to.modalities[m] < from.modalities[m])) return true;
	const counts = new Map<string, number>();
	for (const value of to.text) counts.set(value, (counts.get(value) ?? 0) + 1);
	for (const value of from.text) {
		const n = counts.get(value);
		if (!n) return true;
		counts.set(value, n - 1);
	}
	return false;
}

function defaultCredentialDetector(value: string): boolean {
	// Deliberately high-confidence shapes only. Ordinary discussion of keys/tokens is not a match.
	return /\bsk-[A-Za-z0-9]{16,}\b/.test(value) ||
		/\bBearer\s+[A-Za-z0-9._~+/=-]{20,}\b/i.test(value) ||
		/\b(?:api[_-]?key|access[_-]?token|secret|password)\s*[:=]\s*["']?[A-Za-z0-9][A-Za-z0-9._~+/=-]{15,}/i.test(value) ||
		/-----BEGIN (?:[A-Z ]+ )?PRIVATE KEY-----/.test(value);
}

function scanCredentials(payload: Json, options: RequestGuardOptions, known: string[]): boolean {
	function hit(value: string, location: Location) {
		return known.some(v => value.includes(v)) || defaultCredentialDetector(value) || options.credentialDetector?.(value, { location }) === true;
	}
	function scan(value: unknown, location: Location, depth: number): boolean {
		if (depth > 128) throw new Error("inspection_limit");
		if (typeof value === "string") {
			if (hit(value, location)) return true;
			// The provider transports tool arguments as JSON inside a string.
			if (!/^\s*[{[]/.test(value)) return false;
			let parsed: unknown;
			try { parsed = JSON.parse(value); } catch { return false; }
			return scan(parsed, location, depth + 1);
		}
		if (!value || typeof value !== "object") return false;
		if (Array.isArray(value)) return value.some(child => scan(child, location, depth + 1));
		const item = value as Json;
		if (item.role === "tool" || item.type === "function_call_output") location = "tool";
		for (const [key, child] of Object.entries(item)) {
			const next = key === "metadata" || key === "messages" || key === "input" ? key : key === "arguments" ? "tool" : location;
			if (hit(key, location) || scan(child, next, depth + 1)) return true;
			if (typeof child === "string" && /^(?:api[_-]?key|access[_-]?token|password|secret)$/i.test(key) &&
				/^[a-z0-9._~+\/=-]{16,}$/i.test(child) && /[a-z]/i.test(child) && /[0-9]/.test(child)) return true;
		}
		return false;
	}
	return scan(payload, "unknown", 0);
}

/** All inspections are ephemeral. The only facts passed to the audit sink are counters. */
export function guardRequest(original: Json, transformed: Json, outbound: Json, target: UpstreamConfig,
	options: RequestGuardOptions, credentialGuard: boolean, known: string[]): GuardErrorCode | undefined {
	const stages = [[original, "original"], [transformed, "transformed"], [outbound, "outbound"]] as const;
	if (credentialGuard && stages.some(([p]) => scanCredentials(p, options, known))) return "credential_risk";
	for (const [p, stage] of stages) {
		if ((target.protocol === "gemini" && stage === "outbound" && !Array.isArray(p.contents)) ||
			("messages" in p && !Array.isArray(p.messages)) ||
			("input" in p && typeof p.input !== "string" && !Array.isArray(p.input))) return "invalid_request";
	}
	const [before, after, sent] = stages.map(([p]) => inspectRequestPayload(p));
	const allowed = target.inputModalities;
	if (allowed && [before, after, sent].some(i => INPUT_MODALITIES.some(m => i.modalities[m] && !allowed.includes(m)))) return "unsupported_modality";
	if (before.unknown || after.unknown || sent.unknown || losesContent(before, after) || losesContent(after, sent)) return "unsupported_modality";
	for (const [payload, stage] of stages) {
		for (const [limit, meter, code] of [
			[contextLimitFor(target), options.contextTokenCounter, "context_limit"],
			[conversationLimitFor(target), options.conversationTurnCounter, "conversation_limit"],
		] as const) {
			if (limit === undefined || !meter) continue;
			const n = meter(payload, stage);
			if (n !== undefined && Number.isSafeInteger(n) && n > limit) return code;
		}
	}
}
