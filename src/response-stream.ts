import { StringDecoder } from "node:string_decoder";
import type { Readable } from "node:stream";
import { CONTEXT_TOO_LARGE_RE } from "./core.ts";
import { errorText, isContentRefusal, isCredentialRisk, type UpstreamErrorCode } from "./upstream-error.ts";

export const MAX_BUFFER_BYTES = 64 * 1024 * 1024;

/** Only checked SSE data events reach an encoder. Raw forwarding keeps the original frame. */
export type ResponseEvent = "[DONE]" | { type: string; data: Record<string, any> };

export interface ResponseIssue {
	code?: UpstreamErrorCode;
	error: unknown;
	frame?: string;
}

/** Only inspect protocol error slots, never assistant text, metadata or tool arguments. */
export function requestErrorCode(error: any): UpstreamErrorCode | undefined {
	const code = error?.code ?? error?.type;
	if (code === "credential_risk" || error === "credential_risk" || isCredentialRisk(error)) return "credential_risk";
	const text = errorText(error);
	if (isContentRefusal(text)) return "content_refusal";
	if (code === "context_limit" || code === "context_too_large" || CONTEXT_TOO_LARGE_RE.test(text)) return "context_limit";
	if (/^(?:This session has reached its limit of \d+ (?:assistant turns|turns|(?:API |model )?(?:calls|requests))\.|(?:conversation|session) (?:(?:turn|call) )?limit (?:reached|exceeded)|maximum (?:number of )?(?:(?:conversation|session) )?(?:turns|calls) (?:exceeded|reached)|会话(?:轮次|调用)(?:次数)?(?:已)?(?:达到上限|超限|超过上限))/i.test(error?.message ?? text)) return "conversation_limit";
	if (code === "conversation_limit" || code === "unsupported_modality" || code === "request_cancelled" || code === "stream_interrupted") return code;
	return undefined;
}

function responseIssue(obj: any, event = "", httpError = false): ResponseIssue | undefined {
	const type = obj?.type ?? event;
	const failed = type === "error" || event === "error" || type === "response.failed" || event === "response.failed" ||
		obj?.status === "failed" || obj?.response?.status === "failed" || obj?.code === "credential_risk";
	// A flat invalid_request_error can arrive under HTTP 200 without an error event.
	// Do not turn unrelated flat messages into retryable upstream failures.
	if (!failed && !httpError && (type === "invalid_request_error" || obj?.code === "invalid_request_error") && isCredentialRisk(obj)) {
		return { code: "credential_risk", error: null };
	}
	const errors = [obj?.response?.error, obj?.error];
	if (failed || httpError) errors.push(obj?.incomplete_details, obj?.response, obj);
	let issue: ResponseIssue | undefined;
	for (const error of errors) {
		if (error == null) continue;
		const code = requestErrorCode(error);
		if (code === "credential_risk") return { code, error: null };
		if (!issue || (!issue.code && code)) issue = { code, error };
	}
	if (type === "response.cancelled" || obj?.status === "cancelled" || obj?.response?.status === "cancelled") {
		return { code: "request_cancelled", error: null };
	}
	return issue;
}

export function jsonIssue(body: Buffer, httpError = false, inspection?: ResponseInspection): ResponseIssue | undefined {
	const text = body.toString("utf8").trim();
	try {
		const obj = JSON.parse(text);
		if (inspection) inspection.toolOutput ||= hasToolOutput(obj, "");
		return responseIssue(obj, "", httpError);
	} catch {
		if (text.startsWith("{") || text.startsWith("[")) {
			// A clean EOF is not proof of a complete JSON document. A partial error
			// must not be exposed, converted to a success or treated as safe to replay.
			if (inspection) inspection.interrupted = true;
			return;
		}
		return httpError ? responseIssue(text, "", true) : undefined;
	}
}

function hasToolOutput(obj: any, event: string): boolean {
	const type = obj?.type ?? event;
	const item = (v: any) => typeof v?.type === "string" && (v.type.endsWith("_call") || v.type === "tool_use");
	const output = obj?.response?.output ?? obj?.output;
	return (Array.isArray(obj?.candidates) && obj.candidates.some((c: any) =>
		Array.isArray(c?.content?.parts) && c.content.parts.some((p: any) =>
			p?.functionCall || p?.executableCode || p?.codeExecutionResult))) ||
		item(obj?.item) || (Array.isArray(output) && output.some(item)) ||
		(typeof type === "string" && /\.(?:\w+_call|function_call_arguments)\./.test(type)) ||
		(Array.isArray(obj?.choices) && obj.choices.some((choice: any) => {
			const delta = choice?.delta ?? choice?.message;
			return delta?.tool_calls?.length || delta?.function_call || choice?.finish_reason === "tool_calls";
		}));
}

/** Frame before forwarding. Never flush the prefix of an unclassified error, even on buffer overflow. */
async function* sseFrames(source: Readable, tick: () => void, onPartial: (text: string) => void): AsyncGenerator<string> {
	const decoder = new StringDecoder("utf8");
	let pending = "";
	const separator = /\r\n\r\n|\n\n|\r\r|\r\n\n|\n\r\n/g;
	try {
		for await (const chunk of source) {
			tick();
			separator.lastIndex = Math.max(0, pending.length - 3);
			pending += decoder.write(chunk);
			let start = 0;
			while (separator.exec(pending)) {
				yield pending.slice(start, separator.lastIndex);
				start = separator.lastIndex;
			}
			pending = pending.slice(start);
			if (pending.length > MAX_BUFFER_BYTES) throw new Error("oversized_sse_frame");
		}
	} catch (error) {
		// Even without a final blank line an upstream may have sent a complete refusal or tool delta.
		onPartial(pending + decoder.end());
		throw error;
	}
	pending += decoder.end();
	if (pending.trim()) yield pending;
}

/** State belongs to one upstream attempt, including when a converter or response hook wraps the stream. */
export class ResponseInspection {
	issue?: ResponseIssue;
	terminal: "completed" | "incomplete" | undefined;
	toolOutput = false;
	// A proposed client function is not a hosted tool execution. When every tool
	// output observed so far matches a declared client function (Chat or Responses
	// shape), an undelivered buffered attempt can be discarded without replaying side effects.
	functionDeltasOnly = true;
	private proposals = new Set<string>();
	private chatCalls = new Map<string, string>();
	private readonly clientFunctions?: Set<string>;

	private readonly gemini: boolean;
	constructor(tools?: unknown, gemini = false) {
		this.gemini = gemini;
		if (!Array.isArray(tools) || !tools.length) return;
		const names: string[] = [];
		for (const t of tools) {
			const name = t?.type === "function"
				? (typeof t?.function?.name === "string" ? t.function.name : typeof t?.name === "string" ? t.name : "")
				: "";
			if (!name) return;
			names.push(name);
		}
		this.clientFunctions = new Set(names);
	}
	missingTerminal = false;
	received = false;
	interrupted = false;

	/** True only when this tool evidence belongs to a declared client function. */
	private clientToolEvidence(obj: any, type: string): boolean {
		const item = obj?.item;
		if ((type === "response.output_item.added" || type === "response.output_item.done") && item?.type === "function_call") {
			if (!this.clientFunctions?.has(item.name) || typeof item.id !== "string" || !item.id) return false;
			this.proposals.add(item.id);
			return true;
		}
		if (type === "response.function_call_arguments.delta" || type === "response.function_call_arguments.done") {
			return !item && this.proposals.has(obj?.item_id);
		}
		if (typeof type === "string" && type.startsWith("response.")) return false;
		if (!Array.isArray(obj?.choices)) return false;
		let ok = true;
		for (const choice of obj.choices) {
			const delta = choice?.delta ?? choice?.message;
			const calls = delta?.tool_calls;
			if (Array.isArray(calls)) {
				for (const call of calls) {
					const index = String(call?.index ?? 0);
					const functionName = typeof call?.function?.name === "string" ? call.function.name : "";
					if (functionName) {
						const known = this.chatCalls.get(index);
						if (!this.clientFunctions?.has(functionName) || (known && known !== functionName)) { ok = false; continue; }
						this.chatCalls.set(index, functionName);
					} else if (!this.chatCalls.has(index)) ok = false;
				}
			}
			if (delta?.function_call) ok = false;
			if (choice?.finish_reason === "tool_calls" && this.chatCalls.size === 0) ok = false;
		}
		return ok;
	}

	private inspectFrame(frame: string): ResponseEvent | undefined {
		let name = "";
		const lines: string[] = [];
		for (const line of frame.replace(/^\uFEFF/, "").split(/\r\n|\r|\n/)) {
			if (line.startsWith("event:")) name = line.slice(6).trim();
			if (line.startsWith("data:")) lines.push(line.slice(5).trimStart());
		}
		// Some servers return a whole JSON error instead of SSE without changing Content-Type.
		const data = lines.length ? lines.join("\n").trim() : frame.trim();
		if (data === "[DONE]") {
			this.terminal ??= "completed";
			return "[DONE]";
		}
		let obj: any;
		try {
			obj = JSON.parse(data);
		} catch {
			if (lines.length > 1) {
				// Tolerate concatenated one-line events lacking a separating blank line, but
				// never pass an error through just because the combined payload was invalid.
				for (const line of lines) this.inspectFrame("data: " + line);
				if (this.issue || (name !== "error" && name !== "response.failed")) return;
			}
			if (name !== "error" && name !== "response.failed") {
				// A truncated JSON object might itself be an error. Do not release its prefix.
				if (data.startsWith("{")) this.interrupted = true;
				return;
			}
			obj = { message: data };
		}
		const type = obj?.type ?? name;
		if (hasToolOutput(obj, name)) {
			this.toolOutput = true;
			if (!this.clientToolEvidence(obj, type)) this.functionDeltasOnly = false;
		}
		const issue = responseIssue(obj, name);
		if (issue) {
			// A later explicit refusal outranks a transport error; a credential refusal always wins.
			if (!this.issue || (!this.issue.code && issue.code) || issue.code === "credential_risk") {
				this.issue = issue.code === "content_refusal" ? { ...issue, frame } : issue;
			}
			return;
		}
		if (this.gemini) {
			// Gemini terminates with finishReason, not [DONE]. A usage-only
			// chunk may still follow, so continue inspecting until clean EOF.
			if (obj?.promptFeedback?.blockReason) this.terminal = "incomplete";
			if (Array.isArray(obj?.candidates)) for (const candidate of obj.candidates) {
				if (candidate?.finishReason === "STOP") this.terminal ??= "completed";
				else if (candidate?.finishReason) this.terminal = "incomplete";
			}
		}
		if (type === "response.incomplete") this.terminal = "incomplete";
		else if (type === "response.completed") this.terminal = "completed";
		else if (obj?.done === true) {
			this.terminal = "completed";
			return; // Native end marker, not a Responses event.
		}
		if (lines.length && obj && (typeof type === "string" || this.gemini)) {
			return { type: typeof type === "string" ? type : "gemini.chunk", data: obj };
		}
	}

	async *read(source: Readable, sse: boolean, tick: () => void, httpError = false,
		encode?: ((event: ResponseEvent) => string) & { flush?: () => string }): AsyncGenerator<Buffer> {
		const next = () => {
			this.received = true;
			tick();
		};
		if (sse) {
			const partial = (text: string) => {
				if (!text.trim() || /^:[^\r\n]*\s*$/.test(text)) return;
				this.inspectFrame(text);
				this.toolOutput ||= /"(?:tool_calls|function_call|function_call_arguments|functionCall|executableCode|codeExecutionResult)"/.test(text);
				this.interrupted = true;
			};
			for await (const frame of sseFrames(source, next, partial)) {
				const event = this.inspectFrame(frame);
				if (this.issue?.code === "credential_risk" || this.interrupted) return;
				if (httpError || (!this.issue && !encode)) yield Buffer.from(frame);
				else if (!this.issue && encode) {
					const output = event ? encode(event) : "";
					if (output) yield Buffer.from(output);
					else if (this.terminal) this.interrupted = true; // Untranslatable terminal, not success.
				}
				if (this.terminal && !httpError && !this.gemini) return;
			}
			if (encode?.flush && !httpError && !this.issue && !this.interrupted) {
				const tail = encode.flush();
				if (tail) yield Buffer.from(tail);
			}
			// Keep withholding the buffer, but distinguish EOF between complete frames
			// from a cut JSON/error fragment, which cannot safely be classified.
			if (!this.terminal && !this.issue && !httpError) {
				this.missingTerminal = true;
				this.interrupted = true;
			}
			return;
		}

		// JSON cannot safely be released piecemeal: the error fields can occur at the very end.
		const parts: Buffer[] = [];
		let size = 0;
		try {
			for await (const chunk of source) {
				next();
				size += chunk.length;
				if (size > (httpError ? 1024 * 1024 : MAX_BUFFER_BYTES)) {
					this.interrupted = true;
					return;
				}
				parts.push(chunk);
			}
		} catch (error) {
			const partial = Buffer.concat(parts);
			this.issue = jsonIssue(partial, httpError);
			this.toolOutput = /"(?:tool_calls|function_call|function_call_arguments|functionCall|executableCode|codeExecutionResult)"/.test(partial.toString("utf8"));
			throw error;
		}
		const body = Buffer.concat(parts);
		this.issue = jsonIssue(body, httpError, this);
		if (!this.interrupted && (!this.issue || httpError)) yield body;
	}
}

/** Overflow switches to ordinary backpressured streaming, never to an unguarded pipe. */
export async function* bufferedFrames(source: AsyncIterable<Buffer>, limit = MAX_BUFFER_BYTES): AsyncGenerator<Buffer> {
	let pending: Buffer[] | undefined = [];
	let size = 0;
	for await (const frame of source) {
		if (pending) {
			size += frame.length;
			if (size <= limit) {
				pending.push(frame);
				continue;
			}
			yield* pending;
			pending = undefined;
		}
		yield frame;
	}
	if (pending?.length) yield Buffer.concat(pending);
}
