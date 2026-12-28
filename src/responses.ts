/**
 * OpenAI Chat Completions ↔ OpenAI Responses 协议翻译（纯函数 + SSE 流转换）。
 *
 * 用于只支持 `/v1/responses`（GPT 原生 Responses 格式）的上游：
 *   - 请求：客户端 `/v1/chat/completions` → 上游 `/v1/responses`
 *   - 非流式响应：Responses 对象 → ChatCompletion 对象
 *   - 流式响应：Responses SSE 事件 → `chat.completion.chunk` SSE
 */

import { Transform, type TransformCallback } from "node:stream";
import { StringDecoder } from "node:string_decoder";
import { responseIssue } from "./response-stream.ts";
import { poolError } from "./upstream-error.ts";

type AnyObj = Record<string, any>;

function textFromContent(content: unknown): string {
	if (typeof content === "string") return content;
	if (!Array.isArray(content)) return content == null ? "" : String(content);
	const parts: string[] = [];
	for (const part of content) {
		if (typeof part === "string") {
			parts.push(part);
			continue;
		}
		if (!part || typeof part !== "object") continue;
		const p = part as AnyObj;
		if (typeof p.text === "string") parts.push(p.text);
		else if (typeof p.refusal === "string") parts.push(p.refusal);
	}
	return parts.join("");
}

function mapToolChoice(tc: unknown): unknown {
	if (typeof tc === "string") return tc;
	if (!tc || typeof tc !== "object") return undefined;
	const obj = tc as AnyObj;
	if (obj.type === "function") {
		const name = obj.function?.name ?? obj.name;
		if (name) return { type: "function", name };
	}
	return obj;
}

/** Chat Completions 请求体 → Responses 请求体。 */
export function chatToResponsesRequest(body: AnyObj): AnyObj {
	const out: AnyObj = { model: body?.model };
	const input: AnyObj[] = [];
	const instructions: string[] = [];
	const messages = Array.isArray(body?.messages) ? body.messages : [];

	for (const raw of messages) {
		if (!raw || typeof raw !== "object") continue;
		const msg = raw as AnyObj;
		const role = String(msg.role || "user");

		if (role === "system" || role === "developer") {
			const text = textFromContent(msg.content);
			if (text) instructions.push(text);
			continue;
		}

		if (role === "tool") {
			input.push({
				type: "function_call_output",
				call_id: String(msg.tool_call_id ?? msg.name ?? ""),
				output: textFromContent(msg.content),
			});
			continue;
		}

		if (role === "assistant") {
			const text = textFromContent(msg.content);
			if (text) input.push({ role: "assistant", content: text });
			const toolCalls = Array.isArray(msg.tool_calls) ? msg.tool_calls : [];
			for (const rawCall of toolCalls) {
				if (!rawCall || typeof rawCall !== "object") continue;
				const tc = rawCall as AnyObj;
				const fn = tc.function ?? tc;
				const args =
					typeof fn.arguments === "string"
						? fn.arguments
						: JSON.stringify(fn.arguments ?? {});
				input.push({
					type: "function_call",
					call_id: String(tc.id ?? fn.id ?? ""),
					name: String(fn.name ?? ""),
					arguments: args,
				});
			}
			continue;
		}

		// user 或未知角色
		const content = msg.content;
		if (typeof content === "string") {
			input.push({ role: "user", content: [{ type: "input_text", text: content }] });
		} else if (Array.isArray(content)) {
			const parts: AnyObj[] = [];
			for (const rawPart of content) {
				if (typeof rawPart === "string") {
					parts.push({ type: "input_text", text: rawPart });
					continue;
				}
				if (!rawPart || typeof rawPart !== "object") continue;
				const p = rawPart as AnyObj;
				if (p.type === "text" || p.type === "input_text") {
					parts.push({ type: "input_text", text: String(p.text ?? "") });
				} else if (p.type === "image_url") {
					const url = typeof p.image_url === "string" ? p.image_url : p.image_url?.url;
					if (url) parts.push({ type: "input_image", image_url: url });
				} else if (p.type === "input_image") {
					parts.push(p);
				} else if (p.text != null) {
					parts.push({ type: "input_text", text: String(p.text) });
				}
			}
			if (parts.length) input.push({ role: "user", content: parts });
		} else if (content != null) {
			input.push({ role: "user", content: [{ type: "input_text", text: String(content) }] });
		}
	}

	out.input = input;
	if (instructions.length) out.instructions = instructions.join("\n\n");

	if (Array.isArray(body?.tools) && body.tools.length) {
		out.tools = body.tools.map((rawTool: AnyObj) => {
			if (rawTool?.type === "function" && rawTool.function) {
				const fn = rawTool.function;
				return {
					type: "function",
					name: fn.name,
					...(fn.description != null ? { description: fn.description } : {}),
					parameters: fn.parameters ?? { type: "object", properties: {} },
					...(fn.strict != null ? { strict: fn.strict } : {}),
				};
			}
			return rawTool;
		});
	}

	const toolChoice = mapToolChoice(body?.tool_choice);
	if (toolChoice !== undefined) out.tool_choice = toolChoice;
	if (body?.parallel_tool_calls !== undefined) out.parallel_tool_calls = body.parallel_tool_calls;
	if (body?.temperature !== undefined) out.temperature = body.temperature;
	if (body?.top_p !== undefined) out.top_p = body.top_p;
	const maxOut = body?.max_output_tokens ?? body?.max_completion_tokens ?? body?.max_tokens;
	if (maxOut != null) out.max_output_tokens = maxOut;
	if (body?.stream === true) out.stream = true;

	if (body?.reasoning && typeof body.reasoning === "object") {
		out.reasoning = body.reasoning;
	} else if (typeof body?.reasoning_effort === "string" && body.reasoning_effort) {
		out.reasoning = { effort: body.reasoning_effort };
	}

	if (body?.response_format && typeof body.response_format === "object") {
		const rf = body.response_format as AnyObj;
		if (rf.type === "json_schema") {
			out.text = {
				format: {
					type: "json_schema",
					name: rf.json_schema?.name ?? "response",
					...(rf.json_schema?.schema !== undefined ? { schema: rf.json_schema.schema } : {}),
					...(rf.json_schema?.strict != null ? { strict: rf.json_schema.strict } : {}),
				},
			};
		} else if (rf.type === "json_object") {
			out.text = { format: { type: "json_object" } };
		}
	}

	if (body?.metadata && typeof body.metadata === "object") out.metadata = body.metadata;
	return out;
}

function mapUsage(usage: AnyObj | undefined): AnyObj | undefined {
	if (!usage || typeof usage !== "object") return undefined;
	const prompt = Number(usage.input_tokens ?? usage.prompt_tokens ?? 0);
	const completion = Number(usage.output_tokens ?? usage.completion_tokens ?? 0);
	const out: AnyObj = {
		prompt_tokens: prompt,
		completion_tokens: completion,
		total_tokens: Number(usage.total_tokens ?? prompt + completion),
	};
	const cached = usage.input_tokens_details?.cached_tokens;
	if (cached != null) out.prompt_tokens_details = { cached_tokens: Number(cached) };
	const reasoningTokens = usage.output_tokens_details?.reasoning_tokens;
	if (reasoningTokens != null) out.completion_tokens_details = { reasoning_tokens: Number(reasoningTokens) };
	return out;
}

/** Responses 响应对象 → ChatCompletion 响应对象。 */
export function responsesToChatResponse(resp: AnyObj, fallbackModel?: string): AnyObj {
	const output = Array.isArray(resp?.output) ? resp.output : [];
	let text = "";
	let reasoning = "";
	const toolCalls: AnyObj[] = [];

	for (const rawItem of output) {
		if (!rawItem || typeof rawItem !== "object") continue;
		const item = rawItem as AnyObj;
		if (item.type === "message") {
			const content = Array.isArray(item.content) ? item.content : [];
			for (const rawPart of content) {
				if (!rawPart || typeof rawPart !== "object") continue;
				const part = rawPart as AnyObj;
				if (part.type === "output_text" || part.type === "text") text += String(part.text ?? "");
				else if (part.type === "refusal") text += String(part.refusal ?? "");
			}
		} else if (item.type === "reasoning") {
			const summaries = Array.isArray(item.summary) ? item.summary : [];
			for (const rawS of summaries) {
				if (rawS?.text) reasoning += String(rawS.text);
			}
			if (!summaries.length) {
				for (const rawC of Array.isArray(item.content) ? item.content : []) {
					if (rawC?.text) reasoning += String(rawC.text);
				}
			}
		} else if (item.type === "function_call") {
			const args = typeof item.arguments === "string" ? item.arguments : JSON.stringify(item.arguments ?? {});
			toolCalls.push({
				id: String(item.call_id ?? item.id ?? `call_${toolCalls.length}`),
				type: "function",
				function: { name: String(item.name ?? ""), arguments: args },
			});
		}
	}

	const message: AnyObj = {
		role: "assistant",
		content: text || (toolCalls.length ? null : ""),
	};
	if (reasoning) message.reasoning_content = reasoning;
	if (toolCalls.length) message.tool_calls = toolCalls;

	let finishReason = toolCalls.length ? "tool_calls" : "stop";
	if (resp?.status === "incomplete") {
		finishReason = resp?.incomplete_details?.reason === "content_filter" ? "content_filter" : "length";
	}

	const usage = mapUsage(resp?.usage);
	const out: AnyObj = {
		id: String(resp?.id ?? `chatcmpl-${Date.now()}`),
		object: "chat.completion",
		created: Number(resp?.created_at ?? Math.floor(Date.now() / 1000)),
		model: String(resp?.model ?? fallbackModel ?? ""),
		choices: [{ index: 0, message, finish_reason: finishReason }],
	};
	if (usage) out.usage = usage;
	return out;
}

function sseChunk(payload: AnyObj): string {
	return `data: ${JSON.stringify(payload)}\n\n`;
}

/**
 * Responses SSE → chat.completion.chunk SSE 转换流。
 * 处理文本、reasoning 摘要/正文、function_call 工具调用、usage 与结束事件。
 */
export function createResponsesToChatStream(opts: {
	model?: string;
	includeUsage?: boolean;
} = {}): Transform {
	const decoder = new StringDecoder("utf8");
	let buffer = "";
	let responseId = "";
	let model = String(opts.model ?? "");
	let created = Math.floor(Date.now() / 1000);
	let started = false;
	let finished = false;
	let textSeen = false;
	let nextToolIndex = 0;
	const toolIndexByItem = new Map<string, number>();
	const toolArgsLen = new Map<string, number>();

	const emit = (stream: Transform, obj: AnyObj) => {
		stream.push(sseChunk(obj));
	};

	const baseChunk = (delta: AnyObj, finishReason: string | null = null) => ({
		id: responseId ? `chatcmpl-${responseId}` : "chatcmpl-responses",
		object: "chat.completion.chunk",
		created,
		model,
		choices: [{ index: 0, delta, finish_reason: finishReason }],
	});

	const ensureStart = (stream: Transform) => {
		if (started) return;
		started = true;
		emit(stream, baseChunk({ role: "assistant", content: "" }));
	};

	const toolIndex = (itemId: string | undefined, fallbackName?: string): number => {
		const key = String(itemId ?? fallbackName ?? "");
		let idx = toolIndexByItem.get(key);
		if (idx === undefined) {
			idx = nextToolIndex++;
			toolIndexByItem.set(key, idx);
		}
		return idx;
	};

	const finalize = (stream: Transform, response: AnyObj | undefined) => {
		if (finished) return;
		finished = true;
		ensureStart(stream);
		let hasToolCall = false;
		const output = Array.isArray(response?.output) ? response.output : [];
		for (const item of output) {
			if (item?.type === "function_call") hasToolCall = true;
		}
		let finishReason = hasToolCall ? "tool_calls" : "stop";
		if (response?.status === "incomplete") {
			finishReason = response?.incomplete_details?.reason === "content_filter" ? "content_filter" : "length";
		}
		emit(stream, baseChunk({}, finishReason));
		const usage = mapUsage(response?.usage);
		if (usage && opts.includeUsage) {
			emit(stream, {
				id: responseId ? `chatcmpl-${responseId}` : "chatcmpl-responses",
				object: "chat.completion.chunk",
				created,
				model,
				choices: [],
				usage,
			});
		}
		stream.push("data: [DONE]\n\n");
	};

	const handleEvent = (stream: Transform, eventName: string, dataText: string) => {
		let data: AnyObj;
		try {
			data = JSON.parse(dataText);
		} catch {
			return;
		}
		if (finished) return;
		const type = String(data?.type ?? eventName ?? "");
		const response = data?.response;
		// Standalone converter users may not have the gateway's upstream inspector.
		if (responseIssue(data, eventName)?.code === "credential_risk") {
			emit(stream, poolError("credential_risk", started));
			finished = true;
			return;
		}

		if (type === "response.created" || type === "response.in_progress") {
			if (response) {
				responseId = String(response.id ?? responseId);
				if (response.model) model = String(response.model);
				if (response.created_at) created = Number(response.created_at);
			}
			ensureStart(stream);
			return;
		}

		if (type === "response.output_item.added") {
			const item = data?.item;
			if (item?.type === "function_call") {
				ensureStart(stream);
				const idx = toolIndex(item.id ?? item.call_id, item.name);
				emit(stream, baseChunk({
					tool_calls: [{
						index: idx,
						id: String(item.call_id ?? item.id ?? `call_${idx}`),
						type: "function",
						function: { name: String(item.name ?? ""), arguments: "" },
					}],
				}));
			}
			return;
		}

		if (type === "response.output_text.delta") {
			ensureStart(stream);
			const delta = String(data?.delta ?? "");
			if (delta) {
				textSeen = true;
				emit(stream, baseChunk({ content: delta }));
			}
			return;
		}

		if (type === "response.reasoning_summary_text.delta" || type === "response.reasoning_text.delta") {
			ensureStart(stream);
			const delta = String(data?.delta ?? "");
			if (delta) {
				emit(stream, baseChunk({ reasoning_content: delta }));
			}
			return;
		}

		if (type === "response.function_call_arguments.delta") {
			ensureStart(stream);
			const idx = toolIndex(data?.item_id);
			const delta = String(data?.delta ?? "");
			toolArgsLen.set(String(data?.item_id ?? ""), (toolArgsLen.get(String(data?.item_id ?? "")) ?? 0) + delta.length);
			if (delta) {
				emit(stream, baseChunk({
					tool_calls: [{ index: idx, function: { arguments: delta } }],
				}));
			}
			return;
		}

		if (type === "response.output_item.done") {
			const item = data?.item;
			if (item?.type === "function_call") {
				const key = String(item.id ?? item.call_id ?? "");
				if ((toolArgsLen.get(key) ?? 0) === 0 && typeof item.arguments === "string" && item.arguments) {
					ensureStart(stream);
					const idx = toolIndex(item.id ?? item.call_id, item.name);
					emit(stream, baseChunk({
						tool_calls: [{ index: idx, function: { arguments: item.arguments } }],
					}));
				}
			} else if (item?.type === "message" && !textSeen) {
				const content = Array.isArray(item.content) ? item.content : [];
				let text = "";
				for (const p of content) {
					if (p?.type === "output_text") text += String(p.text ?? "");
				}
				if (text) {
					ensureStart(stream);
					textSeen = true;
					emit(stream, baseChunk({ content: text }));
				}
			}
			return;
		}

		if (type === "response.completed" || type === "response.incomplete") {
			if (response) {
				responseId = String(response.id ?? responseId);
				if (response.model) model = String(response.model);
			}
			// The event itself is authoritative even if response.status was omitted.
			finalize(stream, type === "response.incomplete" ? { ...response, status: "incomplete" } : response);
			return;
		}

		if (type === "response.failed") {
			const err = response?.error ?? data?.error ?? {
				message: "upstream response failed",
				type: "upstream_error",
			};
			ensureStart(stream);
			emit(stream, { error: err });
			finished = true;
			stream.push("data: [DONE]\n\n");
			return;
		}

		if (type === "error" || data?.error) {
			ensureStart(stream);
			emit(stream, {
				error: data?.error ?? { code: data?.code, message: data?.message ?? "upstream responses error", type: "upstream_error" },
			});
			finished = true;
			stream.push("data: [DONE]\n\n");
		}
	};

	const dispatchBlock = (stream: Transform, block: string) => {
		let eventName = "";
		const dataLines: string[] = [];
		for (const line of block.split(/\r?\n/)) {
			if (!line || line.startsWith(":")) continue;
			if (line.startsWith("event:")) eventName = line.slice(6).trim();
			else if (line.startsWith("data:")) dataLines.push(line.slice(5).trimStart());
		}
		if (!dataLines.length) return;
		const payload = dataLines.join("\n");
		if (payload === "[DONE]") {
			if (!finished) {
				finished = true;
				ensureStart(stream);
				stream.push("data: [DONE]\n\n");
			}
			return;
		}
		handleEvent(stream, eventName, payload);
	};

	return new Transform({
		transform(chunk: Buffer | string, _enc: BufferEncoding, cb: TransformCallback) {
			buffer += Buffer.isBuffer(chunk) ? decoder.write(chunk) : chunk;
			let sepIndex: number;
			while ((sepIndex = buffer.search(/\r?\n\r?\n/)) >= 0) {
				const match = /\r?\n\r?\n/.exec(buffer.slice(sepIndex));
				const sepLen = match ? match[0].length : 2;
				const block = buffer.slice(0, sepIndex);
				buffer = buffer.slice(sepIndex + sepLen);
				if (block) dispatchBlock(this, block);
			}
			cb();
		},
		flush(cb: TransformCallback) {
			const rest = (buffer + decoder.end()).trim();
			buffer = "";
			if (rest) dispatchBlock(this, rest);
			// 只有明确的终止事件才能结束一次 Responses 调用，EOF 本身不代表完成。
			if (!finished) return cb(new Error("incomplete_responses_stream"));
			cb();
		},
	});
}
