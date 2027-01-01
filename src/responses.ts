/**
 * OpenAI Chat Completions ↔ OpenAI Responses 协议翻译（纯函数 + SSE 流转换）。
 *
 * 用于只支持 `/v1/responses`（GPT 原生 Responses 格式）的上游：
 *   - 请求：客户端 `/v1/chat/completions` → 上游 `/v1/responses`
 *   - 非流式响应：Responses 对象 → ChatCompletion 对象
 *   - 流式响应：Responses SSE 事件 → `chat.completion.chunk` SSE
 */

import type { ResponseEvent } from "./response-stream.ts";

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

/** One encoder per upstream attempt. Framing, errors and EOF belong to ResponseInspection. */
export function createChatEncoder(opts: { model?: string; includeUsage?: boolean } = {}) {
	let responseId = "";
	let model = String(opts.model ?? "");
	let created = Math.floor(Date.now() / 1000);
	let started = false;
	let textSeen = false;
	const indices = new Map<string, number>();
	const argsSeen = new Set<string>();
	const toolIndex = (id: string): number => {
		if (!indices.has(id)) indices.set(id, indices.size);
		return indices.get(id)!;
	};
	const base = () => ({
		id: responseId ? `chatcmpl-${responseId}` : "chatcmpl-responses",
		object: "chat.completion.chunk", created, model,
	});
	const chunk = (delta: AnyObj, finish_reason: string | null = null) =>
		sseChunk({ ...base(), choices: [{ index: 0, delta, finish_reason }] });
	const start = () => {
		if (started) return "";
		started = true;
		return chunk({ role: "assistant", content: "" });
	};
	const done = "data: [DONE]\n\n";

	return (event: ResponseEvent): string => {
		if (event === "[DONE]") return start() + done;
		const { type, data } = event;
		const { response, item } = data;
		if (type === "response.created" || type === "response.in_progress") {
			responseId = String(response?.id ?? responseId);
			if (response?.model) model = String(response.model);
			if (response?.created_at) created = Number(response.created_at);
			return start();
		}
		if (type === "response.output_item.added" && item?.type === "function_call") {
			const index = toolIndex(String(item.id ?? item.call_id ?? item.name ?? ""));
			return start() + chunk({ tool_calls: [{
				index, id: String(item.call_id ?? item.id ?? "call_" + index), type: "function",
				function: { name: String(item.name ?? ""), arguments: "" },
			}] });
		}
		if (type === "response.output_text.delta") {
			const content = String(data.delta ?? "");
			if (content) textSeen = true;
			return start() + (content ? chunk({ content }) : "");
		}
		if (type === "response.reasoning_summary_text.delta" || type === "response.reasoning_text.delta") {
			const reasoning_content = String(data.delta ?? "");
			return start() + (reasoning_content ? chunk({ reasoning_content }) : "");
		}
		if (type === "response.function_call_arguments.delta") {
			const id = String(data.item_id ?? "");
			const index = toolIndex(id);
			const delta = String(data.delta ?? "");
			if (delta) argsSeen.add(id);
			return start() + (delta ? chunk({ tool_calls: [{ index, function: { arguments: delta } }] }) : "");
		}
		if (type === "response.output_item.done") {
			// Some endpoints only send the final item. Don't repeat previously streamed deltas.
			if (item?.type === "function_call" && typeof item.arguments === "string" && item.arguments) {
				const id = String(item.id ?? item.call_id ?? "");
				if (argsSeen.has(id)) return "";
				const index = toolIndex(String(item.id ?? item.call_id ?? item.name ?? ""));
				return start() + chunk({ tool_calls: [{ index, function: { arguments: item.arguments } }] });
			}
			if (item?.type === "message" && !textSeen && Array.isArray(item.content)) {
				const content = item.content.map((p: AnyObj) => p?.type === "output_text" ? p.text ?? "" : "").join("");
				if (!content) return "";
				textSeen = true;
				return start() + chunk({ content });
			}
		}
		if (type === "response.completed" || type === "response.incomplete") {
			responseId = String(response?.id ?? responseId);
			if (response?.model) model = String(response.model);
			const tools = Array.isArray(response?.output) && response.output.some((v: AnyObj) => v?.type === "function_call");
			let finish = tools ? "tool_calls" : "stop";
			if (type === "response.incomplete" || response?.status === "incomplete") {
				finish = response?.incomplete_details?.reason === "content_filter" ? "content_filter" : "length";
			}
			const usage = opts.includeUsage && mapUsage(response?.usage);
			return start() + chunk({}, finish) + (usage ? sseChunk({ ...base(), choices: [], usage }) : "") + done;
		}
		return "";
	};
}
