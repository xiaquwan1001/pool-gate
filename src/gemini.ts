/**
 * OpenAI Chat Completions ↔ 原生 Gemini generateContent 协议翻译。
 *
 * 用于只提供 Gemini v1beta（如 Pirten Gemini 分组）的上游：
 *   - 请求：客户端 `/v1/chat/completions` → 上游 `/v1beta/models/<id>:generateContent|streamGenerateContent`
 *   - 非流式响应：Gemini GenerateContentResponse → ChatCompletion 对象
 *   - 流式响应：Gemini SSE 分片 → `chat.completion.chunk` SSE
 *
 * Gemini thoughtSignature 通过 OpenAI 兼容的 `reasoning_details`（encrypted/text）原样回传，
 * 以便 Pi 等多轮客户端保持签名，不把签名混入可见文本或工具参数。
 */

import type { ResponseEvent } from "./response-stream.ts";

type AnyObj = Record<string, any>;

function sseChunk(payload: AnyObj): string {
	return `data: ${JSON.stringify(payload)}\n\n`;
}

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

function imagePart(part: AnyObj): AnyObj | undefined {
	const raw = typeof part.image_url === "string" ? part.image_url : part.image_url?.url;
	if (typeof raw !== "string" || !raw) return undefined;
	const m = /^data:([^;,]+);base64,([\s\S]*)$/.exec(raw);
	if (!m) throw new Error("unsupported_image_url");
	return { inlineData: { mimeType: m[1], data: m[2] } };
}

function parseArguments(value: unknown): AnyObj {
	if (value && typeof value === "object" && !Array.isArray(value)) return value as AnyObj;
	if (typeof value === "string") {
		try {
			const parsed = JSON.parse(value);
			if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) return parsed;
		} catch { /* fall back to empty object */ }
	}
	return {};
}

function normalizeSchema(value: unknown): unknown {
	if (Array.isArray(value)) return value.map(normalizeSchema);
	if (!value || typeof value !== "object") return value;
	const input = value as AnyObj;
	const out: AnyObj = {};
	for (const [key, raw] of Object.entries(input)) {
		if (["$schema", "additionalProperties", "strict", "default", "examples", "$defs", "definitions", "title"].includes(key)) continue;
		if (key === "type" && typeof raw === "string") {
			out.type = raw.toUpperCase();
			continue;
		}
		if (key === "properties" && raw && typeof raw === "object" && !Array.isArray(raw)) {
			out.properties = Object.fromEntries(Object.entries(raw).map(([name, schema]) => [name, normalizeSchema(schema)]));
			continue;
		}
		if (key === "oneOf" || key === "allOf") {
			out.anyOf ??= normalizeSchema(raw);
			continue;
		}
		out[key] = normalizeSchema(raw);
	}
	return out;
}

function mapToolChoice(tc: unknown): AnyObj | undefined {
	if (typeof tc === "string") {
		if (tc === "auto") return { functionCallingConfig: { mode: "AUTO" } };
		if (tc === "none") return { functionCallingConfig: { mode: "NONE" } };
		if (tc === "required") return { functionCallingConfig: { mode: "ANY" } };
		return undefined;
	}
	if (!tc || typeof tc !== "object") return undefined;
	const obj = tc as AnyObj;
	if (obj.type === "function") {
		const name = obj.function?.name ?? obj.name;
		if (typeof name === "string" && name) {
			return { functionCallingConfig: { mode: "ANY", allowedFunctionNames: [name] } };
		}
	}
	return undefined;
}

function encryptedDetail(id: string, signature: string, index = 0): AnyObj {
	return { type: "reasoning.encrypted", id, data: signature, index };
}

function collectSignatures(msg: AnyObj): Map<string, string> {
	const signatures = new Map<string, string>();
	if (!Array.isArray(msg?.reasoning_details)) return signatures;
	for (const item of msg.reasoning_details) {
		if (item?.type === "reasoning.encrypted" && typeof item.id === "string" &&
			item.id.startsWith("gemini:") && typeof item.data === "string" && item.data) {
			signatures.set(item.id, item.data);
		}
	}
	return signatures;
}

function thoughtParts(msg: AnyObj): AnyObj[] {
	const out: AnyObj[] = [];
	if (!Array.isArray(msg?.reasoning_details)) return out;
	for (const item of msg.reasoning_details) {
		if (item?.type !== "reasoning.text" || typeof item.id !== "string" ||
			!item.id.startsWith("gemini:thought:")) continue;
		const part: AnyObj = { text: String(item.text ?? ""), thought: true };
		if (typeof item.signature === "string" && item.signature) part.thoughtSignature = item.signature;
		out.push(part);
	}
	return out;
}

/** Chat Completions 请求体 → Gemini generateContent 请求体。 */
export function chatToGeminiRequest(body: AnyObj, model?: string): AnyObj {
	if (!Array.isArray(body?.messages)) throw new Error("messages_required");
	if (!model && typeof body?.model !== "string") throw new Error("model_required");
	const messages = body.messages;
	const contents: AnyObj[] = [];
	const system: string[] = [];
	const toolNames = new Map<string, string>();

	const pushContent = (role: "user" | "model", parts: AnyObj[]) => {
		if (!parts.length) return;
		const prev = contents[contents.length - 1];
		if (prev?.role === role) prev.parts.push(...parts);
		else contents.push({ role, parts });
	};

	for (const raw of messages) {
		if (!raw || typeof raw !== "object") continue;
		const msg = raw as AnyObj;
		const role = String(msg.role || "user");

		if (role === "system" || role === "developer") {
			const text = textFromContent(msg.content);
			if (text) system.push(text);
			continue;
		}

		if (role === "tool") {
			const id = String(msg.tool_call_id ?? msg.name ?? "");
			const name = String(msg.name ?? toolNames.get(id) ?? "tool");
			const response: AnyObj = { output: textFromContent(msg.content) };
			pushContent("user", [{
				functionResponse: {
					...(id ? { id } : {}),
					name,
					response,
				},
			}]);
			continue;
		}

		if (role === "assistant") {
			const signatures = collectSignatures(msg);
			const parts: AnyObj[] = thoughtParts(msg);
			const text = textFromContent(msg.content);
			if (text) {
				const part: AnyObj = { text };
				const signature = signatures.get("gemini:text:0");
				if (signature) part.thoughtSignature = signature;
				parts.push(part);
			}
			const calls = Array.isArray(msg.tool_calls) ? msg.tool_calls : [];
			for (const rawCall of calls) {
				if (!rawCall || typeof rawCall !== "object") continue;
				const tc = rawCall as AnyObj;
				const fn = tc.function ?? tc;
				const id = String(tc.id ?? fn.id ?? "");
				const name = String(fn.name ?? "");
				if (name && id) toolNames.set(id, name);
				const part: AnyObj = {
					functionCall: {
						...(id ? { id } : {}),
						name,
						args: parseArguments(fn.arguments),
					},
				};
				const signature = signatures.get("gemini:call:" + id) || tc.thoughtSignature;
				if (typeof signature === "string" && signature) part.thoughtSignature = signature;
				parts.push(part);
			}
			pushContent("model", parts);
			continue;
		}

		// user 或未知角色
		const content = msg.content;
		const parts: AnyObj[] = [];
		if (typeof content === "string") {
			if (content) parts.push({ text: content });
		} else if (Array.isArray(content)) {
			for (const rawPart of content) {
				if (typeof rawPart === "string") {
					if (rawPart) parts.push({ text: rawPart });
					continue;
				}
				if (!rawPart || typeof rawPart !== "object") continue;
				const p = rawPart as AnyObj;
				if (p.type === "text" || p.type === "input_text") {
					if (typeof p.text === "string" && p.text) parts.push({ text: p.text });
				} else if (p.type === "image_url") {
					const image = imagePart(p);
					if (image) parts.push(image);
				} else if (p.type === "input_image") {
					const image = imagePart(p);
					if (image) parts.push(image);
				} else if (typeof p.text === "string" && p.text) {
					parts.push({ text: p.text });
				}
			}
		} else if (content != null) {
			parts.push({ text: String(content) });
		}
		pushContent("user", parts);
	}

	const out: AnyObj = { contents };
	if (system.length) out.systemInstruction = { parts: [{ text: system.join("\n\n") }] };

	if (Array.isArray(body?.tools) && body.tools.length) {
		const declarations: AnyObj[] = [];
		for (const rawTool of body.tools) {
			if (!rawTool || typeof rawTool !== "object") continue;
			const fn = rawTool.type === "function" ? rawTool.function ?? rawTool : rawTool;
			if (typeof fn?.name !== "string" || !fn.name) continue;
			const declaration: AnyObj = { name: fn.name };
			if (fn.description != null) declaration.description = String(fn.description);
			if (fn.parameters != null) declaration.parameters = normalizeSchema(fn.parameters);
			declarations.push(declaration);
		}
		if (declarations.length) out.tools = [{ functionDeclarations: declarations }];
	}
	const toolConfig = mapToolChoice(body?.tool_choice);
	if (toolConfig && out.tools) out.toolConfig = toolConfig;

	const generationConfig: AnyObj = {};
	if (body?.temperature !== undefined) generationConfig.temperature = body.temperature;
	if (body?.top_p !== undefined) generationConfig.topP = body.top_p;
	const maxOut = body?.max_completion_tokens ?? body?.max_tokens ?? body?.max_output_tokens;
	if (maxOut != null) generationConfig.maxOutputTokens = maxOut;
	if (body?.stop !== undefined) generationConfig.stopSequences = Array.isArray(body.stop) ? body.stop : [body.stop];
	if (body?.response_format && typeof body.response_format === "object") {
		const rf = body.response_format as AnyObj;
		if (rf.type === "json_object") generationConfig.responseMimeType = "application/json";
		else if (rf.type === "json_schema") {
			generationConfig.responseMimeType = "application/json";
			if (rf.json_schema?.schema != null) generationConfig.responseSchema = normalizeSchema(rf.json_schema.schema);
		}
	}
	if (Object.keys(generationConfig).length) out.generationConfig = generationConfig;
	return out;
}

function mapUsage(usage: AnyObj | undefined): AnyObj | undefined {
	if (!usage || typeof usage !== "object") return undefined;
	const prompt = Number(usage.promptTokenCount ?? 0);
	const completion = Number(usage.candidatesTokenCount ?? 0) + Number(usage.thoughtsTokenCount ?? 0);
	const out: AnyObj = {
		prompt_tokens: prompt,
		completion_tokens: completion,
		total_tokens: Number(usage.totalTokenCount ?? prompt + completion),
	};
	if (usage.cachedContentTokenCount != null) {
		out.prompt_tokens_details = { cached_tokens: Number(usage.cachedContentTokenCount) };
	}
	if (usage.thoughtsTokenCount != null) {
		out.completion_tokens_details = { reasoning_tokens: Number(usage.thoughtsTokenCount) };
	}
	return out;
}

function mapFinishReason(reason: unknown, hasTools: boolean): string {
	const value = String(reason ?? "").toUpperCase();
	if (value === "MAX_TOKENS") return "length";
	if (["SAFETY", "RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII", "IMAGE_SAFETY"].includes(value)) return "content_filter";
	if (value === "STOP" || value === "") return hasTools ? "tool_calls" : "stop";
	if (value === "MALFORMED_FUNCTION_CALL") return hasTools ? "tool_calls" : "stop";
	return hasTools ? "tool_calls" : "stop";
}

function makeCallId(counter: number, used: Set<string>, provided?: unknown): string {
	if (typeof provided === "string" && provided && !used.has(provided)) {
		used.add(provided);
		return provided;
	}
	const id = `call_${Date.now().toString(36)}_${counter}`;
	used.add(id);
	return id;
}

/** Gemini GenerateContentResponse → ChatCompletion 响应对象。 */
export function geminiToChatResponse(resp: AnyObj, fallbackModel?: string): AnyObj {
	const candidate = Array.isArray(resp?.candidates) ? resp.candidates[0] : undefined;
	const parts = Array.isArray(candidate?.content?.parts) ? candidate.content.parts : [];
	let text = "";
	let reasoning = "";
	const toolCalls: AnyObj[] = [];
	const details: AnyObj[] = [];
	const usedIds = new Set<string>();
	let toolCounter = 0;

	for (const rawPart of parts) {
		if (!rawPart || typeof rawPart !== "object") continue;
		const part = rawPart as AnyObj;
		const signature = typeof part.thoughtSignature === "string" ? part.thoughtSignature : "";
		if (typeof part.text === "string") {
			if (part.thought === true) {
				reasoning += part.text;
				if (signature) {
					details.push({
						type: "reasoning.text",
						id: "gemini:thought:0",
						text: part.text,
						signature,
						index: 0,
					});
				}
			} else {
				text += part.text;
				if (signature) details.push(encryptedDetail("gemini:text:0", signature));
			}
		}
		const call = part.functionCall ?? part.function_call;
		if (call && typeof call === "object") {
			const id = makeCallId(toolCounter++, usedIds, call.id);
			const name = String(call.name ?? "");
			toolCalls.push({
				id,
				type: "function",
				function: { name, arguments: JSON.stringify(call.args ?? {}) },
			});
			if (signature) details.push(encryptedDetail("gemini:call:" + id, signature));
		}
	}

	const message: AnyObj = {
		role: "assistant",
		content: text || (toolCalls.length ? null : ""),
	};
	if (reasoning) message.reasoning_content = reasoning;
	if (details.length) message.reasoning_details = details;
	if (toolCalls.length) message.tool_calls = toolCalls;

	let finishReason = mapFinishReason(
		candidate?.finishReason ?? (resp?.promptFeedback?.blockReason ? "SAFETY" : undefined),
		toolCalls.length > 0,
	);
	if (toolCalls.length) finishReason = "tool_calls";
	const usage = mapUsage(resp?.usageMetadata);
	const out: AnyObj = {
		id: String(resp?.responseId ?? `chatcmpl-${Date.now().toString(36)}`),
		object: "chat.completion",
		created: Math.floor(Date.now() / 1000),
		model: String(resp?.modelVersion ?? fallbackModel ?? ""),
		choices: [{ index: 0, message, finish_reason: finishReason }],
	};
	if (usage) out.usage = usage;
	return out;
}

/** One encoder per upstream attempt. Framing, errors and EOF belong to ResponseInspection. */
export function createGeminiChatEncoder(opts: { model?: string; includeUsage?: boolean } = {}) {
	let responseId = "";
	let model = String(opts.model ?? "");
	const created = Math.floor(Date.now() / 1000);
	let started = false;
	let finishEmitted = false;
	let usageEmitted = false;
	let lastUsage: AnyObj | undefined;
	let done = false;
	let toolCounter = 0;
	let hasTools = false;
	const usedIds = new Set<string>();
	const tail = "data: [DONE]\n\n";

	const base = () => ({
		id: responseId ? `chatcmpl-${responseId}` : "chatcmpl-gemini",
		object: "chat.completion.chunk",
		created,
		model,
	});
	const chunk = (delta: AnyObj, finish_reason: string | null = null) =>
		sseChunk({ ...base(), choices: [{ index: 0, delta, finish_reason }] });
	const start = () => {
		if (started) return "";
		started = true;
		return chunk({ role: "assistant", content: "" });
	};
	const usageChunk = () => {
		if (!opts.includeUsage || !lastUsage) return "";
		return sseChunk({ ...base(), choices: [], usage: lastUsage });
	};
	const maybeFinish = () => {
		if (!finishEmitted || !lastUsage || usageEmitted) return "";
		usageEmitted = true;
		done = true;
		return usageChunk() + tail;
	};
	const flush = () => {
		if (done) return "";
		if (!finishEmitted) return "";
		let out = "";
		if (lastUsage && !usageEmitted) {
			usageEmitted = true;
			out += usageChunk();
		}
		out += tail;
		done = true;
		return out;
	};

	const encode = ((event: ResponseEvent): string => {
		if (done) return "";
		if (event === "[DONE]") return flush();
		const data = event?.data ?? {};
		if (data.responseId) responseId = String(data.responseId);
		if (data.modelVersion) model = String(data.modelVersion);
		let out = "";
		const delta: AnyObj = {};
		const details: AnyObj[] = [];
		const candidate = Array.isArray(data.candidates) ? data.candidates[0] : undefined;
		const parts = Array.isArray(candidate?.content?.parts) ? candidate.content.parts : [];

		for (const rawPart of parts) {
			if (!rawPart || typeof rawPart !== "object") continue;
			const part = rawPart as AnyObj;
			const signature = typeof part.thoughtSignature === "string" ? part.thoughtSignature : "";
			if (typeof part.text === "string") {
				if (part.thought === true) {
					if (part.text) {
						delta.reasoning_content = (delta.reasoning_content ?? "") + part.text;
						details.push({
							type: "reasoning.text",
							id: "gemini:thought:0",
							text: part.text,
							...(signature ? { signature } : {}),
							index: 0,
						});
					} else if (signature) {
						details.push({ type: "reasoning.text", id: "gemini:thought:0", text: "", signature, index: 0 });
					}
				} else {
					if (part.text) delta.content = (delta.content ?? "") + part.text;
					if (signature) details.push(encryptedDetail("gemini:text:0", signature));
				}
			}
			const call = part.functionCall ?? part.function_call;
			if (call && typeof call === "object") {
				const id = makeCallId(toolCounter++, usedIds, call.id);
				const index = toolCounter - 1;
				hasTools = true;
				if (!Array.isArray(delta.tool_calls)) delta.tool_calls = [];
				delta.tool_calls.push({
					index,
					id,
					type: "function",
					function: { name: String(call.name ?? ""), arguments: JSON.stringify(call.args ?? {}) },
				});
				if (signature) details.push(encryptedDetail("gemini:call:" + id, signature));
			}
		}
		if (details.length) delta.reasoning_details = details;
		if (Object.keys(delta).length) out += start() + chunk(delta);

		if (data.usageMetadata) lastUsage = mapUsage(data.usageMetadata);
		const finishReason = candidate?.finishReason ?? (data.promptFeedback?.blockReason ? "SAFETY" : undefined);
		if (finishReason !== undefined && !finishEmitted) {
			out += start() + chunk({}, mapFinishReason(finishReason, hasTools));
			finishEmitted = true;
		}
		out += maybeFinish();
		return out;
	}) as ((event: ResponseEvent) => string) & { flush?: () => string };
	encode.flush = flush;
	return encode;
}
