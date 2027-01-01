export type UpstreamErrorCode =
	| "credential_risk"
	| "unsupported_modality"
	| "context_limit"
	| "conversation_limit"
	| "content_refusal"
	| "stream_interrupted"
	| "request_cancelled"
	| "upstream_unavailable";

const recovery = {
	credential_risk: "review_request", unsupported_modality: "choose_compatible_upstream", context_limit: "reduce_context",
	conversation_limit: "reduce_history", content_refusal: "stop", stream_interrupted: "stop",
	request_cancelled: "stop", upstream_unavailable: "stop",
} as const;

/** Only the retry controller may authorize infrastructure retries before commit. */
export function classifyTerminal(classification: UpstreamErrorCode, attempt: number, partial_output: boolean) {
	return { classification, attempt, partial_output, recovery: recovery[classification], retryable: false,
		request_scoped: !["upstream_unavailable", "stream_interrupted"].includes(classification) };
}

/** Fixed safe envelope; never interpolate untrusted upstream fields. */
export function poolError(code: UpstreamErrorCode, partialOutput = false) {
	const messages: Record<UpstreamErrorCode, string> = {
		credential_risk: "Request blocked because it may contain credentials. Review the input and history.",
		unsupported_modality: "Request blocked because the selected upstream does not support all input modalities.",
		context_limit: "Request blocked because the selected upstream context limit would be exceeded.",
		conversation_limit: "Request blocked because the selected upstream conversation limit would be exceeded. Start a new session to continue.",
		content_refusal: "The upstream refused this request.",
		// Pi 1.12 retries some transport phrasings even after partial tool output.
		stream_interrupted: "Stream interrupted. Check partial output and side effects before continuing.",
		request_cancelled: "The request was cancelled before completion.",
		upstream_unavailable: "The upstream is temporarily unavailable.",
	};
	return { error: { type: "invalid_request", code, message: messages[code] }, ...(partialOutput ? { partial_output: true } : {}) };
}

/** Only explicit credential-guard codes or interception semantics are terminal. */
export function isCredentialRisk(value: unknown): boolean {
	const text = errorText(value);
	if (/\b(?:credential_risk|credential_detected|request_contains_credentials|secret_detected)\b/i.test(text)) return true;
	if (/转发前(?:已)?(?:疑似凭据拦截|拦截[:：， ]*疑似凭据)|请求(?:中|内容)?.{0,20}(?:疑似|检测到|包含).{0,18}(?:凭据|密钥|访问令牌)|(?:凭据|密钥|访问令牌).{0,20}(?:转发前拦截|被拦截|检测到)/.test(text)) return true;
	// Pirten names the finding in a list, not in a "request contains ..." sentence.
	// Require the interception notice and a credential category, not just an API key mention.
	if (/\bRequest blocked before forwarding\.\s+Check the conversation and tool output for the following possible issues?\b[\s:–—-]+(?:API key|access token|database password)\b/i.test(text)) return true;
	// Do not mistake a missing or invalid authentication header for a payload finding.
	if (/\b(?:invalid|missing|incorrect|expired|malformed)\s+(?:authentication\s+)?(?:credentials?|(?:api|access)[_ -](?:key|token))\b/i.test(text) &&
		!/\b(?:suspected|detected|intercepted|blocked)\b/i.test(text)) return false;
	return /\b(?:request|input|prompt|payload)\b.{0,72}\b(?:suspected|contains?|detected|includes?)\b.{0,36}\b(?:credentials?|secrets?|(?:access|api)[_ -](?:key|token)|private key)\b|\b(?:credentials?|secrets?)\b.{0,36}\b(?:detected|intercepted|blocked)\b.{0,40}\b(?:request|input|prompt|forwarding)\b/i.test(text);
}

/** 只读上游协议定义的错误字段；不扫描回显的 input、messages、metadata 或正常输出。 */
export function errorText(error: unknown): string {
	if (typeof error === "string") return error;
	if (!error || typeof error !== "object") return "";
	const fields = error as Record<string, unknown>;
	return [fields.type, fields.code, fields.reason, fields.message, fields.detail]
		.filter((v): v is string => typeof v === "string" && v.length > 0)
		.join(": ");
}

/** 旧上游也可能直接返回纯文本错误。结构化响应不回退到对整个 JSON 搜索。 */
export function httpErrorText(body: string): string {
	const text = (body ?? "").trim();
	if (!text.startsWith("{") && !text.startsWith("[")) return text;
	try {
		const obj = JSON.parse(text);
		return errorText(obj?.error ?? obj?.response?.error ?? obj);
	} catch {
		return "";
	}
}

// 只识别上游明确报告的拒绝，不因单独提到隐私、敏感或质量等主题就推断拒绝。
const REFUSAL_CODE = /\b(?:content_policy_violation|content_filter(?:ed)?|content_refusal|content_moderation|safety_violation|privacy_violation|responsibleaipolicyviolation)\b/i;
const REFUSAL_MESSAGE = /(?:content|privacy|safety|moderation)[ _/-]?(?:policy|filter|block|violation|reject|refus)|(?:block|reject|refus|violat|filter)\w*.{0,60}(?:privacy|sensitive|safety|moderation|content policy)|(?:隐私|敏感|涉敏|内容安全|内容审核|违规|违禁|安全策略).{0,48}(?:拒绝|拦截|禁止|屏蔽|不允许|无法|未通过)|(?:包含|涉及|检测到|拒绝|拦截|命中|违反).{0,48}(?:隐私|敏感|涉敏|内容安全|违规|违禁|安全策略)/i;

/** 仅用于上游错误的请求级归类，防止将明确被拒的请求重放到别的端点。 */
export function isContentRefusal(text: string): boolean {
	return REFUSAL_CODE.test(text) || REFUSAL_MESSAGE.test(text);
}
