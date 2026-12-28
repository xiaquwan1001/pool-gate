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
