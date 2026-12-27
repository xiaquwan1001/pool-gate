/**
 * 可注入的调度策略接口。
 *
 * 默认实现全部来自 src/core.ts 的纯函数；使用者可以只覆盖其中一部分，
 * 例如换一套选 key 目标、改写失败分类、输出自定义信号字段。
 * Pool / server 不直接绑定具体实现，只通过 resolvePolicy() 拿到统一的策略对象。
 */
import {
	blockReason,
	budgetExhaustedUntil,
	classifyResponse,
	computeSignal,
	nextRetryAfter,
	pickKey,
	type KeyState,
	type SignalContext,
} from "./core.ts";

export interface SchedulerPolicy {
	/** HTTP 状态 + 错误体 → 失败类别（budget / rpm / auth / payment / upstream 凭证问题；request / passthrough 请求问题）。 */
	classifyResponse(status: number, bodyText: string): string;
	/** 从候选 key 中选一个；返回 null 表示当前无可用 key。 */
	pickKey(keys: Iterable<KeyState>, nowMs: number, exclude?: Set<string>): KeyState | null;
	/** 全不可用时给出 Retry-After 秒数。 */
	nextRetryAfter(keys: Iterable<KeyState>, nowMs: number, includeQuota?: boolean): number;
	/** 聚合成 pool-signal/1 信号（或自定义同形结构）。可选 context 携带多上游健康与 key 分组。 */
	computeSignal(
		keys: Iterable<KeyState>,
		lastRefresh: number,
		nowMs: number,
		context?: SignalContext,
	): Record<string, any>;
	/** 单 key 阻塞原因（null 表示可用）。 */
	blockReason(k: KeyState, nowMs: number): string | null;
	/** 额度桶耗尽时间（ms epoch，0 表示未耗尽）。 */
	budgetExhaustedUntil(k: KeyState, nowMs: number): number;
}

export const DEFAULT_POLICY: SchedulerPolicy = {
	classifyResponse,
	pickKey,
	nextRetryAfter,
	computeSignal,
	blockReason,
	budgetExhaustedUntil,
};

/** 合并局部覆盖；只覆盖传入的字段，其余沿用默认纯函数策略。 */
export function resolvePolicy(overrides: Partial<SchedulerPolicy> = {}): SchedulerPolicy {
	return { ...DEFAULT_POLICY, ...overrides };
}
