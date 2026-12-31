/**
 * 包根公开 API：纯函数内核 + 调度策略 + 可编程网关外壳。
 *
 * 用法（Node >= 22.19，先注册本包的 TS 擦类型 loader，见 README「编程 API」）：
 *   import { registerTsStrip } from "pool-gate/loader";
 *   registerTsStrip(import.meta.url);
 *   const { Pool, createGatewayServer, resolvePolicy } = await import("pool-gate");
 */
export * from "./core.ts";
export * from "./policy.ts";
export type { AuditRecord } from "./audit.ts";
export type { WorkspacePolicy } from "./workspace.ts";
export type { RequestGuardOptions, ModalityCounts } from "./request-guard.ts";
export { Pool } from "./pool.ts";
export {
	createGatewayServer,
	type GatewayPool,
	type GatewayServer,
	type GatewayServerOptions,
	type RequestContext,
	type ResponseContext,
	type RouteHandler,
	type TransformRequest,
	type TransformResponse,
} from "./server.ts";
