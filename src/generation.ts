/** 可热切换的数据面入口。共享状态、方法契约或旧请求结算语义不兼容时必须提升 ABI。 */
import { isDeepStrictEqual } from "node:util";
import { validateConfigObject } from "./config.ts";
import { normalizeUpstreams } from "./upstreams.ts";
import { Pool } from "./pool.ts";
import { incidentRecorder } from "./incidents.ts";
import { createGatewayHandler } from "./server.ts";

export const GENERATION_ABI = 1;

export function generation(pool: Pool) {
	return { pool, ...createGatewayHandler(pool, { onIncident: incidentRecorder().record }) };
}

export function candidate(previous: Pool) {
	// 只检查当前运行配置；不重读磁盘配置或同步访问 keyring，配置变更单独走 SIGHUP。
	const cfg = validateConfigObject(previous.cfg, "running");
	if (!isDeepStrictEqual(normalizeUpstreams(cfg.upstreams, cfg.upstream), previous.upstreams)) {
		throw new Error("incompatible_config");
	}
	return generation(new Pool(previous.cfg, {}, previous));
}
