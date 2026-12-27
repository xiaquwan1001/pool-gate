# 扩展 / 替换调度策略

`pool-gate` 把调度决策收在纯函数里，外壳只做 IO。你要换策略时有两种方式：

1. **编程 API**：构造 `Pool` 时传 `policy` 覆盖 `SchedulerPolicy` 的部分函数（推荐，零改动外壳）。
2. **直接复用纯函数**：从包根或 `pool-gate/core` 导入纯函数，自己写薄外壳（例如嵌到别的代理/测试夹具）。

## SchedulerPolicy

`src/policy.ts` 定义：

| 方法 | 作用 | 默认实现 |
| --- | --- | --- |
| `classifyResponse(status, bodyText)` | HTTP 失败 → 类别字符串（`budget/rpm/auth/upstream/passthrough`，未知类别按 `upstream` 处理） | `core.classifyResponse` |
| `pickKey(keys, nowMs, exclude?)` | 选一把 key；`null` = 当前无可用 | `core.pickKey` |
| `nextRetryAfter(keys, nowMs, includeQuota?)` | 全不可用时的 `Retry-After` 秒数 | `core.nextRetryAfter` |
| `computeSignal(keys, lastRefresh, nowMs)` | 聚合信号（默认 `pool-signal/1`） | `core.computeSignal` |
| `blockReason(k, nowMs)` | 单 key 阻塞原因（`null` = 可用） | `core.blockReason` |
| `budgetExhaustedUntil(k, nowMs)` | 额度耗尽的截止时间（ms epoch） | `core.budgetExhaustedUntil` |

`resolvePolicy(overrides)` 会浅合并：只覆盖你传入的字段。所有函数都接收 `nowMs`，不要在里面读 `Date.now()` 或做 IO，这样可以用固定时间离线测试。

## 示例：按固定优先级选 key，并给信号加字段

```js
import { registerTsStrip } from "pool-gate/loader";
registerTsStrip(import.meta.url);
const { Pool, createGatewayServer, resolvePolicy, computeSignal } = await import("pool-gate");

const policy = resolvePolicy({
  pickKey(keys, nowMs, exclude = new Set()) {
    const order = ["k1", "k2"];
    const list = [...keys].filter((k) => !exclude.has(k.name));
    for (const name of order) {
      const hit = list.find((k) => k.name === name && k.disabled === false);
      if (hit) return hit;
    }
    return null;
  },
  computeSignal(keys, lastRefresh, nowMs) {
    const base = computeSignal(keys, lastRefresh, nowMs);
    return { ...base, custom: { pool: "local-test" } };
  },
});

const cfg = { upstream: "https://api.llm.ustc.edu.cn", listen: "127.0.0.1:4000", models: [], keys: [] };
const pool = new Pool(cfg, { policy });
const gateway = createGatewayServer(pool);
gateway.server.listen(4000, "127.0.0.1");
pool.startBackground();
```

> 注意：`Pool` 默认从 `configPath()` 读缓存文件；测试里可用 `POOL_SIGNAL_CACHE` / `POOL_SIGNAL_STATE_DIR` 指向临时目录。使用 `pickKey` 覆盖时记得自己尊重 `blockReason`（额度耗尽、冷却中、RPM 上限等），或先过滤 `k` 再应用自定义排序。

## 纯函数清单（可直接导入复用）

`pool-gate/core` 导出：

- 时间/格式：`parseIsoMs`、`isoFromMs`、`CST_OFFSET_MS`、`SCHEMA`、`STATES`
- 上游额度：`parseBuckets`、`mergeBucketCache`、`derive24h`、`normalizeInfo`
- 状态判断：`budgetExhaustedUntil`、`rpmBlocked`、`trimRpmTimes`、`blockReason`、`remainingRatio`、`resetAtEpoch`
- 调度：`pickKey`、`nextRetryAfter`
- 失败处理纯计算：`classifyResponse`、`parseRetryAfterSeconds`、`failureCooldownMs`、`resolveBudgetUntil`、`cstNextMidnightMs`
- 信号：`computeSignal`
- 状态构造：`makeKeyState`、`applyInfo`

`pool-gate/config` 导出路径/配置 helper（`loadConfig`、`configPath`、`signalPath` 等）；`pool-gate/policy` 导出策略接口。

## 关于 `.ts` 导入

npm 包里源码是 `.ts`，Node 的类型剥离默认拒绝 `node_modules` 下的 `.ts`。从 JavaScript 调用编程 API 时，先注册包自带的擦类型 loader：

```js
import { registerTsStrip } from "pool-gate/loader";
registerTsStrip(import.meta.url);
const api = await import("pool-gate");
```

CLI 的 `bin/pool-gate.mjs` 已经自动做了这一步；systemd 单元也应通过这个 bin 启动，而不是直接 `node .../src/main.ts`。

## 测试建议

- 纯函数：固定 `nowMs`，直接断言输出与输入对象未被修改（例如 `rpmBlocked` 不应改 `rpmTimes`）。
- 自定义策略：像 `test/pool-gate.test.mjs` 的 `custom policy ...` 用例那样，用假上游 + 临时配置目录起网关，断言实际发送用的 key 和 `/pool/status` 输出。
