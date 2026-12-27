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
| `computeSignal(keys, lastRefresh, nowMs, context?)` | 聚合信号（默认 `pool-signal/1`）；可选 `context` 带多上游健康与 key 分组 | `core.computeSignal` |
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
  computeSignal(keys, lastRefresh, nowMs, context) {
    const base = computeSignal(keys, lastRefresh, nowMs, context);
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

## 请求生命周期挂载点（P1）

`createGatewayServer(pool, options)` 支持四个可选钩子；**不传 options 时行为与原版完全一致**。所有钩子都可返回 Promise。

| 选项 | 签名 | 触发时机 / 语义 |
| --- | --- | --- |
| `routes` | `Record<string, RouteHandler>` | 自定义路由表。键为 `"GET /metrics"` 或仅 `"/metrics"`（匹配任意方法）；在 `onRequest` 之后、内置路由之前匹配，处理器用标准 `req`/`res` 自行响应。 |
| `onRequest` | `(req, res, ctx) => void \| boolean \| Promise<...>` | 每个请求进入时调用（含自定义路由与内置路由）。返回 `false` 或已结束响应（`res.writableEnded`）可短路后续处理。 |
| `transformRequest` | `(body, ctx) => Buffer \| Uint8Array \| string \| object` | 仅 `POST /v1/*`：读完请求体后、转发上游前调用，可改写一次请求内容；返回对象会按 JSON 序列化。 |
| `transformResponse` | `(stream, ctx) => Readable \| undefined` | 上游 2xx 成功响应透传前调用；接收上游响应可读流，返回新流（如 `Transform`）即可改写 SSE/普通响应体；返回 `undefined` 保持原流。改写后不再沿用上游 `Content-Length`。 |

上下文类型（也从包根导出）：

- `RequestContext`：`{ method, path, url, req, res, body? }`；`body` 在请求体读取/改写后可用。
- `ResponseContext`：在 `RequestContext` 上增加 `{ key?, upstream?, status?, upstreamHeaders? }`，用于日志、审计或按目标上游改写响应。

```js
import { Transform } from "node:stream";
import { registerTsStrip } from "pool-gate/loader";
registerTsStrip(import.meta.url);
const { Pool, createGatewayServer } = await import("pool-gate");

const gateway = createGatewayServer(pool, {
  onRequest(req, res, ctx) {
    res.setHeader("x-gateway", "pool-gate");
  },
  routes: {
    "GET /metrics": (req, res) => {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ custom: true }));
    },
  },
  transformRequest(body, ctx) {
    const obj = JSON.parse(body.toString("utf8"));
    obj.metadata = { ...(obj.metadata || {}), via: "pool-gate" };
    return obj;
  },
  transformResponse(stream, ctx) {
    const out = new Transform({
      transform(chunk, _enc, cb) {
        cb(null, chunk.toString().replace("\"ok\"", "\"rewritten\""));
      },
    });
    stream.pipe(out);
    return out;
  },
});
```

`server.ts` 只依赖导出的窄接口 `GatewayPool`（核心为 `acquireKey` / `noteFailure` / `computeSignal`，另含多上游转发所需的 `acquireRoute` / `releaseKey` / `markUpstream*` / `classifyResponse` / `nextRetryAfter` / `enabledCount` 与只读 `cfg.{models,timeout_s,max_attempts}`），不直接读写 `Pool` 的 key 表、健康表等内部字段；测试可传入满足该接口的对象。

## 承诺的扩展面与版本策略

**承诺为公共扩展面（遵循 SemVer，变更会写进 CHANGELOG）：**

1. `SchedulerPolicy` 六个方法的签名与语义，以及 `resolvePolicy(overrides)`。
2. `Pool` / `PoolOptions`（`policy`、`fetchKeyInfo`、`now`）与 `Pool` 供外壳使用的方法（`acquireKey`、`acquireRoute`、`noteFailure`、`releaseKey`、`computeSignal`、`refreshAll`、`reload` 等）。
3. `createGatewayServer(pool, options)` 及其 `GatewayServerOptions` 钩子：`routes`、`onRequest`、`transformRequest`、`transformResponse`；`GatewayPool` 窄接口与 `RequestContext` / `ResponseContext`。
4. `pool-gate/core`、`pool-gate/policy`、`pool-gate/config` 的导出函数/常量；`pool-gate/loader` 的 `registerTsStrip`。
5. `pool-signal/1` 信号契约：现有字段不删不改义；新增字段只做增量，破坏性变更走 `pool-signal/2`。
6. 配置文件兼容：旧 `upstream` 单上游字段与 `upstreams[]` 并存；`keys.json` 旧格式（无 `version`）继续可读并按 version=1 处理；未知字段/不支持的 `version` 严格报错。

**版本策略：**

- 当前处于 `0.x`：破坏扩展面的变更提升次版本号（`0.Y+1`）并在 CHANGELOG 显著标注；仅新增可选钩子、可选上下文字段、可选配置字段视为兼容变更。
- 进入 `1.0` 后按标准 SemVer：破坏扩展面才升主版本；新增可选能力升次版本；修复/文档升修订版本。
- 不承诺内部实现细节（未在包根导出或上述列表中出现的类型/字段/日志格式、文件内部布局）。不引入动态插件 ABI、数据库/Redis、Web UI 或 provider 协议翻译矩阵。


## 纯函数清单（可直接导入复用）

`pool-gate/core` 导出：

- 时间/格式：`parseIsoMs`、`isoFromMs`、`CST_OFFSET_MS`、`SCHEMA`、`STATES`
- 上游额度：`parseBuckets`、`mergeBucketCache`、`derive24h`、`normalizeInfo`
- 状态判断：`budgetExhaustedUntil`、`rpmBlocked`、`trimRpmTimes`、`blockReason`、`remainingRatio`、`resetAtEpoch`
- 调度：`pickKey`、`nextRetryAfter`
- 失败处理纯计算：`classifyResponse`、`parseRetryAfterSeconds`、`failureCooldownMs`、`resolveBudgetUntil`、`cstNextMidnightMs`
- 信号：`computeSignal`、`SignalContext`
- 状态构造：`makeKeyState`、`applyInfo`

`pool-gate/config` 导出路径/配置 helper（`loadConfig`、`validateConfigObject`、`CONFIG_VERSION`、`configPath`、`signalPath` 等）；`pool-gate/policy` 导出策略接口。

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
