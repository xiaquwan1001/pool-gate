# pool-gate

**轻量本地模型池网关**：OpenAI 兼容反向代理 + 按上游额度/ key 状态调度 + `pool-signal/1` 信号输出。

独立 npm 包，**零运行时依赖**（Node >= 22.19，源码直接擦类型运行，无构建步骤），打包约 23 kB。

- **纯函数内核**（[`src/core.ts`](src/core.ts)）：额度桶解析、12h→24h 估算、失败分类、选 key、退避/预算截止时间计算、信号聚合。时间与 IO 全部参数注入，可离线单测。
- **可替换策略**（[`src/policy.ts`](src/policy.ts)）：`SchedulerPolicy` 接口 + `resolvePolicy()`；默认实现就是纯函数内核，可只覆盖选 key / 分类 / 信号等单个函数。
- **薄外壳**：状态与刷新循环（[`src/pool.ts`](src/pool.ts)）、HTTP 反代与 SSE 透传（[`src/server.ts`](src/server.ts)）、CLI（[`src/cli.ts`](src/cli.ts)）。
- **稳定契约**：`pool-signal/1`（`pool-gate signal --json` + `~/.local/state/pool-signal/signal.json`），pi 侧 `pi-pool-signal` 扩展只读消费。

文档：[架构与契约](docs/architecture.md) · [扩展调度策略](docs/extending.md) · [systemd 部署](docs/systemd.md)

## 安装

```bash
npm i -g pool-gate       # 需要官方 Node >= 22.19（内置 TypeScript 支持）
pool-gate keys list      # 验证安装；常用命令见下
```

或直接从源码运行：`./bin/pool-gate.mjs <cmd>`。

> 运行时只监听本机回环地址，日志不打印 key 明文；key 配置以 `0600` 原子写入。

## 快速开始

```bash
pool-gate keys add k1 sk-xxx      # 写入 ~/.config/pool-signal/keys.json（0600）
pool-gate budget                  # 拉 /key/info，打印每把 key 的 3h/12h/24h 额度表
pool-gate serve                   # 启动网关，默认 127.0.0.1:4000
curl http://127.0.0.1:4000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-flash","messages":[{"role":"user","content":"hi"}]}'
```

## 用法

```bash
pool-gate                    # 默认同 budget（看额度表）
pool-gate serve [--host H] [--port P]
pool-gate budget [--json]    # 打表看每把 key 额度（--json 输出结构化数据）
pool-gate keys list|add <name> [value]|enable <name>|disable <name>|rm <name>
pool-gate signal [--json]    # 输出 pool-signal/1 契约信号
```

兼容别名：npm 同时安装 `pool-signal` bin（pi-pool-signal 扩展仍调用它）；配置/状态路径与契约 schema 保持 `pool-signal` 旧名。

## 配置

配置文件：`~/.config/pool-signal/keys.json`（可用 `POOL_SIGNAL_CONFIG` 覆盖）。

配置支持可选的 `version`（当前为 `1`）；没有 `version` 的旧 `keys.json` 自动按 version=1 兼容。加载时会做严格解码：顶层、`keys[]`、`upstreams[]`、`health_check` 的未知字段或不受支持的 `version` 会直接报错并指出字段路径，避免拼写错误静默生效。

单上游（旧格式，兼容）或默认单组：

```json
{
  "version": 1,
  "upstream": "https://api.llm.ustc.edu.cn",
  "listen": "127.0.0.1:4000",
  "models": ["deepseek-flash"],
  "keys": [
    { "name": "k1", "value": "$MY_KEY_ENV" },
    { "name": "k2", "value": "sk-..." }
  ],
  "disabledKeys": [],
  "max_attempts": 6,
  "timeout_s": 1200
}
```

多上游端点（接入点扩展，按加权轮询分发，故障自动转移）：

```json
{
  "version": 1,
  "upstreams": [
    { "name": "primary", "url": "https://api-a.example.com", "weight": 3 },
    { "name": "backup", "url": "https://api-b.example.com", "weight": 1,
      "health_check": { "interval_s": 30, "timeout_s": 5 } }
  ],
  "listen": "127.0.0.1:4000",
  "models": ["deepseek-flash"],
  "keys": [
    { "name": "k1", "value": "$KEY_A", "upstream": "primary" },
    { "name": "k2", "value": "$KEY_B", "group": "backup" }
  ],
  "disabledKeys": [],
  "max_attempts": 6,
  "timeout_s": 1200
}
```

- `upstreams[]`：`name` 唯一端点/组名，`url` 为 HTTP(S) 基础地址（IPv6 示例：`http://[::1]:8080/proxy/v1`），`weight` 缺省 1（加权轮询比例），可选 `health_check`（`interval_s` 默认 30s、`timeout_s` 默认 5s）：配置后网关每轮按间隔主动 GET 端点基础 URL，任何 <500 响应视为可达，5xx/网络错误/超时视为不可用并按指数退避，探测成功自动恢复（不带 key、不经过系统代理）。
- 旧 `upstream` 字段继续兼容，等价于单元素 `default` 组；`upstreams` 存在时优先使用后者。
- key 的 `upstream` 或 `group` 字段指定它归属的端点组（两者等价，`upstream` 优先）；未指定时落到默认上游（名为 `default` 的条目，否则第一个）。
- `value` 支持 `$ENV` / `${ENV}` 引用；配置加载时展开。
- `keys` 命令修改后向网关 pid 发 `SIGHUP` 热重载；手动编辑文件后发 `kill -HUP $(...)` 或重启服务。
- `max_attempts` 默认 6（单请求最多轮换几个 key）；`timeout_s` 默认 1200 秒。
- `first_byte_timeout_s`（默认 120 秒，0 = 关闭）：上游返回 2xx 后、网关**尚未向客户端写响应头前**等第一块数据的上限。期间上游断流 / 报错 / 超时会视为可重试的上游失败：标记上游不可用、冷却该 key 并换 key 重试（客户端还没收到任何字节，重试安全）。
- `stream_idle_timeout_s`（默认 300 秒，0 = 关闭）：已经开始向客户端透传后，上游流连续无数据的静默超时；超时按断流处理（同一套失败记账 + 断开客户端连接）。
- schema 严格校验：`version` 仅支持 `1`（缺省兼容旧文件）；上述字段之外的未知字段（含 `keys[]` 项、`upstreams[]` 项、`health_check` 子字段）加载即报错。

路径与环境变量：

| 项 | 默认路径 | 环境变量 |
| --- | --- | --- |
| key 配置（0600） | `~/.config/pool-signal/keys.json` | `POOL_SIGNAL_CONFIG` |
| 信号契约文件 | `~/.local/state/pool-signal/signal.json` | `POOL_SIGNAL_STATE_DIR` |
| 12h 桶缓存 | `~/.cache/pool-signal/buckets.json` | `POOL_SIGNAL_CACHE` |
| pid | `~/.local/state/pool-signal/gateway.pid` | `POOL_SIGNAL_STATE_DIR` |
| 监听地址覆盖 | 配置内 `listen` | `POOL_SIGNAL_LISTEN` |

## HTTP 面

| 方法与路径 | 行为 |
| --- | --- |
| `POST /v1/*` | 透传到上游 `/v1/*`（OpenAI 兼容，SSE 流式透传），失败按矩阵换 key |
| `GET /v1/models` | 返回配置里的 `models` |
| `GET /healthz` | `{"ok":true,"service":"pool-gate"}` |
| `GET /pool/status` / `GET /pool/signal` | 当前 `pool-signal/1` 信号 |

全池不可用时返回 `429` + `Retry-After` + `x-pool-state`，JSON 错误 `type: "pool_unavailable"`。

## 调度口径

- 启动时和每 60s 按每把 key 归属的目标上游拉取 `/key/info`，解析 3h/12h/24h 额度桶；24h 用户级上限按 12h 桶本地拼接估计。
- 选上游：在健康端点中按 `weight` 加权轮询；选中的端点再按 key 组挑 key。
- 选 key：可用 key 中剩余比例最大者；平手看 inflight 最小、最久未用。
- 失败矩阵（表驱动分类，区分凭证问题与请求问题）：
  - **凭证问题**（`credential: true`，冷却/停用 key 并轮换）：
    - `422` 含预算文本 / `429` 额度文本 → 该 key 标 exhausted 到 reset（无 reset 时按 12h/24h 桶或 CST 次日零点兜底）。
    - `429` RPM 文本 → 按 `Retry-After` 或 2s 短冷却，上限 60s。
    - `401/403` → 本进程内停用该 key。
    - `402` → 该 key 冷却 30 分钟（`payment`）。
    - `5xx` / 连接断开 → 该 key 指数短冷却（2/4/8/16/30s），同时把该上游端点标为不可用，按指数退避（2/4/8/16/32/60s）恢复，请求自动转移到其他健康端点。
  - **请求问题**（`requestScoped: true`，原样返回，不冷却健康 key、不轮换 key、不切换上游、不标记上游不可用）：
    - `400`（`invalid_request`）、`404`/`410`（模型下架）、`413`（`payload_too_large`）、`422` 非额度（`unprocessable_entity`）、`400/413/422` 且含 context-too-large 文本（`context_too_large`）等语义均保留上游响应。
- **流中断（断流）**：上游 2xx 响应已开始后连接提前关闭/报错/静默超时（客户端常见表现为 `TransferEncodingError` / `APIConnectionError` / `Response payload is not completed`）：
  - 非流式请求（`stream` 非 true）：网关先缓冲完整响应体再写给客户端（上限 64 MiB，超限退回流式透传）；缓冲期间断流/静默超时会**透明换 key 重试**，客户端无感；
  - 流式请求第一块数据前：换 key 重试（见 `first_byte_timeout_s`），不向客户端提交任何字节；
  - 流式请求第一块数据后：无法安全重放（可能重复输出），网关记录 `action=truncate` 日志、标记上游不可用并把该 key 短冷却，然后断开客户端连接让客户端自己重试（下一次请求会优先避开这只 key / 上游）。
- 全不可用 → `429` + `Retry-After` + `x-pool-state`。
- 只监听回环；日志不含 key 明文。

`pool-signal/1` 的 `signal.upstream.groups` 按上游组聚合状态与可用 key 数（`status`、`healthy`、`available_keys`、`enabled_keys`、`inflight`、`fail_count`、`unavailable_until`、`last_error`），并保留 `degraded_groups` / `inflight` 兼容字段。字段、状态机与 24h 推导细节见 [docs/architecture.md](docs/architecture.md)。

## 扩展 / 替换调度策略（编程 API）

默认调度逻辑全部是 `src/core.ts` 里的纯函数；通过 `SchedulerPolicy` 可以只覆盖其中一项，不必改网关外壳：

```js
import { registerTsStrip } from "pool-gate/loader";
registerTsStrip(import.meta.url); // 让 Node 22.19+ 能加载包内 .ts（node_modules 下需显式擦类型）
const { Pool, createGatewayServer } = await import("pool-gate");

const cfg = {
  upstream: "https://api.llm.ustc.edu.cn",
  listen: "127.0.0.1:4000",
  models: ["deepseek-flash"],
  keys: [{ name: "k1", value: process.env.MY_KEY }],
  disabledKeys: [],
};
const pool = new Pool(cfg, {
  policy: {
    // 例：固定优先用 k1，其余仍走默认纯函数
    pickKey(keys, nowMs, exclude = new Set()) {
      return [...keys].find((k) => !exclude.has(k.name) && k.name === "k1") ?? null;
    },
  },
});
const gateway = createGatewayServer(pool);
gateway.server.listen(4000, "127.0.0.1");
```

请求生命周期挂载点：`createGatewayServer(pool, options)` 支持可选 `routes`（自定义路由）、`onRequest`、`transformRequest(body, ctx)`、`transformResponse(stream, ctx)` 四个钩子，不传 `options` 时行为完全不变；`server.ts` 只依赖窄接口 `GatewayPool`（`acquireKey` / `noteFailure` / `computeSignal` 等），不直接访问 `Pool` 内部字段。

完整策略接口、钩子签名、可注入的纯函数清单、承诺的扩展面与版本策略见 [docs/extending.md](docs/extending.md)。

## systemd（用户单元）

模板：[`systemd/pool-gate-gateway.service`](systemd/pool-gate-gateway.service)。最短路径：

```bash
npm i -g pool-gate
NODE="$(command -v node)"
BIN="$(command -v pool-gate)"
mkdir -p ~/.config/systemd/user
sed -e "s|@NODE@|$NODE|g" -e "s|@BIN@|$BIN|g" \
  "$(npm root -g)/pool-gate/systemd/pool-gate-gateway.service" \
  > ~/.config/systemd/user/pool-gate-gateway.service
systemctl --user daemon-reload
systemctl --user enable --now pool-gate-gateway.service
loginctl enable-linger "$USER"      # 不随退出登录停掉
systemctl --user status pool-gate-gateway.service
curl http://127.0.0.1:4000/healthz
```

完整说明（Node 路径、热重载、日志、升级/回滚、旧 `pool-signal-gateway.service` 单元兼容、排障）见 [docs/systemd.md](docs/systemd.md)。

## 测试与开发

```bash
npm test          # node:test：纯函数用例 + 假上游 e2e（轮换 / 透传 / 429 / SSE / 多上游加权轮询 / 故障转移 / 自定义策略）
npm run check     # 导入 smoke（全部 src/*.ts）
npm run typecheck # tsc --noEmit（需 npm install 装 devDependencies）
npm run validate  # 以上三者
```

## 安全与边界

- 网关只绑定本机地址；不要把 `4000` 直接暴露公网（没有鉴权层）。
- key 值只在发往上游时放入 `Authorization: Bearer`；日志只打 key 名和状态。
- `pool-gate` 不做请求审计、配额配额外的缓存或模型改写；职责就是 key 池调度 + 反代 + 信号。
