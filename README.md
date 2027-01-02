# pool-gate

**轻量本地模型池网关**：OpenAI 兼容反向代理 + 按上游额度/ key 状态调度 + `pool-signal/1` 信号输出。

独立 npm 包，**零运行时依赖**（Node >= 22.19，源码直接擦类型运行，无构建步骤）。

- **纯函数内核**（[`src/core.ts`](src/core.ts)）：额度桶解析、12h→24h 估算、失败分类、选 key、退避/预算截止时间计算、信号聚合。时间与 IO 全部参数注入，可离线单测。
- **可替换策略**（[`src/policy.ts`](src/policy.ts)）：`SchedulerPolicy` 接口 + `resolvePolicy()`；默认实现就是纯函数内核，可只覆盖选 key / 分类 / 信号等单个函数。
- **薄外壳**：状态与刷新循环（[`src/pool.ts`](src/pool.ts)）、HTTP 反代与 SSE 透传（[`src/server.ts`](src/server.ts)）、CLI（[`src/cli.ts`](src/cli.ts)）。
- **稳定契约**：`pool-signal/1`（`pool-gate signal --json` + `~/.local/state/pool-signal/signal.json`），pi 侧 `pi-pool-signal` 扩展只读消费。

文档：[架构与契约](docs/architecture.md) · [扩展调度策略](docs/extending.md) · [异常复核](docs/triage.md) · [systemd 部署](docs/systemd.md)

## 与 Pi 的职责边界

| 层 | 负责 | 不负责 |
| --- | --- | --- |
| pool-gate | 按模型和工作目录选路、会话 key 绑定、协议转换、额度/限流、端点健康与有限重试 | 不判定项目授权或会话质量，不注入提示或发起下一轮 |
| Pi skill（如 `astra-quality`） | 说明工作流程、质量要求和异常后的处理步骤 | 不做实时计数、修改网关或轮换 key |
| Pi 插件 | `pi-context-readout` 提供读数；`pi-auto` 管理会话策略；`pi-agent-handoff` 执行交接 | 不重新调度单次 HTTP 请求；`pi-pool-signal` 只读消费 `pool-signal/1` |

网关无需安装 Pi。上游明确拒绝时，网关把错误交还调用方，不换 key 重放。是否整理上下文、恢复或交接由会话层决定。普通断流只说明传输失败，不代表会话质量不合格。

## 安装

```bash
npm i -g pool-gate       # 需要官方 Node >= 22.19（内置 TypeScript 支持）
pool-gate keys list      # 验证安装；常用命令见下
```

或直接从源码运行：`./bin/pool-gate.mjs <cmd>`。

> 运行时只监听本机回环地址，日志不打印 key 明文；key 配置以 `0600` 原子写入。

## 快速开始

```bash
pool-gate keys add k1             # 在终端无回显输入，默认写入系统 keyring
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
pool-gate reload             # 检查已安装的数据面代码，成功后只切换新请求
pool-gate reload --rollback  # 切回本进程上一次成功切换前的代码，不改配置和磁盘文件
pool-gate budget [--group 组名] [--json]   # 按上游组查看额度或本地并发
pool-gate budget --group pirten           # 只看 Pirten，不查其他上游或解析其凭据
pool-gate keys list|add <name> [--upstream <组名>] [--plaintext]|enable <name>|disable <name>|rm <name>
pool-gate signal [--json]    # 输出 pool-signal/1 契约信号
pool-gate -h | --help        # 显示帮助
```

兼容别名：npm 同时安装 `pool-signal` bin（pi-pool-signal 扩展仍调用它）；配置/状态路径与契约 schema 保持 `pool-signal` 旧名。

`pool-gate keys add <name>` 不再从命令行接收 key 值（避免进 shell 历史）：TTY 下无回显提示输入，或用 stdin 管道传入（`printf '%s' "$KEY" | pool-gate keys add k1`）。默认先把 key 写入系统 keyring（`secret-tool` / libsecret，service 可用 `POOL_GATE_KEYRING_SERVICE` 覆盖），配置文件只保存引用 `"value": "keyring:pool-gate/<name>"`；keyring 不可用时才回退明文写入 0600 配置文件并提示。加 `--plaintext` 可强制明文；`keys rm` 会同时清除 keyring 条目。旧配置里明文 key 和 `$ENV` 引用继续兼容，重新 `keys add <name>` 即可迁移到 keyring。

## 代码热重载（请求级蓝绿）

**首次从旧版升级需要一次维护重启。** 旧进程的 SIGHUP 只读配置，无法把新代码装进内存。先暂停新请求、等旧流和重试完成，再启动带此功能的版本；不要用重启代替日常热切换。

之后，在服务使用的**同一安装目录**完成可信更新，再运行 `pool-gate reload`（或使用[新版 systemd 模板](docs/systemd.md#代码升级与回滚)的 `systemctl --user reload`）。不会监听文件改动。候选通过兼容性、`/healthz` 和 `/pool/status` 检查才接新请求。PID、端口和 keep-alive 连接不变；已进入的 SSE、排队和重试沿用原代码，不因切换重放。新旧代共用额度、会话绑定和并发槽位，Pirten GPT 组仍共享 32 路，Gemini 另计。

- `unchanged` 表示代码相同；`rejected` 表示拒绝切换，旧代继续服务。只支持兼容的数据面更新，CLI、监听器、加载器或共享状态契约变化需要维护重启。
- `pool-gate reload --rollback` 只回退上一代代码一次。配置、额度和会话状态不倒退；磁盘上的包仍需另行修正，否则下次启动会读到它。`SIGHUP` 仍只重读配置。
- 控制入口是同用户私有 Unix 套接字，不在代理端口提供管理接口。这是进程内切换，不隔离恶意代码、同步阻塞或进程崩溃。操作限制见[部署说明](docs/systemd.md#代码升级与回滚)。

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
- 可选上游能力字段：
  - `protocol`: `"openai-chat"`（默认，转发 `/v1/chat/completions`）、`"openai-responses"`（上游只开放 `/v1/responses` 时，网关把 Chat 请求翻译为 Responses 请求，将响应和 SSE 事件翻译回 Chat 格式）或 `"gemini"`（上游只提供 Gemini `/v1beta/models/<id>:generateContent` / `:streamGenerateContent` 时，网关把 Chat 请求翻译为 Gemini，响应和 SSE 转回 Chat 格式，`thoughtSignature` 经 `reasoning_details` 往返保留；同时保留原生 `/v1beta` 透传）。Gemini 组自动关闭 `/key/info`（显式 `key_info: true` 会被拒绝）；出站使用该 key 替换 `x-goog-api-key`，移除入站 Cookie、`x-api-key`、`Authorization`，且不转发客户端查询串中的 key。对 `https://api.pirten.com` 的 Gemini 上游，出站 `User-Agent` 缺省或不是 `opencode/` 指纹时由网关补成 OpenCode 兼容值（配置 `headers.User-Agent` 可显式覆盖），所以 Pi / Pi Hub 可直接经本地网关调用，不需要安装 OpenCode；会话绑定用 `session_header: "x-session-affinity"`，与 Pi 的 `sendSessionAffinityHeaders: true` 一致。
  - `models`: 该上游支持的模型 id 白名单；请求里的 `model` 只会路由到包含它的上游（缺省/空数组接受任意模型，旧行为）。
  - `workspace_policy`: 可选，按工作目录限定该端点的候选资格，见[工作仓选路](#工作仓选路)。
  - `key_info`: 默认 `true`；上游没有 `/key/info` 额度接口时设 `false`，跳过额度拉取。
  - `local_budget`: 设为 `true` 时须配合 `key_info: false`，改用[本地额度与并发视图](#本地额度与并发视图)。官方 Pirten 源且 `key_info: false` 时默认开启，无需改现有配置；可设 `false` 关闭。其他端点默认不开启。
  - `concurrency_only_limit`: 正整数，整组（所有 key 和模型合计）的在途请求上限。`https://api.pirten.com` 且 `key_info: false` 时，GPT 组默认 **32**，Gemini 组按[独立评分](#pirten-会话与-gemini-分档)默认 **1** 或 **2**，可显式改值或用 `false` 关闭预设。其他上游默认不启用。该模式强制单请求 `same_key`，不统计 RPM，不因非预算类 429、5xx、断流或连接错误冷却整把 key 或熔断端点。仅当前请求按上游 `Retry-After`（缺失时 2/4/8/16/30 秒）有限退避；鉴权、付费、预算和禁止重放的错误照常处理。配置了 `keys[].max_parallel` 时保留并按单 key 上限准入/排队。
  - `retry_policy`: 默认 `"rotate"`（轮换 key 和端点）；`"same_key"` 将**本次请求**固定到首次选中的该端点和 key。502 等 5xx、连接错误、响应提交前的断流及短时 RPM 限流退避后原样重传。若同一把 key 上的并发失败延长了冷却，重试会等到冷却结束再检查，不占并发槽、不消耗 RPM 或尝试次数。每个请求的退避和补等累计最多 60 秒；若剩余时间不足以等满冷却或 `Retry-After`，直接返回最后的错误，不提前重发，也不改写成全池 429。原 key 或端点变更、停用、额度耗尽、本地 RPM 窗口或并发已满时停止；鉴权、付费、请求级拒绝不重放。新请求独立选路。
  - `key_binding` / `session_header`: 默认 `key_binding: "rotate"`（按剩余额度逐请求选 key）。设为 `"session"` 后，网关按 `session_header`（默认 `x-session-affinity`）里的会话 id **把同一个 Pi 会话固定到一把 key**：同一会话内的后续轮次、工具续答、切换模型（同上游组）都沿用原 key；新会话按「已有绑定数 / `max_parallel`」分摊到可用 key（未设上限的 key 按绑定数平摊）。**只有首次请求成功后才落盘绑定**到 `~/.local/state/pool-signal/session-keys.json`（`POOL_SIGNAL_SESSION_KEYS` 可覆盖），网关重启/热重载后同一 session id 仍用原 key；首次请求失败不会占用绑定，但该次请求内仍固定原 key、不跨账号重放（上游明确拒绝时把错误交还调用方）。下一次请求（例如调用方重试）作为未绑定会话按可用 key 重新选路，成功后绑定到实际成功的 key。已绑定的 key 不可用（额度耗尽、冷却、限流、并发满、停用）时返回 429/原错误，绝不自动切到另一账号；绑定路由的单请求重试也不换号。上游启用此模式时，缺少或非法会话头的请求直接 400 `session_header_required`，不会落到上游。注意：会话 id 必须由客户端发送——Pi 可在 `models.json` 的 provider `compat` 开启 `sendSessionAffinityHeaders: true`（`sessionAffinityFormat: "openai"`）让 Pi 自动带 `x-session-affinity`；`session_handoff` / `subagent` 会开新的 Pi 会话（新 session id），因此按新会话独立绑定，不继承旧会话的 key。
  - `headers`: 转发到该上游时附加/覆盖的请求头（例如 `X-Project`）；默认透传客户端的 `User-Agent`。
  - **迁移**：`probe_before_content` 内容探测已退役。未配置或显式 `false` 不受影响；`true` 在启动或重载时拒绝，不会静默改成直发。依赖预探测的用户请保留 0.9.3。确认允许直接发送后移除此项；如需限制单次请求不换账号，同时选用 `retry_policy: "same_key"`。`health_check` 只测可达性，不验证账号或额度。
Pirten Gemini 配置示例（先 `pool-gate keys add pirten-gemini --upstream pirten-gemini` 录入**该分组**的 key）：

```json
{
  "upstreams": [{ "name": "pirten-gemini", "url": "https://api.pirten.com/v1beta", "protocol": "gemini", "models": ["gemini-4-neon-high"], "maxContextTokens": 1000000, "maxConversationTurns": 140, "key_binding": "session", "session_header": "x-session-affinity" }],
  "keys": [{ "name": "pirten-gemini", "value": "keyring:pool-gate/pirten-gemini", "upstream": "pirten-gemini" }]
}
```

Pi 直接复用与 GPT 相同的本地 `custom.ustc-pool` provider（`~/.pi/agent/models.json` 的 `models` 数组加入，无需另起 agent 或安装 OpenCode）：

```json
{
  "id": "gemini-4-neon-high", "name": "gemini-4-neon-high (pool)",
  "input": ["text"], "reasoning": true,
  "contextWindow": 1000000, "maxTokens": 65536,
  "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 }
}
```

- 旧 `upstream` 字段继续兼容，等价于单元素 `default` 组；`upstreams` 存在时优先使用后者。
- key 的 `upstream` 或 `group` 字段指定它归属的端点组（两者等价，`upstream` 优先）；未指定时落到默认上游（名为 `default` 的条目，否则第一个）。
- key 的 `max_parallel`（正整数，可选）显式限制单把 key 的在途请求数，优先于 `/key/info`，并在仅并发模式保留。达上限的 key 不再接收新会话；`concurrency_only_limit` 组内绑定会话与新会话会排队等待自己的 key/任一可用 key 释放。
- `value` 支持 `$ENV` / `${ENV}` 引用；配置加载时展开。
- `keys` 命令修改后向网关 pid 发 `SIGHUP` 热重载；手动编辑文件后发 `kill -HUP $(...)` 即可。热重载是细粒度的：网关对比新旧配置，只重建发生变化的 upstream/key，只刷新受影响 key 的额度，未变更上游的健康状态、探测节流与未变更 key 的冷却/额度/inflight/运行期停用状态全部保留，不重启进程、不打断其他上游的在途请求。未变更上游复用原对象（配置代际身份），旧代上游的在途探测/请求结果不会写入已替换或已移除的新配置。
- `max_attempts` 默认 6（含首次请求的总尝试次数；`same_key` 即使只有一把 key 也能重试）。
- `timeout_s`（默认 1200 秒）：单次上游尝试的 socket 静默超时，覆盖**等待响应头**阶段，也贯穿响应体读取（与首块/静默计时同时生效，先到者触发）。它是连续无数据上限，不是端到端总耗时上限；慢速滴流会刷新 socket 计时。
- `first_byte_timeout_s`（默认 120 秒，0 = 关闭）：**收到上游响应头之后**，流式响应首块数据的等待上限（不包含等响应头时间）。仅在未提交且可确认重放安全时按策略重试，参见下方流结算。
- `stream_idle_timeout_s`（默认 300 秒，0 = 关闭）：收到响应头后，响应体（流式首块之后及非流式整包缓冲）连续无数据的静默超时；开始向客户端透传后继续按块重置。超时按断流处理（未提交且安全时可重试，已提交则终止）。

**超时口径（分层，无端到端硬上限）**：一次请求没有单个字段定义的端到端硬截止时间。等待上游响应头受 `timeout_s` 的 socket 静默超时约束；收到头后流式首块另计 `first_byte_timeout_s`；响应体再受 `stream_idle_timeout_s` 约束。`same_key` / 会话绑定请求的计划退避与补等另计，累计最多 60 秒且**不含**上游处理时间。进程关闭时的 `gateway.close(graceMs)`（默认 1000ms）或 CLI `POOL_SIGNAL_SHUTDOWN_GRACE_MS`（默认 300ms，另有 `grace+1s` 硬退出）只用于退出收尾，不计入请求预算，超过宽限会强制断开在途连接。重试安全门槛不随超时口径变化。
- schema 严格校验：`version` 仅支持 `1`（缺省兼容旧文件）；上述字段之外的未知字段（含 `keys[]` 项、`upstreams[]` 项、`health_check` 子字段）加载即报错。

路径与环境变量：

| 项 | 默认路径 | 环境变量 |
| --- | --- | --- |
| key 配置（0600） | `~/.config/pool-signal/keys.json` | `POOL_SIGNAL_CONFIG` |
| 信号契约文件 | `~/.local/state/pool-signal/signal.json` | `POOL_SIGNAL_STATE_DIR` |
| 12h 桶缓存 | `~/.cache/pool-signal/buckets.json` | `POOL_SIGNAL_CACHE` |
| 会话→key 绑定 | `~/.local/state/pool-signal/session-keys.json` | `POOL_SIGNAL_SESSION_KEYS` |
| 会话用量（0600） | `~/.local/state/pool-signal/session-usage.json` | `POOL_SIGNAL_SESSION_USAGE` |
| pid | `~/.local/state/pool-signal/gateway.pid` | `POOL_SIGNAL_STATE_DIR` |
| 代码控制套接字 | `~/.local/state/pool-signal/reload/<pid>.sock` | `POOL_SIGNAL_STATE_DIR` |
| 监听地址覆盖 | 配置内 `listen` | `POOL_SIGNAL_LISTEN` |
| 关闭时在途连接宽限 | 300ms | `POOL_SIGNAL_SHUTDOWN_GRACE_MS` |

## 本地额度与并发视图

`pool-gate budget --group pirten` 只读本机网关；不带 `--group` 时，常规上游仍查各自的额度窗口。只筛选本地组时不解析 keyring 或环境变量中的 key，不调用 Pirten 的 API 或计费网页。组名不同请替换成配置里的 `name`。

- **额度状态**：上游明确拒绝每日免费额度时显示“已耗尽”、原因和预计恢复时间（北京时间次日零点）。普通并发满不算日免耗尽。“未见耗尽”只表示没有有效的拒绝记录，不代表还有余额，也不推算累计计费。
- **在途/上限**：这把 key 当前占用的请求槽数与 `max_parallel`（未设为 `-`）。组并发与排队另列。**活跃会话**按在途请求的会话 ID 去重，包括正在进行的首请求，不含排队、退避。**已绑会话**是已提交的绑定总数，含历史会话，不是并发。会话列需要 `key_binding: "session"`，不输出会话 ID。
- 优先取回环 `/pool/status`，失败时标注本地快照及采样时间。只使用最近 90 秒且不早于配置修改的同组同名信号；缺失的实时数据为 `?`，不会显示成零。旧网关或离线时可从本地绑定文件统计已绑数。
- `--json` 沿用每把 key 一项的数组。未确认额度仍为 `quota_state: "unknown"`；每日免费额度耗尽时 `quota_reason: "daily_free_quota"`，`exhausted_until` 为带时区的时间。本地组另有 `source`（`live` / `snapshot` / `unavailable`）、`sampled_at`、`inflight`、`max_parallel`、`active_sessions`、`bound_sessions`、`group_inflight`、`concurrency_limit`、`queued`，未知或不适用为 `null`。

## Pirten 会话与 Gemini 分档

| 会话组 | 输入窗口（Pi 的 `contextWindow` 和网关的 `maxContextTokens`） | 助手回复（`maxConversationTurns`） | 模型调用 |
|---|---:|---:|---:|
| GPT（Astra / Sol） | 250000 | 100 | 100 |
| Gemini | 1000000 | 140 | 140 |

- 两组分别配置 `key_binding: "session"` 和会话头。网关按上游组与会话 ID 计数，首次出站、失败、内部重试各占一次调用，正常完成计一轮；排队、本地预检拒绝和并行工具不另计。官方源自动启用；旧配置不能放宽表中上限。`session_limits: {"maxTurns":100,"maxCalls":100}` 可收紧或在其它绑定端点启用。到限本地返回 400 `conversation_limit`。计数文件只含最近 5000 个会话的组、ID、次数和时间，不存正文；旧会话用本地历史回复数作下界，不能补齐过去的重试，真实额度以上游为准。
- Pi Auto 默认在任一项达到 85% 时提醒交接：GPT 212,500 tokens、85 轮或 85 次调用；Gemini 850,000 tokens、119 轮或 119 次调用。升级时同步更新 Pi 模型的 `contextWindow`，不要修改输出参数 `maxTokens`。
- Pi Auto 给回环网关发送 `x-pool-context-tokens`（SDK 估算）、`x-pool-prior-turns`（历史有效回复数）。网关不向上游透传，向客户端返回 `x-pool-session-calls` 供提前收尾。没有提示头时仅从 Chat / 原生 Gemini 的历史角色计算轮数下界，不猜 token；本机提示不是身份认证。
- **仅 GPT S/A 档可新开 Gemini**，降档可续聊并保留记录。默认没有评分接口，未知档位由上游核验，不从 GPT 并发或请求成败推断。可对每把 Gemini key 单独配置 `pirten_gemini`，按实际档位填 `gpt_tier`（`S`、`A` 或 `other`），其他档只续已绑定会话。组级 `new_session_allowed: false` 可暂停全部新开。繁忙优先唤醒已绑定会话；新开普通 429 不在网关自动重试，保留 Retry-After，缺省 5 秒。预算拒绝仍按原规则处理。
- 只用切换后的 **Gemini 独立判卷** 更新同一对象：`judged`（已判场数）、`pass_rate` 与 `amount_pass_rate`（0–100 百分数）、`consecutive_losses`（连败）、`hard_violation`（布尔）。起步每把 1 路；已判 ≥3 且场次通过率 ≥90% 升 2 路。连败 ≥2、已判 ≥5 且任一通过率 <85%、硬违规，任一命中优先熔断为 0 路（含续聊）。多把 key 不假定为独立账号，默认整组也限 1 路，有已达标账号时 2 路；显式 `max_parallel` 只能收紧。已核实的数据变化后 SIGHUP；不改 GPT 组或绑定。没有配置评分时不自动升档或推算熔断。

## 工作仓选路

对会录制内容的上游，建议只允许已确认有权提交的个人项目。把下面的字段合并进**该上游**的 `upstreams[]` 条目，不要替换整个配置。示例允许个人目录，但排除包含第三方代码、GPL 系代码或大量仿凭据样本的子仓：

```json
{
  "workspace_policy": {
    "allow": ["/work/personal"],
    "deny": ["/work/personal/vendor", "/work/personal/gpl-forks", "/work/personal/auth-fixtures"]
  }
}
```

- `allow`、`deny` 至少一项，每项为非空 POSIX 绝对目录数组。包含根目录本身和子目录，`/work/app` 不匹配 `/work/app-old`。拒绝优先。只设 `deny` 时，其余**已知**工作目录都可用；未配置策略的端点不受限。修改后用 SIGHUP 重读配置。
- 每个请求独立判断。网关从 Chat / Responses 的 system、developer 消息或 `instructions` 读取 Pi 的 `<cwd>` 段，不采信用户消息、工具输出或 `metadata`。其他客户端可发 `X-Pool-Workspace: <encodeURIComponent(cwd)>`。该头仅供网关使用，始终从转发头中移除；原正文（含已有的工作目录）不改写。缺失、无效或多处声明冲突时，排除所有设了策略的端点。审计、信号、会话绑定和错误不记目录。
- 先按请求模型和目录过滤，再轮询、排队和选 key。新会话只有在其他已配置且允许该目录的上游支持**原模型**时才可走该组。所有支持该模型的上游均被排除，或原会话绑定被排除时，本地返回 HTTP 400，`x-pool-error` 和 `error.code` 为 `workspace_restricted`；不改模型、不换账号重放。请核实目录和项目授权，再显式选择合规的模型新开会话。策略不会撤回已发出的内容。
- 这是可信本机客户端的误投保护，不是身份认证、许可扫描或脱敏。只按声明路径做词法规范化，不读磁盘、不解析软链；独立 worktree、路径别名需分别配置。从父目录启动后跨仓读文件不会改变工作目录；请在正确的仓内开会话。凭据检查仍需单独启用。

## 请求保护（显式启用）

顶层 `credentialGuard: true` 对所有候选生效；每个 `upstreams[]` 可单独声明 `inputModalities`（非空数组，取值 text/image/audio/file）、正整数 `maxContextTokens` 和 `maxConversationTurns`。旧配置默认不启用本地准入。只允许文本的目标示例（合入原配置，保留现有路由和认证）：

~~~json
{
  "credentialGuard": true,
  "upstreams": [{ "name": "primary", "url": "https://api.example.org", "inputModalities": ["text"], "maxContextTokens": 250000, "maxConversationTurns": 100 }]
}
~~~

内置 Pool 选中目标后同步预检，允许才占用。每次尝试核对原始 JSON、transformRequest 结果和实际出站 JSON。受保护路由无法检查、含不支持的结构化媒体、转换会丢失内容时拒绝，不删图代发。凭据判据检查正文的已知值和高置信结构，不检查网关认证头，也不能证明安全。编程接口可注入同步 credentialDetector(value, { location }) 补充检测；可信计量由 contextTokenCounter(payload, stage) 和 conversationTurnCounter(payload, stage) 提供（stage 为 original/transformed/outbound）。CLI 不内置分词器；另见[本机计量提示与会话计数](#pirten-会话与-gemini-分档)。旧第三方 GatewayPool 应在占用前实现 acquireRoute 的同步 preflight 回调，未实现时仅能在占用后、发送前复检。

上游在 HTTP 或 SSE 错误字段明确返回 `This session has reached its limit of … turns.` 时，按 `conversation_limit` 结束请求，不重试、不惩罚 key。请核对已完成的工作，在新会话继续。工具调用数不是会话轮数。

本地拒绝 HTTP 400 + x-pool-error 和 error.code，网关到上游为零次。明确的上游凭据拦截（包括 HTTP、2xx 内嵌错误及 SSE 错误）优先于自定义重试，终因为 `credential_risk`，不轮换、不惩罚池、不回显原错误或 `Retry-After`。客户端应先复核输入、工具参数和结果，排除风险并核实副作用后再决定是否发起新请求，不应原样重发。已提交后使用协议错误或中断，不补写头。其它 pool-error v1 终因包括 unsupported_modality、context_limit、conversation_limit、content_refusal、stream_interrupted、request_cancelled、upstream_unavailable。不要把断流当作已完成或可安全重放；客户端 SDK 的重试独立于本服务。

可选顶层 audit: true 或 { enabled: true, maxEntries: 256, ttlMs: 86400000 }。只在服务进程内存中保存内置 POST 反代的一条结算记录，默认关闭，最多 256 条、24 小时，读写时淘汰。通过 gateway.auditSnapshot() 取副本，无 HTTP 接口。模型只记配置列表序号，未知模型和未计量用量为 null；不保存请求正文、身份、工具参数或错误原文。

## HTTP 面

| 方法与路径 | 行为 |
| --- | --- |
| `POST /v1/*` | 转发到同协议上游 `/v1/*`；Chat 请求可被翻译到 `protocol: "openai-responses"` 或 `"gemini"` 上游并转回 Chat（SSE 流式），失败按端点策略重试 |
| `POST /v1beta/models/<id>:generateContent` / `:streamGenerateContent` | 原生 Gemini 透传；只路由 `protocol: "gemini"` 且模型匹配的上游。流检查最终 `finishReason`、工具调用与错误帧，不把 `[DONE]` 当作 Gemini 必需终帧 |
| `GET /v1/models` | 返回配置里的 `models` |
| `GET /v1beta/models` | 返回 Gemini 端点配置的模型名 |
| `GET /healthz` | `{"ok":true,"service":"pool-gate"}` |
| `GET /pool/status` / `GET /pool/signal` | 当前 `pool-signal/1` 信号 |

仅并发模式下，组内满载的首次请求和重试都排队，释放槽位后按顺序重新检查路由（Pirten Gemini 续聊优先）；排队不占槽、不计重试次数或 60 秒退避预算，客户端断开即出队。每组最多排队 256 个请求，队满时新请求返回 503，已有失败的重试保留最后错误。`/pool/status` 的 `signal.upstream.groups[组名]` 中可看 `inflight`、`concurrency_limit` 和 `queued`。

无可选路由时返回 `429` + `Retry-After` + `x-pool-state`，JSON 错误 `type: "pool_unavailable"`。状态与等待时间只统计支持所请求模型的上游，`/pool/status` 仍是全池视图。

## 调度口径

- 启动时和每 60s 按 key 所属上游拉取 `/key/info`，解析 3h/12h/24h 额度桶。`budget` 按组报告 `quota_state` 和 `exhausted_until`；任一窗口或上游预算拒绝即可判为耗尽。只有 12h 桶时按 CST 当天拼接估算（`~`），USTC 的日上限缺失时按 100 展示；估算不是用户级实耗，不参与调度。已确认耗尽但没有确切日实耗时显示 `?/100.0`，JSON 将估算单列为 `estimated_spend`。
- 对用户级 `ExceededBudget`，只提取已用金额和上限，不保存用户标识和错误原文。`budget` 与网关快速重启时会读取最近 90 秒且不早于配置修改的信号快照，沿用未过期的预算拒绝，不恢复临时冷却或并发计数。
- 选上游：在健康端点中按 `weight` 加权轮询；选中的端点再按 key 组挑 key。
- 选 key：可用 key 中剩余比例最大者；平手看 inflight 最小、最久未用。
- 以下失败矩阵和断流说明使用默认 `rotate` 策略，`same_key` 的重试范围和例外见上文：
  - **凭证问题**（`credential: true`，冷却/停用 key 并轮换）：
    - `429` 明确提示 `Your rolling allowance is too low` → 只暂停该 key，返回上游拒绝，不在本次请求换号或重试。按有效的 `Retry-After` 等待，缺失时本地暂停 5 分钟；这不是审核完成时间，也不假定零点恢复。可在 `/pool/status` 查看 `quota_reason: "rolling_allowance"` 和 `exhausted_until`。
    - `422` 含预算文本 / `429` 其他额度文本（含 `daily free quota` 等每日免费额度） → 该 key 标 exhausted 到 reset（无 reset 时按 12h/24h 桶或 CST 次日零点兜底）。
    - `429` RPM 文本 → 按 `Retry-After` 或 2s 短冷却，上限 60s。
    - `401/403` 鉴权失败 → 本进程内停用该 key；明确的客户端限制或内容拒绝除外。错误字段明确指向账号未签协议、失活或停用时，优先于通用 `permission_error` 判为 `account_inactive`。当前内容请求不换号；未绑定的后续请求避开它；此前已成功绑定该账号的会话收到本地 403 而非反复 429。恢复账号后可显式 disable 再 enable，单纯重读相同配置不清除隔离。
    - `402` → 该 key 冷却 30 分钟（`payment`）。
    - `5xx` / 连接断开 → 该 key 指数短冷却（2/4/8/16/30s），同时把该上游端点标为不可用，按指数退避（2/4/8/16/32/60s）恢复，请求自动转移到其他健康端点。
  - **请求问题**（`requestScoped: true`，原样返回，不冷却健康 key、不轮换 key、不切换上游、不标记上游不可用）：
    - `400`（`invalid_request`）、`404`/`410`（模型下架）、`413`（`payload_too_large`）、`422` 非额度（`unprocessable_entity`）、`400/413/422` 且含 context-too-large 文本（`context_too_large`）等语义均保留上游响应。
    - 上游明确拒绝内容（例如错误码 `content_policy_violation` 或 `content_filter`）归类为 `content_refusal`，不再重放。HTTP 错误保留原状态和响应体；2xx 内嵌拒绝在 Chat SSE 中返回错误事件，原生 Responses SSE 保留原事件，JSON 返回 400。尚未发送响应头时附带 `x-pool-error: content_refusal`。
- **流结算**：SSE 按事件跨块检查；正常 incomplete 与无终帧 EOF 分开处理。已提交、尾帧无法判定、明确拒绝或出现可能已执行的工具时不重放。开启 `stream_buffer` 且本次请求已固定 key 时，完整事件之间无终帧 EOF 可在原 key 上有限重试。仅内置 Chat → Responses 桥、无响应钩子、只声明客户端函数且返回的调用与声明匹配时，整包尚未交付的函数提议也可随失败缓冲丢弃重试；不适用于原生工具或托管工具。内置 SSE 管线在已提交工具增量后遇到断流，会在完整帧边界发 `stream_interrupted` 错误事件，不补成功终帧；无法保证边界时断开连接。`stream_buffer` 默认关闭；开启时最多缓冲 64 MiB，溢出后继续按帧检查，不退化为原始字节直通。JSON 需要完整检查（正常响应 64 MiB、错误响应 1 MiB），超限时拒绝而非透传未检查的前缀。已取消的请求不再尝试。
- 全不可用 → `429` + `Retry-After` + `x-pool-state`。
- 只监听回环；日志不含 key 明文。可在源码仓启用[异常复核](docs/triage.md)：只保存有限词表的错误线索、协议状态和计数，独立脚本按类型生成任务板草稿，派发另行启用。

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
- 不缓存对话或改写模型；审计只在显式启用时保存有界计数。
