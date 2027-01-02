# 架构与契约

## 设计目标

1. **运行时尽可能小**：零运行时依赖、无构建步骤，源码就是 `.ts`，Node 内置擦类型直接跑；npm 包只含 `bin/`、`src/`、模板和文档。
2. **调度逻辑可测可换**：所有决策（解析、选 key、失败分类、冷却/截止时间、信号聚合）都是纯函数，时间由 `nowMs` 注入，不读文件/网络/时钟。
3. **IO 薄外壳**：状态与刷新、HTTP 反代、配置、上游请求和本机控制面与纯函数内核分离。
4. **契约稳定**：`pool-signal/1` 是 pi 扩展等消费者的只读契约；命名与路径保持 `pool-signal` 兼容。

## 请求与会话隔离

- 以一次 HTTP 请求为调度单位。按配置的模型名、请求协议（OpenAI `/v1/*` 或原生 Gemini `/v1beta/*`）和[工作目录策略](../README.md#工作仓选路)过滤上游；原生 Gemini 不会因 OpenAI 通配组串路，OpenAI Chat 可桥接到 Responses / Gemini 协议上游；不按客户端、会话 ID、轮次、工具次数或对话内容打分。协议桥仅转换格式，不追加会话指令。
- 可选 `upstreams[].key_binding: "session"` 按请求头的 Pi 会话 id（`session_header`，默认 `x-session-affinity`）把同一会话固定到同组的一把 key：会话内跨 HTTP 请求、跨模型（同上游组）都一致；**首个请求成功后才**把分配持久化在 `session-keys.json`，进程重启后同一 session id 仍用原 key；首次请求失败不落盘绑定，但该次请求内仍固定原 key、不跨账号重放，下一次请求作为未绑定会话重新选 key 并在成功后绑定。已绑定 key 不可用时直接不可路由（429 或保留原错误），不切换账号重放；缺少或非法会话头时返回 400 `session_header_required`。它只认会话 id，不跨会话继承：`session_handoff` / `subagent` / fork 新会话各自独立绑定；未配置该模式的上游保持逐请求轮换。
- 只从上游错误的 `type/code/reason/message/detail` 字段或纯文本错误判断拒绝；不扫描回显的 `messages/input/metadata`。明确拒绝时不重放；没有明确错误的传输故障按下方矩阵处理，已向客户端发送数据后不重试。
- `x-pool-error` 描述当前请求，`pool-signal/1` 描述资源池。两者都不是 GPT 会话质量判断，不触发续做或交接。技能、读数和执行插件的分工见 [README](../README.md#与-pi-的职责边界)。

## 文件布局

| 文件 | 职责 |
| --- | --- |
| `src/core.ts` | 纯函数内核：`parseBuckets` / `normalizeInfo` / `derive24h` / `classifyResponse` / `pickKey` / `blockReason` / `nextRetryAfter` / `computeSignal` / 失败处理纯计算 |
| `src/policy.ts` | `SchedulerPolicy` 接口、`DEFAULT_POLICY`、`resolvePolicy(overrides)` |
| `src/api.ts` | 包根公开导出（core + policy + Pool + createGatewayServer） |
| `src/pool.ts` | 每 key 可变状态、`/key/info` 刷新循环、失败状态落盘、信号文件原子写 |
| `src/server.ts` | `node:http` 反代、SSE 流式透传、失败轮换、429 汇总；只依赖窄接口 `GatewayPool`（`acquireKey`/`acquireRoute`/`noteFailure`/`computeSignal` 等），并提供可选请求生命周期钩子 `routes`/`onRequest`/`transformRequest`/`transformResponse`（不传时行为不变） |
| `src/responses.ts` | Chat Completions 与 Responses 请求、JSON 和已检查事件的格式转换 |
| `src/gemini.ts` | Chat Completions 与 Gemini generateContent 请求、JSON 和已检查 SSE 事件的格式转换；`thoughtSignature` 经 `reasoning_details` 往返；原生 Gemini 透传不经过此转换 |
| `src/workspace.ts` | 解析本机客户端工作目录、校验上游目录名单并匹配；不查询文件系统或缓存路径 |
| `src/request-guard.ts` | 内置反代在占用前检查原始、转换后和出站请求；启用方式及可信计量见 [请求保护](../README.md#请求保护显式启用) |
| `src/upstream-error.ts` / `src/response-stream.ts` | 统一 SSE 分帧和 JSON 解析，逐帧检查后将事件交给格式转换器或按原帧透传；已提交或存在工具副作用风险时不再重放 |
| `src/incidents.ts` | 可选的错误语义词表、上游组名和有界聚合，不执行任务板命令；见[异常复核](triage.md) |
| `src/audit.ts` | 可选有界内存审计；finish/close 只结算一次，不持有正文 |
| `src/cli.ts` / `src/main.ts` | `serve` / `budget` / `keys` / `signal` / `reload`、SIGHUP 配置热重载 |
| `src/listener.ts` / `src/control.ts` / `src/reload.ts` | 固定 HTTP 监听器、独立 Unix 控制客户端、候选加载与按请求切换 |
| `src/generation.ts` | 可替换的数据面入口、共享状态 ABI 和运行配置兼容性检查 |
| `src/config.ts` / `src/paths.ts` | 路径（环境变量覆盖）、原子 JSON 写、`$ENV` 展开、严格配置 schema 校验（`version`/未知字段报错，旧 `keys.json` 无 version 自动兼容）、配置归一化（兼容旧 `upstream` 与 `upstreams[]`） |
| `src/upstream.ts` | 目标上游 URL/路径前缀解析与直连 `/key/info` 拉取（不走系统代理） |
| `src/upstreams.ts` | 多上游配置归一化、`weight` 加权槽位、被动健康退避纯函数（状态容器在 `Pool`） |
| `bin/` | npm bin 包装器 + TS 擦类型 loader（解决 node_modules 下 `.ts` 被 Node 拒绝的问题） |

## 请求级蓝绿切换

`serve` 在每次 HTTP request 事件读取一次活动处理器，不把代码代绑定到 TCP 连接。`createGatewayServer(pool, options)` 的编程接口仍使用固定处理器，不会自动开启控制套接字。

1. 固定外壳按文件名与内容分别标识外壳和数据面。仅从启动时的安装根目录取快照，不接收调用者指定的路径。为每个新版本在私有临时目录导入整张静态模块图，避免只更新入口而命中旧子依赖缓存。导入后删除目录，所以数据面仅使用 `src/` 平铺的静态相对导入和 Node 内置模块，不能依赖延迟读源码、模块顶层副作用或动态导入。
2. 候选在运行状态的独立副本上验证 ABI、已展开配置与归一化路由，私有探针只请求 `GET /healthz` 和 `GET /pool/status`。不发模型请求，不重新查 keyring 或取额度。提交前复查源快照和配置对象身份；检查期间配置发生切换或服务正在关闭时放弃候选。
3. 在同一事件循环回合，用新代接手后台定时器，接入实时 `PoolState` 并替换处理器引用。**不把探针副本写回**，检查期间完成的释放、绑定和额度结算不会丢失。旧代不再启动周期任务，不调用会终止排队的 `stop()`。旧请求仍用自身代码和原始 key / upstream 对象结算，所有代共享同一组队列、槽位、会话索引、刷新与探测状态。配置 SIGHUP 独立生效，仍按配置对象身份隔离旧写入。
4. 回滚只保留上一份已通过检查的模块，在当前状态上重新检查、切换，不恢复池快照。修改共享状态布局、队列/结算语义或跨代方法契约而不能双向兼容时，必须提升 `GENERATION_ABI` 并安排维护重启。部署与边界见[升级说明](systemd.md#代码升级与回滚)。

## 数据流

```
各目标上游 /key/info ──(每 60s/Pool.refreshAll，按 key 组解析 URL)──> normalizeInfo(纯)
                                                                    │
HTTP POST /v1/* ──> Pool.acquireRoute ──> 加权轮询 + 被动健康选端点 ──> policy.pickKey(纯) 选该组 key ──> 上游请求
                         │                                                                                │
                         │                                      成功：透传流；失败：classifyResponse(纯)
                         │                                                                                │
                         └──── noteFailure + markUpstreamFailure/Success（根据纯计算结果落状态）<─────────┘
                                                                    │
                                                   computeSignal(纯) ──> signal.json / /pool/status
```

- `Pool` 的 key 状态（额度桶、冷却、exhausted、inflight、rpm 窗口）、key→上游组映射、端点健康状态在进程内存中维护；12h 桶缓存写 `buckets.json` 用于 24h 估算。
- `server.ts` 通过 `GatewayServerOptions` 提供请求生命周期挂载点：`onRequest` 进入时、`routes` 在自定义路由匹配时、`transformRequest` 在代理 POST 转发前改写请求体、`transformResponse` 在上游 2xx 响应流透传前改写响应流；均只作为可选接入点，不改变核心纯函数与 Pool 状态机。
- 多上游配置：`upstreams: [{ name, url, weight?, health_check?, models?, protocol?, key_info?, local_budget?, activity_window_s?, concurrency_only_limit?, retry_policy?, key_binding?, session_header?, headers?, stream_buffer? }]`；旧 `upstream` 字段归一化为单元素 `default` 组。key 的 `upstream`/`group` 字段指定所属组，未指定落入默认上游；非 Pirten 的 `keys[].max_parallel`（正整数）显式限制单 key 并发，优先于 `/key/info` 并在仅并发模式保留；转发与 `/key/info` 刷新都按目标端点解析 URL。
- 会话绑定：`key_binding: "session"` 的上游在选路前先按 `(upstream, session id)` 查找持久化绑定；已绑定的会话只尝试原 key（不可用即返回空，绝不换 key/上游）。Pirten 新会话按在途数、活跃绑定数、上次使用时间升序分摊，其他上游按「已有绑定数 / `max_parallel`」分摊（未设上限按绑定数），并在请求成功后才落盘，因此失败的首请求不占用绑定，成功后的同一会话始终一把。绑定路由在请求内等价于强制 `same_key`；`computeSignal`/`nextRetryAfter` 按请求模型和会话头也只统计该会话绑定的 key，避免另一把健康 key 造成误报可用。
- 不用模型请求测试候选账号，也不靠探测结果提前绑定会话。旧配置的处理见[迁移说明](../README.md#配置)。
- 加权轮询把端点按 `weight` 展开为槽位并按计数器轮转；网络错误/5xx 将该端点标为不可用（指数退避 2/4/8/16/32/60s，到点后半开重试，成功清零）；应用层 4xx 不切换上游。`core.ts` 纯函数仍不感知上游，端点选择与健康转移都在 `upstreams.ts` / `Pool` 层。
- 主动健康探测：配置了 `health_check` 的端点由 `Pool.startBackground()` 的 1s 定时器调用 `probeUpstreamsOnce()`，按各端点 `interval_s` 节流、首轮立即探测；`probeUpstreamHealth` 直连端点基础 URL（GET，无鉴权、不走系统代理），<500 响应算可达，5xx/网络错误/超时按失败记录（`markUpstreamFailure` 退避），成功则 `markUpstreamSuccess` 清零恢复；`probeUpstream` 可在 `PoolOptions` 注入替换（测试/自定义探测）。
- 信号每次状态变更写 `signal.json`（原子 rename，0644），后台循环每 5s 刷一次；`signal` 子命令优先 HTTP `/pool/status`，失败回退读文件。

## 纯函数边界

约束写在 `src/core.ts` 顶部：不读时钟、不读文件、不发网络、不打印。

- `parseBuckets(info, nowMs)`：解析上游 3h/12h/24h 桶；reset 已过期的桶 `spend` 归零并标 `stale`，保留 `rawSpend`。
- `mergeBucketCache` / `derive24h`：维护 12h 窗口历史（同一 reset 时刻去重取大值），按 CST 当天拼接估算用户级 24h 花销。
- `normalizeInfo`：依次采用上游 `max_budget` + `spend`、显式 24h 桶、`derive24h`（`derived: true`）。用户级拒绝的实耗（`user_reported: true`）在当天优先于估算。`budget` 与 `serve` 在配置未更新时从最近 90 秒的信号恢复尚未过期的 `exhausted_until`。
- `blockReason(k, nowMs)`：依次判断 disabled / exhausted / budget / cooldown / rpm / parallel。
- `pickKey(keys, nowMs, exclude)`：过滤可用者，按剩余额度比例最大 → inflight 最小 → 最久未用（`lastUsed` 最小）排序取一。
- `classifyFailure(status, bodyText)`：表驱动失败规则，返回 `{ kind, reason, credential, requestScoped }`；`classifyResponse` 返回其 `kind`。`401/403→auth`、`402→payment`、`429` 含预算、滚动额度不足或每日免费额度文本→`budget` 否则 `rpm`、`422` 含预算文本→`budget`、`5xx→upstream` 为凭证/上游问题；`400/404/410/413/422/context-too-large` 等为 `request`（`requestScoped`，原样返回、不冷却健康 key）；上游错误字段表明内容/隐私拒绝时优先归为 `request/content_refusal`（`requestScoped`，不轮换、不惩罚凭据）。`isRequestScopedFailure(kind)` 供外壳判定是否透传。
- `parseRetryAfterSeconds` / `failureCooldownMs` / `resolveBudgetUntil` / `cstNextMidnightMs`：失败后的延迟与 exhaustedUntil 计算，供 `Pool.noteFailure` 使用。
- `trimRpmTimes` / `rpmBlocked`：60s RPM 窗口判断，不修改入参数组。
- `computeSignal(keys, lastRefresh, nowMs, context?)`：输出 `pool-signal/1`。可选 `context`（`{ upstreams, keyGroups, upstreamHealth }`）用于按上游组聚合 `signal.upstream.groups`；不传时保持旧形态（`groups: {}`）。

`src/upstreams.ts`（多上游纯函数，`core.ts` 不感知上游）：

- `normalizeUpstreams(rawUpstreams, legacyUpstream)`：归一化 `upstreams[]`（weight 1..1000、去重、可选 health_check），缺省退回旧 `upstream` 单元素 `default` 组。
- `weightedSlots(upstreams)`：按权重展开加权轮询槽位。
- `isUpstreamAvailable` / `markUpstreamFailure` / `markUpstreamSuccess` / `upstreamBackoffMs`：被动健康退避（2/4/8/16/32/60s；到点后半开恢复，成功清零）。

## 失败矩阵

下表为默认 `rotate`。`retry_policy: "same_key"` 或会话绑定的请求固定到首次选中的 key 和端点，仅对响应提交前可安全重放的 `upstream`、短时 `rpm` 退避重试，失败保留最后错误。

- 每次重发前重新选取原路由并预检。若并发失败延长了临时冷却，且没有其他阻塞，`acquireRoute` 通过 `onPinnedBlocked` 同步报告剩余冷却时间，网关补等后再检查。原路由已变更、存在其他限制或未报告原因时停止。普通模式的首次选路不排队。
- 每请求的计划退避（含 `Retry-After`）和补等共用 60 秒，不算上游处理时间。剩余时间不足则停止，不截短等待。等待不占并发槽、不计 RPM 和 `max_attempts`，客户端断开即取消。

**仅并发模式**（非 Pirten 且 `upstreams[].concurrency_only_limit` 为正整数）：强制 `same_key`，整组共享槽位，忽略 `/key/info` 的 RPM 和单 key 并发字段，但保留预算和显式 `keys[].max_parallel`。内置 HTTP 网关在有合格候选且组已满、或所有可用 key 达到单 key `max_parallel` 上限时通过 `acquireRoute` 的 `queue` 回调等候；绑定的会话只等自己的 key 槽位，首次和重试均在唤醒后重新选路、预检，再同步占槽。没有 `queue` 的同步调用满载时返回 `null`。按组名记账，换 key 后旧在途请求仍占槽直到结算。每组队列上限 256，取消和关闭时移除等待者，排队不计入重试预算。

该模式将通用分类 `rpm` 视为并发繁忙（`concurrency`），与 `upstream` 一样仅结算槽位，不更新共享冷却、失败计数或被动健康。能安全重放时按上游明确的 `Retry-After` 等待，否则用当前请求的尝试次数计算退避（2/4/8/16/30 秒）；仍受次数和 60 秒预算约束。主动健康探测独立。预算、支付、鉴权及终止错误的处理不变。

| 上游结果 | 分类（reason） | 状态变化 | 是否换 key |
| --- | --- | --- | --- |
| 本地受保护请求预检失败 | `credential_risk` / `unsupported_modality` / 可信计量超限 / 无法检查 | 不占用、不消耗 RPM、不发往上游 | 否 |
| 上游错误明确命中疑似凭据 | `credential_risk`（requestScoped） | 比通用内容拒绝和自定义分类优先，仅返回固定安全错误，不惩罚池 | 否 |
| `422` 含预算关键词 | `budget`（budget） | 刷新 key 额度后 `exhaustedUntil = max(..., reset 兜底)` | 是 |
| `429` + 预算/每日免费额度关键词 | `budget`（budget） | 同上 | 是（默认 rotate；`same_key`/会话绑定请求不换） |
| `429` + `Your rolling allowance is too low` | `budget`（rolling_allowance） | 暂停该 key 至 `Retry-After`，缺省 5 分钟，保留更晚的已确认额度限制 | 否 |
| `429` + 其他（RPM） | `rpm`（rate_limit） | `cooldownUntil = now + clamp(Retry-After||2s, 1..60s)`，`failCount++` | 是 |
| `401/403` 明确账号失活、未接受协议（含 `permission_error`） | `account_inactive` | 进程内停用，未绑定的新请求避开；绑定会话后续本地 403 | 否，不重放内容 |
| `403` 客户端限制 | `request`（client_not_allowed） | 不冷却或停用 key | 否 |
| `401/403`（非客户端限制或内容拒绝） | `auth`（auth） | 本进程内 `disabled=true` | 是 |
| 任意错误状态 + 内容/隐私拒绝文本，或 2xx 内嵌 SSE/JSON 错误 / Responses failed 命中内容拒绝 | `request`（content_refusal，requestScoped） | 不记失败，不冷却/停用 key，不标记端点不可用；SSE 已开始后仅结束本次流 | 否，单次尝试且不重放给其他 key/上游 |
| `402` | `payment`（payment_required） | key 冷却 30 分钟（`lastError=payment`），`failCount++` | 是 |
| `5xx` / 连接失败/超时 | `upstream`（upstream_error） | key 冷却 `cooldownUntil = now + min(30, 2*2^min(failCount,4))s`；端点标记不可用并指数退避（2/4/8/16/32/60s） | 是（key 与端点均轮换） |
| `422` 其他 | `request`（unprocessable_entity） | 不记失败，不冷却 key，不标记端点不可用 | 否，原样返回且不切换上游 |
| `413` | `request`（payload_too_large） | 同上 | 否 |
| `400/413/422` + context-too-large 文本 | `request`（context_too_large） | 同上 | 否 |
| `404`/`410`（模型下架） | `request`（model_not_found / model_gone / not_found） | 同上 | 否 |
| `400` 其他 | `request`（invalid_request） | 同上 | 否 |
| 其他 `4xx` / 未知 | `request`（client_error）/ `passthrough` | 同上 | 否 |

凭证问题（`auth` / `account_inactive` / `payment` / `budget` / `rpm` / `upstream`，`credential: true`）按上表冷却或停用 key；请求问题（`request` / `passthrough` / `credential_risk`，`requestScoped: true`）不连累健康 key；凭据风险不透传原文。

除滚动额度外，`budget` 的 reset 优先级：已刷新额度桶正在耗尽 → 错误体里出现的 `3h/12h/24h` 对应桶 reset → `h24.reset` → CST 次日零点；若所选时间已过，暂按 `now + 300s` 处理。全不可用且符合条件时返回 `429 + Retry-After + x-pool-state`。

## 流结算

断流与缺终帧不是成功。已发出响应头、终帧、无法安全分类的残片、明确拒绝、取消或工具副作用风险都阻止透明重试。普通未提交传输错误仍走原退避。仅当开启整包缓冲、没有响应钩子且本次请求已固定 key，完整事件之间的 EOF 也可丢弃缓冲后在原路由重试。内置 Chat → Responses 桥若请求只声明客户端函数、上游函数项目名与声明一致且参数增量可匹配项目 ID，未交付的函数提议也可安全丢弃；托管工具、混合声明、未知项目和错误事件不享有此例外。截断日志的 `blocked_by` 区分已提交、终帧、工具输出和不确定中断。

## 超时与等待预算（分层契约）

网关没有单一端到端硬截止时间；各阶段独立计时，不能把任一字段当作整次请求的硬上限（`test/timeout-contract.test.mjs` 固定了迟到响应头、迟到首块、慢速滴流、客户端提前断开和关闭宽限的夹具）：

| 阶段 / 预算 | 计费范围 | 起止与重置 | 超时 / 取消结果 |
| --- | --- | --- | --- |
| 等响应头 + 上游 socket 静默 | `timeout_s`（默认 1200s） | 单次尝试的 `ClientRequest.setTimeout`；等待响应头与读取响应体都生效；任意 socket 数据都会刷新，慢速滴流可延长总耗时 | 当前尝试按 `upstream` 失败记账（仅并发模式不触发共享冷却），未提交时按策略轮换/重试 |
| 流式首块 | `first_byte_timeout_s`（默认 120s，0 关闭） | **收到上游响应头后**才开始，到首个 SSE 数据前为止；不包含等待响应头时间 | `first_byte_timeout`：仅在允许重放时按端点策略重试；绑定路由不换 key |
| 响应体静默 | `stream_idle_timeout_s`（默认 300s，0 关闭） | 非流式缓冲从收到响应头起；流式收到首块后按块/读取重置；等待客户端 `drain` 期间暂停计时 | `stream_idle_timeout`：未提交时按流结算规则判断，已提交则终止 |
| 单请求重试等待 | 60s 计划预算（`same_key` / 绑定路由） | 只计计划退避、`Retry-After` 与并发冷却补等；不含网络/上游处理时间和定时器容差 | 剩余不足则不截短、直接返回最后错误；客户端断开立即取消 |
| 关闭清理宽限 | `gateway.close(graceMs)` 默认 1000ms；CLI `POOL_SIGNAL_SHUTDOWN_GRACE_MS` 默认 300ms（硬退出 `grace+1s`） | 从关闭开始计时，先断空闲连接，再给在途连接收尾窗口 | 宽限到点 `closeAllConnections()` 强制断开；不计入任何请求超时预算 |

因此端到端最坏耗时不是 `timeout_s` 或 `first_byte_timeout_s` 中的某一个值：它包含（可能被慢速滴流延长的）响应头等待、`first_byte_timeout_s`、已提交后的流静默、重试计划等待，以及退出时的清理宽限。客户端提前断开不记失败、不重试，并只释放一次并发槽。重试安全门槛（何时可重放）与这套分层计时相互独立。

## `pool-signal/1` 契约

顶层字段：

- `schema`: 固定 `"pool-signal/1"`
- `ts`: 秒级 epoch
- `state`: `healthy | flaky | rpm_throttled | quota_cooldown | upstream_blocked | unknown`
- `severity`: `info | warn | error | critical`
- `confidence`: `authoritative | degraded`
- `summary`: 人读一句话
- `retry`: `{ meaningful, after_s, until, until_in_s, reason }`
- `signal.quota`: `binding`、`pool_pct.{3h,12h,24h}`、`exhausted_keys`、`cooling_keys`、`next_reset_in_s`
- `signal.rpm`: `window_s=60`、`saturated`、`saturated_keys`、`available_keys`
- `signal.upstream`: `groups`、`degraded_groups`、`inflight`。`groups[组名]` 包含 `{ status, healthy, available_keys, enabled_keys, inflight, fail_count, unavailable_until, last_error }`；`status` 为 `healthy | degraded | exhausted | no_keys | unavailable`（`unavailable` 表示端点被动健康退避中，`exhausted` 表示组内启用 key 均不可用）。仅并发组另有 `concurrency_limit`、`queued`，`inflight` 统计整组占槽；满载不等于 key 不健康。`degraded_groups` 列出端点不可用或组内 key 因 upstream 错误冷却的组名；无多上游上下文时保持空 `groups` 与旧 `degraded_groups` 语义。
- `data_sources`: key 数、启用数、刷新年龄
- `keys[]`：每 key 状态摘要（不含 key 明文；`signal --json` CLI 输出会删掉 `keys`）。额度拒绝在 `exhausted_until` 有效期内带 `quota_reason`。绑定组的 `active_sessions` 是在途请求涉及的去重会话数；`bound_sessions` 是已提交的绑定数，启用 `activity_window_s` 时只计今天窗口内和在途的绑定。仅传计数，不传标识。有观察窗口时另记 `last_rate_limit_at`、`last_stream_interruption_at`（Unix 秒，过期为 `null`）。官方 Pirten 未知并发上限，`max_parallel` 为 `null`，不设组限制，不排队，仍执行请求内退避。详见[本地额度与并发视图](../README.md#本地额度与并发视图)。

扩展或替换 `computeSignal` 时，如需兼容服务端 429 判定与现有消费者，建议保留上述同形字段（至少 `schema` / `state` / `severity` / `summary` / `retry` / `signal.rpm.available_keys`）；多上游聚合是增量字段，缺失或未知字段不应破坏旧消费者。
