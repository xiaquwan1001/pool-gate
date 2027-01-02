# Changelog

## 未发布

- 网关错误只报告原因和交付状态，移除缩短历史、另开会话等提示。离线复核按当前空闲状态派发，不再因历史异常的上游组名排除显式指定的审阅模型。

- Pirten 会话按组限制输入、助手轮次和模型调用（含重试）：GPT 250K / 100 / 100，Gemini 1M / 140 / 140。旧配置只能收紧，不能放宽。Gemini 独立按判卷分档和熔断，繁忙优先续聊。

## 0.10.1 — 2027-01-02

- `protocol: "gemini"` 新增 Chat Completions 桥：Pi / Pi Hub 可把 `gemini-4-neon-high` 放进现有 `custom.ustc-pool` provider，与其他池模型一样经 `/v1/chat/completions` 调用；网关翻译请求、非流式响应与 SSE，工具调用和 `thoughtSignature` 通过 `reasoning_details` 往返保留。原生 `/v1beta` 透传继续保留。
- Pirten Gemini 出站由网关自动补 OpenCode 兼容 `User-Agent`（可配置覆盖），不再要求本机安装或运行 OpenCode；会话绑定改与 Pi 一致的 `x-session-affinity`。
- 请求保护可跨 Chat → Gemini 桥检查文本、工具调用/结果和工具声明，确保转换不丢失内容。

## 0.10.0 — 2027-01-01

- **破坏性变更**：移除 `probe_before_content` 模型探测及独立重试路径；只接受未配置或 `false`。如需预探测请停留在 0.9.3，否则请先阅读[迁移说明](README.md#配置)。

- 新增原生 Gemini 上游（`protocol: "gemini"`、`/v1beta/models/<id>:generateContent|streamGenerateContent`、`/v1beta/models`），可直接接入 OpenCode `@ai-sdk/google`；出站以池 key 替换 `x-goog-api-key`，保留 OpenCode UA，不入 Chat 翻译、不拉 `/key/info`。调度按请求协议隔离，OpenAI 通配组不会吞掉 Gemini 请求。Gemini 客户端限制（如仅支持 OpenCode）归为请求级错误，不惩罚健康 key；SSE 按 `finishReason` 识别终局与工具副作用，不重放已出现的工具输出。
- 配置重载用 Node 内置深比较检查归一化端点，移除手写指纹字段副本；等价配置保留在途请求的端点身份。
- SSE 检查与 Chat 转换共用分帧和解析结果，修复仅用 CR 换行时原生流已完成而转换流误报中断。
- 账号未签协议或明确失活不再当作一般客户端限制；隔离原 key，不跨账号重放。已绑定会话收到可操作的 403。
- 缓冲中的无终帧 EOF 和符合安全条件的未交付客户端函数提议支持原 key 有限重试。截断时记录阻止重试的原因。
- 可选[异常复核](docs/triage.md)：按协议、错误线索、上游组与交付状态聚合，独立脚本幂等建任务板草稿，可在空闲时串行派发只读复核；审阅模型与被检查异常同上游时不派发。`429 rate_limit_error` 的 rolling allowance 线索纳入词表。
- 缓冲且未向客户端交付输出时，终局错误不再谎报 `partial_output`（避免 pi-auto 误判为已交付而停止轻推）；客户端函数工具提议的未交付缓冲重试同时覆盖原生 Chat/Responses。
- 修复 Pirten 英文转发前凭据拦截漏判。HTTP（含带 `Retry-After` 的 429）、2xx 内嵌错误和 SSE 均以 `credential_risk` 安全终止，不回显、不重试、不惩罚 key。
- `429` 明确提示滚动额度不足时停止本次重试与轮换，只暂停对应 key，按 `Retry-After` 或缺省 5 分钟处理，不推断零点恢复。最后一把 key 耗尽后，排队请求会重新检查可用性，不再无限等待。

## 0.9.3 — 2026-12-31

- 上游出站请求遵循 `https_proxy`/`no_proxy` 环境变量（移除 `agent: false`，启用 `http.setGlobalProxyFromEnv`），不再绕过全局代理。

- `budget --group pirten` 增加[本地额度与并发视图](README.md#本地额度与并发视图)，按 key 区分在途请求、活跃会话和历史绑定，显示日免拒绝和恢复时间；不查询上游计费网页。

- 新增可选 `upstreams[].workspace_policy`：按 Pi 工作目录或仅本地使用的 `X-Pool-Workspace` 过滤候选。无符合条件的同模型端点或既有绑定被排除时，返回本地 400 `workspace_restricted`，不改模型或转移绑定。

- 运维结论：pirten 上游明确拒绝 ping/test/回复 ok 等纯测试请求以及纯聊天/无工具调用请求（400 `upstream_error` 或 `本站仅支持带工具调用的编程 Agent 客户端`）；`probe_before_content` 不得用于 pirten。
- 新增 `upstreams[].probe_before_content`：发送用户内容前先用最小固定 prompt 探测候选 key（不含用户内容与会话头）；探测的 key 级失败只记账并换下一把 key，探测通过后才发送真实内容并固定该 key。新会话首个内容请求因此可以安全换 key，同时不会把同一份用户内容提交到多个账号；探测不计入 `max_attempts`/审计内容计数。
- 修正新会话分摊比例：未配置 `max_parallel` 的 key 按容量 1 参与「绑定数/并发上限」分摊，避免无上限 key 永远优先。

## 0.9.2 — 2026-12-30

- 安全收紧：撤销 0.9.1 在**单次请求内**为未绑定会话首请求轮换 key 的行为。会话首请求在响应提交前仍固定原 key，不在同一请求内跨账号重放（避免账号 A 已返回错误后又向账号 B 提交同一请求）；失败不落盘绑定，下一请求再按可用 key 重新选路，成功后绑定到实际成功的 key。
- 保留每日免费额度文案归类为 `budget`（key 标 exhausted 到 CST 次日零点）、`keys[].max_parallel` 单 key 并发上限与队列等待、按并发上限分摊新会话，以及热重载兼容性。

## 0.9.1 — 2026-12-30

- 会话 key 绑定改为**首次请求成功后**才落盘：失败的首次请求不再永久占用 key 绑定；未绑定会话首个请求遇到 `budget` / `auth` / `payment` 等 key 级拒绝时清除 `same_key` 固定并换 key 重试，成功后再绑定到实际成功的 key。已绑定的会话仍严格沿用原 key，不换号重放。
- 失败分类把 `daily free quota` 等每日免费额度文案识别为 `budget`，将对应 key 标为 exhausted 到 CST 次日零点，不再误判为并发/RPM 瞬时限流而反复重试同一把失效 key。
- 新增 `keys[].max_parallel` 单 key 并发上限（正整数，优先于 `/key/info`，仅在 `concurrency_only_limit` 模式保留）：达上限的 key 跳过新会话分配，绑定会话与组内请求通过队列等待槽位而不是打到上游吃 429；新会话按「已有绑定数 / `max_parallel`」分摊。

## 0.9.0 — 2026-12-30

- 新增 `pool-gate reload`、`reload --rollback` 和 systemd `ExecReload`。兼容的数据面代码通过私有就绪检查后按 HTTP 请求切换，旧 SSE、排队及重试自然完成，共用并发、额度和会话绑定。旧版首次启用仍需维护重启；SIGHUP 只更新配置。
- 新增按上游组共享的 `concurrency_only_limit`。Pirten 官方端点关闭 `key_info` 时默认 32 并发，满载排队；非预算 429、5xx 和传输故障只在当前请求内退避，不再让其他会话收到本地冷却 429。
- 识别上游会话轮次耗尽的 HTTP 400 和 SSE 错误，返回 `conversation_limit` 并提示新开会话；不重试、不惩罚 key。

## 0.8.2 — 2026-12-29

- 明确上游 socket 静默、响应头后的流式首块、响应体静默、重试等待及关闭宽限的计时边界；没有增加端到端硬截止，也未改变重试行为。新增假上游超时与客户端取消回归。
- 快速开始改用终端无回显输入，与现行 CLI 一致。

## 0.8.1 — 2026-12-29

- 修复 `same_key` 和会话绑定请求因并发失败延长冷却而提前返回上游错误的问题。补等期间不占并发槽、不消耗 RPM 或尝试次数，重发前重新检查原 key 和端点。
- 单请求退避和补等共用 60 秒等待上限。剩余时间不足以等满冷却或 `Retry-After` 时，保留最后一次错误。日志区分补等与停止原因。

## 0.8.0 — 2026-12-29

- 配置密钥支持 `keyring:<service>/<account>` 引用（`src/keyring.ts`，经 `secret-tool` 读写系统 keyring），明文不再落 `keys.json`；`npm run check` 纳入 keyring 模块。
- 热重载代际隔离：未变更的上游复用原对象并以对象身份区分新旧配置，`markUpstreamFailure` / `markUpstreamSuccess` 只接受当前配置中同一代上游的写入，旧代在途请求/探测结果被丢弃；健康探测在途标记 `probing` 改为按上游对象的 `WeakSet`，旧代探测结束不误删新代标记。
- 新增回归测试（未变更对象保留且健康写入生效、改 URL 后旧探测/旧请求失败隔离、移除上游不复活、新代探测可发起）；用例 134，`npm run validate` 通过。

## 0.7.1 — 2026-12-29

- CLI 支持 `-h` / `--help` 输出用法（含子命令），退出码 0。
- 新增 `upstreams[].key_binding: "session"` 与 `session_header`（默认 `x-session-affinity`）：按 Pi 会话 id 把同一会话固定到同组一把 key，跨轮次、工具续答和同上游组内切换模型均不换账号；首次绑定持久化到 `state/pool-signal/session-keys.json`，重启后保留。新会话在可用 key 间分摊；绑定 key 不可用时返回 429/原错误，不自动切号；缺少或非法会话头返回 400 `session_header_required`。
- 新增 `upstreams[].retry_policy: "same_key"`：单请求失败不换 key/端点，仅对响应提交前的 upstream/短时 RPM 退避重试并遵守 `Retry-After`（>60s 直接返回），计入 `max_attempts`；鉴权、付费、预算和请求级拒绝不重放。
- `budget` 按上游组展示 `quota_state` / `exhausted_until`，区分未知、估算与未超限；`--json` 给出结构化字段。用户级 `ExceededBudget` 只提取已用金额与上限（不保存用户标识和错误原文），并优先于分时桶估算；`budget` / `serve` 可从最近 90 秒且不早于配置修改的信号快照恢复未过期预算拒绝。
- 修正 `nextRetryAfter` 多窗口阻塞等待取最大剩余时间而非最早窗口；`failureCooldownMs` 支持绝对时间 `Retry-After`；信号 `keys[]` 增加 `upstream`，24h 桶输出 `derived` / `user_reported` 标记。

## 0.7.0 — 2026-12-28

- 可选请求保护：内置池在占用前检查原始、转换后和出站载荷。凭据检测、每端点输入模态及可信上下文/轮次计量见 [请求保护](README.md#请求保护显式启用)。旧配置默认不启用本地检查。
- HTTP、2xx JSON、SSE 和 Responses 错误统一识别 credential_risk，不回显原错误、不惩罚池、不重放。工具增量后断流，在安全帧边界发送 stream_interrupted；取消、无终帧 EOF 与正常 incomplete 分开处理，每次占用只结算一次。
- SSE 缓冲溢出后继续逐帧检查。无法安全检查的编码或超限 JSON 不再直通。可选内存审计默认关闭，最多 256 条、24 小时，不含请求正文或身份。

## 0.6.4 — 2026-12-28

> 本次从 0.5.1 直接发布 0.6.4，合并 0.6.0–0.6.3 的开发改动，保留 IPv6、HTTP(S) 校验和地址解析失败后释放并发槽的修复。

- 网关只处理单次请求的路由与传输，不评估 GPT 会话质量，不注入提示、计轮、脱敏对话或触发续做/交接。`pool-signal/1` 仍只报告资源池状态。
- 上游明确的内容或隐私拒绝归为 `request/content_refusal`。只根据上游错误字段或纯文本错误判断，不扫描请求、正常输出或结构化错误中回显的对话和元数据；不轮换 key、不惩罚端点、不重放。HTTP 错误保留原状态和响应体，尚未提交响应头时添加 `x-pool-error: content_refusal`。
- 覆盖 2xx 内嵌 JSON/SSE 错误和 Responses `response.failed`，原生 SSE 保留事件格式，缓冲期间明确拒绝后断流也不重放。池信号和调度日志仅记录内嵌错误类别，不复制错误正文。
- Responses 转换正确处理跨块 UTF-8、流式请求收到 JSON 错误、缺少终止事件的 EOF；不再把失败翻译为正常结束。修复热重载时显式重新启用的 key 仍被停用的问题。

### 0.6.3（开发版）

- 识别 2xx 响应内的上游应用错误：SSE 流中 `data: {"error": ...}`（例如传输中断后中转服务发来的错误事件）以及非流式 JSON `{"error": ...}` 不再当成功；网关按上游失败记账、冷却该 key、标记端点失败并换 key 重试（首块即错误时在写客户端响应头前透明重试），此前这类请求完全不进入故障转移。
- 新增 `stream_buffer` 配置（顶层布尔，`upstreams[].stream_buffer` 可按端点覆盖，缺省 false）：流式响应整包缓冲并校验，确认无断流/错误事件后再一次性写给客户端（自动带 `Content-Length`），缓冲期间断流/错误事件/静默超时可透明换 key 重试。
- 流式截断日志区分 `client_gone=1`（客户端主动取消）与真实上游断流。
- 新增 SSE error event 透明重试、关闭 stream_buffer 时错误事件记账冷却 key、非流式 200 JSON error 重试三个 e2e 测试。

### 0.6.2（开发版）

- 修复停止/重启时卡住导致端口被旧进程占用的问题：`GatewayServer.close(graceMs)` 立即 `closeIdleConnections()`，在途连接仅保留很短的收尾窗口（默认 1s），超时 `closeAllConnections()` 强制退出；此前会等待所有 active/keep-alive 连接自然结束（实测重启时 87s 内新请求全部 ECONNREFUSED）。
- CLI SIGTERM/SIGINT 使用 `POOL_SIGNAL_SHUTDOWN_GRACE_MS`（默认 300ms）并在 `grace+1s` 硬退出兜底；systemd 模板/单元加 `TimeoutStopSec=5`。
- 实测重启耗时从 ~87s 降到亚秒级；新增 `gateway.close(graceMs)` 卡住连接不吊死的单测。

### 0.6.1（开发版）

- 细粒度热重载：`Pool.reload()` 改为对比新旧配置，只重建新增/变更/移除的 upstream 与 key；未变更上游的健康状态、`lastProbe` 探测节流、未变更 key 的冷却/额度/inflight/buckets 以及运行期 disabled（如 401 停用）全部保留，不再全局重置 `lastRefresh` / `lastProbe` / 健康表。
- `SIGHUP` 只刷新 diff 中受影响的 key（新增/改值/换组/所属上游变更），不再调用 `refreshAll()` 打全部上游；日志打印 `+up/~up/+key/~key` 差异与 `refresh_keys`。
- 修复旧 reload 会把运行期被 401 停用的 key 重新置为 enabled 的问题；轮询计数 `rrCounter` 仅在拓扑变化时重置。
- 新增 `Pool.refreshKeys(names)` 与细粒度 reload 单测（验证未变更 key 对象引用/冷却/disabled 与未变更上游健康、探测节流均不受影响）。

### 0.6.0（开发版）

- 上游协议翻译：新增 `upstreams[].protocol: "openai-responses"`，把客户端的 `/v1/chat/completions` 请求翻译为上游 `/v1/responses`（含 system→instructions、多模态输入、tools/tool_calls/tool 历史、max_output_tokens、reasoning_effort），并把 Responses 非流式 JSON 与 SSE 事件翻译回 `chat.completion` / `chat.completion.chunk`（文本、reasoning_content、工具调用参数增量、usage）。
- 模型路由：新增 `upstreams[].models` 白名单；`acquireRoute(exclude, { model })` 只从支持该模型的上游里选，避免多上游混用时把模型发到不支持它的端点。
- 上游扩展字段：`upstreams[].key_info`（false 时跳过 `/key/info`）、`upstreams[].headers`（附加/覆盖转发请求头，如 `X-Project`）；严格配置校验同步放行并校验类型。
- 失败分类：403 且错误体为客户端指纹/中转限制（`permission_error` / 不支持脚本或中转转发等）归为 request-scoped，不冷却或停用 key；429 含“额度”文本仍按 budget 处理（无 reset 时冷却到 CST 次日零点）。
- CLI：`pool-gate keys add <name> [value] [--upstream <组名>]` 支持把 key 直接归到指定上游组。
- 新增 `src/responses.ts` 与协议翻译/SSE/分类/配置/端到端模型路由测试。

## 0.5.1 — 2026-12-28

- 支持 IPv6 上游地址，修复代理连接、健康探测和 `/key/info` 请求的主机名与端口处理。
- 上游仅使用 HTTP(S)。地址解析失败时释放已占用的并发槽，按上游失败处理并尝试其他可用端点。

## 0.5.0 — 2026-12-27

- 上游偶发断流处理：`proxy` 在写客户端响应头前先等第一块数据（`first_byte_timeout_s`，缺省 120s，0 关闭）；200 后未吐任何字节就断流/报错/超时会标记上游失败、冷却该 key 并换 key 重试（客户端尚未收到字节，重试安全）。
- 非流式请求（`stream !== true`）成功响应先整包缓冲（上限 64 MiB，超限退回流式透传）再写给客户端，缓冲期间断流/静默超时可透明换 key 重试（覆盖 LiteLLM 等非流式 `APIConnectionError`/`TransferEncodingError`）。
- 已开始透传后的断流/静默（`stream_idle_timeout_s`，缺省 300s，0 关闭）：记录 `action=truncate` 日志、标记上游不可用并短冷却该 key（不再把断流当成功 reset failCount），随后断开客户端连接；客户端取消（client gone）不记账。
- 新增 `first_byte_timeout_s` / `stream_idle_timeout_s` 配置字段（严格 schema 已放行）与 4 个断流端到端测试（首字节前截断换 key、首字节超时、流中断流记账、流静默超时）。

## 0.4.0 — 2026-12-27

- 实现 `upstreams[].health_check` 主动健康探测：配置该对象的端点由后台 1s 定时器按 `interval_s` 节流探测（首轮立即），`timeout_s` 控制超时；未指定时用默认值 30s / 5s（`DEFAULT_HEALTH_INTERVAL_S` / `DEFAULT_HEALTH_TIMEOUT_S`）。
- 新增 `src/upstream.ts` `probeUpstreamHealth(url, timeout)`：直连端点基础 URL 发 GET（不带 key、不走系统代理），任何 <500 的 HTTP 响应视为可达，5xx/网络错误/超时视为失败；成功走 `markUpstreamSuccess` 清零恢复，失败走 `markUpstreamFailure` 指数退避。
- `Pool` 新增 `probeUpstreamsOnce()` 与 `PoolOptions.probeUpstream` 可注入探测函数；`reload()` 清空探测节流状态，`startBackground()` 启动/`stop()` 清理探测定时器。
- `normalizeHealthCheck` 对 `health_check: {}` 补默认值（此前返回 undefined 不启用）；新增主动探测单测与默认探测 HTTP 语义测试。
- 过时调研文档移入 `docs/archive/`（`research-gateway-landscape.md`，P0–P3 已在 0.3.0 落地），补 `docs/archive/README.md`。

## 0.3.0 — 2026-12-27

- P3 配置健壮性与信号契约：配置 schema 新增可选 `version`（当前 `1`，旧 `keys.json` 无 version 自动兼容）；顶层、`keys[]`、`upstreams[]`、`health_check` 未知字段严格报错并指出字段路径，不支持的 `version` 直接拒绝（新增导出 `CONFIG_VERSION` / `validateConfigObject`）。
- `pool-signal/1` 增补多上游聚合：`signal.upstream.groups[组名]` 输出每组 `status`（`healthy|degraded|exhausted|no_keys|unavailable`）、`healthy`、`available_keys`、`enabled_keys`、`inflight`、`fail_count`、`unavailable_until`、`last_error`；`degraded_groups` 按端点不可用/组内 key 上游冷却聚合，保持旧字段与无 context 时形态兼容。`computeSignal` / `SchedulerPolicy.computeSignal` 新增可选第四参数 `SignalContext`。
- `npm run check` 的 import smoke 扩展到全部 `src/*.ts` 模块；`npm run validate`（test + check + typecheck）作为提交门槛全绿。
- 新增配置严格校验/旧格式兼容测试、多上游信号聚合纯函数与端到端测试；更新 README、`docs/architecture.md`、`docs/extending.md`。

- P2 失败分类精细化：`classifyResponse` 改为表驱动规则（`classifyFailure` 返回 `kind/reason/credential/requestScoped`），补充 `402→payment`、`404/410` 模型下架、`413`、`422`、context-too-large 等语义区分。
- 区分凭证问题（`auth`/`payment`/`budget`/`rpm`/`upstream`，冷却/停用 key 并轮换）与请求问题（`request`/`passthrough`，`requestScoped`，原样返回且不冷却健康 key）；`402` 冷却 key 30 分钟。
- 新增错误矩阵单测（400/402/404/410/413/422/429/5xx 与 context-too-large）及端到端用例验证请求类错误不会让健康 key 进入冷却；更新 `docs/architecture.md` 失败矩阵。

- P1 请求生命周期挂载点：`createGatewayServer(pool, options)` 新增可选 `routes`、`onRequest`、`transformRequest(body, ctx)`、`transformResponse(stream, ctx)`；不传 options 时行为完全不变。
- `src/server.ts` 改为依赖窄接口 `GatewayPool`（`acquireKey` / `noteFailure` / `computeSignal` 及多上游转发所需方法），不再直接依赖 `Pool` 类内部字段；包根导出钩子与上下文类型。
- 文档 `docs/extending.md` 明确承诺的扩展面与 SemVer 版本策略；`docs/architecture.md` 更新文件职责说明。
- 新增测试：自定义路由/`onRequest`、`transformRequest` 请求改写与 `transformResponse` 响应流改写；原有不传 options 的测试无差异。

- README/GitHub/npm 文档同步：失败矩阵细化为凭证问题 vs 请求问题（requestScoped）、补充请求生命周期钩子与窄接口说明、导入 smoke 覆盖全部模块。

- P0 多上游端点（接入点扩展）：配置新增 `upstreams: [{ name, url, weight?, health_check?: { interval_s, timeout_s } }]`，保留旧 `upstream` 字段兼容（等价单元素 `default` 组）。
- key 归组：key 配置支持 `upstream` / `group` 字段归属到对应端点，未指定落到默认上游；转发与 `/key/info` 刷新按目标端点解析 URL。
- 加权轮询 + 被动健康标记：网络错误/5xx 标记端点不可用并按指数退避（2/4/8/16/32/60s）恢复，自动故障转移；应用层 400/404 等不切换上游、不记端点失败；`core.ts` 纯函数不感知上游。
- 新增 `src/upstreams.ts` 纯函数（配置归一化、加权槽位、健康退避）与对应测试：两端点轮询、权重分布、5xx/网络故障转移、应用错误不重试、旧单上游配置兼容。

## 0.2.0 — 2026-12-27

- 纯函数内核补齐失败处理（`parseRetryAfterSeconds` / `failureCooldownMs` / `resolveBudgetUntil` / `cstNextMidnightMs`）与不修改入参的 RPM 窗口工具（`trimRpmTimes` / `rpmBlocked`）。
- 新增可注入策略 `SchedulerPolicy` + `resolvePolicy()`（`pool-gate/policy`）：选 key / 失败分类 / 重试间隔 / 信号聚合可按函数覆盖；`Pool` 与 HTTP 外壳只依赖策略接口。
- 新增包根编程 API `src/api.ts` 与 `pool-gate/loader` 导出；`package.json` 暴露 `./core`、`./policy`、`./config`、`./loader`。
- 新增文档：`README.md`（npm/GitHub 主页）、`docs/architecture.md`、`docs/extending.md`、`docs/systemd.md`；systemd 模板改为占位符并补 `RestartPreventExitStatus=2` 与可选 `EnvironmentFile`；新增 GitHub Actions CI。

## 0.1.0 — 2026-12-27

- 首个版本：把原单文件 Python 版网关迁成独立 TypeScript npm 包 `pool-gate`（原名 `pool-signal`，Node >= 22.19，零运行时依赖，源码直接跑、无构建步骤）；保留 `pool-signal` bin 别名与旧配置/状态路径、`pool-signal/1` 契约兼容。
- 纯函数内核 `src/core.ts`：额度桶解析 / 12h→24h 推导 / 失败分类 / 选 key / 信号聚合，时间与 IO 全部注入。
- 薄外壳：`src/pool.ts`（状态与刷新循环）、`src/server.ts`（OpenAI 兼容反向代理，含 SSE 流式透传与失败轮换）、`src/cli.ts`（`serve` / `budget` / `keys` / `signal`）。
- 兼容现有配置文件 `~/.config/pool-signal/keys.json`、信号契约文件 `~/.local/state/pool-signal/signal.json`、`pool-signal/1` 输出与 `~/bin/pool-signal` CLI 面。
