# Changelog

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
