# 轻量本地网关调研报告与下一步清单

日期：2026-12-27  
范围：本地自研轻量网关 `pool-gate`（OpenAI 兼容反代 + key 池调度 + `pool-signal/1` 信号）

## 1. 背景与目标

`pool-gate` 的设计约束：

1. **本体小、复杂度低**：零运行时依赖、无构建步骤、单进程、只监听回环地址。
2. **通过 API 接口扩展逻辑与接入点**：逻辑策略可替换，上游/路由等接入点可通过稳定接口或配置注册，避免下游改源码打补丁。
3. **反面教材**：LiteLLM 本体大、依赖多（Postgres/Redis/UI/100+ provider 适配矩阵），下游补丁侵入性高。

## 2. 现成方案谱系

| 层 | 代表 | 形态/依赖 | 扩展机制 | 总体评价 |
|---|---|---|---|---|
| L0 通用 API 网关 + AI 插件 | Kong AI Gateway、Apache APISIX、Higress、Agent Router（Envoy AI Gateway） | Envoy/Nginx/OpenResty + 控制面，K8s/CRD/DB | 插件/Wasm/ext_proc | 生态成熟但过重；可参考插件阶段划分 |
| L1 LLM 平台型网关 | LiteLLM、Portkey、Bifrost、TrueFoundry | Python/Node/Go + Postgres/Redis/UI | 回调/中间件/插件 | 复杂度和供应链风险高；避免其热路径依赖 DB 与万物回调模式 |
| L2 单二进制 AI 网关 | AISIX（Rust）、GoModel、agentgateway（Rust）、OpenZiti llm-gateway、Bifrost（Go） | 单二进制/容器 + 声明式 YAML | 配置驱动 + 少量插件 | 形态最接近目标，重点参考 |
| L3 轻量多 key 池/路由代理 | 9Router、OmniRoute、FreeLLMAPI、CLIProxyAPI、CliGate（原 ProxyPoolHub）、LLM Gateway | Node/Go 单服务，多 key 轮换/配额/故障转移 | 配置/预设为主 | 功能诉求相似，但多数已膨胀成平台或全栈应用 |
| L4 极简单点代理 | llama-swap、nginx/HAProxy/Caddy | 单二进制/配置 | 几乎无扩展 | 证明“小”可以做到；接入点扩展弱 |

## 3. 本地拉取与逐项结论

拉取位置：`/home/xuqianhui/agent-utility/npm-packages/refs/`

| 目录 | 语言/体量 | 许可证 | 关键发现 | 结论 |
|---|---|---|---|---|
| `llm-gateway` | Go，18k LOC，单二进制 | Apache-2.0 | 无 DB；`providers.local.endpoints` 多端点 + `weight` + `health_check`；weighted round-robin、健康探测、网络错误 failover、失败指数退避；配置严格校验；虚拟 API key 支持 file/http 热重载源 | **抄设计并微调 pool-gate**：多上游与配置形态的首选参考 |
| `9router` | Next.js 面板 + `open-sse`，278k LOC | MIT | `open-sse` 与 UI 分离；`accountFallback.js` 表驱动 `ERROR_RULES`；区分 `shouldFallback`（凭证问题）与 `requestScoped`（请求问题，不冷却 key）；translator/provider 自注册 | **只借鉴失败分类与冷却语义**，不复用整体 |
| `freellmapi` | TS monorepo，255k LOC | MIT | 大量 failover 语义：402/404/410/413/422、context-too-large、empty completion 等；`error-classify.ts` 为纯函数 | **借鉴分类规则**，不复用（Express/SQLite/desktop 依赖重） |
| `bifrost` | Go，核心+插件框架+多传输层（检出不带 docs 仍约 600MB+） | Apache-2.0 | `BasePlugin` + 按能力拆分的窄接口（LLM/MCP/HTTP/Relay/Observability）；key 选择是纯函数 `WeightedRandom(ctx, keys, provider, model)`；插件加载器可动态加载 | **参考窄接口分层**，不复用 |
| `llama-swap` | Go，126k LOC，单二进制 | MIT | 零外部依赖、单配置文件、`/v1/models` 与 `/running`/`/api/...` 控制面清晰、模型分组/别名/宏展开 | 参考配置体验与“无依赖”约束 |
| `CLIProxyAPI` | Go，1.4M LOC | MIT | gin/redis/pgx/webrtc/libp2p 等重依赖；动态 `.so` 插件 + C/Rust ABI v2；数十个 capability 接口；管理 API 版本迁移（`/v0`→`/v8`） | **明确不复用**：扩展 ABI 复杂度失控的案例 |
| `proxypool-hub` | Node/Express+Electron，141k LOC（上游已改名 `cligate`） | **AGPL-3.0** | 已演变为带私人 assistant/桌面端的平台；存在 provider 预设 + 通用 OpenAI-compatible 工厂、AccountRotator 策略 | **明确不复用**：许可证（AGPL）与范围漂移 |
| `OmniRoute` | TS/Next 全栈，1.5M LOC | MIT | 541 providers、22 路由策略、海量依赖与 DB/UI | **明确不复用**：体量与依赖不可接受 |

### 生态共性规律

1. **复杂度主要来自协议/Provider 适配矩阵**，不是调度本身。`pool-gate` 限定为 OpenAI 兼容透传是正确取舍，应保持。
2. **热路径必须无外部状态**。L1 型网关的痛点来自 DB/Redis 进入请求路径；内存态 + 原子写文件是正确的轻量路线。
3. **可扩展的项目都提供少量固定挂载点**（请求/响应阶段、纯函数策略、声明式资源），不是允许任意修改内部对象。
4. **逻辑扩展与接入点扩展应分开表达**：逻辑用纯函数/接口，接入点用配置或注册表。
5. **单二进制/单进程、可内嵌**是普及前提；`pool-gate` 唯一的额外摩擦是 Node >= 22.19 与 `.ts` 擦类型 loader。

## 4. 复用决策总表

| 对象 | 直接依赖/拷代码 | 抄思路 | 说明 |
|---|---|---|---|
| `llm-gateway` | 否（Go） | 是 | 多端点配置、加权轮询、健康检查与退避 |
| `9router` | 否（Next.js 全栈） | 是 | 错误规则表、requestScoped 语义 |
| `freellmapi` | 否（Express/SQLite/桌面） | 是 | HTTP 失败分类补充规则 |
| `bifrost` | 否（Go/重框架） | 是 | BasePlugin + 窄能力接口分层 |
| `llama-swap` | 否（Go） | 是 | 单文件配置与模型分组体验 |
| `CLIProxyAPI` | 否 | 否 | 反向案例 |
| `proxypool-hub` | 否（AGPL） | 极少 | 仅了解 provider 预设工厂形式，不复制代码 |
| `OmniRoute` | 否 | 否 | 体量过大 |

结论：**当前没有可直接依赖或整体复用的包；所有可借鉴项均为设计与纯算法思路，由 `pool-gate` 自行实现，不引入新运行时依赖。**

## 5. 下一步清单（优先级从高到低）

### P0 · 多上游端点（接入点扩展）

- [ ] 在配置中新增 `upstreams: [{ name, url, weight?, health_check?: { interval_s, timeout_s } }]`；保留旧 `upstream` 字段兼容（等价于单元素默认组）。
- [ ] key 归组：支持 key 配置带 `upstream`/`group` 字段；未指定时落到默认上游。
- [ ] 转发与 `/key/info` 刷新按目标上游解析 URL；`core.ts` 纯函数不感知上游。
- [ ] 加权轮询与被动健康标记（网络错误/5xx 标记不可用，按指数退避恢复，参考 `llm-gateway`）；应用层 400/404 等不切换上游。
- [ ] 测试：假上游两端点、权重分布、单端点故障转移、应用错误不重试、旧配置兼容。

验收：现有单上游配置行为不变；新增两端点配置可轮询并在一个端点断连时自动走另一个；`npm test` 全绿。

### P1 · 请求生命周期挂载点（逻辑/接入点扩展）

- [ ] `createGatewayServer(pool, options)` 增加可选钩子：`routes`、`onRequest`、`transformRequest(body, ctx)`、`transformResponse(stream, ctx)`；不传时行为完全不变。
- [ ] `server.ts` 改为依赖 `Pool` 的窄接口（`acquireKey` / `noteFailure` / `computeSignal`），不直接访问内部字段。
- [ ] 文档更新 `docs/extending.md`：明确承诺的扩展面与版本策略。

验收：测试覆盖自定义路由与一次请求改写；不传 options 时现有测试无差异。

### P2 · 失败分类精细化

- [ ] 把 `classifyResponse` 改为表驱动规则，加入 402、404/410（模型下架）、413、422、context-too-large 等语义区分。
- [ ] 区分“凭证问题”（冷却/停用 key）与“请求问题”（`requestScoped`，原样返回，不连累健康 key）。
- [ ] 保持纯函数、可注入 `nowMs`、离线单测。

验收：新增错误矩阵单测通过；健康 key 不会因 400/422 类请求错误进入冷却。

### P3 · 配置健壮性与信号契约

- [ ] 配置 schema 增加 `version`，对未知字段报错（参考 `llm-gateway` 的严格解码），保持 `keys.json` 旧格式自动兼容。
- [ ] `pool-signal/1` 增补多上游聚合（每组状态/可用 key 数），或在文档中明确单上游信号语义。
- [ ] `npm run validate`（test + import smoke + typecheck）作为提交门槛。

### 明确不做

- 不引入数据库/Redis/Web UI/Electron/Next.js。
- 不做动态插件 ABI、`.so` 加载或管理 API 多版本体系。
- 不做 100+ provider 协议翻译矩阵；只保持 OpenAI 兼容透传接入点。

## 6. 参考指针

- `refs/llm-gateway/docs/current/multi-endpoint.md`
- `refs/llm-gateway/docs/current/api-keys.md`
- `refs/llm-gateway/providers/multiLocal.go`
- `refs/9router/open-sse/services/accountFallback.js`
- `refs/freellmapi/server/src/lib/error-classify.ts`
- `refs/bifrost/core/schemas/plugin.go`、`refs/bifrost/core/keyselectors/`
- 本仓库：`README.md`、`docs/architecture.md`、`docs/extending.md`
