# pool-gate

**轻量本地模型池网关**：OpenAI 兼容反向代理 + 按上游额度/key 状态调度 + `pool-signal/1` 信号输出。
独立 npm 包，**零运行时依赖**（Node >= 22.19，源码直接擦类型运行，无构建步骤）。

- **纯函数内核**（`src/core.ts`）：解析 `/key/info` 额度桶、12h→24h 估算、失败分类（budget / rpm / auth / upstream / passthrough）、选 key、信号聚合；时间与 IO 全部参数注入，可离线单测。
- **薄外壳**：状态与刷新循环（`src/pool.ts`）、HTTP 反代（`src/server.ts`）、CLI（`src/cli.ts`）。
- **可复用的契约**：`pool-signal/1`（`pool-signal signal --json` + `~/.local/state/pool-signal/signal.json`），pi 侧 `pi-pool-signal` 扩展只读消费。

## 安装

```bash
npm i -g pool-gate       # 需要官方 Node >= 22.19（内置 TypeScript 支持）
```

或直接从本仓运行：`./bin/pool-gate.mjs <cmd>`。

## 用法

```bash
pool-gate                    # 默认同 budget（看额度表）
pool-gate serve              # 启动网关（默认 127.0.0.1:4000；端口被占会友好提示）
pool-gate budget [--json]    # 打表看每把 key 额度
pool-gate keys list|add <name> [value]|enable <name>|disable <name>|rm <name>
pool-gate signal [--json]    # 输出 pool-signal/1 契约信号

# 兼容别名：npm 同时安装 `pool-signal` bin（pi-pool-signal 扩展用），配置/状态路径与契约 schema 仍为 pool-signal 旧名。
```

## 路径（与旧 Python 版兼容）

| 项 | 路径（可用环境变量覆盖） |
| --- | --- |
| key 配置（0600） | `~/.config/pool-signal/keys.json`（`POOL_SIGNAL_CONFIG`） |
| 信号契约文件 | `~/.local/state/pool-signal/signal.json`（`POOL_SIGNAL_STATE_DIR`） |
| 12h 桶缓存 | `~/.cache/pool-signal/buckets.json`（`POOL_SIGNAL_CACHE`） |
| pid | `~/.local/state/pool-signal/gateway.pid` |

配置示例：

```json
{
  "upstream": "https://api.llm.ustc.edu.cn",
  "listen": "127.0.0.1:4000",
  "models": ["deepseek-flash"],
  "keys": [{ "name": "k1", "value": "$MY_KEY_ENV" }],
  "disabledKeys": []
}
```

`value` 支持 `$ENV` 引用；`keys` 命令修改配置后向网关 pid 发 SIGHUP 热重载。

## 调度口径

- 启动/每 60s 拉取上游 `/key/info`，解析 3h/12h/24h 桶；24h 用户级上限按 12h 桶本地拼接。
- 选 key：优先可用 key 中剩余比例最大者，平手看 inflight 最小、最久未用。
- 失败矩阵：422/quota → 该 key 标 exhausted 到 reset；429 quota 同上；429 rpm → 2~60s 短冷却；
  401/403 → 停用；5xx/断流 → 指数短冷却；400/404 等原样透传不轮换。
- 全不可用 → `429` + `Retry-After` + `x-pool-state`。
- 只监听本机回环；日志不含 key 明文。

## HTTP 面

- `POST /v1/*` → 上游 `/v1/*`（OpenAI 兼容，SSE 流式透传）
- `GET /v1/models`
- `GET /healthz`
- `GET /pool/status` / `GET /pool/signal` → `pool-signal/1`

## 测试与校验

```bash
npm test          # node:test，假上游 e2e + 纯函数用例
npm run check     # 导入 smoke
npm run typecheck # tsc --noEmit（需要 npm install 装 devDependencies）
npm run validate  # 以上三者
```

## systemd（用户单元）

`systemd/pool-gate-gateway.service` 是模板；按本机 node 绝对路径与安装位置调整 `ExecStart`，然后：

```bash
systemctl --user daemon-reload
systemctl --user enable --now pool-gate-gateway.service
```
