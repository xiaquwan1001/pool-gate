# Changelog

## 0.2.0 — 2026-12-27

- 纯函数内核补齐失败处理（`parseRetryAfterSeconds` / `failureCooldownMs` / `resolveBudgetUntil` / `cstNextMidnightMs`）与不修改入参的 RPM 窗口工具（`trimRpmTimes` / `rpmBlocked`）。
- 新增可注入策略 `SchedulerPolicy` + `resolvePolicy()`（`pool-gate/policy`）：选 key / 失败分类 / 重试间隔 / 信号聚合可按函数覆盖；`Pool` 与 HTTP 外壳只依赖策略接口。
- 新增包根编程 API `src/api.ts` 与 `pool-gate/loader` 导出；`package.json` 暴露 `./core`、`./policy`、`./config`、`./loader`。
- 新增文档：`README.md`（npm/GitHub 主页）、`docs/architecture.md`、`docs/extending.md`、`docs/systemd.md`；systemd 模板改为占位符并补 `RestartPreventExitStatus=2` 与可选 `EnvironmentFile`；新增 GitHub Actions CI。

# Changelog

## 0.1.0 — 2026-12-27

- 首个版本：把原单文件 Python 版网关迁成独立 TypeScript npm 包 `pool-gate`（原名 `pool-signal`，Node >= 22.19，零运行时依赖，源码直接跑、无构建步骤）；保留 `pool-signal` bin 别名与旧配置/状态路径、`pool-signal/1` 契约兼容。
- 纯函数内核 `src/core.ts`：额度桶解析 / 12h→24h 推导 / 失败分类 / 选 key / 信号聚合，时间与 IO 全部注入。
- 薄外壳：`src/pool.ts`（状态与刷新循环）、`src/server.ts`（OpenAI 兼容反向代理，含 SSE 流式透传与失败轮换）、`src/cli.ts`（`serve` / `budget` / `keys` / `signal`）。
- 兼容现有配置文件 `~/.config/pool-signal/keys.json`、信号契约文件 `~/.local/state/pool-signal/signal.json`、`pool-signal/1` 输出与 `~/bin/pool-signal` CLI 面。
