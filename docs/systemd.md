# 部署为 systemd 用户服务

`pool-gate serve` 是前台进程，由 systemd `--user` 管理即可。默认只监听 `127.0.0.1:4000`。

## 前置

- 官方 Node >= 22.19（带内置 TypeScript 擦类型支持；`fnm` / pi 自带 / nodejs.org 构建均可，某些发行版包可能没有）。
- 已安装包：`npm i -g pool-gate`。
- 确认命令路径（systemd 不读你的交互 shell PATH，需绝对路径）：

```bash
node -v                                  # >= v22.19
NODE="$(command -v node)"
BIN="$(command -v pool-gate)"
echo "$NODE"; echo "$BIN"
```

## 写 unit 文件

包内模板在 `$(npm root -g)/pool-gate/systemd/pool-gate-gateway.service`，含两个占位符：

- `@NODE@`：`command -v node` 的绝对路径
- `@BIN@`：`command -v pool-gate` 的绝对路径（npm bin 包装器；它负责注册擦类型 loader，**不要**改成 `node src/main.ts`）

渲染并启用：

```bash
mkdir -p ~/.config/systemd/user
sed -e "s|@NODE@|$NODE|g" -e "s|@BIN@|$BIN|g" \
  "$(npm root -g)/pool-gate/systemd/pool-gate-gateway.service" \
  > ~/.config/systemd/user/pool-gate-gateway.service

systemctl --user daemon-reload
systemctl --user enable --now pool-gate-gateway.service
loginctl enable-linger "$USER"      # 可选但推荐：开机/未登录也保持 user manager
```

检查：

```bash
systemctl --user status pool-gate-gateway.service
journalctl --user -u pool-gate-gateway.service -n 50 --no-pager
curl -s http://127.0.0.1:4000/healthz
```

> 旧部署如果已有 `pool-signal-gateway.service`（名字沿用旧版），可以继续用旧 unit 名，保留已有配置与状态路径。用相同的 Node 和 bin 绝对路径设置 `ExecStart`（`serve`）和 `ExecReload`（`reload`），修改后执行 `systemctl --user daemon-reload`。下文命令中的单元名也应替换为实际名称。
>
> 本机曾用示例：
> `ExecStart=/path/to/node --disable-warning=ExperimentalWarning --disable-warning=DeprecationWarning /path/to/pool-gate serve`
> 警告开关可省，不影响功能。

## 配置与密钥

- 配置文件默认 `~/.config/pool-signal/keys.json`（0600）；`pool-gate keys add k1` 交互读取并优先存 keyring，自动向 pid 发 `SIGHUP` 重读配置。
- 如果不想把 key 明文放 JSON，把环境变量放 `~/.config/pool-signal/env`（unit 模板已通过 `EnvironmentFile=-%h/.config/pool-signal/env` 引入，文件不存在不报错），在 `keys.json` 里写 `{ "value": "$MY_KEY" }`。要保留环境变量引用，请手动编辑 `keys.json`。
- 修改 `keys.json` 后热重载：
  ```bash
  kill -HUP "$(node -e 'console.log(JSON.parse(require("fs").readFileSync(process.env.HOME+"/.local/state/pool-signal/gateway.pid","utf8")).pid)')"
  ```
  `SIGHUP` 只读配置，不换代码；修改 systemd 环境变量或监听地址需要维护重启。
- 如需代理，放进同一个 `~/.config/pool-signal/env`（`https_proxy=...` / `no_proxy=...`）。注意当前 `/key/info` 探测按代码设计直连上游，不走系统代理。

## 代码升级与回滚

**首次迁移**：旧版没有代码控制套接字。先安装带此功能的版本，更新 unit 的 `ExecReload` 并执行 `daemon-reload`。安排一次维护窗口，暂停入口、确认旧流、排队和退避中的请求都已结束，再 `systemctl --user restart pool-gate-gateway.service`。仅看 `inflight=0` 不代表退避请求已结束。旧版 CLI 默认只等 300ms 就会断开滞留连接，模板的 `TimeoutStopSec=5` 也不是长流排空机制。不要试发新信号，`daemon-reload` 本身也不升级运行代码。

**后续兼容升级**：先在原安装路径完整安装已验证版本，确认安装完成后执行以下二者之一，不要在安装过程中触发。没有自动文件监视，也不会失败后自动重启。

```bash
systemctl --user reload pool-gate-gateway.service   # 模板 ExecReload，使用服务环境
# 或：同一用户、相同 POOL_SIGNAL_STATE_DIR
pool-gate reload
```

检查命令输出或 `journalctl --user -u pool-gate-gateway.service -n 30 --no-pager`：`code reload <旧> -> <新>` 表示已切换，`unchanged` 表示无需切换。标识是数据面源码指纹，不是 npm 版本。再检查 `/healthz` 和 `/pool/status`，并用正常业务验证；就绪检查不调用真实上游。

**回滚**：`pool-gate reload --rollback` 会在当前配置和调度状态上检查并接回上一代。只保留一次回滚机会；重复执行不会把故障版本再切回来。回滚不依赖磁盘上的数据面模块能够导入，不改磁盘文件。回滚或拒绝后及时恢复磁盘上的已知良好版本，避免意外重启加载故障代码。进程退出即失去回滚记录。

- `rejected` 时活动代不变。`busy` 等前一操作结束；`source_or_config_changed` 等安装或配置稳定后再试；`import_failed`、`incompatible_generation`、`probe_failed` 先修复候选。若超时或未确认成功，先查日志，不要盲目重启。
- `*_restart_required`：`bin/*.mjs`、`src/{main,cli,control,listener,paths,reload}.ts` 等固定外壳或共享 ABI 变化，或本进程已尝试导入 32 张新模块图（含失败；Node 不卸载 ESM），需安排维护重启。这个上限与上游并发无关。
- 控制目录 `$POOL_SIGNAL_STATE_DIR/reload`（默认 `~/.local/state/pool-signal/reload`）须为本用户私有目录，创建时为 0700，套接字 0600。不同实例使用不同状态目录。路径过长、目录不安全或控制监听失败时，代理仍可服务但不能热切换。旧版或套接字缺失时，新 CLI 报错，不向 pid 发信号。
- 进程内切换仅用于可信、通过测试的安装包；不能隔离恶意代码、同步死循环或进程崩溃。修改安装根路径、Node 或进程环境也应走维护窗口。

## 版本与卸载

```bash
# 看磁盘版本
npm ls -g pool-gate --depth=0

# 停止 / 禁用
systemctl --user disable --now pool-gate-gateway.service
rm -f ~/.config/systemd/user/pool-gate-gateway.service
systemctl --user daemon-reload
```

## 排障

| 现象 | 原因 / 处理 |
| --- | --- |
| 服务反复失败，日志 `ERR_NO_TYPESCRIPT` / 退出码 78 | 当前 `NODE` 没有内置 TS 支持；换官方 Node >=22.19 并重写 unit 的 `@NODE@` |
| 启动失败退出码 2，日志“监听地址 ... 已被占用” | 已有实例在跑；`systemctl --user status` 查看，或改 `listen` / `--port`。unit 用 `RestartPreventExitStatus=2` 避免空转 |
| `systemctl --user` 报连不上 bus | 需要已登录用户会话或 `loginctl enable-linger "$USER"`；容器内可能要额外挂载 user bus |
| 退出登录后服务停掉 | 执行 `loginctl enable-linger "$USER"` |
| `pool-gate signal` 没数据 | `curl :4000/pool/status` 看服务是否活；`signal.json` 在 `~/.local/state/pool-signal/` |
| `keys add` 不生效 | 检查 pid 文件与服务使用的状态目录；日志里应有 `SIGHUP reload config` |
