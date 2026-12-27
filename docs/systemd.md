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

> 旧部署如果已有 `pool-signal-gateway.service`（名字沿用旧版），可以继续用旧 unit 名，只需把它的 `ExecStart` 换成上面的 `$NODE $BIN serve`；无需改配置与状态路径。
>
> 本机曾用示例：
> `ExecStart=/path/to/node --disable-warning=ExperimentalWarning --disable-warning=DeprecationWarning /path/to/pool-gate serve`
> 警告开关可省，不影响功能。

## 配置与密钥

- 配置文件默认 `~/.config/pool-signal/keys.json`（0600）；`pool-gate keys add k1 sk-xxx` 写入并自动向 pid 发 `SIGHUP` 热重载。
- 如果不想把 key 明文放 JSON，把环境变量放 `~/.config/pool-signal/env`（unit 模板已通过 `EnvironmentFile=-%h/.config/pool-signal/env` 引入，文件不存在不报错），在 `keys.json` 里写 `{ "value": "$MY_KEY" }`。注意 `keys add` 命令会把 `$MY_KEY` 当场展开存成明文；这种场景请手动编辑 `keys.json`。
- 修改 `keys.json` 后热重载：
  ```bash
  kill -HUP "$(node -e 'console.log(JSON.parse(require("fs").readFileSync(process.env.HOME+"/.local/state/pool-signal/gateway.pid","utf8")).pid)')"
  ```
  或简单点：`systemctl --user restart pool-gate-gateway.service`。
- 如需代理，放进同一个 `~/.config/pool-signal/env`（`https_proxy=...` / `no_proxy=...`）。注意当前 `/key/info` 探测按代码设计直连上游，不走系统代理。

## 升级 / 回滚 / 卸载

```bash
# 升级（symlink 的 bin 会随全局包更新，重启进程加载新代码）
npm i -g pool-gate@latest
systemctl --user restart pool-gate-gateway.service

# 看版本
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
| `keys add` 不生效 | 看 pid 文件是否存在，或手动 `systemctl --user restart`；日志里应有 `SIGHUP reload config` |
