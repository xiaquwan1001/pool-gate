# 网关异常复核（可选）

同样的 `403 permission_error`，账号未签协议应该隔离 key，不支持的客户端却不该影响同 key 的其他请求。网关只执行经过测试的确定性规则，另由 [triage.mjs](../scripts/triage.mjs) 把**每种异常**交给一张低优先级任务卡。复核只提供建议，不修改调度、凭据、配置或会话。

在源码仓根目录运行（Node ≥ 22.19，建单需要支持 `--draft`、`--key`、`--model` 的 `taskboard` CLI）。网关本身不依赖 Pi、任务板或模型。

```bash
node scripts/triage.mjs --init                 # 允许本机网关记录后续异常，不派单
node scripts/triage.mjs                        # 单次同步为草稿
node scripts/triage.mjs --watch                # 持续同步，只建草稿
# 或：明确选择已授权的审阅模型后，在前台持续同步并空闲派发
node scripts/triage.mjs --watch --dispatch "$REVIEW_PROVIDER_MODEL"
taskboard list --board pool-gate-triage --all
taskboard report <任务ID>
```

`REVIEW_PROVIDER_MODEL` 为完整的 `provider/model`。派发前按本机配置校验审阅模型的模型 id 所属上游组，若与被检查异常的上游组相同则不提升、不派发（避免同上游故障时检查员一起卡死）；无法从配置判定为独立上游的非池内 provider 视为可用。只运行一个 watcher；Ctrl-C 停止后续同步与派发，不取消已启动的任务。不要为 `pool-gate-triage` 开自动补槽，也不要混放其他任务。脚本不安装后台服务；在缺少任务板或模型的机器上仅启用记录即可。

- **采集**：[incidents.ts](../src/incidents.ts) 只在本机私有目录 `$POOL_SIGNAL_STATE_DIR/incidents/` 存在时写 `types.json`（默认 `~/.local/state/pool-signal/incidents/`，目录 0700、文件 0600）。移走此目录即停止落盘。500 ms 合并写入，最多 128 类，读写时淘汰超过 7 天未出现的类型。进程意外退出可能丢失最近一批。与 `audit` 独立，不开放 HTTP 接口。
- **归并**：按阶段、HTTP 状态、网关判定、协议错误字段的有限词表命中、是否已提交、是否见工具增量和配置中的上游组名生成指纹。每次上游失败计一次，包括重试；没有会话 ID、key、请求、堆栈、URL 或上游原文。词表包含 `rate_limit_error`、`rolling`、`allowance` 等限流线索。凭据风险不保留任何词。词表以外的信息会丢失，可能合并未知错误；复核不能据此推断账号身份或授权重放。`node scripts/triage.mjs --show <指纹>` 查本地次数和时间（毫秒）。
- **建单**：按指纹用固定幂等键建草稿，每轮最多新建 8 张。已有卡片只更新本地统计，不覆盖结论或重派失败任务。任务卡属于任务板，保留期独立于本地快照。复核要给出分类、证据、置信度、误判代价、建议动作和最小离线回归；线索不足就标未知。
- **派发**：仅显式 `--watch --dispatch` 生效。每 10 秒采样一次 `signal.json`，连续至少 60 秒全池健康且各组可用、无在途和排队才考虑派发；缺失、过期或采样中断则重新计时。限一张、一次尝试、headless、专用资源锁，派发成功后至少间隔 5 分钟，近 24 小时已有 4 张尝试过的卡则暂停。卡片要求 5 分钟、8 次工具调用内只读复核，这是任务约定，不是进程沙箱。板上有在途或阻塞任务先核查，不自动重试、接管或发送通知。改变模型、启用服务、修改规则或回放流量均不属于自动复核。
