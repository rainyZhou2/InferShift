# 调度、恢复预测与告警冻结

## 在本机回放

仓库根目录执行以下命令。样例使用冻结的合成输入，回放时钟为快照的 AsOf。无需集群、令牌或生产配置。

```sh
make build
bin/infershift -mode replay \
  -bundle examples/control/recovery/bundle.json \
  -evaluation examples/control/recovery/evaluation.json
go test -count=1 ./internal/planner -run 'Recovery|JointAllocation|Objective'
```

[快照与策略](recovery/bundle.json)给出 100 RPS 的逻辑需求。两个故障情景约束同一条链路，最严格的折减从 30% 依次放宽到 60% 和 100%。[请求](recovery/evaluation.json)固定三份输入摘要。修改任一输入后须重新核对版本与规范 JSON 的 SHA-256。未重绑的输入返回 `UNKNOWN`。

| 相对时间 | 承接 RPS | 未分配 RPS | 含义 |
|---|---:|---:|---|
| 0 秒 | 20 | 80 | 当前约束下的第一步 |
| 90 秒 | 41 | 59 | 假定最严折减已解除 |
| 180 秒 | 69 | 31 | 假定两项折减均已解除 |

每步至少保持 `HoldSec`，整个保持期必须在请求、快照和校准的共同有效期内。同一时刻恢复的折减一起重算。后续步骤只列出总缺口降低且每个业务类均未退步的方案，含首步最多 32 步。失效域、不可用资源和已有预留继续生效。只有首步参与当前计费容量和授权。后续步骤需验证恢复、重新评估并单独审批。

## 读取调度证据

- 省略 `Policy.Objective` 沿用原有确定性顺序。显式选用 `capacity`、`cost`、`latency` 时比较基线与考虑资源竞争和目标的候选。各方案独立复算共享链路、显存、预填充、解码、重试和准入上限。按优先级从高到低比较各级总承接量，平局时优先减少等价模型替代，再比较所选目标。候选搜索有界，不保证全局最优。
- `cost` 要求所有校准画像提供同一币种的 `MicrosPerAttempt`，每次执行 1 到 10,000,000 微单位。费用按逻辑 RPS 加预留重试 RPS 估算。`latency` 比较按逻辑 RPS 加权的校准 TTFT 总和。实际账单和现场时延另行核对。
- `PreferredModel` 必须在业务类 `Models` 的已批准集合内，并显式选择调度目标。区域、适配器、预热和 SLO 条件继续约束替代路径。`Evidence.Optimization` 给出基线和选中方案的速率。
- `Evidence.Disposition` 按业务类列出缺口。限流、可延期和中断之和等于首步未分配速率。`AlternateRPS` 已计入首步承接量。不可重放会话只报告中断，不自动重试。
- `MaxWaitSec` 默认 0，上限 3,600。样例中最多等 100 秒，因此 21 RPS 可在第 90 秒重新评估，59 RPS 当前限流。延期表示预测的速率增量，系统没有排入请求，也没有为它预留配额。客户端自行管理排队上限、取消及幂等键。

## 一次性冻结

只有启用 Guarded 和严格观测的部署可以申请。建议先运行下文中的本地回归。申请不会改变默认部署选项。

1. 操作人创建启用的告警流程，绑定活动集群和已提交且仍持有配额的计划。唯一动作是 `HOLD`，条件为 `CRITICAL`。可选信号为离线、健康异常或首 Token 延时超限。同类告警已经打开时按普通流程处理。触发时会按最新样本再次校验规则。
2. 选择“申请一次性冻结”。API 使用 `POST /v1/workflows` 的 `ARM_HOLD`，传入定义 ID、版本、请求 ID、相同的幂等键及带双引号的 If-Match 版本。系统冻结计划版本、决策摘要、流程、集群代际、规则版本和最晚执行时间。期限从申请时起最多 120 秒，且不超过计划到期时间。
3. 独立审批人核对步骤详情，使用执行 ID、执行版本和审批摘要提交 `APPROVE_HOLD`。申请人、定义作者均不能批准，普通 `APPROVE` 不能代替。批准后在有效期内每 5 秒重新检查，调度延迟不会延长期限。提交前可取消。
4. 仅在批准之后新打开、尚未确认和恢复、类型相同的严重告警可触发一次。控制面在同一个事务里校验触发条件、去重、记录告警 ID 和冻结意图。版本变化会阻止动作，包括健康窗口推进导致的计划版本变化。未收到下游读回时不能算冻结完成，预算保留。解除、补偿和扩流均需单独走原有流程。

## 验证入口

安装匹配的 etcd 3.6 和 etcdutl，使用 [README](../../README.md) 中的依赖。以下命令仅启动本地进程和回环服务。

```sh
export ETCD_BIN="$(command -v etcd)"
make fault-matrix PYTHON=.venv/bin/python
go test -race -count=1 ./internal/workflow -run TestAlarmHoldIsSingleUseAndBound
go test -race -count=1 ./internal/application -run TestAtomicManagedDelivery
```

[矩阵](../../tools/fault_matrix.py)覆盖 Go 与 Python 的采样、规划、共识、签发、执行、恢复和对账测试。脚本构建独立临时二进制，运行正式受管链路的三个观测窗口。标准输出为 JSON，包含每组的用例名和缺失、跳过、失败清单，诊断信息写入标准错误。退出码 0 仅表示本机映射用例全部通过，1 表示执行失败，2 表示证据或环境不完整。合成输入、回环请求和本地 etcd 不提供真实机房验收证据。
