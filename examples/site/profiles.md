# 多画像容量校准和离线查询

`profile` 读取已完成的隔离阶梯压测报告，`lookup` 查询某个完整画像的候选上限。两个命令只读本地输入，写入单独的结果文件，不需要凭据，不发送推理请求，不更新控制面或网关。离线候选仍需要独立的来源核验、审批和现场验收。

## 本地复现

在仓库根目录执行。运行命令只需 Python 3.11+ 标准库。测试环境按 [requirements-test.txt](../../requirements-test.txt) 安装依赖。

~~~sh
python3 -B -m unittest discover -s tests -p 'test_profiles.py' -v
~~~

测试用手工构造的数据检查计算、拒绝分支和摘要复核，使用 0 张 GPU。测试结果没有现场验收效力。来源标记为 `CPU_FIXTURE` 的报告会被拒绝。

## 在隔离环境采样

`live` 会向指定服务发送真实请求。复制[输入配置](benchmark.json)，为测试模型填写实际版本、硬件摘要、客户端与服务端配置摘要、词表范围和时延约束。准备只允许访问隔离服务的 `benchmark.token` 及 `ca.crt`，将输出和凭据分开存放。

~~~sh
python3 -B -m workers.site_benchmark live --confirm-isolated \
  --endpoint https://isolated.invalid --credentials /benchmark-auth \
  --config /approved/incident.json --output /results/one.json
~~~

**持续压测。** 多档每档最长 180 秒。单档支持最长 3,600 秒，仍受 2 万次请求限制。例如将独立试验的 `profile.steps` 设为 `[8]`、`profile.seconds` 设为 `1860`，使用新的事故 ID 和种子执行同一条 live 命令，连续发压 31 分钟，共 14,880 次计划请求。预热应单独存档。结束后核对实际起止时间、请求数、引擎计数器和错误，不能把中途停止的结果算成完整时长。

**流式计时。** vLLM 请求显式保留特殊 Token 并请求 Token ID。遇到跨帧解码时，只有带单个 ID、替换字符和相同文本偏移，且后续可见文本能与片段对应的空帧才会计入用量。结果中的可选字段 `bufferedTokens` 记录这部分数量。首 Token 从首个可见帧计时，逐 Token 时间的分母为输出数减去缓冲数量再减一。至少需要两个带可见文本的 Token。未完成片段、隐藏推理 Token 和账实不符的流都不能形成有效观测。报告不保存 Token ID、提示词或响应文本。

**客户端诊断。** 按提交顺序保留结果，任一请求完成即可释放在途名额。出现错误后停止派发并等待已发请求结束，整轮标记为 UNKNOWN。升级时先更新报告读取端，旧版 `overflow` 报告仍可复核。不同客户端版本的流式计量方式有差异，应更新配置摘要，分别校准。

| 错误码 | 说明 |
|---|---|
| `inflight-limit` | 在途数达到 maxInFlight，未发出本次请求 |
| `schedule-lag` | 发压端调度落后超过一个请求间隔 |
| `dispatch-timeout` | 工作线程准备发送时已超过截止时间 |
| `invalid-stream` | 无法核对流式帧、身份或可见输出 |
| `usage-mismatch` | 输入、输出计数不符或存在隐藏推理用量 |
| `transport` / `deadline` | 连接或响应校验异常 / 交付超过截止时间 |

## 冻结目录和证据

1. 复制[目录示例](profiles.json)，按[输入 Schema](profiles.schema.json)填写现场值。每项 `profile` 须与[单次阶梯压测配置](benchmark.json)中的对应对象完全相同。使用新画像时加入 `runtime` 和 `maxBatch`。旧报告缺少这两项中的任意一项时只提供诊断，不生成候选。
2. 同一个 `key` 固定来源、模型、引擎、硬件、调度配置和运行时修订。按 `maxInFlight`、输入长度、输出长度、共享前缀长度分别建项。改变调度器批量上限要使用新的键和配置摘要。`maxBatch` 记录事先核实的调度器批量上限，`maxInFlight` 记录发压端并发上限。工具不会修改引擎配置，也无法仅凭客户端数据确定实际组批量、缓存命中或引擎侧每步 Token 预算。
3. 使用 Unix 秒。在采样前固定全局分界 `holdoutFrom`。训练试验结束时间不得晚于分界，留出试验开始时间不得早于分界，逐次核对 `holdout` 标记。整个目录使用互不重叠的试验区间、不同的事故 ID 和不同的种子。每项至少 19 次训练，留出至少 3 次且占总数至少 20%。例如 19 次训练需 5 次留出。不要把同一事故中的请求当作独立样本。
4. 使用原始单次报告，保留各档明细。每次试验至少完整通过第一档，最后一档可以超出时延门槛。任何传输错误、提前终止、摘要不符、未来或已过期的试验都不能用来提升候选资格。单次最多 1,024 份报告，每份最多 8,000,000 字节，总计最多 128,000,000 字节。超过限制应事先按独立目录划分实验。

## 生成和查询

以下路径代表已核准的现场输入和独立结果目录。请替换时间、路径和摘要。将第一次命令打印的 `digest` 与本次目录、证据清单一起独立保管，查询时使用已核对的值。摘要只证明内容一致，现场需另外核实测量方身份、硬件、配置、独立性和采样完整性。

~~~sh
python3 -B -m workers.site_benchmark profile \
  --catalog /approved/profiles.json --as-of 1800000000 \
  --output /results/curves.json /evidence/ramps/*.json

python3 -B -m workers.site_benchmark lookup \
  --catalog /approved/profiles.json --as-of 1800000010 \
  --report /results/curves.json --digest "$PINNED_DIGEST" \
  --config /approved/incident.json --output /results/one-point.json
~~~

安装 workers 包后可用 `infershift-benchmark` 代替 `python3 -B -m workers.site_benchmark`。输出文件只允许按相同内容重试。退出码 0 表示生成离线候选，2 表示输入错误或 `UNKNOWN`。任何一个画像不合格都会撤下整批候选。查询核对结果摘要、目录内容、修订和有效期，拒绝未测组合，禁止跨档插值。不同点可能共享同一批设备，不能累加速率。

## 解读报告

- `curves[].steps` 保留每档的试验数、通过数、请求量、联合达标数和全部尝试的 P99。未到达的档位没有时延值。`trainingP99` 和 `holdoutP99` 分别取该档合格试验中最差的单次 P99。
- 每个事故取连续合格的最高 RPS 和各合格档最差 P99。只用训练事故计算均值，速率向下取整，时延向上取整。留出吞吐绝对误差超过原有 `errorRPS`，或时延偏差超过预先设定的 `maxDriftPct`，返回漂移原因。另按候选覆盖的每个速率档检查时延变化，避免峰值掩盖低速档退化。
- `offlineMargin` 沿用 95% 单侧误差估计。`maxRPS` 取原预测扣除此误差和最小训练实测值的较低者。再扣除原有 `errorRPS`，向下取各次试验都通过的最大档位，得到 `safeRPS`。若无这样的档位，返回 `no-tested-rate`。时延取原基线、最差训练值、拟合值加留出最大绝对误差的最大值，不得超过同项 SLO。
- `baselineError` 和 `fittedError` 比较原预测与拟合值，`candidate.updates[].holdoutError` 复核最终候选。符号按预测减实测，速率正偏差意味着高估。留出数据参与候选筛选与时延收紧，最终候选的部署质量仍需在另一组独立事故上验证。
- 候选的 `until` 取目录有效期与最早试验开始时间加 `maxAgeSec` 的较早值，到期立即失效。出现漂移、配置变化或证据过期时停止使用这份报告，保留原始证据，重新冻结目录和测量窗口。工具不会续期、扩大有效域或下发路由。

## 混合负载和多轮请求

[混合压测配置](benchmark-mixed.json)在一档内反复执行三段会话。第一段包含 128 和 512 Token 两轮，随后各发一条 256 和 8192 Token 的独立请求。每个内层数组指定同一会话各轮的输入总长度，`inputTokens` 是所有轮次的最大值。每轮的输出长度相同。每周期最多 64 轮，每档的计划请求数必须是周期轮数的整数倍。每轮长度须容纳上一轮输入、完整输出和至少一个新增 Token。

`live` 在内存中把上一轮输入和实际返回的 Token ID 拼入下一轮，新增输入按种子生成。若服务无法提供与可见流及用量一致的 ID，或下一轮到达时上一轮尚未完成，报告为 `UNKNOWN`，分别记录 `invalid-stream` 或 `turn-overlap`。保留原定发压时间，不通过等待上一轮来降低名义请求速率。这个入口使用 Token 序列，验证上下文复用和负载形状，不评估对话内容质量。

开始前请用现场数值替换示例。使用只对隔离服务有效的凭据。下列命令会向指定服务发送真实请求，每个事故只执行一次。

~~~sh
python3 -B -m workers.site_benchmark live --confirm-isolated \
  --endpoint https://isolated.invalid --credentials /benchmark-auth \
  --config /approved/benchmark-mixed.json --output /evidence/ramps/mix-001.json
~~~

`requireEngineIdentity: true` 要求受信服务在每个响应里各返回一份 `X-Inference-Engine`、`X-Engine-Version`、`X-Model-Version`、`X-Deployment-Revision`、`X-Tokenizer-Digest` 和 `X-Chat-Template-Digest`。这些值须与引擎名、版本和 `runtime` 相符。缺失、重复或变化会导致 `deployment-changed`。服务端须从实际部署获取这些值。旧画像可继续执行 `profile` 和 `lookup`。缺少引擎身份校验的画像无法通过下方的持续复核。

## 持续校准与独立复核

`monitor` 使用 Python 3.11+ 和本机文件锁。它轮询由隔离压测端原子发布的单次报告，更新本地曲线，不发起压测。按以下顺序准备一次独立校准。

1. 在首次采样前固定目录及两个时间分界。将配置中的完整 `profile` 原样放进目录条目。按实际误差预算设置 `errorRPS`。提前为全部样本和留出验证预留足够的 `maxAgeSec` 和 `until`。
2. 训练事故以 `holdout: false` 在 `holdoutFrom` 前完成。筛选事故以 `holdout: true` 在 `holdoutFrom` 起至 `--verify-from` 前完成。每个画像仍须满足前文的训练和筛选样本要求。
3. 在 `--verify-from` 及之后启动另一批 `holdout: true` 的独立事故。它们只验证冻结预测，不能参与拟合或调整候选。三个阶段禁止复用事故、种子或重叠时间段。第一批验证数据入库后，禁止补入新的训练或筛选样本。
4. 只将原始单次报告放入专用收件目录。每次使用唯一文件名，先写临时文件再原子发布为 `.json`。包括失败事故在内的全部原始报告须另行归档。将状态、输出和目录文件放在收件目录外。

以下持续命令使用系统时钟，支持中断并以同一参数重启。一次性历史回放可移除 `--interval-sec 30`，改用 `--as-of 1800001000`，并使用独立的状态与输出路径。也可将若干单次报告路径作为位置参数，省去 `--inbox`。

~~~sh
python3 -B -m workers.site_benchmark monitor \
  --catalog /approved/profiles.json --state /state/curves.sqlite \
  --inbox /evidence/ramps --verify-from 1800000000 --interval-sec 30 \
  --output /results/monitor.json
~~~

每次批量导入使用 SQLite 事务，按事故 ID 和规范化内容去重。同一状态库绑定完整目录和验证分界。一个库最多 1,024 份、规范化后合计 128,000,000 字节，单份最多 8,000,000 字节。收到新证据时重算有界窗口，无新文件时仍检查有效期。目录变更、证据失效、同键内容冲突、客户端错误或分界污染会冻结本次校准。停止使用旧结果，保留状态库和原始证据，重新冻结目录、分界和独立样本，使用新库重建。不能通过回滚版本或删除失败文件来恢复旧结论。

`--output` 专供监视器原子更新。每个状态库和输出路径同时只允许一个监视进程。单次运行返回 0 表示 `OBSERVED`，2 表示 `UNKNOWN` 或输入错误。即使满足统计门槛，结果也保持 `mode=Advisory`、`writeEnabled=false`，不能用于 `lookup`、签发额度或切流。核对输出摘要、有效期、进程状态及采样完整性。停机或输出失败时不要继续沿用旧文件。

### 如何看复核指标

- `curves[].cache` 按档位、输入长度、轮次统计三阶段实测命中率。分子来自 `usage.prompt_tokens_details.cached_tokens`，分母为输入 Token 总量。只检查预测覆盖的档位。任一事故相对训练基准变化超过 `maxDriftPct` 个百分点会触发 `cache-drift`。缺失值为 `cache-unobserved`，不会从共享前缀长度推算命中率。相同分组也逐事故检查 P99 的相对漂移。
- `curves[].validation` 包含冻结预测、实测范围、误差方向、绝对误差、样本量及窗口。每个事故的实测速率取连续通过的最高档，时延取通过档的最差 P99。首档完整测完却未达标时，速率记零，时延取首档值。客户端错误或未完整采样不能作为已知零容量。
- `accuracy` 为速率绝对误差不超过 `errorRPS` 且三项时延绝对误差均不超过对应预测值 `maxDriftPct` 的事故比例。`rejectionRate` 估计原本可接收却被预测上限挡住的比例，按各事故的正差 `max(实测速率 - 预测上限, 0)` 之和除以实测速率之和。分母为零时返回空值。它不代表网关实测拒绝率。
- `overAdmissionRate` 为预测上限高于实测达标速率的独立事故比例。`overAdmissionUpper95` 给出单侧 95% Clopper–Pearson 上界。每画像上界须不超过 1%，零违规至少需要 299 个独立验证事故。出现过度放行、漂移、速率覆盖比中位数低于 90% 或任一画像证据不足，整批保持 `UNKNOWN`。这项校准只评估受测速率与客户端 SLO 风险，不证明真实事故独立性或全链路保护通过。

本地可运行 `python3 -B -m unittest discover -s tests -p 'test_benchmark_monitor.py' -v` 复核采集、重启、漂移、风险界和失效路径。用例使用构造输入和本机临时文件，不需要 GPU 或推理凭据。
