<h1 align="center">InferShift</h1>
<p align="center"><strong>大模型推理服务发生故障时，算清每个机房还能接多少流量。</strong></p>
<p align="center">
  <a href="../deploy/control/Chart.yaml"><img src="https://img.shields.io/badge/release-v1.0.0--rc.8-007ec6?style=flat" alt="release v1.0.0-rc.8"></a>
  <a href="../LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-007ec6?style=flat" alt="license Apache-2.0"></a>
  <a href="../go.mod"><img src="https://img.shields.io/badge/Go-1.25-00add8?style=flat" alt="Go 1.25"></a>
  <a href="#本地运行"><img src="https://img.shields.io/badge/Python-3.11%2B-3776ab?style=flat" alt="Python 3.11+"></a>
  <a href="../web/package.json"><img src="https://img.shields.io/badge/Node.js-22.12%2B-5fa04e?style=flat" alt="Node.js 22.12+"></a><br>
  <a href="../deploy/observer/observer.py"><img src="https://img.shields.io/badge/observer-read--only-00897b?style=flat" alt="observer read-only"></a>
  <a href="#接入真实集群"><img src="https://img.shields.io/badge/metrics-Prometheus-e6522c?style=flat" alt="metrics Prometheus"></a>
  <a href="../internal/store/etcd.go"><img src="https://img.shields.io/badge/storage-etcd-7656be?style=flat" alt="storage etcd"></a>
  <a href="../deploy"><img src="https://img.shields.io/badge/deploy-Kubernetes-326ce5?style=flat" alt="deploy Kubernetes"></a>
</p>
<p align="center"><a href="../README.md">English</a> · <strong>简体中文</strong></p>
<p align="center"><a href="#本地运行">快速开始</a> · <a href="#体验控制台">控制台</a> · <a href="#切流过程">切流过程</a> · <a href="#本地验证">测试</a> · <a href="../contracts/openapi.yaml">API</a></p>

一个每秒处理 **100 个请求**的机房离线了。把流量全部转给另外两个机房，可能让它们也过载。原来的会话失去 KV 缓存后，需要重新计算上下文。超时重试还会和新请求争用同一条链路。

InferShift 根据实测容量、缓存复用、重试开销和共享资源上限，给出分流建议。在仓库自带的回放中，**B 每秒承接 29 个请求，C 承接 40 个，剩余 31 个暂不分配**。运维人员可以先检查瓶颈和计算依据，再决定是否批准切流。

**当前版本为 1.0.0-rc.8 候选版。** 本地示例无需 GPU、模型权重或集群凭证。控制台演练使用合成数据，真实 GPU 吞吐和故障恢复时间仍需现场验证。

![查看上海站点，针对 idc-a 发起 Replay 容量评估，并导出决策证据](assets/console-walkthrough.gif)

*15 秒操作演示 · [查看 100 RPS 分配结果原图](assets/console-replay.png)*

## 本地运行

在仓库根目录执行命令。下面三个入口可以独立使用。

| 想验证什么 | 环境要求 | 命令 |
|---|---|---|
| 复现上面的流量分配 | Go 1.25、Make | `make replay` |
| 快速估算容量 | Python 3.11+，仅用标准库 | `python3 tools/screen.py examples/cold.json` |
| 打开交互式控制台 | Go 1.25、Make、Node.js 22.12+、npm | `make lab` |

### 读懂回放结果

```sh
make replay
```

[评估请求](../examples/control/evaluation.json)假设 `idc-a` 离线，规划时段为 300 秒。[输入文件](../examples/control/bundle.json)固定了资源快照、策略与标定参数。先确认输出中有 `Decision.verdict = CANDIDATE`，再查看 `Decision.steps[0]`。

| 资源池 | 每秒新增逻辑请求 | 每秒预留重试次数 | 限制因素 |
|---|---:|---:|---|
| `chat-b` | 29 | 8 | 输入预填充能力（Prefill） |
| `chat-c` | 40 | 10 | 共享链路带宽 |

每秒 18 次重试已经计入资源预算，不能再算作新增请求。剩余需求记录在 `unassignedRps: 31`。回放不会签发流量许可。

**为什么 Python 初筛得到 70？** [容量初筛](../examples/screen-result.json)按连续倍数估算重试开销，规划器则在每个目标池为重试预留整数额度。本例中，取整使每秒可承接的逻辑请求少了一个。初筛结果始终带有 `executable: false`。

## 体验控制台

```sh
make lab
```

打开 [127.0.0.1:4180](http://127.0.0.1:4180)。首次访问时，控制台跟随浏览器语言。点击登录页或顶栏的「简体中文」或「English」即可切换，浏览器会记住你的选择。演练环境只监听本机回环地址，内置 8 个合成站点，状态保存在内存中。按 **Ctrl+C** 停止，重启后恢复初始数据。

### 1. 找到共享链路

在[全局概览](http://127.0.0.1:4180/#overview)选择「上海」查看负载。关闭详情后点击「展开拓扑」，在「物理依赖关系」中选择 `backbone`。下方表格显示，`chat-b` 和 `chat-c` 共用这条链路，因此规划器需要统一计算两池的带宽预算。

![全局概览中的 8 个合成站点、资源使用情况和实时告警](assets/console-overview.png)

<details>
<summary>查看资源拓扑和两个资源池的共享资源表</summary>

![资源表中 chat-b 和 chat-c 的共享资源都包含 backbone](assets/console-topology.png)

</details>

### 2. 比较缓存复用与全冷路径

在[推理仿真](http://127.0.0.1:4180/#simulation)保留默认参数，点击「运行仿真」。移动指针查看每秒数据，切换「每秒完成」「排队请求」和「在途执行」。图中阴影标出故障时段。

![运行推理仿真，查看故障时段，切换三种曲线并导出 JSON](assets/console-simulation.gif)

<details>
<summary>查看 3,600 个合成请求的完整仿真报告</summary>

两种场景都完整交付了 3,114 个请求。复用前缀时有 1,685 个请求达到延迟目标，全冷路径有 1,473 个。本次仿真中，复用前缀让 212 个额外请求达标。

![随机种子为 42 时，目标前缀复用和全冷路径的仿真指标对比](assets/console-simulation.png)

</details>

想试试更小的负载，可以导入[示例轨迹](../examples/control/arrivals.json)后重新运行仿真。这份轨迹包含 7 个请求，其中 1 个被取消。

### 3. 复现流量分配结果

在[评估与审批](http://127.0.0.1:4180/#plans)点击「新建容量评估」。选择 Replay，故障域只选 `idc-a`，预测时长保持 300 秒。提交后打开结果，点击「导出证据」下载本次评估的计算依据。

<details>
<summary>对照命令行回放，查看流量分配与重试预留</summary>

![100 RPS 的回放决策，chat-b 分配 29，chat-c 分配 40，剩余 31 未分配](assets/console-replay.png)

</details>

## 切流过程

| 阶段 | 系统行为 | 相关实现 |
|---|---|---|
| 观测 | 采集站点指标，核对样本时效和多个观测副本的一致性。 | [采集器](../deploy/observer) · [多站点读取](../tools/fleet.py) |
| 规划 | 估算预填充、解码、KV 显存和链路开销，统一计算共享资源余量。 | [规划器](../internal/planner) · [决策格式](../contracts/decision.schema.json) |
| 授权 | 审批后在 etcd 中整组预留。所有入口的安装结果和租约读回一致后，签发整组许可。 | [控制面](../internal/control) · [签发服务](../internal/issuance) |
| 执行 | 网关在本地检查许可和限额，请求无需同步等待中心规划器。 | [区域接口](../contracts/region.yaml) · [路由服务](../deploy/router) |
| 对账 | 增加流量前核对交付量与延迟。写入结果不确定时保留预留，确认排空后再释放。 | [观测格式](../contracts/observation.schema.json) · [恢复工具](../tools/recovery.py) |

`CANDIDATE` 表示存在候选方案，`UNKNOWN` 表示证据不足，`BLOCKED` 表示约束已排除新增流量的可行性。只有单独获批的 Guarded 计划可进入下发流程。[默认部署](../deploy/control/values.yaml)只启动 API 和规划器，保持 `Guarded: false`。

执行 `python3 tools/check_transfer.py` 可以复现一个[预算超发反例](../examples/transfer-result.json)。如果旧入口的回执丢失后立即释放预留，新旧入口可能同时使用额度，让 100 单位预算承担 140 单位的负载。

### 调度与站点接入

[分阶段恢复示例](../examples/control/planning.md)演示当前承接 20 RPS，90 秒和 180 秒后分别预测可承接 41 和 69 RPS。指南说明如何选择容量、成本或首 Token 时延目标，核对剩余流量去向，以及申请严重告警触发的一次性冻结。扩流仍需重新审批。

| 任务 | 使用指南 |
|---|---|
| 登记前检查运行时、模型与分词器 | [OCI 与模型摘要核验](../examples/site/artifact.md) |
| 核对设备指标和容量测量 | [DCGM 与 MIG](../examples/site/dcgm.md) · [多画像校准与留出检查](../examples/site/profiles.md) |
| 验证生成就绪、切换备用节点和核销未决请求 | [双节点操作说明](../examples/site/readiness.md) |
| 比较前缀复用、传输和重算的成本 | [KV 离线回放](../examples/site/cache.md) |
| 配置组织登录和通知、预览签名账单、复核多集群升级 | [企业接入指南](../examples/platform/operations.md) |

## 本地验证

基础测试需要支持竞态检测的 Go 环境、Python 3.11+ 和 OpenSSL 3。安装 Helm 可运行 Chart 检查。[持续集成流程](../.github/workflows/verify.yml)还会运行 Chromium、etcd 测试并构建容器镜像。

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-test.txt
make check PYTHON=.venv/bin/python
```

集成测试还需要将 etcd 3.6 和对应版本的 `etcdutl` 加入 PATH。规模测试和压力测试应在资源充足的机器上分开运行。

```sh
export ETCD_BIN="$(command -v etcd)"
make integration PYTHON=.venv/bin/python
make fault-matrix PYTHON=.venv/bin/python
make atomic-scale
INFERSHIFT_ROLL_RENEWAL=1 make renewal-stress
```

[本机故障矩阵](../tools/fault_matrix.py)按 F01 到 F18 分组报告，缺失、跳过或失败均不会判为通过。测试使用 CPU 夹具和回环服务，现场验收单独进行。

[规模测试](../internal/compute/atomic_scale_test.go)使用两个本地 etcd 实例、mTLS 和 2,000 个资源池的合成容量数据。最大授权组包含 16 个入口、4,096 条路由。启用上面的切换选项后，压测每批替换 4 个网关，逐次检查续租是否在 3.5 秒内完成、旧许可到期前能否读回新许可。租约为 8 秒。

<details>
<summary>运行并核验连续 24 小时本地稳定性测试</summary>

每轮使用全新目录，保持主机唤醒，并预留至少 2 GiB 空间。测试在前台运行。

```sh
make build soak-probe
run_dir="$(mktemp -d)"
echo "$run_dir"
.venv/bin/python -B tests/soak_local.py --etcd "$(command -v etcd)" \
  --probe "$PWD/tests/soak_probe.sh" --renewal --status "$run_dir/status.json" \
  > "$run_dir/result.log"
.venv/bin/python tools/verify_soak.py --require-blob-gc --require-renewal --require-follow --require-resources "$run_dir"
```

探针每 5 分钟新建一个 4,096 路由的授权组，连续验证 3 次续租。只有核验命令退出码为 0 且状态文件中 `dayPassed: true`，才能确认全天通过。这项测试覆盖控制面连续运行，单个授权组只在探针执行期间存在。

每轮还使用 CPU 夹具验证故障期间、续租后和恢复后的请求交付。API 和规划器每个完整小时需采集至少 90% 的资源样本。若连续三个小时的最低值逐小时上涨，且堆内存累计增长至少 32 MiB 或 goroutine 增加至少 64 个，需先排查再验收。

</details>

## 接入真实集群

受管路由的故障隔离、回切和独立核销部署见[接入指南](../examples/site/readiness.md)。[逐请求采集](../examples/site/lifecycle.md)仅支持已验证契约的统一推理引擎。[容量持续校准](../examples/site/profiles.md)不会自动放量。

先做只读观测。[站点示例](../examples/fleet/b.json)使用保留地址。下面的命令只在本地渲染 Kubernetes 对象，不会向集群提交变更。

```sh
python3 -B deploy/observer/render.py examples/fleet/b.json
```

实际部署时，将各[站点配置](../examples/fleet)复制到私有目录，核对 Prometheus 地址、CA、只读令牌、指标标签和预期目标数量。参考部署使用三个可调度可用区和预先创建的 `prom-reader` Secret。每个站点至少需要两个观测副本在同一个有效时间窗内给出一致结果。证据不足时，多站点读取工具返回 `UNKNOWN`，退出码为 2。

剩余容量需要在目标硬件上标定，单靠已观测吞吐量无法推算。开启写入前请在[现场验收表](../examples/field-report.md)记录延迟、故障演练结果和回退条件。

## 项目索引

- [控制面 API](../contracts/openapi.yaml) · [组织管理与演练](../contracts/operations.yaml) · [上游路由](../contracts/upstream.yaml)
- [GPU 清单与模型部署](../deploy/agent) · [算力接口](../contracts/compute.yaml) · [站点采集](../deploy/site) · [客户端 SDK](../sdk)
- [仿真与成本分析](../contracts/insights.yaml) · [导出示例](../examples/site/exports.json) · [第三方声明](THIRD_PARTY_NOTICES.txt)
