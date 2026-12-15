# 双节点模型预热、故障切换与未决请求核销

适用于使用 [BoundEngine](../../sdk/infershift_runtime.py) 的单模型 ASGI 后端和 [区域路由器](../../deploy/router/values.yaml)。两个功能均需显式启用，先升级模型服务，再开启路由检查。启用前确认测试 token 范围、预热负载和本地并发余量适合当前模型。

## 生成就绪

在引擎进程内部包装已加载的模型。安装同版本的 SDK 和 site worker。将 `app` 指向内部 ASGI 应用，禁止指向自身。若引擎需要内部鉴权，从挂载的密钥读取专用字节串作为 `bearer`。运行时对象在模型加载期间保持同一实例，重新加载必须替换实例。

```python
from infershift_runtime import BoundEngine
from workers.site_warmup import GenerationWarmup

middleware = BoundEngine(
    app, live,
    warmup=GenerationWarmup(engine="vllm", concurrency=4,
                             ttft_ms=250, tpot_ms=50, deadline_ms=6000),
)
```

- 初始化期间和模型重新加载后，第一次健康检查会在后台触发真实生成。除独立授权的监控接口外，预热完成前返回 503。探针安排应给模型加载和预热留出时间，避免将就绪探针失败当作进程死亡。
- 合成输入为 256 个 token，固定输出 16 个 token。先验证单请求，再验证并发批次，每级需要连续三轮全部达标。仅当并发设为 1 时省略第二级。每级最多十轮，每次最长 60 秒，总时限 120 秒。失败时保持未就绪，至少五秒后才允许新一轮。预热流量计入引擎统计，容量采集应在就绪后取基线。
- 采样复用基准工具的流式计量规则，检查模型、终止帧、输入和生成用量。预热不会使用业务请求内容。检查 `GET /health` 是否返回 200、`X-InferShift-Warm: ready` 和正确的模型版本、部署修订与分词器摘要。

## 路由与限额

确认全部目标支持上述契约后，设置路由 Chart 的 `config.Regional.ReadinessTimeoutMS`。可选范围 1–5000 毫秒，0 保留旧协议。500 毫秒是双节点隔离测试的配置。该检查每次申请 START 前会额外访问所选路径上的 /health。超时预算按路径设置，应结合链路实测和首 token 目标调整。

链路故障或就绪证明不匹配时，路由器隔离失败目标 30 秒，在已批准的候选路径和 MaxPools 限制内改选。健康检查本身不扣减生成配额。其他可行路由仍需完整校验签名配额。没有可用路径时拒绝请求。开始执行后遇到未知结果时禁止重放，保留 HOLD，直到完成独立核对。重复请求只读回原记录。

## 核销

先通过已有授权流程收紧故障路由至零，核对已安装的零授权 ID。独立采集端确认排队、重试、在途、KV 均为零，逐请求提供 `release.v1` 中的 `gateway.terminal` 和 `engine.kv_released` 两条记录。每条都要匹配零授权和水位。全局空闲指标不能单独证明某个请求已经终止。不得据超时或断线自动构造收据。

在相互独立的进程中运行两个 bridge，各自使用独立的凭据、持久数据库与只读收据副本。网关使用 ReconcilerURI，区域路由器使用 OperatorURI。凭据目录包含 ca.crt、tls.crt、tls.key 和不少于 32 字节的 evidence.key。下面的命令仅处理各自挂载的证据，不签发授权。

```sh
infershift-bridge --gateway --endpoint "$GATEWAY" --credentials "$RECONCILER" \
  --inbox "$DRAIN_INBOX" --db "$DRAIN_DB"
infershift-bridge --resolutions --endpoint "$ROUTER" --credentials "$OPERATOR" \
  --inbox "$REVIEW_INBOX" --db "$REVIEW_DB"
```

网关按每批最多 48 张票据核销。操作端读取匹配的 HOLD，提交绑定路由、计划、零授权和水位的复核。路由器独立向网关查询 Closure。缺失证据、错误水位、仍在执行或未排空时均禁止核销。操作端每份文件最多处理 4096 个 ID，最多扫描 256 页。仅支持已终止请求的自动复核。未执行、仍在 STARTING 或无法关联的请求按原人工核验流程处理。

检查网关 Active、Settled 和 Drained 以及路由器的 RECONCILED 记录。核销不会增加成功交付数，也不会重新开启配额。使用 `--status --db` 核对失败任务。回退时先摘除不兼容的目标，再停用探针配置，保留待处理证据及数据库。恢复流量仍需独立的有效授权。

## 受管部署与回退

使用 [recovery.yaml](../../deploy/router/recovery.yaml) 作为双池配置起点。先替换镜像、证书、目标、允许网段、模型和分词器摘要。默认仍关闭 Guarded。只在隔离验证过每个目标的健康协议并取得对应审批后启用。普通入口只使用就绪 Service。独立操作端地址后缀为 `-operator`，允许在零额度时读取未就绪副本上的 HOLD。证书须覆盖该地址，网络策略须包含操作端地址，服务端校验 OperatorURI。禁止将业务入口指向该 Service。

为模型服务挂载[预热配置](generation.json)。将模型进程中已加载的 Runtime 传给下列包装器。升级前确认已安装的实际推理软件包版本和目录一致，启用缓存读回时要求引擎返回真实缓存用量。

```python
from pathlib import Path
from infershift_runtime import BoundEngine
from workers.site_warmup import GenerationWarmup
from workers.lifecycle_asgi import LifecycleMiddleware

probe = GenerationWarmup.from_file(Path("/etc/infershift/generation.json"))
engine = BoundEngine(app, live, engine=probe.engine, warmup=probe)
listener = LifecycleMiddleware(engine)
```

按[逐请求证据指南](lifecycle.md)部署 vLLM 调度器与事件汇总。分开部署 [gateway](../../deploy/bridge/gateway.yaml) 和 [resolutions](../../deploy/bridge/resolutions.yaml) 两个 Helm release。两个进程使用不同的 mTLS Secret、数据库和独立的身份。向二者挂载同一份只读、不可变的 release.v1 收据。各站点将示例镜像固定到已验证的摘要。先分发新旧信任链，再更新叶证书，增加各 release 的 credentialsRevision 触发受控重启。校验身份与待处理队列后才移除旧信任链。不要在原有 PVC 上切换角色或修改目的地址。

受管刷新遇到局部故障时，只有已经完整验证且授权仍连续的路由可继续工作。保持健康池硬上限，隔离异常池。部分覆盖不能通过完整业务验收。证据过期、持续不达标或所有池不可用时停止放量，核对 HOLD、零授权与排空结果。回退前停止新授权，保存未决记录、数据库与签名页。先恢复兼容的消费端，再恢复旧配置。禁止用回退复活旧授权。
