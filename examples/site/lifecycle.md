# vLLM 逐请求终止与 KV 释放证据

本适配器支持 vLLM 0.11.1 V1 的单引擎、统一推理、同步调度模式。每个 HTTP 请求只允许一个提示和一次采样。分离式预填充与解码、外部 KV 或编码器连接器、异步调度、束搜索和多候选不在自动核销范围内。升级 vLLM 前重新验证[调度器](https://github.com/vllm-project/vllm/blob/v0.11.1/vllm/v1/core/sched/scheduler.py)、[缓存组](https://github.com/vllm-project/vllm/blob/v0.11.1/vllm/v1/core/single_type_kv_cache_manager.py)和[块池](https://github.com/vllm-project/vllm/blob/v0.11.1/vllm/v1/core/block_pool.py)的接口及语义。

## 接入

1. 在模型服务、导出端和汇总端安装同版 site worker。模型服务还需安装 SDK。先升级区域路由器，使其在获准的统一生成调用中写入 `X-Request-ID`、`X-InferShift-Plan`、`X-InferShift-Route`，并在转发结束后保存 `TerminalMS`。
2. 只允许已认证的区域路由器访问生成入口。入口代理必须清理外部同名头。每个目标使用独立的持久本地目录，ASGI 和调度器共享同一个 SQLite 文件。限制目录和备份的访问权限，保留 WAL 文件。禁止多个引擎复用来源身份或复制运行中的数据库主文件。
3. 设置目标 ID 为该引擎在路由器中的 `Trace.Target`。在现有 vLLM 启动参数中加入自定义调度器，保留原有鉴权、TLS、模型和并发配置。

```sh
umask 077
export VLLM_USE_V1=1
export INFERSHIFT_LIFECYCLE_TARGET="$ROUTER_TARGET"
export INFERSHIFT_LIFECYCLE_DB="$PERSISTENT_DIR/lifecycle.db"
vllm serve "$MODEL" --scheduler-cls workers.vllm_scheduler.LifecycleScheduler \
  --middleware "$AUTHENTICATED_MIDDLEWARE" "$@"
```

在认证成功之后、[BoundEngine](readiness.md) 之前接入采集。以下对象每个 ASGI 进程创建一次。若外层应用自行处理进程生命周期，退出前先排空调用，再执行 `listener.close()`。

```python
from infershift_runtime import BoundEngine
from workers.lifecycle_asgi import LifecycleMiddleware

bound = BoundEngine(app, live, slots=64, warmup=warmup)
listener = LifecycleMiddleware(bound, slots=64)
```

内部预热直接调用引擎，健康、分词和指标请求不会写入生成证据。缺少或重复关联头、批量提示和多候选生成被拒绝。同一路由、计划和请求 ID 重复提交返回 409，不会重复生成。仅允许隔离压测环境显式启用 `allow_unbound=True`，缺少计划及路由的压测请求不参与核销。

## 证据如何产生

| 记录 | 采集位置和含义 |
|---|---|
| `accepted` | ASGI 在转发前持久绑定网关请求、计划、路由与唯一引擎 ID。文本请求使用 `cmpl-is-<随机值>-0`，对话请求使用 `chatcmpl-is-<随机值>`。 |
| `queued`、`running` | 调度器入队成功、首次出现在新调度请求集合。再次解码和抢占恢复不会产生第二次开始事件。 |
| `finished`、`cancelled`、`ignored` | 按 vLLM 终止状态区分正常停止或达到长度上限、明确中止、引擎忽略。调度器异常写入 `failed` 并继续抛出错误。 |
| `kv_released` | 终态释放函数成功返回，调度表和每组的请求引用均已移除，逐块引用计数按请求持有量减少。前缀缓存可能仍有其他持有者。正常完成必须有实际块，排队取消可以尚未分配。 |
| `returned`、`disconnected`、`error` | ASGI 完整返回 200、连接或任务中断、其他失败。此记录本身不能证明模型停止或客户端成功接收。 |

两进程各自的启动标识随事件持久化。调度器重启后不能补写旧请求的释放证据。抢占期间的暂时释放、全局空闲、超时、租约到期和进程退出均不能触发核销。数据库不记录提示、生成内容或凭据。

## 签名、传输与续传

每个目标在导出与汇总两端单独配置同一份 32–4096 字节随机密钥。模型服务无需持有该密钥或网关凭据。使用可信只读导出进程，保护原始事件、签名文件和汇总库。每个区域信任域使用独立汇总库。

```sh
python3 -B -m workers.lifecycle export --db "$INFERSHIFT_LIFECYCLE_DB" \
  --target "$ROUTER_TARGET" --key "$TARGET_KEY" --after "$ACK" --out "$PAGE_FILE"

python3 -B -m workers.lifecycle ingest --db "$ARCHIVE_DB" \
  --target "$ROUTER_TARGET" --key "$TARGET_KEY" --input "$PAGE_FILE"

python3 -B -m workers.lifecycle status --db "$ARCHIVE_DB" --target "$ROUTER_TARGET"
```

首次导出用 `ACK=0`。每页最多 4096 条。导出完成后通过现有受保护通道将文件传给汇总端，使用唯一输出文件名并保存原件。汇总端校验 HMAC-SHA256、目标、持久来源 ID、单调序号与事件格式后事务落库。断线或重启后从汇总端 `ack` 继续，直到它等于已导出的 `head`。导出端的 `last` 仅表示本页末尾。重复页幂等，乱序页暂存至缺口补齐。同序号异内容、来源替换或密钥绑定冲突需停用该来源并人工检查。状态中 `unconfirmed` 展示至多 48 个未确认请求，`truncated` 表示还有更多。

## 制作排空收据

先按既有流程将故障路由收紧至零。导入所有相关目标的最新完整事件页。分别使用获授权的 mTLS 身份取得下列只读结果，交给独立的汇总进程。输入文件必须来自可信读取端，禁止直接接收外部上传。

- `PENDING` 保存网关 `POST /internal/pending` 的响应对象。请求体的 `Route` 为 `ingress/pool/class`。
- `HOLDS` 保存同一区域路由器 `GET /v1/routing/resolutions` 返回的 `Rows` 数组，按 `After` 游标读取后续页并合并。保持原始时间、请求 ID 和目标不变。

```sh
python3 -B -m workers.lifecycle release --db "$ARCHIVE_DB" \
  --pending "$PENDING" --holds "$HOLDS" --out "$RELEASE_JSON"
```

命令使用当前整秒为水位。须晚于网关 `Since` 且覆盖每条事件及终止时间。预留网关配置的时钟偏差，确认双端时钟同步。网关拒绝超过 10 秒的过期水位。过期时重新读取现场并生成新文件，不能修改原收据。

只处理 1–4096 个匹配活动票据的 `HOLD`。路由器必须已结束转发并持久化 `TerminalMS`。每个请求还须匹配同一计划、路由和目标，具有完整入队、终态和实际 KV 释放记录。正常完成须观察到调度执行和 ASGI 完整返回。中断只有在调度器明确取消且验证释放时才能核销。适配器按这组请求证明排队、重试、执行及 KV 占用均已结束，写出 `release.v1` 中的 `gateway.terminal` 和 `engine.kv_released`。前者采用路由器终止时间，后者采用各自的释放时间。使用[两个独立 bridge](readiness.md#核销)处理同一份不可变收据，核对网关排空和路由器复核结果。

不完整的调用链、尚在执行、时序矛盾、未确认异常、跨进程重启拼接、来源冲突和缺失证据均保留占用。先补传缺页，仍无法证明时转人工复核。磁盘写入故障时暂停该来源的自动核销，保留原库与现场。日志与汇总库不按 TTL 自动删除，需监控磁盘空间。回退前先停用对应路径并核对未决请求，保存两端数据库、签名页和 bridge 发件箱，再移除自定义调度器与中间件。恢复流量须另行取得有效授权。

## 分身份读取核销输入

用两个身份分别执行下列读取。通过受保护的只读卷传递已完成的文件，每次新建独立目录。不要把两套凭证放在同一个容器中。

```sh
python3 -B -m workers.recovery_readback --route "$ROUTE" \
  --endpoint "$GATEWAY" --credentials "$RECONCILER" --out "$PENDING"
python3 -B -m workers.recovery_readback --pending "$PENDING" \
  --endpoint "$ROUTER_OPERATOR" --credentials "$OPERATOR" --out "$HOLDS"
```

最多 48 张活动票据时按 ID 查询当前尝试。更大批次读取不超过 256 页的待处理记录。目标、计划、数量或状态不一致时停止核销，转人工检查。读取操作本身不会签发、排空或重新执行任何请求。
