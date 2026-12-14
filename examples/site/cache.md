# 站点内的 KV 前缀回放

在仓库根目录用 Python 3.11+ 运行[两副本样例](cache.json)。安装 SDK 后可将模块名改为 `infershift_cache`。工具只读取一个本地文件，输出到标准输出。

```sh
python3 -B -m sdk.infershift_cache examples/site/cache.json
```

样例在 200 ms 截点查询 51 个输入 Token。副本 1 的 HBM 有 16 个连续 Token，需要再算 35 个。按样例的 1,000 Token/s，耗时估计为 35 ms。若外部恢复两个完整块，传输 1,600 字节、目标占用 2,048 字节，排队和往返共 3 ms，线上传输 16 ms，余下 3 个 Token 重算 3 ms，预计总计 22 ms。副本 2 已驱逐首块，51 个 Token 全部重算。

## 采集约定

在可信站点的引擎回调里，按[输入 Schema](cache.schema.json)构建独立观察窗口。可以直接调用 `replay(data)`。只在授权共享域内比较链，禁用共享时直接采用全冷基线。输入为本地敏感证据，严禁把文件、块标识或密钥发往其他域、日志和指标系统。

1. 用部署方核准的模型、分词器、模板、适配器、位置编码、KV 布局和共享权限的 SHA-256 小写十六进制摘要构造编码器。无适配器等情况使用明确版本化的空配置摘要。每个共享域与密钥世代使用独立随机密钥，至少 32 字节。输入链、存储事件必须分别来自实际请求与目标副本。只保留编码器给出的 `binding` 和 `block`，避免写入未加密钥的摘要、Token ID、请求或用户标识。
2. 为每个目标分配观察窗口内唯一的整数 `slot`，单独声明 `binding` 和 `keyEpoch`。不匹配时该副本采用全冷估计。下例的 `digests` 是上述七项摘要组成的字典，`blocks` 是引擎按顺序提供的原始块摘要与有效 Token 数。
3. 每个副本以空缓存的 `RESET` 开始，事件序号从 1 连续递增至独立核对的 `lastSeq`。后续重置须提高代际，序号继续递增。UTC 毫秒时间单调不减，事件截取到 `atMs` 为止，完整性水位 `watermarkMs` 须覆盖该时刻。仅接收已读回的完整块。父块为前一个块的键，根块父键为空。重存或换层先发 `EVICT`，再发 `STORE`。驱逐后重存父块不会复活旧子块。
4. `maxReuseTokens` 来自目标引擎的可复用上限，至少保留最后一个 Token 的工作量。只计完整块。块在 `untilMs` 时刻失效。时间戳须已计入时钟偏差和采集延迟。输入文件最多 32 MiB，256 个副本，合计 65,536 条事件，查询链最多 4,096 个块。

```python
from infershift_cache import PrefixEncoder

def query_chain(key, epoch, digests, blocks):
    encoder = PrefixEncoder(key, epoch, **digests)
    chain, previous = [], ""
    for digest, length in blocks:
        previous = encoder.block(digest, length, previous)
        chain.append(dict(block=previous, tokens=length))
    return dict(binding=encoder.binding, keyEpoch=epoch, chain=chain)
```

## 如何解释结果

`localTokens` 只计本副本连续有效的 HBM 前缀。`localStop` 表明停止原因。`localAgeMs` 是最老已计块的年龄，`localUntilMs` 是最早失效时间。未计本地块时两者均为 null。各副本是同一请求的备选路径，不能相加。

只有确认允许访问该外部缓存、整条链能使用同一次批量传输、且已提供独立校准的速度与预算时才填 `transfer`。带宽以字节每秒计，RTT 和排队以毫秒计。按一次批量请求、传输与重算串行估计，向上取整至毫秒。每个外部块都要计量实际线上字节和目标内存成本。仅在全部前缀块可存活至预计到达、两项预算足够、且相对本地重算有严格收益时返回 `projection`，等收益时取更短的前缀。其余情况查看 `transferStatus`。未模拟带宽竞争、抢占、动态批处理或未来驱逐。

工具返回 `REPLAY_ONLY`。事件缺口、乱序、载荷冲突、越界及未知字段使 CLI 返回非零和 `UNKNOWN`，SDK 抛出 ValueError。上游负责证明事件来源、水位、现场代际和时钟的真实性。工具不实际传输 KV，不提交缓存命中、容量、授权或路由变更。受管路径继续使用全冷假设，实际引擎工作仍由 Recorder.work 独立记录。
