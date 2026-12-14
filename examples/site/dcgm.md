# 用 DCGM 指标生成 MIG 节点读回

独立计量进程可以调用 `workers.site_metrics.dcgm_partitions(node, stamp, raw, now, key)`，或者在源码仓库根目录按下列方式运行一次转换。输出沿用采集器 `node --partitions` 的签名格式。转换器只读本地文件、发布站点证据，不配置驱动、调整分区或申请流量。

```sh
python3 -B tools/site_dcgm.py \
  --config /etc/infershift/node.json --credentials /run/mig-auth \
  --metrics /run/measurement/dcgm.prom --stamp /run/measurement/dcgm.json \
  --output /run/telemetry
```

使用独立账户和专用输出目录。只有该节点的计量进程可以写入。`--credentials` 只提供该节点的 `<uid>.mig.key`，与节点签名密钥不同，长度 32 至 4,096 字节。成功后原子写入 `/run/telemetry/mig.json`，节点采集器只读此文件。缺测或冲突会撤下旧文件并返回 `UNKNOWN`。无法撤下时返回 `withdrawal-failed`，应停止消费并核查目录权限。停用时停止转换和对应采集，等待旧读回失效，不将 MIG 数量折算成整卡。

## 需要两个同批输入

- [指标样例](dcgm.prom)使用 [NVIDIA DCGM Exporter 标签](https://docs.nvidia.com/datacenter/dcgm/latest/reference/dcgm-exporter-metrics.html)。按物理卡 UUID、`GPU_I_ID` 和 `GPU_I_PROFILE` 绑定单个 GPU 实例，支持 `UUID` 或 `uuid`。每张切片父卡也必须有独立整卡活动率。缺失、重复、切片不符、混用两组名称或出现 `GPU_CI_ID` 均拒绝。按单节点一次提交，最大 4 MiB。
- [计量样例](dcgm.json)和 [Schema](dcgm.schema.json)给出可信站点计量器需独立提供的 GI 编号、MIG UUID、父卡、规格和健康位。配置使用[分区节点格式](node-mig.json)。`At` 为所有相关测量中最早的 UTC 秒，当前年龄须在 0 至 44 秒内。`generation` 为本次授权分区代际，重分区后必须提高。`metricsSha256` 为指标原始字节含换行的 SHA-256 小写十六进制摘要，防止文件错配。

| 输入组 | 图形引擎活动率 | 已用和空闲显存 |
|---|---|---|
| 原有字段 | DCGM_FI_PROF_GR_ENGINE_ACTIVE | DCGM_FI_DEV_FB_USED、DCGM_FI_DEV_FB_FREE，单位 MiB |
| 字节字段 | DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO | DCGM_FI_DEV_FB_USED_BYTES、DCGM_FI_DEV_FB_FREE_BYTES，单位字节 |

两种活动率均按 0 至 1 读取，向上取整为百分数。只有站点确认此量满足利用率口径时才启用。显存总量为已用与空闲之和向下取整至 MiB，排除保留显存。已用量向上取整。请按实际导出字段配置，核对 [NVIDIA 版本与单位变化](https://docs.nvidia.com/datacenter/cloud-native/gpu-operator/latest/release-notes.html)。

[导出端会返回缓存采样](https://docs.nvidia.com/datacenter/dcgm/latest/gpu-telemetry/dcgm-exporter.html)。禁止以抓取或文件修改时间代替最早采样时间。摘要无法证明采集方身份，输入目录必须由受信的独立计量器控制。未验证 GI 映射、健康、时间或实际硬件支持时不要签名。节点仍须通过独立驱动清单、父子关系、规格、分区状态和密钥核验。样例时间固定，仅供下列本地测试使用。

```sh
python3 -B -m unittest discover -s tests -p 'test_site_dcgm.py' -v
```

## 不支持 MIG 的整卡

部分驱动在 `nvidia-smi topo -m` 表头中加入下划线与复位控制符。节点只过滤表头的这两种格式。整卡的 MIG 当前与待生效状态均为 `[N/A]` 时，现场采集器通过 `libnvidia-ml.so.1` 按同一 UUID 查询能力。仅当 NVML 明确返回不支持 MIG 时才能继续。离线输入、动态库不可用、状态不一致、权限不足和切片配置都不能使用这一例外。
