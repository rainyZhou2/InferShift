# 登记前核验 OCI 模型制品

在隔离主机上，用 Python 3.11+ 复核一个已经下载的 OCI 镜像和两份单独暂存的模型文件。命令只读本地输入，在标准输出写入 JSON，不访问仓库、不解压镜像、不启动容器，也不提交登记。

## 输入

- 从独立受信渠道取得完整的 `仓库/模型@sha256:镜像清单摘要`。固定单个平台的镜像 manifest，不接受标签、镜像索引摘要或配置摘要。不要根据待核验目录自动生成此参数。
- `--layout` 指向含 `oci-layout`、`index.json`、`blobs/sha256/` 的 OCI 1.0.0 目录。核验期间使用静态只读副本。索引中必须能唯一定位指定 manifest。工具支持 OCI image manifest 和 OCI config，层支持 tar、tar+gzip、tar+zstd。每份 JSON 最多 8 MiB，索引和层列表各最多 1,024 项。
- `--models` 指向含普通文件 `weights` 和 `tokenizer` 的目录，文件格式与站点 `/models/weights` 和 `/models/tokenizer` 一致。多分片模型由站点先封装为这两份制品。工具拒绝软链接、硬链接、特殊文件、空文件和重复引用的 blob。
- 若镜像配置的 `config.Env` 缺少下表中的任意项，须通过 `--expected` 提供独立审核的 [Artifact](../../contracts/compute.yaml) JSON 对象。它须完整包含下表的六个字段和与 `--image` 相同的 `Image`。工具将核对镜像内已有声明与审核清单的一致性。即使镜像声明完整，也可提供该文件进行交叉核对。

| 镜像配置中的变量 | 登记字段 |
|---|---|
| INFERSHIFT_MODEL | Model |
| INFERSHIFT_MODEL_VERSION | Version |
| INFERSHIFT_ENGINE | Engine |
| INFERSHIFT_RUNTIME_VERSION | RuntimeVersion |
| INFERSHIFT_WEIGHTS_DIGEST | WeightsDigest |
| INFERSHIFT_TOKENIZER_DIGEST | TokenizerDigest |

## 运行

在仓库根目录执行，将路径和已核准的环境变量替换为现场值。

~~~sh
python3 -B tools/verify_artifact.py \
  --layout /staging/oci --models /staging/models \
  --image "$APPROVED_IMAGE" --expected /approved/artifact.json
~~~

退出码 0 且 `Status` 为 `VERIFIED` 时，`Artifact` 给出待复核的七个登记字段。保留 `Evidence` 中的索引摘要、清单、配置、逐层摘要和字节数、平台、模型文件大小及绑定来源。`image-config` 表示镜像配置包含全部六项，`external-artifact` 表示版本等字段依赖独立清单。如提供清单，`ExpectedDigest` 是其原始文件摘要。输入不一致时返回退出码 2 和 `UNKNOWN`，不输出登记对象。

工具按 1 MiB 分块复算内容。压缩层只核对存储字节的摘要和大小，不验证解压后的 diff ID。单独提供的模型文件通过摘要和版本与声明关联。仍需独立核实供应方身份、镜像内实际文件及推理进程的加载来源，保留站点初始化容器和运行时读回校验。此报告没有上线授权效力。

无需 GPU 或凭据即可运行本地测试。

~~~sh
python3 -B -m unittest discover -s tests -p 'test_verify_artifact.py' -v
~~~
