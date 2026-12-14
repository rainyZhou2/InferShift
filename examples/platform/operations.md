# 企业接入与多集群发布核验

以下命令从仓库根目录运行。样例使用保留域名、合成账单和虚构的命名空间 UID。只在私有目录替换目标与凭据，按角色限制读取权限。

## 配置通知

将 [providers.json](providers.json) 的私有副本以 `channels.json` 挂载给 API 和 planner。两者传入相同的 `-channels` 和 `-provider-ca` 配置。使用 [控制面 Chart](../../deploy/control) 时，启用 `channels.enabled`，将 `channels.allowedCIDRs` 限定为经过审核的出站网段，并在两个角色各自的凭据 Secret 中挂载 `channels.json` 与 `provider-ca.crt`。只有 planner 对外投递。未配置时默认不发消息。

每个租户和作用域最多四个通道，ID 在域内唯一。保留全部字段，未用字段填空字符串。Level 为空表示全部告警，critical 表示只接收严重告警。完整 URL 和密钥始终留在部署侧，不进入控制台或投递队列。

| Kind | 配置 | 接收条件 |
|---|---|---|
| feishu | HTTPS 机器人地址，启用签名时填写 Secret | 2xx 且 code 为 0 |
| dingtalk | 含 access_token 的 HTTPS 机器人地址，可填写签名 Secret | 2xx 且 errcode 为 0 |
| wecom | 含 key 的 HTTPS 机器人地址，Secret 留空 | 2xx 且 errcode 为 0 |
| pagerduty | 对应区域的 HTTPS 地址，路径为 `/v2/enqueue`，无查询串。Secret 为集成密钥 | 202 且 status 为 success，回传的 dedup_key 须与提交值相同 |
| email | [邮件示例](channels.json)中使用隐式 TLS 465，单通道一个收件人 | SMTP 接受投递 |

按 [PagerDuty Events API v2](https://github.com/PagerDuty/api-schema/blob/main/reference/events-v2/openapiv3.json) 发送 trigger 和 resolve，关联键由租户作用域、集群、通道 ID 与告警 ID 共同确定。打开和恢复使用相同关联键。HTTP 接收成功仅表示接收端已接受，值班人员是否收到消息需另行确认。

通知通道页可查看队列、暂停新事件或重新投递已阻塞的队首。HTTP 通道不跟随重定向。重定向和通常的 4xx 拒绝立即阻塞，408、425、429 允许重试。429 和 503 的 Retry-After 支持秒数与 HTTP 日期，最多采用一小时。临时故障沿用退避和抖动，最多尝试十次。同一告警按顺序处理，响应丢失可能造成重复消息。重新入队前先核对接收端。暂停仅影响新事件，替换通道归属或下线前需先核对已入队的事件和未结告警。

## 组织登录

使用 [oidc.json](oidc.json) 与独立预置信任的 `oidc.pub`，公钥为 PKIX PEM，支持 Ed25519 或至少 2048 位 RSA。API 传入 `-oidc` 目录和 `-provider-ca` 信任包。身份服务注册公开的 PKCE 客户端，回调路径为 `/auth/callback`。用户的外部 subject、本地主体和角色需同时符合部署绑定与当前项目成员记录。

浏览器通过 mTLS 打开 `/auth/start`。一次性回调状态在五分钟后失效，绑定登录 Cookie 和客户端证书。若返回 [RFC 9207 的 iss 参数](https://www.rfc-editor.org/rfc/rfc9207.html)，其值必须唯一且与配置完全一致。令牌端点仅接受一个不超过 64 KiB 的 JSON 对象。含错误、重复字段或尾随对象的响应均拒绝。会话最多持续十五分钟，并受 ID Token 到期时间限制。会话 API 请求与 `POST /auth/logout` 必须带 `X-InferShift: console`。切换客户端证书或禁用成员会使会话不可用。

## 导入供应方签名账单

使用 [原件格式](statement.json)。供应方需对文件原始字节提供 64 字节 Ed25519 分离签名。通过独立渠道预置 PKIX PEM 公钥。金额使用人民币微元，ThroughDay 为含当天的 UTC 纪元日，须与服务端 30 天账期一致。每份原件包含项目该账期的全部账单行，最多 8192 行。集群须已在项目内登记。

私有凭据目录需含 `ca.crt`、`tls.crt`、`tls.key` 和 `token`。令牌须绑定同一客户端证书，写入需 operator 身份。预览会先在本地验签，再通过 TLS 1.3 读取当前项目账本，不提交任何行。

```sh
python3 -B tools/import_invoice.py statement.json statement.sig issuer.pub \
  --api "$CONTROL_ORIGIN" --credentials "$CREDENTIALS"
```

确认 READY、项目、账期、原件摘要、密钥指纹和 missing 清单后，在同一命令末尾加 `--apply`。工具只提交漏记行，逐行发送幂等键和账本预期版本。已存在的行不会覆盖。每行独立提交，首次失败或达到 120 秒提交时限后停止新增请求并重新读取账本。已提交的行不会自动撤销。

| 状态 | 退出码 | 含义与处理 |
|---|---|---|
| READY / MATCH | 0 | 预览存在漏记行 / 最新读回与原件逐行一致 |
| UNVERIFIED | 1 | 无法验签、读取或核对项目及账期，未开始导入 |
| CONFLICT | 2 | 有多记或变更的行，核查原件和项目归属 |
| PARTIAL | 2 | 最新读回仍有缺行，排除失败原因后用相同原件重新预览 |
| UNCONFIRMED | 2 | 提交后读回失败或版本倒退，保留输出，先核查账本版本再重新预览 |

导出预算后可运行 `python3 -B tools/verify_invoice.py budget.json statement.json statement.sig issuer.pub` 独立复核。核对的是签名账单行，云供应商的原始用量、扣费及付款状态仍需独立核实。

## 离线核对多集群安装和升级

[发布计划](rollout/plan.json) 使用一份本地控制面 Helm 包和各集群单独的 values 文件。先部署非 Guarded 的管理集群 API 与 planner，再按清单顺序部署各区域 gateway。版本号 0 表示安装，正数表示从该修订升级。仅支持本阶段的角色组合。预检不读取用户 kubeconfig，也不执行安装、升级或流量操作。

```sh
work=$(mktemp -d)
cp examples/platform/rollout/* "$work/"
helm package deploy/control -d "$work"
mv "$work"/infershift-*.tgz "$work/release.tgz"
python3 -B tools/rollout_plan.py "$work/plan.json"
```

实际发布时用现场已核实的 context、namespace、namespaceUID、release 和当前 revision 替换样例，换成受信发布包与已锁定镜像，所有输入文件放在计划目录下。预检核对渲染后的工作负载、角色、信任代际、管理身份、区域 Audience 和重复 etcd 地址。不同 context 或域名可能仍指向同一实际集群，需由部署方另行核实物理隔离。

1. 首次运行返回 REVIEW_REQUIRED。审查目标与顺序后记录顶层 digest。将其传给 `--reviewed`，返回的 next 标明当前应核对的目标。
2. 对该目标单独运行 [rollout.py](../../tools/rollout.py) 的现场预检。使用相同的 chart、values、context、namespace 和 release，指定独立受信的 kubeconfig。要求现场预检 digest 与 next.digest 一致。发生配置漂移、连接错误或执行结果未知时停止，核对实际修订和工作负载。
3. 现场操作需独立授权。保留 rollout.py 完成部署和状态检查后输出的完整 JSON 回执。按部署顺序重复提供 `--receipt`，每次复核都从第一份回执开始。旧回执、顺序错误、状态不符或计划变化会得到 BLOCKED 并返回 1。

```sh
python3 -B tools/rollout_plan.py "$work/plan.json" --reviewed "$PLAN_DIGEST"
python3 -B tools/rollout_plan.py "$work/plan.json" --reviewed "$PLAN_DIGEST" \
  --receipt "$CONTROL_RECEIPT" --receipt "$EAST_RECEIPT"
```

所有回执匹配后返回 RECEIPTS_MATCH。离线检查仅验证提供的文件彼此一致，无法验证回执来源或实时集群健康。计划摘要不代表审批，回执应由受信发布系统留存。需要回退时先停止后续步骤，在现场确认当前状态后重新编制并审核回退计划。
