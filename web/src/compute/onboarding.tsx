import { tr, localizedLabels, displayName } from "../i18n";
import { useState } from "react";
import { Download, KeyRound } from "lucide-react";
import { type Config, type Context, fresh, latest, saveJSON } from "../api";
import { Empty, Panel, State, useAction } from "../ui";
import { type Dashboard, useSnapshot, value } from "./common";
import { Permit } from "./resources";
import "./catalog.css";

const clouds: Record<string, string> = localizedLabels({
  private: "自建 Kubernetes",
  aws: "Amazon EKS",
  azure: "Azure AKS",
  gcp: "Google GKE",
  aliyun: "阿里云 ACK",
  tencent: "腾讯云 TKE",
  huawei: "华为云 CCE",
  other: "其他 Kubernetes",
});
type Binding = { UID: string; Cloud?: string; Config: Config };
type PermitPage = { Items: Binding[]; Next: string };
type Values = {
  image: string;
  clusterID: string;
  controlURL: string;
  credentialsSecret: string;
  workloadNamespace: string;
  apply: false;
  prometheusURL?: string;
  prometheusSecret?: string;
  siteOutputClaim?: string;
};

export function Onboarding(ctx: Context) {
  if (ctx.o.User.Role !== "operator")
    return (
      <Panel title={tr("多云集群接入")}>
        <Empty>{tr("需要操作员权限才能管理授权或生成接入配置。")}</Empty>
      </Panel>
    );
  return <Wizard ctx={ctx} />;
}

function Wizard({ ctx }: { ctx: Context }) {
  const [cloud, setCloud] = useState("private"),
    [editing, show] = useState(false),
    [selected, select] = useState(""),
    [pages, turn] = useState([""]);
  const after = pages.at(-1) || "";
  const permits = useSnapshot<PermitPage>(
    ctx,
    "compute/permits" + (after ? "?after=" + encodeURIComponent(after) : ""),
  );
  const dashboard = useSnapshot<Dashboard>(ctx);
  const current = permits.data?.Items.find((p) => p.Config.ID === selected);
  const finish = (message: string) => {
    show(false);
    ctx.notify(message);
    permits.reload();
  };
  const next = permits.data?.Next;
  const pageTo = (items: string[]) => {
    turn(items);
    select("");
  };
  const cluster = ctx.o.Clusters.find((c) => c.ID === selected);
  const retired = cluster?.State === "RETIRED";
  const inventory = dashboard.data?.Clusters.find(
    (c) => c.Cluster === selected,
  );
  const sample = cluster && latest(cluster);
  const confirmed =
    !!inventory &&
    inventory.UID === current?.UID &&
    inventory.Source === current.Config.Source;
  const checks = [
    [
      tr("代理已按授权身份登记"),
      !!cluster &&
        cluster.Source === current?.Config.Source &&
        cluster.Pool === current.Config.Pool,
    ],
    [tr("设备清单与 UID 一致"), confirmed],
    [
      tr("设备证据有效"),
      confirmed &&
        !inventory?.DeviceConflict &&
        !!inventory &&
        ctx.o.Now < inventory.DeviceUntil,
    ],
    [
      tr("集群心跳新鲜且健康"),
      !!cluster && fresh(cluster, ctx.o) && !!sample?.Healthy,
    ],
    [
      tr("清单与心跳卡数一致"),
      confirmed && !!inventory?.GPUs && inventory.GPUs === sample?.GPUs,
    ],
  ] as const;
  return (
    <>
      <Panel title={tr("1 · 授权集群发现")}>
        <div className="onboarding">
          <div className="toolbar">
            <label>
              {tr("云环境")}
              <select value={cloud} onChange={(e) => setCloud(e.target.value)}>
                {Object.entries(clouds).map(([id, title]) => (
                  <option value={id} key={id}>
                    {title}
                  </option>
                ))}
              </select>
            </label>
            <button
              className="primary"
              disabled={!dashboard.data}
              onClick={() => show(true)}
            >
              <KeyRound />
              {tr("授权新集群")}
            </button>
          </div>
          <p>
            {tr(
              "在目标 Kubernetes 集群核对 kube-system UID，为每个集群单独分配观测身份、资源池和证书。云标识会随授权记录保存，跨云路由仍需单独配置。",
            )}
          </p>
          <pre>
            kubectl get namespace kube-system -o
            jsonpath='&#123;.metadata.uid&#125;'
          </pre>
          {dashboard.error}
        </div>
      </Panel>
      <Panel title={tr("2 · 配置只读代理")}>
        <div className="onboarding">
          {permits.error}
          <div className="toolbar">
            <label>
              {tr("已授权集群")}
              <select
                value={current ? selected : ""}
                onChange={(e) => select(e.target.value)}
              >
                <option value="">{tr("选择集群")}</option>
                {permits.data?.Items.map((p) => (
                  <option key={p.Config.ID} value={p.Config.ID}>
                    {displayName(ctx.o, p.Config)} · {p.Config.ID} ·{" "}
                    {clouds[p.Cloud || ""] || p.Cloud || tr("未标注云环境")}
                  </option>
                ))}
              </select>
            </label>
            {pages.length > 1 && (
              <button onClick={() => pageTo(pages.slice(0, -1))}>
                {tr("上一页")}
              </button>
            )}
            {next && (
              <button onClick={() => pageTo([...pages, next])}>
                {tr("下一页")}
              </button>
            )}
          </div>
          {selected && !current && permits.data && (
            <small>
              {tr("请在授权清单中翻页查找 ")}
              {selected}
              {tr("。")}
            </small>
          )}
          {current && (
            <>
              <div className="facts">
                <div>
                  <small>{tr("地域与资源池")}</small>
                  <b>
                    {current.Config.Region} · {current.Config.Pool}
                  </b>
                </div>
                <div>
                  <small>{tr("观测身份")}</small>
                  <b>{current.Config.Source}</b>
                </div>
                <div>
                  <small>{tr("集群 UID")}</small>
                  <b>{current.UID}</b>
                </div>
                <div>
                  <small>{tr("云标识")}</small>
                  <b>{current.Cloud || tr("未标注")}</b>
                </div>
              </div>
              {retired ? (
                <p>{tr("此集群已退役，保留原 UID 的绑定记录。")}</p>
              ) : (
                <AgentValues key={selected} permit={current} />
              )}
            </>
          )}
        </div>
      </Panel>
      {current && (
        <Panel
          title={tr("3 · 检查接入状态")}
          action={
            cluster ? (
              <State value={cluster.State} />
            ) : (
              <small>{tr("等待代理登记")}</small>
            )
          }
        >
          <div className="onboarding">
            <div className="checkList">
              {checks.map(([label, ok]) => (
                <div key={label}>
                  <span className={"chip " + (ok ? "ACTIVE" : "PENDING")}>
                    {ok ? tr("已通过") : tr("待核验")}
                  </span>
                  {label}
                </div>
              ))}
            </div>
            <p>
              {tr(
                "集群登记由授权代理发起。健康检查通过后，在集群管理中核对权限和设备，再决定是否启用。",
              )}
            </p>
            <div className="toolbar">
              <button
                onClick={() => {
                  dashboard.reload();
                  permits.reload();
                  void ctx.refresh();
                }}
              >
                {tr("刷新检查")}
              </button>
              {cluster && (
                <button onClick={() => ctx.open(cluster)}>
                  {tr("查看集群状态")}
                </button>
              )}
              {inventory && (
                <button onClick={() => ctx.go("resources")}>
                  {tr("核对设备")}
                </button>
              )}
            </div>
          </div>
        </Panel>
      )}
      {editing && dashboard.data && (
        <Permit
          ctx={ctx}
          cloud={cloud}
          data={dashboard.data}
          close={() => show(false)}
          finish={finish}
          onApproved={(id) => {
            turn([""]);
            select(id);
          }}
        />
      )}
    </>
  );
}

function httpsOrigin(input: string) {
  let parsed: URL | undefined;
  try {
    parsed = new URL(input);
  } catch {
    parsed = undefined;
  }
  if (
    !parsed ||
    parsed.protocol !== "https:" ||
    parsed.username ||
    parsed.password ||
    parsed.pathname !== "/" ||
    parsed.search ||
    parsed.hash ||
    !/^https:\/\/[^\s/@?#\\]+\/?$/.test(input)
  )
    throw Error(tr("请输入不含凭据、路径或查询参数的 HTTPS 地址。"));
  return parsed.origin;
}
function validName(input: string) {
  if (!/^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/.test(input))
    throw Error(
      tr("命名空间、PVC 与 Secret 名称仅支持小写字母、数字和中间连字符。"),
    );
  return input;
}

function AgentValues({ permit }: { permit: Binding }) {
  const [config, generate] = useState<Values>();
  const [source, setSource] = useState("cm");
  const { busy, error, run } = useAction();
  const file = "agent-" + permit.Config.ID;
  return (
    <>
      <p>
        {tr(
          "在代理命名空间预置含 ca.crt、tls.crt、tls.key 和 token 的 Secret。这里只填写对象名称。请勿粘贴证书、密钥、令牌或 kubeconfig。",
        )}
      </p>
      <form
        onChange={() => generate(undefined)}
        onSubmit={(e) => {
          e.preventDefault();
          const f = new FormData(e.currentTarget);
          run(async () => {
            const controlURL = httpsOrigin(value(f, "Control"));
            const credentialsSecret = validName(value(f, "Secret"));
            const workloadNamespace = validName(value(f, "Workload"));
            const image = value(f, "Image");
            if (
              !/^[a-z0-9]+([.-][a-z0-9]+)*(:[0-9]{1,5})?(\/[a-z0-9]+([._-][a-z0-9]+)*)+@sha256:[a-f0-9]{64}$/.test(
                image,
              )
            )
              throw Error(tr("请输入带 sha256 摘要的代理镜像地址。"));
            const values: Values = {
              controlURL,
              image,
              clusterID: permit.Config.ID,
              credentialsSecret,
              workloadNamespace,
              apply: false,
            };
            if (source === "site")
              values.siteOutputClaim = validName(value(f, "SiteClaim"));
            if (source === "prom") {
              values.prometheusURL = httpsOrigin(value(f, "PromURL"));
              values.prometheusSecret = validName(value(f, "PromSecret"));
              if (values.prometheusSecret === credentialsSecret)
                throw Error(tr("监控采集必须使用独立的只读 Secret。"));
            }
            generate(values);
          });
        }}
      >
        <div className="formGrid">
          <label>
            {tr("控制面 HTTPS 地址")}
            <input
              type="url"
              name="Control"
              required
              placeholder="https://control.example.org"
            />
          </label>
          <label>
            {tr("代理镜像")}
            <input
              name="Image"
              required
              maxLength={512}
              placeholder="registry.example.org/agent@sha256:…"
            />
          </label>
          <label>
            {tr("代理凭据 Secret 名称")}
            <input name="Secret" required defaultValue="infershift-agent" />
          </label>
          <label>
            {tr("推理命名空间")}
            <input name="Workload" required defaultValue="inference" />
          </label>
          <label>
            {tr("遥测来源")}
            <select value={source} onChange={(e) => setSource(e.target.value)}>
              <option value="cm">{tr("节点注解与 ConfigMap")}</option>
              <option value="site">{tr("站点采集器只读卷")}</option>
              <option value="prom">{tr("Prometheus 只读端点")}</option>
            </select>
          </label>
          {source === "site" && (
            <>
              <label>
                {tr("站点输出 PVC")}
                <input name="SiteClaim" placeholder="site-output" required />
              </label>
              <small>
                {tr(
                  "使用代理命名空间中的现有卷，两个副本须能同时读取根目录的 agent.json。设备与心跳取自同一批次。",
                )}
              </small>
            </>
          )}
          {source === "prom" && (
            <>
              <label>
                {tr("Prometheus HTTPS 地址")}
                <input type="url" name="PromURL" required />
              </label>
              <label>
                {tr("监控凭据 Secret 名称")}
                <input name="PromSecret" required />
              </label>
            </>
          )}
        </div>
        {error}
        <div className="toolbar">
          <button disabled={busy}>{tr("生成只读配置")}</button>
        </div>
      </form>
      {config && (
        <>
          <h3>{tr("Helm 安装参数")}</h3>
          <pre>{JSON.stringify(config, null, 2)}</pre>
          <button onClick={() => saveJSON(config, file)}>
            <Download />
            {tr("下载 Helm 参数")}
          </button>
          <p>
            {tr("核对节点标签 infershift.io/pool=")}
            {permit.Config.Pool}
            {tr(
              "、两个可调度的可用区、推理命名空间与遥测来源。下面的命令只在本地渲染部署清单。",
            )}
          </p>
          <pre>
            helm template infershift ./deploy/agent --namespace
            infershift-system -f {file}.json
          </pre>
        </>
      )}
    </>
  );
}
