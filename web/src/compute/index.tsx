import { tr, localizedLabels } from "../i18n";
import { useEffect, useState } from "react";
import { Boxes, Plus, Search } from "lucide-react";
import { type Context, fmt, saveJSON, when } from "../api";
import { Empty, Panel, Sheet, useAction } from "../ui";
import {
  active,
  deviceName,
  type Dashboard,
  Engines,
  type Finish,
  type Release,
  useMutation,
  useSnapshot,
  value,
} from "./common";
import {
  ArtifactFields,
  binding,
  runtimeFor,
  Fragmentation,
} from "./capability";
import {
  ScheduleSheet,
  ElasticFields,
  elasticPolicy,
  MoveCompletion,
  placementFields,
} from "./schedule";
import { History, ArchiveModel } from "./history";
import { Evidence, CriteriaFields, criteria, rolloutHint } from "./rollout";
export { Resources } from "./resources";
export { Onboarding } from "./onboarding";
import { Catalog } from "./market";
import { compatible } from "./capability";

const stages: Record<string, string> = localizedLabels({
  unified: "统一推理",
  prefill: "Prefill",
  decode: "Decode",
});
const scaleReasons: Record<string, string> = localizedLabels({
  WAIT_READY: "等待就绪",
  COOLDOWN: "伸缩冷却中",
  STABLE: "保持现有副本",
  QUEUE: "等待队列增长",
  ACTIVE: "在途请求增长",
  PREWARM: "计划预热",
  IDLE: "持续空闲",
});
const states: Record<string, string> = localizedLabels({
  PENDING: "等待读回",
  EXPANDING: "扩容中",
  WARMING: "预热中",
  READY: "就绪",
  HOLD: "冻结",
  STOPPED: "已停止",
  CANCELLING: "等待清理",
});
type Props = {
  data: Dashboard;
  ctx: Context;
  close: () => void;
  finish: Finish;
};

function Publish({ data, finish, close }: Props) {
  const { busy, error, run } = useAction();
  const mutate = useMutation();
  return (
    <Sheet title={tr("登记模型版本")} close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          const f = new FormData(e.currentTarget);
          const Artifact = {
            Model: value(f, "Model"),
            Version: value(f, "Version"),
            Engine: value(f, "Engine"),
            Image: value(f, "Image"),
            ...binding(f),
          };
          run(async () => {
            await mutate("models", { Artifact });
            finish(tr("版本已登记"));
          });
        }}
      >
        <div className="formGrid">
          <label>
            {tr("模型标识")}
            <input name="Model" required maxLength={63} placeholder="chat" />
          </label>
          <label>
            {tr("版本号")}
            <input name="Version" required maxLength={63} placeholder="v1.0" />
          </label>
        </div>
        <Engines data={data} />
        <label>
          {tr("镜像地址")}
          <input
            name="Image"
            placeholder="registry.example.com/model@sha256:…"
            maxLength={512}
            required
          />
        </label>
        <ArtifactFields />
        <p className="note">
          {tr(
            "版本登记后不可覆盖。镜像须包含模型文件并在代理的允许列表中。vLLM 和 SGLang 从 /models 加载，其他引擎使用镜像内的启动入口。",
          )}
        </p>
        {error}
        <footer>
          <button type="button" onClick={close}>
            {tr("取消")}
          </button>
          <button className="primary" disabled={busy}>
            {tr("确认登记")}
          </button>
        </footer>
      </form>
    </Sheet>
  );
}

function useSelection(initial: string, candidates: Map<string, string>) {
  const [selected, set] = useState(() => ({
    key: initial,
    signature: candidates.get(initial),
  }));
  const valid =
    !!selected.signature && candidates.get(selected.key) === selected.signature;
  useEffect(() => {
    if (!valid && selected.signature)
      set({ key: selected.key, signature: undefined });
  }, [valid, selected]);
  return {
    value: valid ? selected.key : "",
    choose: (key: string) => set({ key, signature: candidates.get(key) }),
    missing: !valid && (
      <option value="" disabled>
        {selected.key ? selected.key + tr(" · 请重新选择") : tr("请选择")}
      </option>
    ),
  };
}

function Deploy({
  data,
  ctx,
  finish,
  close,
  preset,
  initialCluster,
  initialStage,
}: Props & { preset: string; initialCluster?: string; initialStage?: string }) {
  const { busy, error, run } = useAction();
  const mutate = useMutation();
  const [automatic, toggle] = useState(false);
  const clusters = data.Clusters.filter(
    (c) => active(ctx, data, c) && c.Hardware.length,
  );
  const site = useSelection(
    initialCluster || clusters[0]?.Cluster || "",
    new Map(
      clusters.map((c) => [
        c.Cluster,
        JSON.stringify([c.UID, c.Generation, c.DeviceHash, c.Site]),
      ]),
    ),
  );
  const target = clusters.find((c) => c.Cluster === site.value);
  const cards = target?.Hardware ?? [];
  const sku = useSelection(
    cards.length ? deviceName(cards[0]) : "",
    new Map(cards.map((h) => [deviceName(h), deviceName(h)])),
  );
  const card = cards.find((h) => deviceName(h) === sku.value);
  const artifacts = new Map(
    data.Artifacts.map((a) => [a.Model + "/" + a.Version, a.Image]),
  );
  const artifact = useSelection(
    preset || artifacts.keys().next().value || "",
    artifacts,
  );
  const [stage, selectStage] = useState(initialStage || "unified");
  const chosen = data.Artifacts.find(
    (a) => a.Model + "/" + a.Version === artifact.value,
  );
  const siteConfig = target?.Site;
  const runtime = runtimeFor(siteConfig, chosen, stage);
  const [groupSize, setGroupSize] = useState(1);
  const size =
    !card?.MIG && groupSize <= (runtime?.MaxNodes ?? 1) ? groupSize : 1;
  const permitted = compatible(data, siteConfig, chosen, stage);
  const valid = !!target && !!sku.value && !!artifact.value && permitted;
  return (
    <Sheet title={tr("新建部署")} close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          if (!valid || !target || !card) return;
          const f = new FormData(e.currentTarget);
          const get = (k: string) => value(f, k);
          const [Model, Version] = artifact.value.split("/");
          const Auto = {
            ...elasticPolicy(f),
            Min: +get("Min"),
            Max: +get("Max"),
            TargetQueue: +get("TargetQueue"),
            CooldownSec: +get("CooldownSec"),
          };
          const Spec = {
            ID: get("ID"),
            Model,
            Version,
            Cluster: target.Cluster,
            Stage: get("Stage"),
            SKU: card.SKU,
            ...(card.MIG ? { MIG: card.MIG } : {}),
            ...placementFields(f),
            Parallel: +get("Parallel"),
            ...(size > 1 ? { NodesPerReplica: size } : {}),
            Replicas: +get("Replicas"),
            Auto,
          };
          run(async () => {
            await mutate("deployments", {
              Spec,
              ClusterGeneration: target.Generation,
            });
            finish(tr("部署已提交，等待代理预热"));
          });
        }}
      >
        <label>
          {tr("部署标识")}
          <input name="ID" required maxLength={63} placeholder="chat-east-v1" />
        </label>
        <label>
          {tr("模型版本")}
          <select
            aria-label={tr("模型版本")}
            name="Artifact"
            required
            value={artifact.value}
            onChange={(e) => artifact.choose(e.target.value)}
          >
            {artifact.missing}
            {data.Artifacts.map((a) => (
              <option
                key={a.Model + "/" + a.Version}
                value={a.Model + "/" + a.Version}
              >
                {a.Model} · {a.Version} · {a.Engine}
              </option>
            ))}
          </select>
        </label>
        <div className="formGrid">
          <label>
            {tr("目标集群")}
            <select
              value={site.value}
              required
              onChange={(e) => site.choose(e.target.value)}
            >
              {site.missing}
              {clusters.map((c) => (
                <option key={c.Cluster}>{c.Cluster}</option>
              ))}
            </select>
          </label>
          <label>
            {tr("服务阶段")}
            <select
              name="Stage"
              value={stage}
              onChange={(e) => selectStage(e.target.value)}
            >
              {Object.entries(stages).map(([k, v]) => (
                <option value={k} key={k}>
                  {v}
                </option>
              ))}
            </select>
          </label>
          <label>
            {tr("GPU 型号")}
            <select
              name="SKU"
              value={sku.value}
              required
              onChange={(e) => sku.choose(e.target.value)}
            >
              {sku.missing}
              {cards.map((h) => (
                <option value={deviceName(h)} key={deviceName(h)}>
                  {deviceName(h)} · {Math.max(0, h.GPUs - h.Reserved)}{" "}
                  {h.MIG ? tr("个分片") : tr("张")}
                  {tr("未预留")}
                </option>
              ))}
            </select>
          </label>
          <Fragmentation hardware={card} />
          {!card?.MIG && (
            <label>
              {tr("节点内拓扑")}
              <select name="Topology">
                <option value="">{tr("不限")}</option>
                <option value="NUMA">{tr("同一 NUMA 节点")}</option>
                <option value="NVLINK">{tr("NVLink 全互联")}</option>
                <option value="NUMA_NVLINK">{tr("同 NUMA 且全互联")}</option>
              </select>
            </label>
          )}
          <label>
            {tr("限定可用区")}
            <select name="Zone" key={site.value + sku.value}>
              <option value="">{tr("不限")}</option>
              {Array.from(
                new Set(card?.Hosts?.map((h) => h.Zone).filter(Boolean)),
              )
                .sort()
                .map((z) => (
                  <option key={z}>{z}</option>
                ))}
            </select>
          </label>
          <label>
            {tr("每设备最低显存（MiB）")}
            <input
              name="MinMemoryMiB"
              type="number"
              min="1"
              max={67108864}
              placeholder={tr("不限")}
            />
          </label>
          <label>
            {tr("预热后稳定时间（秒）")}
            <input
              name="MinReadySec"
              type="number"
              min="1"
              max={86400}
              placeholder={tr("按首次健康读回")}
            />
          </label>
          <label>
            <span>
              <input type="checkbox" name="Pack" />
              {tr(" 优先填满零散空位并绑定节点")}
            </span>
          </label>
          {!card?.MIG && runtime?.MaxNodes && (
            <label>
              {tr("每副本节点数")}
              <select
                value={size}
                onChange={(e) => {
                  setGroupSize(+e.target.value);
                  toggle(false);
                }}
              >
                {Array.from({ length: runtime.MaxNodes }, (_, i) => (
                  <option key={i} value={i + 1}>
                    {i + 1}
                  </option>
                ))}
              </select>
            </label>
          )}
          {size > 1 && (
            <small>
              {tr(
                "每个部署管理一个并行组。总 GPU 数须能被节点数整除。任一节点缺失会使整组暂停接流。",
              )}
            </small>
          )}
          <label>
            {card?.MIG ? tr("每副本分片数") : tr("每副本 GPU 数")}
            <input
              name="Parallel"
              type="number"
              key={size + sku.value}
              min={size}
              step={size}
              max={card?.MIG ? 1 : 64}
              required
              defaultValue={size}
            />
          </label>
          <label>
            {tr("初始副本数")}
            <input
              name="Replicas"
              key={size}
              type="number"
              min="1"
              max={size > 1 ? 1 : 256}
              required
              defaultValue="1"
            />
          </label>
          <label>
            {tr("伸缩策略")}
            <select
              disabled={size > 1}
              value={automatic ? "auto" : "manual"}
              onChange={(e) => toggle(e.target.value === "auto")}
            >
              <option value="manual">{tr("手动")}</option>
              <option value="auto">{tr("按等待队列")}</option>
            </select>
          </label>
          {automatic && (
            <>
              <ElasticFields />
              <label>
                {tr("最少副本")}
                <input
                  type="number"
                  name="Min"
                  min="1"
                  max="256"
                  required
                  defaultValue="1"
                />
              </label>
              <label>
                {tr("最多副本")}
                <input
                  type="number"
                  name="Max"
                  min="1"
                  max="256"
                  required
                  defaultValue="4"
                />
              </label>
              <label>
                {tr("每副本队列目标")}
                <input
                  type="number"
                  name="TargetQueue"
                  min="1"
                  max="1000000"
                  required
                  defaultValue="4"
                />
              </label>
              <label>
                {tr("冷却时间（秒）")}
                <input
                  type="number"
                  name="CooldownSec"
                  min="30"
                  max="86400"
                  required
                  defaultValue="60"
                />
              </label>
            </>
          )}
        </div>
        <small>
          {tr(
            "新部署初始权重为 0。只有副本就绪、预热和负载读回均通过，才能加入路由候选。",
          )}
        </small>
        {!valid ? (
          <div role="alert" className="error">
            {!permitted && target && chosen
              ? tr("站点只读或未声明此镜像及服务阶段的适配能力。")
              : tr(
                  "部署目标已失效或缺少设备证据，请重新选择并核对集群、型号和模型版本。",
                )}
          </div>
        ) : (
          <p className="note">
            {artifact.value} · {site.value}
            {tr(" · 集群代际 ")}
            {target?.Generation} · {sku.value}
          </p>
        )}
        {error}
        <footer>
          <button type="button" onClick={close}>
            {tr("取消")}
          </button>
          <button className="primary" disabled={busy || !valid}>
            {tr("提交部署")}
          </button>
        </footer>
      </form>
    </Sheet>
  );
}

const actions: Record<string, string> = localizedLabels({
  PROMOTE: "设为主版本",
  RESTORE: "恢复已验收主版本",
  CANARY: "开启灰度",
  ROLLBACK: "回退到原版本",
  SCALE: "调整副本数",
  DRAIN: "停止接收新流量",
  CANCEL: "取消部署并清理",
  ABORT: "中止发布并整组停流",
  RESUME: "恢复原主版本",
  ARCHIVE: "归档已停止的部署",
  PREPARE: "蓝绿预备",
  BLUE_GREEN: "切换到绿环境",
});
function Details({ ctx, data, close, finish, id }: Props & { id: string }) {
  const { busy, error, run } = useAction();
  const mutate = useMutation();
  const [action, set] = useState(""),
    [version, track] = useState(0),
    [peerRevision, pinPeer] = useState("");
  const all = data.Clusters.flatMap((c) => c.Releases);
  const r = all.find((r) => r.Spec.ID === id);
  if (!r) return null;
  const s = r.Spec,
    b = r.Observed,
    a = s.Auto;
  const cluster = data.Clusters.find((c) => c.Cluster === s.Cluster);
  const principal = cluster?.Principals?.[s.Model + "/" + s.Stage];
  const pending = cluster?.Pending?.[id];
  const advice = cluster?.ScalePlans?.find((p) => p.ID === id);
  const current = all.find(
    (v) =>
      v.Spec.ID !== id &&
      v.Spec.Cluster === s.Cluster &&
      v.Spec.Model === s.Model &&
      v.Spec.Stage === s.Stage &&
      v.Weight > 0,
  );
  const options: string[] = r.Cancel ? [] : ["SCALE"];
  const frozen = all.some(
    (v) =>
      v.Spec.Cluster === s.Cluster &&
      v.Spec.Model === s.Model &&
      v.Spec.Stage === s.Stage &&
      v.Frozen,
  );
  if (r.State === "STOPPED" && !r.Reserved && !r.Weight)
    options.push("ARCHIVE");
  if (!r.Weight && !r.Cancel && r.Reserved > 0) options.push("CANCEL");
  if (r.Weight > 0) options.push("ABORT");
  if (r.Frozen && !r.Prior && r.State === "READY") options.push("RESUME");
  if (r.Weight === 100) options.push("DRAIN");
  if (r.Weight > 0 && r.Prior) options.push("ROLLBACK");
  if (r.State === "READY" && !frozen) {
    if (
      (!current && !principal && r.Weight === 0 && !r.Prior) ||
      (current && current.Spec.ID === r.Prior && r.Weight > 0)
    )
      options.push("PROMOTE");
    if (
      !current &&
      !r.Weight &&
      principal?.State === "DRAINED" &&
      principal.Image === r.Artifact.Image &&
      principal.Version === s.Version
    )
      options.push("RESTORE");
    if (current?.Weight === 100 && r.Weight === 0) {
      options.push("CANARY", "PREPARE");
      if (
        r.Prior === current.Spec.ID &&
        r.PriorRevision === current.Version &&
        r.Criteria
      )
        options.push("BLUE_GREEN");
    }
  }
  const preparing = action === "CANARY" || action === "PREPARE";
  const peerKey = current ? current.Spec.ID + "/" + current.Version : "";
  const validAction =
    options.includes(action) &&
    version === r.Version &&
    (!preparing || (!!current && peerRevision === peerKey));
  const values = [
    [tr("模型版本"), s.Model + " · " + s.Version],
    [tr("集群 / 阶段"), s.Cluster + " · " + stages[s.Stage]],
    [tr("服务地址"), r.Service + ":8000"],
    [tr("配置代际"), r.Generation],
    [tr("实际 / 期望副本"), b.Actual + " / " + s.Replicas],
    [tr("已预留"), r.Reserved + " × " + deviceName(s)],
    ...(r.Hosts?.length ? [[tr("绑定节点"), r.Hosts.join(tr("、"))]] : []),
    ...(b.PodHosts
      ? [
          [
            tr("实际 Pod 分布"),
            Object.entries(b.PodHosts)
              .map(([name, count]) => name + " × " + count)
              .join(tr("、")),
          ],
        ]
      : []),
    ...(s.MinMemoryMiB
      ? [[tr("单设备最小显存"), s.MinMemoryMiB + " MiB"]]
      : []),
    ...(s.Zone ? [[tr("可用区"), s.Zone]] : []),
    ...(s.Topology ? [[tr("节点内拓扑"), s.Topology]] : []),
    ...(s.MinReadySec
      ? [[tr("预热后稳定时间"), s.MinReadySec + tr(" 秒")]]
      : []),
    ...(r.Source ? [[tr("迁移来源"), r.Source]] : []),
    ...(advice
      ? [
          [
            tr("伸缩建议"),
            advice.Current +
              " → " +
              advice.Desired +
              " · " +
              (scaleReasons[advice.Reason] || advice.Reason),
          ],
        ]
      : []),
    [tr("运行时版本"), b.RuntimeVersion || tr("未声明")],
    [tr("每副本节点数"), s.NodesPerReplica || 1],
    [
      tr("验收主版本"),
      principal ? principal.ID + " · " + principal.Version : tr("尚未验收"),
    ],
    ...(s.NodesPerReplica
      ? [[tr("已核实成员"), (b.VerifiedRanks || 0) + " / " + s.NodesPerReplica]]
      : []),
    [tr("预热证据"), b.Warm ? tr("已通过") : tr("待确认")],
    [
      tr("活动请求 / 队列"),
      b.Measured ? b.Active + " / " + b.Queue : tr("未知"),
    ],
    [tr("候选权重"), r.Weight],
    [tr("原版本"), r.Prior || "—"],
    [
      tr("伸缩策略"),
      a.Max
        ? a.Min +
          "–" +
          a.Max +
          tr(" 副本 · 队列目标 ") +
          a.TargetQueue +
          " · " +
          a.CooldownSec +
          tr(" 秒")
        : tr("手动"),
    ],
    [tr("上次变更"), when(r.Changed)],
  ];
  return (
    <Sheet title={s.ID + " · " + states[r.State]} close={close}>
      {frozen && (
        <p className="note">
          {tr("该组已停流。确认所有成员空闲后，可在原主版本恢复。")}
        </p>
      )}
      {r.Cancel && (
        <p className="note">
          {b.Cleanup === "ABSENT"
            ? tr("原对象不存在，已建立零副本代际记录。")
            : b.Cleanup === "STOPPED"
              ? tr("代理已读回零副本。")
              : tr("正在核验零副本代际和 Pod 清单。未确认前保留预留。")}
        </p>
      )}
      {pending && (
        <div className="error">
          {tr("等待核销对象版本 ")}
          {pending.ResourceVersion}{" "}
          {tr("的写入。请保持代理运行，核销后再重试排空。")}
        </div>
      )}
      {r.State === "EXPANDING" && (
        <p className="note">
          {tr("扩容中，当前只计入已核验的 ")}
          {b.Ready} {tr("个副本。若下一次读回不完整将暂停接流。")}
        </p>
      )}
      {r.Artifact.WeightsDigest && (
        <p className="note" style={{ overflowWrap: "anywhere" }}>
          {tr("权重摘要 ")}
          {r.Artifact.WeightsDigest}
          <br />
          {tr("分词器摘要 ")}
          {r.Artifact.TokenizerDigest}
          <br />
          {b.WeightsDigest === r.Artifact.WeightsDigest &&
          b.TokenizerDigest === r.Artifact.TokenizerDigest
            ? tr("运行时摘要一致")
            : tr("待核对运行时摘要")}
        </p>
      )}
      {b.Issue && (
        <div className="error">
          {tr("代理未确认 · ")}
          {b.Issue}
        </div>
      )}
      <div className="facts">
        {values.map(([k, v]) => (
          <div key={k}>
            <small>{k}</small>
            <b>{v}</b>
          </div>
        ))}
      </div>
      <Evidence release={r} data={data} now={ctx.o.Now} />
      <small>{tr("镜像摘要")}</small>
      <p style={{ overflowWrap: "anywhere" }}>{r.Artifact.Image}</p>
      {ctx.o.User.Role === "operator" && (
        <>
          {r.Source && <MoveCompletion target={r} all={all} finish={finish} />}
          <h3>{tr("管理部署")}</h3>
          <form
            onSubmit={(e) => {
              e.preventDefault();
              if (!validAction) return;
              const f = new FormData(e.currentTarget);
              run(async () => {
                await mutate(
                  "changes",
                  {
                    ID: id,
                    Action: action,
                    Value: +value(f, "Value"),
                    ...(preparing && current ? criteria(f, current) : {}),
                  },
                  version,
                );
                finish(tr("部署变更已保存"));
              });
            }}
          >
            <label>
              {tr("变更操作")}
              <select
                value={validAction ? action : ""}
                onChange={(e) => {
                  set(e.target.value);
                  track(r.Version);
                  pinPeer(peerKey);
                }}
                required
              >
                <option value="">{tr("选择操作")}</option>
                {options.map((k) => (
                  <option key={k} value={k}>
                    {actions[k]}
                  </option>
                ))}
              </select>
            </label>
            {preparing && current && validAction && (
              <CriteriaFields peer={current} />
            )}
            {action === "CANARY" && (
              <label>
                {tr("灰度权重（%）")}
                <input
                  type="number"
                  min="1"
                  max="50"
                  defaultValue="10"
                  name="Value"
                  required
                />
              </label>
            )}
            {action === "SCALE" && (
              <label>
                {tr("目标副本数")}
                <input
                  type="number"
                  min="0"
                  max={s.NodesPerReplica ? 1 : 256}
                  name="Value"
                  defaultValue={s.Replicas}
                  required
                />
              </label>
            )}
            {action && <p className="note">{rolloutHint(action)}</p>}
            {version > 0 && action && !validAction && (
              <p className="error">{tr("部署已更新，请重新选择操作。")}</p>
            )}
            {error}
            <footer>
              <button
                type="button"
                onClick={() =>
                  saveJSON(
                    {
                      ...r,
                      Window: data.Clusters.find((c) => c.Cluster === s.Cluster)
                        ?.Windows?.[id],
                    },
                    id,
                  )
                }
              >
                {tr("导出证据")}
              </button>
              <button className="primary" disabled={busy || !validAction}>
                {tr("确认变更")}
              </button>
            </footer>
          </form>
        </>
      )}
    </Sheet>
  );
}

export function Models(ctx: Context) {
  const { data, error, reload } = useSnapshot<Dashboard>(ctx);
  const [mode, set] = useState(""),
    [preset, choose] = useState(""),
    [query, search] = useState(""),
    [detail, show] = useState("");
  if (!data) return error;
  const operator = ctx.o.User.Role === "operator";
  const all = data.Clusters.flatMap((c) => c.Releases);
  const rows = all.filter((r) =>
    [r.Spec.ID, r.Spec.Model, r.Spec.Cluster, r.Artifact.Engine].some((x) =>
      x.includes(query.toLowerCase().trim()),
    ),
  );
  const close = () => {
    set("");
    show("");
  };
  const finish = (msg: string) => {
    close();
    ctx.notify(msg);
    reload();
  };
  const props = { data, ctx, close, finish };
  const deploy = (key: string) => {
    choose(key);
    set("deploy");
  };
  return (
    <>
      {error}
      <Panel
        title={tr("模型仓库")}
        action={
          <div className="toolbar">
            <button onClick={() => set("history")}>{tr("发布归档")}</button>
            {operator && (
              <button onClick={() => set("publish")}>
                <Plus />
                {tr("登记版本")}
              </button>
            )}
          </div>
        }
      >
        {data.Artifacts.length >= 922 && (
          <p role="alert" className="error">
            {tr("已登记 ")}
            {data.Artifacts.length}
            {tr(" / 1,024 个模型版本，请归档不再使用的版本。")}
          </p>
        )}
        {data.Artifacts.length === 0 ? (
          <Empty>{tr("登记第一个模型版本以创建部署")}</Empty>
        ) : (
          <div className="scroll" style={{ maxHeight: 235 }}>
            <table>
              <thead>
                <tr>
                  {[
                    tr("模型"),
                    tr("版本"),
                    tr("引擎"),
                    tr("镜像摘要"),
                    tr("部署数"),
                    "",
                  ].map((k) => (
                    <th key={k}>{k}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {data.Artifacts.map((a) => {
                  const key = a.Model + "/" + a.Version;
                  const count = all.filter(
                    (r) =>
                      r.Spec.Model === a.Model && r.Spec.Version === a.Version,
                  ).length;
                  return (
                    <tr key={key} style={{ cursor: "default" }}>
                      <td>
                        <b>{a.Model}</b>
                      </td>
                      <td>{a.Version}</td>
                      <td>
                        {data.Engines.find((e) => e.Name === a.Engine)?.Title}
                      </td>
                      <td title={a.Image}>
                        <code>{a.Image.split("@")[1].slice(0, 22)}…</code>
                      </td>
                      <td>{count}</td>
                      <td>
                        {operator && !count && (
                          <button
                            className="link"
                            onClick={() => {
                              choose(key);
                              set("archive");
                            }}
                          >
                            {tr("归档版本")}
                          </button>
                        )}
                        {operator && (
                          <button className="link" onClick={() => deploy(key)}>
                            {tr("部署此版本")}
                          </button>
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </Panel>
      <Panel
        title={tr("模型部署")}
        action={
          operator && (
            <div className="toolbar">
              <button
                disabled={!data.Artifacts.length}
                onClick={() => set("schedule")}
              >
                {tr("批量调度与迁移")}
              </button>
              <button
                className="primary"
                disabled={!data.Artifacts.length}
                onClick={() => deploy("")}
              >
                <Boxes />
                {tr("新建部署")}
              </button>
            </div>
          )
        }
      >
        <div className="toolbar">
          <div className="search">
            <Search size={15} />
            <input
              aria-label={tr("搜索部署")}
              placeholder={tr("搜索部署、模型、集群或引擎")}
              value={query}
              onChange={(e) => search(e.target.value)}
            />
          </div>
          <small>
            {tr("项目 GPU 预留 ")}
            {fmt(data.UsedGPUs)} / {data.QuotaGPUs || tr("不限")}
          </small>
        </div>
        {data.Clusters.filter((c) => c.Releases.length >= 116).map((c) => (
          <p className="error" role="alert" key={c.Cluster}>
            {c.Cluster}
            {tr(" 已使用 ")}
            {c.Releases.length}
            {tr(" / 128 个部署名额，请归档已停止的部署。")}
          </p>
        ))}
        {!rows.length ? (
          <Empty>{tr("暂无匹配的部署")}</Empty>
        ) : (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  {[
                    tr("部署"),
                    tr("模型版本"),
                    tr("阶段"),
                    tr("集群"),
                    tr("就绪副本"),
                    "GPU",
                    tr("候选权重"),
                    tr("状态"),
                  ].map((k) => (
                    <th key={k}>{k}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {rows.map((r: Release) => {
                  const s = r.Spec;
                  const good = active(
                    ctx,
                    data,
                    data.Clusters.find((c) => c.Cluster === s.Cluster)!,
                  );
                  return (
                    <tr key={s.ID} onClick={() => show(s.ID)}>
                      <td>
                        <button className="link">{s.ID}</button>
                      </td>
                      <td>
                        {s.Model} · {s.Version}
                      </td>
                      <td>{stages[s.Stage]}</td>
                      <td>{s.Cluster}</td>
                      <td>
                        {r.Observed.Ready} / {s.Replicas}
                      </td>
                      <td>
                        {r.Reserved} × {deviceName(s)}
                      </td>
                      <td>{r.Weight}</td>
                      <td>
                        <span
                          className={
                            "chip " +
                            (!good
                              ? "OFFLINE"
                              : r.State === "READY"
                                ? "ACTIVE"
                                : r.State)
                          }
                        >
                          <i />
                          {good ? states[r.State] : tr("证据失效")}
                        </span>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </Panel>
      {mode === "schedule" && <ScheduleSheet {...props} />}
      {mode === "history" && <History ctx={ctx} close={close} />}
      {mode === "archive" && (
        <ArchiveModel name={preset} finish={finish} close={close} />
      )}
      {mode === "publish" && <Publish {...props} />}
      {mode === "deploy" && <Deploy {...props} preset={preset} />}
      {detail && <Details {...props} id={detail} />}
    </>
  );
}

export function Marketplace(ctx: Context) {
  const { data, error, reload } = useSnapshot<Dashboard>(ctx);
  const [selected, pick] = useState<{
    artifact: string;
    cluster: string;
    stage: string;
  }>();
  const [publishing, publish] = useState(false);
  if (!data) return error;
  const close = () => {
    pick(undefined);
    publish(false);
  };
  const finish = (message: string) => {
    close();
    ctx.notify(message);
    reload();
  };
  const props = { ctx, data, close, finish };
  return (
    <>
      {error}
      <Catalog
        data={data}
        ctx={ctx}
        launch={(artifact, cluster, stage) =>
          pick({ artifact, cluster, stage })
        }
        publish={() => publish(true)}
      />
      {publishing && <Publish {...props} />}
      {selected && (
        <Deploy
          {...props}
          preset={selected.artifact}
          initialCluster={selected.cluster}
          initialStage={selected.stage}
        />
      )}
    </>
  );
}
