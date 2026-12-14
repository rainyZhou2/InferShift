import { tr } from "../i18n";
import { useState } from "react";
import { request, type Context, uuid } from "../api";
import { Sheet, useAction } from "../ui";
import {
  active,
  deviceName,
  type Dashboard,
  type Finish,
  type Release,
  reason,
  useMutation,
  value,
} from "./common";

type Spec = Release["Spec"];
type Job = {
  Spec: Spec;
  Alternatives?: { Cluster: string; SKU: string }[];
  Priority?: number;
  Source?: string;
  SourceVersion?: number;
  Compact?: boolean;
};
type Plan = {
  Digest: string;
  Units: number;
  Placements: {
    Spec: Spec;
    Hosts: string[];
    Fragments: number;
    LargestBefore: number;
    LargestAfter: number;
    LargestAfterRelease?: number;
  }[];
};

export function placementFields(f: FormData) {
  const fields = ["Topology", "Zone", "MinMemoryMiB", "MinReadySec"];
  return {
    ...Object.fromEntries(
      fields
        .filter((k) => value(f, k))
        .map((k) => [k, k.startsWith("Min") ? +value(f, k) : value(f, k)]),
    ),
    ...(f.has("Pack") ? { Pack: true } : {}),
  };
}

export function elasticPolicy(f: FormData) {
  const fields = [
    "Priority",
    "TargetActive",
    "MaxStep",
    "PrewarmReplicas",
    "PrewarmAt",
    "PrewarmUntil",
  ];
  return Object.fromEntries(
    fields
      .filter((k) => value(f, k))
      .map((k) => [
        k,
        k === "PrewarmAt" || k === "PrewarmUntil"
          ? Math.floor(Date.parse(value(f, k)) / 1000)
          : +value(f, k),
      ]),
  );
}

export function ElasticFields() {
  const [enabled, set] = useState(false);
  return (
    <>
      <label>
        {tr("每副本在途目标")}
        <input
          type="number"
          min="1"
          max="1000000"
          name="TargetActive"
          placeholder={tr("仅按队列判断")}
        />
      </label>
      <label>
        {tr("单轮最多扩容")}
        <input type="number" name="MaxStep" min="1" max="256" placeholder="1" />
      </label>
      <label>
        {tr("伸缩优先级")}
        <input
          type="number"
          min="1"
          max="100"
          name="Priority"
          placeholder={tr("默认 0，越高越优先")}
        />
      </label>
      <label>
        <span>
          <input
            type="checkbox"
            checked={enabled}
            onChange={(e) => set(e.target.checked)}
          />{" "}
          {tr("定时预热")}
        </span>
      </label>
      {enabled && (
        <>
          <label>
            {tr("预热开始（本地时间）")}
            <input type="datetime-local" name="PrewarmAt" required />
          </label>
          <label>
            {tr("保留至（本地时间）")}
            <input type="datetime-local" name="PrewarmUntil" required />
          </label>
          <label>
            {tr("预热目标副本")}
            <input
              type="number"
              min="1"
              max="256"
              name="PrewarmReplicas"
              required
            />
          </label>
          <small>
            {tr(
              "请在业务高峰前预留镜像拉取、冷却和健康检查时间。预热不会自动增加入口配额。",
            )}
          </small>
        </>
      )}
    </>
  );
}

export function ScheduleSheet({
  ctx,
  data,
  close,
  finish,
}: {
  ctx: Context;
  data: Dashboard;
  close: () => void;
  finish: Finish;
}) {
  const [jobs, setJobs] = useState<Job[]>([]);
  const [plan, setPlan] = useState<Plan>();
  const [source, choose] = useState("");
  const [compact, setCompact] = useState(false);
  const [mig, profile] = useState("");
  const { busy, error, run } = useAction();
  const mutate = useMutation();
  const sites = data.Clusters.filter((c) => active(ctx, data, c));
  const sources = sites
    .flatMap((c) => c.Releases)
    .filter((r) => !r.Frozen && r.State === "READY");
  const prior = sources.find((r) => r.Spec.ID === source);
  const options = sites.flatMap((site) =>
    site.Hardware.filter((h) => !h.PlacementBlocked).map((h) => ({
      ...h,
      Cluster: site.Cluster,
    })),
  );
  const key = (o: (typeof options)[number]) => o.Cluster + "/" + deviceName(o);
  const allowed = options.filter((h) => (h.MIG || "") === mig);
  function change(items: Job[]) {
    setJobs(items);
    setPlan(undefined);
  }
  function add(form: HTMLFormElement) {
    const f = new FormData(form);
    const targets =
      compact && prior
        ? [{ Cluster: prior.Spec.Cluster, SKU: prior.Spec.SKU }]
        : f
            .getAll("allowed")
            .map((id) => allowed.find((h) => key(h) === id))
            .map((h) => {
              if (!h) throw Error(tr("目标已变化，请重新选择。"));
              return { Cluster: h.Cluster, SKU: h.SKU };
            });
    if (!targets.length || targets.length > 16)
      throw Error(tr("每项请选择 1 至 16 个允许的目标。"));
    if (source && !prior) throw Error(tr("源部署已失效，请重新选择。"));
    const [Model, Version] = value(f, "Model").split("/");
    const spec: Spec = {
      ...(prior?.Spec ?? {
        Model,
        Version,
        Stage: value(f, "Stage"),
        ...placementFields(f),
        ...(+value(f, "NodesPerReplica") > 1
          ? { NodesPerReplica: +value(f, "NodesPerReplica") }
          : {}),
        Parallel: +value(f, "Parallel"),
        Replicas: +value(f, "Replicas"),
        Auto: { Min: 0, Max: 0, TargetQueue: 0, CooldownSec: 0 },
      }),
      ID: value(f, "ID"),
      ...targets[0],
    };
    if (mig) spec.MIG = mig;
    else delete spec.MIG;
    if (jobs.some((j) => j.Spec.ID === spec.ID))
      throw Error(tr("批次内的部署标识不能重复。"));
    change([
      ...jobs,
      {
        Spec: spec,
        ...(compact ? { Compact: true } : {}),
        ...(prior
          ? { Source: prior.Spec.ID, SourceVersion: prior.Version }
          : {}),
        ...(targets.length > 1 ? { Alternatives: targets.slice(1) } : {}),
        ...(value(f, "Priority") ? { Priority: +value(f, "Priority") } : {}),
      },
    ]);
    form.reset();
    setCompact(false);
    choose("");
    profile("");
  }
  async function preview() {
    try {
      const result = await request<Plan>(
        "compute/placements",
        { Jobs: jobs, Version: 0, RequestID: uuid() },
        0,
      );
      setPlan(result.data);
    } catch (e) {
      if (e instanceof Error && e.message === "no-placement" && jobs[0].Compact)
        throw Error(tr("没有能增加单机连续空位的异机目标，源副本保持不变。"));
      if (e instanceof Error && reason[e.message])
        throw Error(reason[e.message]);
      throw e;
    }
  }
  return (
    <Sheet title={tr("批量调度与迁移")} close={close}>
      <p className="note">
        {tr(
          "最多 8 项，共享项目配额。优先填补零散空位。迁移会新建零权重副本，保留源端预留。请只选择获准的集群和型号。",
        )}
      </p>
      {!plan && !jobs[0]?.Compact && jobs.length < 8 && (
        <form
          onSubmit={(e) => {
            e.preventDefault();
            const form = e.currentTarget;
            run(async () => add(form));
          }}
        >
          <label>
            {tr("调度方式")}
            <select
              value={source}
              onChange={(e) => {
                choose(e.target.value);
                setCompact(false);
                profile(
                  sources.find((r) => r.Spec.ID === e.target.value)?.Spec.MIG ||
                    "",
                );
              }}
            >
              <option value="">{tr("新增推理部署")}</option>
              {sources.map((r) => (
                <option key={r.Spec.ID} value={r.Spec.ID}>
                  {tr("迁移或整理 · ")}
                  {r.Spec.Cluster} / {r.Spec.ID}
                </option>
              ))}
            </select>
          </label>
          <div className="formGrid">
            <label>
              {tr("新部署标识")}
              <input
                name="ID"
                required
                maxLength={63}
                pattern="[a-z0-9][a-z0-9\-]*"
              />
            </label>
            <label>
              {tr("批次优先级")}
              <input
                type="number"
                min="1"
                max="100"
                name="Priority"
                placeholder={tr("默认 0，越高越优先")}
              />
            </label>
            {!prior && (
              <>
                <label>
                  {tr("调度模型版本")}
                  <select name="Model">
                    {data.Artifacts.map((a) => (
                      <option key={a.Model + "/" + a.Version}>
                        {a.Model}/{a.Version}
                      </option>
                    ))}
                  </select>
                </label>
                <label>
                  {tr("推理阶段")}
                  <select name="Stage">
                    <option value="unified">{tr("统一推理")}</option>
                    <option value="prefill">{tr("预填充")}</option>
                    <option value="decode">{tr("解码")}</option>
                  </select>
                </label>
                <label>
                  {tr("设备类型")}
                  <select value={mig} onChange={(e) => profile(e.target.value)}>
                    <option value="">{tr("整卡")}</option>
                    {Array.from(
                      new Set(options.map((o) => o.MIG).filter(Boolean)),
                    ).map((p) => (
                      <option key={p}>{p}</option>
                    ))}
                  </select>
                </label>
                {!mig && (
                  <>
                    <label>
                      {tr("每副本节点数")}
                      <input
                        type="number"
                        name="NodesPerReplica"
                        min="1"
                        max="8"
                        required
                        defaultValue="1"
                      />
                    </label>
                    <label>
                      {tr("节点内拓扑")}
                      <select name="Topology">
                        <option value="">{tr("不限")}</option>
                        <option value="NUMA">{tr("同一 NUMA 节点")}</option>
                        <option value="NVLINK">{tr("NVLink 全互联")}</option>
                        <option value="NUMA_NVLINK">
                          {tr("同 NUMA 且全互联")}
                        </option>
                      </select>
                    </label>
                  </>
                )}
                <label>
                  {tr("限定可用区")}
                  <input name="Zone" maxLength={63} placeholder={tr("不限")} />
                </label>
                <label>
                  {tr("单设备最小显存（MiB）")}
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
                  {tr("每副本设备数")}
                  <input
                    name="Parallel"
                    type="number"
                    required
                    min="1"
                    max={mig ? 1 : 64}
                    defaultValue="1"
                  />
                </label>
                <label>
                  {tr("副本数量")}
                  <input
                    name="Replicas"
                    type="number"
                    required
                    min="1"
                    max="256"
                    defaultValue="1"
                  />
                </label>
              </>
            )}
          </div>
          {prior && (
            <small>
              {tr("沿用 ")}
              {prior.Spec.Model} / {prior.Spec.Version}
              {tr(" 的")} {prior.Spec.Replicas}
              {tr(" 个副本、拓扑约束和伸缩策略。")}
            </small>
          )}
          {prior && !jobs.length && (
            <label>
              <span>
                <input
                  type="checkbox"
                  checked={compact}
                  disabled={!prior.Observed.PodHosts}
                  onChange={(e) => setCompact(e.target.checked)}
                />{" "}
                {tr("同集群整理碎片")}
              </span>
              <small>
                {prior.Observed.PodHosts
                  ? tr(
                      "仅在同型号其他节点中选择目标。源副本排空后，单机最大可用数须增加。此任务单独提交。",
                    )
                  : tr("等待代理读回源部署的实际节点分布后可用。")}
              </small>
            </label>
          )}
          {!compact && (
            <div className="scroll" style={{ maxHeight: 155 }}>
              {allowed.map((h) => (
                <label key={key(h)}>
                  <span>
                    <input
                      aria-label={tr("允许的集群和型号 ") + key(h)}
                      type="checkbox"
                      name="allowed"
                      value={key(h)}
                    />{" "}
                    {h.Cluster} · {deviceName(h)}
                    {tr(" · 剩余")} {Math.max(0, h.GPUs - h.Reserved)}
                    {tr(" 个设备")}
                  </span>
                </label>
              ))}
            </div>
          )}
          <button
            disabled={
              busy || !allowed.length || (compact && !prior?.Observed.PodHosts)
            }
          >
            {tr("加入批次")}
          </button>
        </form>
      )}
      {jobs.length > 0 && (
        <h3>
          {tr("待调度 · ")}
          {jobs.length}
          {tr(" 项")}
        </h3>
      )}
      {jobs.map((j) => (
        <div className="toolbar" key={j.Spec.ID}>
          <b>{j.Spec.ID}</b>
          <small>
            {j.Spec.Model} / {j.Spec.Version} · {j.Spec.Replicas} ×{" "}
            {j.Spec.Parallel}· {j.Spec.Stage} · {j.Spec.NodesPerReplica || 1}{" "}
            {tr("节点")}
            {j.Spec.Topology ? " · " + j.Spec.Topology : ""}
            {j.Spec.Zone ? " · " + j.Spec.Zone : ""}
            {j.Source ? tr(" · 来自 ") + j.Source : ""}
          </small>
          {!plan && (
            <button
              disabled={busy}
              onClick={() => change(jobs.filter((v) => v !== j))}
            >
              {tr("移除")}
            </button>
          )}
        </div>
      ))}
      {plan && (
        <>
          <h3>
            {tr("放置预览 · 新增预留 ")}
            {plan.Units}
            {tr(" 个设备")}
          </h3>
          {plan.Placements.map((p) => (
            <p
              className="note"
              key={p.Spec.ID}
              style={{ overflowWrap: "anywhere" }}
            >
              {p.Spec.ID} → {p.Spec.Cluster} · {deviceName(p.Spec)}
              <br />
              {p.Hosts.join(tr("、"))}
              <br />
              {tr("单机最大余量 ")}
              {p.LargestBefore} → {p.LargestAfter}
              {tr(" · 不能再放下一个成员的零散设备 ")}
              {p.Fragments}
              {tr(" 个")}
              {p.LargestAfterRelease && (
                <>
                  <br />
                  {tr("源副本排空后预计单机最大余量 ")}
                  {p.LargestAfterRelease}
                  {tr(" 个，增加 ")}
                  {p.LargestAfterRelease - p.LargestBefore}
                  {tr(" 个")}
                </>
              )}
            </p>
          ))}
          <small>
            {tr("只提交本批次。迁移前须另行验收目标、更新路由和排空源端。")}
          </small>
        </>
      )}
      {error}
      <footer>
        {plan ? (
          <>
            <button disabled={busy} onClick={() => setPlan(undefined)}>
              {tr("返回修改")}
            </button>
            <button
              className="primary"
              disabled={busy}
              onClick={() =>
                run(async () => {
                  await mutate("schedules", {
                    Jobs: jobs,
                    Digest: plan.Digest,
                  });
                  finish(tr("已完成批量预留，等待目标预热"));
                })
              }
            >
              {tr("确认预留并部署")}
            </button>
          </>
        ) : (
          <button
            className="primary"
            disabled={busy || !jobs.length}
            onClick={() => run(preview)}
          >
            {tr("预览放置")}
          </button>
        )}
      </footer>
    </Sheet>
  );
}

export function MoveCompletion({
  target,
  all,
  finish,
}: {
  target: Release;
  all: Release[];
  finish: Finish;
}) {
  const source = all.find((r) => r.Spec.ID === target.Source);
  const { run, busy, error } = useAction();
  const mutate = useMutation();
  if (!source || !source.Reserved) return null;
  return (
    <>
      <h3>{tr("完成迁移")}</h3>
      <p className="note">
        {tr(
          "目标转正并持续健康 30 秒后，请确认业务已切换，停止源端接流并等待排空。此操作将",
        )}{" "}
        {source.Spec.ID}
        {tr(" 缩至零，实际副本归零后释放预留。")}
      </p>
      <button
        disabled={
          busy ||
          source.Weight !== 0 ||
          source.Generation !== target.SourceGeneration ||
          target.Weight !== 100 ||
          target.State !== "READY"
        }
        onClick={() =>
          run(async () => {
            await mutate(
              "changes",
              {
                ID: source.Spec.ID,
                Action: "COMPLETE_MOVE",
                Peer: target.Spec.ID,
                PeerVersion: target.Version,
                Value: 0,
              },
              source.Version,
            );
            finish(tr("已申请停止源副本，等待读回"));
          })
        }
      >
        {tr("确认排空并停止源副本")}
      </button>
      {error}
    </>
  );
}
