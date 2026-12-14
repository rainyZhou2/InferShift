import { tr, localizedLabels, displayName } from "../i18n";
import { useEffect, useState } from "react";
import { ArrowRight, Settings2, Shuffle, Download } from "lucide-react";
import {
  Context,
  clock,
  fmt,
  latencyText,
  request,
  saveJSON,
  uuid,
} from "../api";
import { Empty, Panel, Sheet, State, useAction } from "../ui";
import { previewWarning } from "./preview";
import "./style.css";

const strategies: Record<string, string> = localizedLabels({
  hybrid: "综合评分",
  "least-request": "最少在途请求",
  "least-token": "最少待处理 Token",
  "kv-aware": "最低 KV 占用",
  prefix: "最长前缀命中",
  topology: "最短网络时延",
  slo: "最低时延压力",
  cost: "最低估算成本",
  priority: "按优先级平衡时延和 KV",
  predictive: "最低预测并发",
});
const why: Record<string, string> = localizedLabels({
  configuration: "配置缺失",
  origin: "来源未开放",
  model: "模型版本不符",
  residency: "地域或云受限",
  telemetry: "遥测不足",
  capacity: "容量不足",
  kv: "KV 过高",
  stage: "阶段不符",
  slo: "时延超限",
  "missing-decode": "缺少同池 Decode",
  "search-limit": "候选过多",
});
type Site = {
  Cluster: string;
  Zone: string;
  Cloud: string;
  RTTms: number;
  MicrosPerK: number;
  TransferMS: number;
};
type Policy = {
  Version: number;
  Strategy: string;
  TTFTms: number;
  TPOTms: number;
  MaxKV: number;
  QueueMS: number;
  AllowPD: boolean;
  CrossRegion: boolean;
  CrossCloud: boolean;
  Sites: Site[];
};
type Path = {
  Target: string;
  Decode: string;
  Cluster: string;
  Pool: string;
  Zone: string;
  Cloud: string;
  Active: number;
  KV: number;
  Tokens: number;
  TokenSample: boolean;
  Predicted: number;
  Forecast: boolean;
  Micros: number;
  TTFTms: number;
  TPOTms: number;
  Reuse: number;
  Score: number;
};
type Result = {
  At: number;
  Version: number;
  Strategy: string;
  RequestID: string;
  Verdict: string;
  Paths: Path[];
  Rejected: Record<string, number>;
};
type Node = {
  ID: string;
  SingleToken?: boolean;
  Cluster: string;
  Model: string;
  Stage: string;
  Version: string;
  Ready: number;
  Weight: number;
  KV: number;
  TTFTms: number;
  TPOTms: number;
  Until: number;
  Signal: { At: number; Prefix: string; Tokens: number };
};
type View = {
  Policy: Policy;
  Nodes: Node[];
  History: Result[];
  Quota: { RPS: number; InFlight: number };
};
const initial: Policy = {
  Version: 0,
  Strategy: "hybrid",
  TTFTms: 1000,
  TPOTms: 50,
  MaxKV: 90,
  QueueMS: 250,
  AllowPD: false,
  CrossRegion: false,
  CrossCloud: false,
  Sites: [],
};
function Editor({
  policy,
  o,
  close,
  saved,
}: {
  policy: Policy;
  o: Context["o"];
  close: () => void;
  saved: (p: Policy) => void;
}) {
  const [p, set] = useState(policy.Version ? policy : initial);
  const action = useAction();
  const change = (v: Partial<Policy>) => set({ ...p, ...v });
  const patch = (i: number, v: Partial<Site>) =>
    change({ Sites: p.Sites.map((s, n) => (n === i ? { ...s, ...v } : s)) });
  const available = o.Clusters.filter(
    (c) => c.State !== "RETIRED" && !p.Sites.some((s) => s.Cluster === c.ID),
  );
  return (
    <Sheet title={tr("配置路由策略")} wide close={close}>
      <form
        className="route-form"
        onSubmit={(e) => {
          e.preventDefault();
          action.run(async () => {
            const { data } = await request<Policy>(
              "routing/policy",
              { RequestID: uuid(), Policy: p },
              p.Version,
            );
            saved(data);
            close();
          });
        }}
      >
        <label>
          {tr("调度算法")}
          <select
            value={p.Strategy}
            onChange={(e) => change({ Strategy: e.target.value })}
          >
            {Object.entries(strategies).map(([key, title]) => (
              <option key={key} value={key}>
                {title}
              </option>
            ))}
          </select>
        </label>
        <div className="formGrid">
          {(
            [
              ["TTFTms", tr("首 Token 上限 (ms)"), 1, 60000],
              ["TPOTms", tr("逐 Token 上限 (ms)"), 1, 60000],
              ["MaxKV", tr("KV 拒绝阈值 (%)"), 1, 100],
              ["QueueMS", tr("最长排队 (ms)"), 0, 5000],
            ] as const
          ).map(([key, label, min, max]) => (
            <label key={key}>
              {label}
              <input
                required
                type="number"
                value={p[key]}
                min={min}
                max={max}
                onChange={(e) => change({ [key]: +e.target.value })}
              />
            </label>
          ))}
        </div>
        <div className="flex wrap">
          {(
            [
              ["CrossRegion", tr("允许跨地域")],
              ["CrossCloud", tr("允许跨云")],
              ["AllowPD", tr("允许同池分离推理")],
            ] as const
          ).map(([key, title]) => (
            <label className="route-check" key={key}>
              <input
                type="checkbox"
                checked={p[key]}
                onChange={(e) => change({ [key]: e.target.checked })}
              />
              {title}
            </label>
          ))}
        </div>
        <div className="between wrap">
          <strong>{tr("允许的集群")}</strong>
          <select
            aria-label={tr("添加集群")}
            value=""
            disabled={!available.length}
            onChange={(e) => {
              const c = available.find((x) => x.ID === e.target.value);
              if (c)
                change({
                  Sites: [
                    ...p.Sites,
                    {
                      Cluster: c.ID,
                      Zone: c.Region,
                      Cloud: "",
                      RTTms: 0,
                      TransferMS: 0,
                      MicrosPerK: 0,
                    },
                  ],
                });
            }}
          >
            <option value="">{tr("添加集群")}</option>
            {available.map((c) => (
              <option key={c.ID} value={c.ID}>
                {displayName(o, c)}
              </option>
            ))}
          </select>
        </div>
        <small>
          {tr(
            "填写网络往返时延、每千 Token 成本（百万分之一计费单位）与 KV 交接时延。交接时延为 0 时关闭该集群的分离推理。",
          )}
        </small>
        {p.Sites.map((s, i) => (
          <div key={s.Cluster} className="route-site">
            <div className="between">
              <strong>
                {s.Cluster} · {s.Zone}
              </strong>
              <button
                type="button"
                className="link"
                onClick={() =>
                  change({ Sites: p.Sites.filter((_, n) => n !== i) })
                }
              >
                {tr("移除")}
              </button>
            </div>
            <div className="route-params">
              <label>
                {tr("云标识")}
                <input
                  required
                  value={s.Cloud}
                  pattern="[a-z0-9][a-z0-9\-]{0,62}"
                  onChange={(e) => patch(i, { Cloud: e.target.value })}
                />
              </label>
              {(
                [
                  ["RTTms", "RTT (ms)"],
                  ["MicrosPerK", tr("千 Token 成本")],
                  ["TransferMS", tr("交接 (ms)")],
                ] as const
              ).map(([key, label]) => (
                <label key={key}>
                  {label}
                  <input
                    type="number"
                    min={key === "TransferMS" ? 0 : 1}
                    required
                    max={key === "MicrosPerK" ? 1e9 : 60000}
                    value={s[key]}
                    onChange={(e) => patch(i, { [key]: +e.target.value })}
                  />
                </label>
              ))}
            </div>
          </div>
        ))}
        {action.error}
        <footer>
          <small>{tr("新策略仅在已有授权范围内生效")}</small>
          <button type="button" onClick={close}>
            {tr("取消")}
          </button>
          <button className="primary" disabled={action.busy || !p.Sites.length}>
            {tr("保存策略")}
          </button>
        </footer>
      </form>
    </Sheet>
  );
}

function Recommendation({
  result: r,
  warning,
}: {
  result: Result;
  warning: string;
}) {
  const best = r.Paths[0],
    filtered = Object.entries(r.Rejected);
  return (
    <Panel
      title={tr("路由建议")}
      action={
        <button
          aria-label={tr("导出路由建议")}
          className="icon"
          onClick={() => saveJSON(r, "routing-" + r.RequestID)}
        >
          <Download />
        </button>
      }
    >
      <div className="route-note">
        {warning && (
          <p role="status" className="error">
            {warning}
          </p>
        )}
        <div className="between wrap">
          <small>
            {clock(r.At)} · {strategies[r.Strategy]} · v{r.Version}
          </small>
          <State value={r.Verdict} />
        </div>
        {best ? (
          <>
            <div className="route-path">
              <span>
                {best.Target}
                {best.Decode ? " → " + best.Decode : ""}
              </span>
              <small>
                {best.Zone} · {best.Cloud} · {best.Pool}
              </small>
            </div>
            <div className="route-params">
              {[
                [tr("首 Token"), latencyText(best.TTFTms)],
                [tr("逐 Token"), best.TPOTms ? latencyText(best.TPOTms) : "—"],
                [tr("KV 占用"), best.KV + "%"],
                [tr("预计复用"), fmt(best.Reuse) + " Token"],
              ].map(([caption, value]) => (
                <div key={caption}>
                  <small>{caption}</small>
                  <b>{value}</b>
                </div>
              ))}
            </div>
          </>
        ) : (
          <p>
            {r.Verdict === "UNKNOWN"
              ? tr("缺少可验证的就绪部署或有效观测，请检查部署和遥测。")
              : tr("当前模型和策略下没有可用路径。")}
          </p>
        )}
      </div>
      {best && (
        <div className="scroll" style={{ maxHeight: "60vh" }}>
          <table>
            <thead>
              <tr>
                {[
                  tr("候选集群"),
                  tr("在途"),
                  tr("待处理 Token"),
                  tr("10 秒预测并发"),
                  tr("估算成本"),
                  tr("评分 ↓"),
                ].map((k) => (
                  <th key={k}>{k}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {r.Paths.map((x) => (
                <tr key={x.Target + "/" + x.Decode}>
                  <td>
                    {x.Cluster}
                    <br />
                    <small>
                      {x.Decode ? tr("分离") : tr("混部")} · {x.Target}
                    </small>
                  </td>
                  <td>{fmt(x.Active)}</td>
                  <td>{x.TokenSample ? fmt(x.Tokens) : "—"}</td>
                  <td>{x.Forecast ? fmt(x.Predicted) : "—"}</td>
                  <td>{fmt(x.Micros)} μ</td>
                  <td>
                    <b>{fmt(x.Score)}</b>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <div className="route-filter">
        <small>
          {tr(
            "评分越低越优。最多展示 256 条路径，成本单位为计费单位的百万分之一。",
          )}
        </small>
        {filtered.length > 0 && (
          <div className="flex wrap">
            {filtered.map(([reason, n]) => (
              <small key={reason}>
                {why[reason] || reason} × {n}
              </small>
            ))}
          </div>
        )}
      </div>
    </Panel>
  );
}

export function Routing(props: Context) {
  const { Tenant, Scope, Subject, Role } = props.o.User;
  return (
    <ScopedRouting
      key={JSON.stringify([Tenant, Scope, Subject, Role])}
      {...props}
    />
  );
}
function ScopedRouting({ o, notify }: Context) {
  const [v, set] = useState<View>(),
    [editing, edit] = useState(false),
    [current, show] = useState<Result>(),
    [error, fail] = useState(""),
    action = useAction();
  useEffect(() => {
    let live = true;
    request<View>("routing/")
      .then(({ data }) => {
        if (live) {
          set(data);
          fail("");
        }
      })
      .catch((e) => {
        if (live) fail(String(e));
      });
    return () => {
      live = false;
    };
  }, [o.Now, o.User.Scope, o.User.Tenant]);
  if (!v)
    return (
      <Panel title={tr("调度策略")}>
        <Empty>{error || tr("正在读取就绪部署…")}</Empty>
      </Panel>
    );
  const p = v.Policy,
    models = [...new Set(v.Nodes.map((n) => n.Model + " / " + n.Version))];
  const allowed = ["operator", "sre", "automation"].includes(o.User.Role);
  const selected = current || v.History[0];
  return (
    <>
      {error && <div className="error">{error}</div>}
      <Panel
        title={tr("调度策略")}
        action={
          o.User.Role === "operator" && (
            <button onClick={() => edit(true)}>
              <Settings2 />
              {tr("配置策略")}
            </button>
          )
        }
      >
        <div className="route-summary">
          {[
            [tr("已启用算法"), strategies[p.Strategy] || tr("未配置")],
            [tr("就绪部署"), v.Nodes.length + tr(" 个")],
            [tr("允许集群"), p.Sites.length + tr(" 个")],
            [
              tr("项目速率"),
              v.Quota.RPS ? fmt(v.Quota.RPS) + " RPS" : tr("未设置"),
            ],
            [
              tr("项目并发"),
              v.Quota.InFlight ? fmt(v.Quota.InFlight) : tr("未设置"),
            ],
          ].map(([k, value]) => (
            <div key={k}>
              <small>{k}</small>
              <b>{value}</b>
            </div>
          ))}
        </div>
      </Panel>
      <div className="planning">
        <Panel
          title={tr("请求参数")}
          action={<span className="chip">{tr("仅预览")}</span>}
        >
          {p.Version && models.length ? (
            <form
              key={p.Version}
              onSubmit={(e) => {
                e.preventDefault();
                const fields = Object.fromEntries(
                  new FormData(e.currentTarget),
                );
                const [Model, Version] = String(fields.model).split(" / ");
                action.run(async () => {
                  const { data } = await request<Result>(
                    "routing/preview",
                    {
                      RequestID: uuid(),
                      Model,
                      Version,
                      Input: Number(fields.input),
                      Output: Number(fields.output),
                      Mode: fields.mode,
                      Origin: fields.origin,
                      Prefix: fields.prefix,
                      Priority: Number(fields.priority),
                    },
                    p.Version,
                  );
                  show(data);
                  set(
                    (old) =>
                      old && {
                        ...old,
                        History: [
                          data,
                          ...old.History.filter(
                            (h) => h.RequestID !== data.RequestID,
                          ),
                        ].slice(0, 20),
                      },
                  );
                });
              }}
            >
              <label>
                {tr("模型与版本")}
                <select name="model">
                  {models.map((m) => (
                    <option key={m}>{m}</option>
                  ))}
                </select>
              </label>
              <label>
                {tr("来源集群")}
                <select name="origin">
                  {p.Sites.map((s) => (
                    <option key={s.Cluster}>{s.Cluster}</option>
                  ))}
                </select>
              </label>
              <div className="formGrid">
                <label>
                  {tr("推理阶段")}
                  <select name="mode">
                    <option value="auto">{tr("自动匹配")}</option>
                    <option value="unified">{tr("混部")}</option>
                    <option value="split" disabled={!p.AllowPD}>
                      Prefill / Decode
                    </option>
                  </select>
                </label>
                <label>
                  {tr("优先级")}
                  <select name="priority" defaultValue="1">
                    {[tr("低"), tr("普通"), tr("高"), tr("紧急")].map(
                      (title, i) => (
                        <option value={i} key={title}>
                          {title}
                        </option>
                      ),
                    )}
                  </select>
                </label>
                <label>
                  {tr("输入 Token")}
                  <input
                    type="number"
                    min={1}
                    max={1000000}
                    required
                    name="input"
                    defaultValue={1024}
                  />
                </label>
                <label>
                  {tr("输出上限")}
                  <input
                    type="number"
                    min={1}
                    max={1000000}
                    required
                    name="output"
                    defaultValue={128}
                  />
                </label>
              </div>
              <label>
                {tr("前缀分组")}
                <select name="prefix">
                  <option value="">{tr("全冷")}</option>
                  {[
                    ...new Set(
                      v.Nodes.map((n) => n.Signal.Prefix).filter(Boolean),
                    ),
                  ].map((k) => (
                    <option key={k}>{k}</option>
                  ))}
                </select>
              </label>
              <small>
                {tr(
                  "仅计算候选路径。真实请求仍需经过审批、签名与区域硬限额检查。",
                )}
              </small>
              {action.error}
              <button
                className="primary"
                disabled={action.busy || !allowed || !!error}
              >
                <Shuffle />
                {tr("生成路由建议")}
              </button>
            </form>
          ) : (
            <Empty>{tr("请先配置允许的集群并确认模型已就绪。")}</Empty>
          )}
        </Panel>
        {selected ? (
          <Recommendation
            result={selected}
            warning={
              error
                ? tr("无法确认最新观测，以下仅保留历史预览。")
                : tr(previewWarning(selected, p.Version, v.Nodes, o.Now))
            }
          />
        ) : (
          <Panel title={tr("就绪部署")}>
            <div className="scroll">
              <table>
                <thead>
                  <tr>
                    {[
                      tr("部署"),
                      tr("阶段"),
                      tr("就绪副本"),
                      "KV",
                      tr("首 Token"),
                      tr("逐 Token"),
                    ].map((k) => (
                      <th key={k}>{k}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {v.Nodes.map((n) => (
                    <tr key={n.ID}>
                      <td>{n.ID}</td>
                      <td>{n.Stage}</td>
                      <td>{n.Ready}</td>
                      <td>{n.KV}%</td>
                      <td>{latencyText(n.TTFTms)}</td>
                      <td>{latencyText(n.TPOTms, n.SingleToken)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            {!v.Nodes.length && <Empty>{tr("目前没有就绪部署")}</Empty>}
          </Panel>
        )}
      </div>
      <Panel
        title={tr("调度历史")}
        action={<small>{tr("最近 20 次预览")}</small>}
      >
        {v.History.length ? (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  {[
                    tr("时间"),
                    tr("策略"),
                    tr("结论"),
                    tr("首选路径"),
                    tr("请求标识"),
                    "",
                  ].map((k) => (
                    <th key={k}>{k}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {v.History.map((h) => (
                  <tr key={h.RequestID}>
                    <td>{clock(h.At)}</td>
                    <td>
                      {strategies[h.Strategy]} · v{h.Version}
                    </td>
                    <td>
                      <State value={h.Verdict} />
                    </td>
                    <td>{h.Paths[0]?.Target || "—"}</td>
                    <td>{h.RequestID.slice(0, 12)}</td>
                    <td>
                      <button className="link" onClick={() => show(h)}>
                        {tr("查看建议")}
                        <ArrowRight />
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <Empty>{tr("还没有预览记录")}</Empty>
        )}
      </Panel>
      {editing && (
        <Editor
          o={o}
          policy={p}
          close={() => edit(false)}
          saved={(policy) => {
            set({ ...v, Policy: policy });
            notify(tr("路由策略已更新"));
          }}
        />
      )}
    </>
  );
}
