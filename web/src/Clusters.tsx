import { tr, displayName } from "./i18n";
import { DomainSelect } from "./planning/DomainSelect";
import { PagedList } from "./PagedList";
import { useState } from "react";
import {
  Box,
  ChevronRight,
  Search,
  Plus,
  Server,
  Activity,
  SlidersHorizontal,
} from "lucide-react";
import {
  Cluster,
  Config,
  Context,
  Rules,
  actionText,
  fmt,
  latencyText,
  latest,
  status,
  fresh,
  when,
  stateText,
  request,
  uuid,
} from "./api";
import { Empty, More, Panel, Sheet, Spark, State, useAction } from "./ui";
const defaults: Rules = { Util: 85, KV: 85, TTFT: 1000, TPOT: 50 };
const configKeys = [
  "ID",
  "Name",
  "Pool",
  "Region",
  "Source",
  "Engine",
  "LatE3",
  "LonE3",
] as const;
function config(c: Cluster) {
  return Object.fromEntries(configKeys.map((k) => [k, c[k]])) as Config;
}
async function send(
  action: string,
  cfg: Config,
  rules: Rules,
  version: number,
  alarm = "",
) {
  await request(
    "clusters",
    {
      Action: action,
      Config: cfg,
      Version: version,
      Rules: rules,
      RequestID: uuid(),
      AlarmID: alarm,
    },
    version,
  );
}
export function acknowledge(c: Cluster, id: string) {
  return send("ACK", config(c), c.Rules, c.Version, id);
}
function Editor({
  c,
  action,
  close,
  ctx,
}: {
  c?: Cluster;
  action: string;
  close: () => void;
  ctx: Context;
}) {
  const { busy, error, run } = useAction(),
    rules = c?.Rules || defaults;
  return (
    <Sheet title={actionText[action]} close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          const fd = new FormData(e.currentTarget),
            get = (s: string) => String(fd.get(s) || "").trim();
          const cfg =
            action === "RULES"
              ? config(c!)
              : {
                  ID: c?.ID || get("id"),
                  Name: get("name"),
                  Pool: c?.Pool || get("pool"),
                  Source: get("source"),
                  Region: get("region"),
                  Engine: get("engine"),
                  LatE3: Math.round((Number(get("lat")) + 90) * 1000),
                  LonE3: Math.round((Number(get("lon")) + 180) * 1000),
                };
          const next =
            action === "RULES"
              ? {
                  Util: +get("Util"),
                  KV: +get("KV"),
                  TTFT: +get("TTFT"),
                  TPOT: +get("TPOT"),
                }
              : rules;
          run(async () => {
            await send(action, cfg, next, c?.Version || 0);
            close();
            ctx.notify(tr("已保存集群配置"));
            await ctx.refresh();
          });
        }}
      >
        {action === "RULES" ? (
          <>
            <p>{tr("超过阈值时生成告警，指标恢复后自动关闭。")}</p>
            <div className="formGrid">
              {(["Util", "KV", "TTFT", "TPOT"] as const).map((k, i) => (
                <label key={k}>
                  {
                    [
                      tr("GPU 利用率 (%)"),
                      tr("KV 缓存占用 (%)"),
                      "TTFT P99 (ms)",
                      "TPOT P99 (ms)",
                    ][i]
                  }
                  <input
                    name={k}
                    type="number"
                    required
                    min={1}
                    max={i < 2 ? 100 : 60000}
                    defaultValue={rules[k]}
                  />
                </label>
              ))}
            </div>
          </>
        ) : (
          <>
            <div className="formGrid">
              <label>
                {tr("集群名称")}
                <input
                  name="name"
                  defaultValue={c?.Name}
                  placeholder={tr("上海")}
                  maxLength={48}
                  required
                />
              </label>
              <label>
                {tr("集群 ID")}
                <input
                  name="id"
                  readOnly={!!c}
                  defaultValue={c?.ID}
                  placeholder="shanghai-01"
                  required
                  pattern="[a-z0-9][a-z0-9\-]{0,62}"
                />
              </label>
              <label>
                {tr("区域 ID")}
                <input
                  name="region"
                  defaultValue={c?.Region}
                  required
                  placeholder="cn-east"
                />
              </label>
              <label>
                {tr("资源池 ID")}
                <input
                  name="pool"
                  readOnly={!!c}
                  defaultValue={c?.Pool}
                  required
                  placeholder="chat-a"
                />
              </label>
              <label>
                {tr("引擎")}
                <select name="engine" defaultValue={c?.Engine}>
                  <option value="vllm">vLLM</option>
                  <option value="sglang">SGLang</option>
                </select>
              </label>
              <label>
                {tr("观测身份")}
                <input
                  name="source"
                  required
                  defaultValue={
                    c?.Source ||
                    (ctx.o.Environment === "lab" ? "lab-agent" : "")
                  }
                  placeholder="observer-cn"
                />
              </label>
              <label>
                {tr("纬度")}
                <input
                  type="number"
                  name="lat"
                  step=".001"
                  min="-90"
                  max="90"
                  required
                  defaultValue={c ? (c.LatE3 - 90000) / 1000 : undefined}
                />
              </label>
              <label>
                {tr("经度")}
                <input
                  type="number"
                  name="lon"
                  step=".001"
                  min="-180"
                  max="180"
                  required
                  defaultValue={c ? (c.LonE3 - 180000) / 1000 : undefined}
                />
              </label>
            </div>
            <p className="note">
              {tr(
                "登记后需观测身份上报健康心跳，再手动启用。资源池绑定后不可修改。",
              )}
              {ctx.o.Environment === "lab"
                ? tr("本地演练使用 lab-agent，每 5 秒更新。")
                : ""}
            </p>
          </>
        )}
        {error}
        <footer>
          <button type="button" onClick={close}>
            {tr("取消")}
          </button>
          <button className="primary" disabled={busy}>
            {tr("保存")}
          </button>
        </footer>
      </form>
    </Sheet>
  );
}
const nextActions: Record<string, string[]> = {
  REGISTERED: ["ACTIVATE", "EDIT", "RETIRE"],
  ACTIVE: ["DRAIN"],
  DRAINING: ["MAINTAIN"],
  MAINTENANCE: ["ACTIVATE", "EDIT", "RETIRE"],
  RETIRED: [],
};
export function ClusterDetail({
  ctx,
  c,
  close,
}: {
  ctx: Context;
  c: Cluster;
  close: () => void;
}) {
  const [action, set] = useState(""),
    { error, busy, run } = useAction(),
    m = latest(c),
    ok = fresh(c, ctx.o);
  const operator = ctx.o.User.Role === "operator";
  function waiting(action: string) {
    if (action === "ACTIVATE") return !c.CanActivate;
    if (action === "RETIRE" && c.State === "REGISTERED" && !c.History.length)
      return false;
    return (action === "MAINTAIN" || action === "RETIRE") && !c.DrainConfirmed;
  }
  const commands = (nextActions[c.State] || []).filter(
    (v) => operator || (v === "DRAIN" && ctx.o.User.Role === "sre"),
  );
  return (
    <Sheet title={displayName(ctx.o, c) + " · " + c.ID} close={close}>
      <div className="between">
        <State value={status(c, ctx.o)} />
        <small>
          {tr("配置 v")}
          {c.Version}
        </small>
      </div>
      <div className="facts">
        {[
          [tr("区域"), c.Region],
          [tr("资源池"), c.Pool],
          [tr("推理引擎"), c.Engine],
          [tr("观测身份"), c.Source],
          [tr("心跳"), m ? when(m.At) : tr("未上报")],
          ["GPU", ok ? m?.GPUs : tr("未知")],
          [tr("在途请求"), ok ? m?.Active : tr("未知")],
          [tr("排空确认"), c.DrainConfirmed ? tr("已确认") : tr("未确认")],
          ["TTFT P99", ok && m ? latencyText(m.TTFT) : tr("未知")],
          [
            "TPOT P99",
            ok && m
              ? latencyText(m.TPOT, m.Latency === "SINGLE_TOKEN")
              : tr("未知"),
          ],
        ].map(([k, v]) => (
          <div key={k}>
            <small>{k}</small>
            <b>{v}</b>
          </div>
        ))}
      </div>
      <div className="between">
        <h3>{tr("请求速率")}</h3>
        <b>{ok ? fmt(m!.RPS) + " RPS" : tr("暂无实时数据")}</b>
      </div>
      <Spark values={c.History.map((x) => x.RPS)} color="#3474f5" chart />
      <div className="between">
        <small>{c.History.length ? when(c.History[0].At) : ""}</small>
        <small>{m ? when(m.At) : ""}</small>
      </div>
      <h3>{tr("生命周期")}</h3>
      <div className="flex wrap">
        {commands.map((a) => (
          <button
            key={a}
            disabled={waiting(a)}
            className={a === "RETIRE" ? "danger" : ""}
            onClick={() => set(a)}
          >
            {actionText[a]}
          </button>
        ))}
        {operator && c.State !== "RETIRED" && (
          <button onClick={() => set("RULES")}>
            <SlidersHorizontal />
            {tr("告警规则")}
          </button>
        )}
      </div>
      {commands.some(waiting) && (
        <p className="note">
          {c.State === "REGISTERED"
            ? tr("等待健康心跳或排空确认")
            : tr("等待状态切换后的新心跳和排空确认")}
        </p>
      )}
      {action &&
        (["EDIT", "RULES"].includes(action) ? (
          <Editor c={c} ctx={ctx} action={action} close={() => set("")} />
        ) : (
          <div className="note">
            <p>
              {tr("确认{action}？").replace("{action}", actionText[action])}
              {action === "DRAIN"
                ? tr("停止新增授权，未决份额会继续保留。")
                : action === "RETIRE"
                  ? tr("退役后将保留历史记录，无法重新启用。")
                  : ""}
            </p>
            {error}
            <div className="flex">
              <button onClick={() => set("")}>{tr("取消")}</button>
              <button
                className="primary"
                disabled={busy || waiting(action)}
                onClick={() =>
                  run(async () => {
                    await send(action, config(c), c.Rules, c.Version);
                    set("");
                    await ctx.refresh();
                    ctx.notify(tr("状态已更新"));
                  })
                }
              >
                {tr("确认操作")}
              </button>
            </div>
          </div>
        ))}
      <div className="history">
        {c.Events.slice()
          .reverse()
          .map((e, i) => (
            <div className="between" key={i}>
              <b>{actionText[e.Action]}</b>
              <span>{e.Actor}</span>
              <small>{when(e.At)}</small>
            </div>
          ))}
      </div>
    </Sheet>
  );
}
function Meter({ n, bad }: { n: number; bad: boolean }) {
  return (
    <span className="meter">
      <span>
        <i
          style={{ width: n + "%", background: bad ? "#f59e30" : undefined }}
        />
      </span>
      {n}%
    </span>
  );
}
export function Clusters(ctx: Context & { compact?: boolean }) {
  const [filter, setFilter] = useState(""),
    [q, setQ] = useState(""),
    [add, setAdd] = useState(false);
  const { o, compact } = ctx;
  const clusters = o.Clusters.filter(
    (c) =>
      (filter ? c.State === filter : c.State !== "RETIRED") &&
      [c.Name, displayName(o, c), c.ID, c.Region, c.Pool]
        .join(" ")
        .toLowerCase()
        .includes(q.toLowerCase()),
  );
  return (
    <Panel
      title={compact ? tr("集群运行状态") : tr("集群列表 · ") + clusters.length}
      action={
        compact ? (
          <More onClick={() => ctx.go("clusters")} />
        ) : o.User.Role === "operator" ? (
          <button className="primary" onClick={() => setAdd(true)}>
            <Plus />
            {tr("接入集群")}
          </button>
        ) : null
      }
    >
      {!compact && (
        <div className="toolbar">
          <div className="search">
            <Search size={16} />
            <input
              placeholder={tr("搜索名称、区域或资源池")}
              value={q}
              onChange={(e) => setQ(e.target.value)}
            />
          </div>
          <select
            aria-label={tr("筛选状态")}
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
          >
            <option value="">{tr("所有在管集群")}</option>
            {Object.keys(nextActions).map((k) => (
              <option value={k} key={k}>
                {stateText[k]}
              </option>
            ))}
          </select>
        </div>
      )}
      <PagedList key={filter + "/" + q} label={tr("集群")} rows={clusters}>
        {(rows) => (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  {[
                    tr("集群名称"),
                    tr("区域"),
                    tr("状态"),
                    tr("GPU 数量"),
                    tr("GPU 利用率"),
                    tr("KV 缓存"),
                    tr("请求速率"),
                    "TTFT P99",
                    "",
                  ].map((f) => (
                    <th key={f}>{f}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {rows.map((c) => {
                  const m = fresh(c, o) ? latest(c) : undefined;
                  return (
                    <tr key={c.ID} onClick={() => ctx.open(c)}>
                      <td>
                        <button className="cell">
                          <span className="cellIcon">
                            {c.Engine === "vllm" ? <Server /> : <Box />}
                          </span>
                          <b>
                            {displayName(o, c)}
                            <small>{c.ID}</small>
                          </b>
                        </button>
                      </td>
                      <td>{c.Region}</td>
                      <td>
                        <State value={status(c, o)} />
                      </td>
                      <td>{m ? fmt(m.GPUs) : "—"}</td>
                      <td>
                        {m ? (
                          <Meter n={m.Util} bad={m.Util > c.Rules.Util} />
                        ) : (
                          "—"
                        )}
                      </td>
                      <td>
                        {m ? <Meter n={m.KV} bad={m.KV > c.Rules.KV} /> : "—"}
                      </td>
                      <td>{m ? fmt(m.RPS) + " RPS" : "—"}</td>
                      <td className={m && m.TTFT > c.Rules.TTFT ? "red" : ""}>
                        {m ? latencyText(m.TTFT) : "—"}
                      </td>
                      <td>
                        <ChevronRight size={16} />
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </PagedList>
      {!clusters.length && <Empty>{tr("暂无匹配的集群")}</Empty>}
      {add && (
        <Editor action="REGISTER" ctx={ctx} close={() => setAdd(false)} />
      )}
    </Panel>
  );
}
export function Topology(ctx: Context) {
  const catalog = ctx.o.Catalog;
  const [node, choose] = useState("");
  if (!catalog) return <Empty>{tr("尚未发布依赖图")}</Empty>;
  const graph = catalog.Graph,
    all = Object.keys(graph).sort(),
    current = Object.hasOwn(graph, node) ? node : catalog.Pools[0]?.ID;
  const dependents = all.filter((k) => graph[k]?.includes(current));
  return (
    <Panel
      title={tr("物理依赖关系")}
      action={<DomainSelect rows={all} current={current} choose={choose} />}
    >
      <div className="dependencies">
        {[
          [tr("上游依赖"), graph[current] || []],
          [tr("当前资源"), [current]],
          [tr("直接影响"), dependents],
        ].map(([title, ids]) => (
          <div key={String(title)}>
            <small>{title}</small>
            {!(ids as string[]).length && <b>—</b>}
            <PagedList
              key={current}
              rows={ids as string[]}
              label={String(title)}
              size={10}
              search={(id, q) => id.includes(q)}
            >
              {(rows) =>
                rows.map((id) => (
                  <button key={id} onClick={() => choose(id)}>
                    <Activity />
                    {id}
                  </button>
                ))
              }
            </PagedList>
          </div>
        ))}
      </div>
      <PagedList
        label={tr("资源池")}
        rows={catalog.Pools}
        search={(p, q) =>
          [p.ID, p.Model, p.Ingress, p.Zone, ...(p.Resources ?? [])]
            .join(" ")
            .includes(q)
        }
      >
        {(rows) => (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  <th>{tr("资源池")}</th>
                  <th>{tr("模型")}</th>
                  <th>{tr("入口")}</th>
                  <th>{tr("共享资源")}</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((p) => (
                  <tr key={p.ID} onClick={() => choose(p.ID)}>
                    <td>{p.ID}</td>
                    <td>{p.Model}</td>
                    <td>{p.Ingress}</td>
                    <td>{p.Resources?.join(" · ")}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </PagedList>
    </Panel>
  );
}
