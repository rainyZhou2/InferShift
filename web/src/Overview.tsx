import { useState } from "react";
import {
  Server,
  Cpu,
  Activity,
  ChartNoAxesCombined,
  TriangleAlert,
  CircleAlert,
  ChevronRight,
  CheckCheck,
  ArrowUpRight,
  ArrowDownRight,
} from "lucide-react";
import {
  Context,
  Overview,
  age,
  alarms,
  fmt,
  fresh,
  metricName,
  unit,
  when,
} from "./api";
import { Panel, Empty, More, Spark, useAction } from "./ui";
import { Clusters, acknowledge } from "./Clusters";
import { World } from "./Map";

export function Alerts(ctx: Context & { compact?: boolean }) {
  const { o, compact } = ctx,
    [tab, set] = useState(0),
    { run, busy, error } = useAction();
  const all = alarms(o);
  const groups = [
    all.filter((a) => !a.Resolved && !a.AckAt),
    all.filter((a) => !a.Resolved && a.AckAt),
    all.filter((a) => a.Resolved),
  ];
  const shown = compact ? groups[0].slice(0, 4) : groups[tab];
  return (
    <Panel
      className={compact ? "latest" : "alerts"}
      title={compact ? "实时告警" : "告警与通知"}
      action={
        compact ? (
          <More onClick={() => ctx.go("alerts")} />
        ) : (
          <small>最近 80 条 / 集群</small>
        )
      }
    >
      {!compact && (
        <div className="tabs">
          {["待确认", "已确认", "已恢复"].map((s, i) => (
            <button
              className={tab === i ? "selected" : ""}
              key={s}
              onClick={() => set(i)}
            >
              {s} {groups[i].length}
            </button>
          ))}
        </div>
      )}
      {error}
      {!shown.length && (
        <Empty>
          <CheckCheck /> 暂无{["待确认", "已确认", "已恢复"][tab]}告警
        </Empty>
      )}
      {shown.map((a) => (
        <div className="alarm" key={a.ID}>
          <button className="alarmBody" onClick={() => ctx.open(a.cluster)}>
            <span className={"alarmIcon " + a.Level}>
              {a.Level === "critical" ? <CircleAlert /> : <TriangleAlert />}
            </span>
            <div>
              <b>
                {metricName[a.Kind]}
                {a.Limit && a.Kind !== "OFFLINE" ? "过高" : ""}
              </b>
              <small>
                {a.cluster.Name} · {a.cluster.ID}
              </small>
              {!compact && (
                <small>
                  {when(a.Opened)} {a.AckBy ? " · " + a.AckBy + " 已确认" : ""}{" "}
                  {a.Resolved ? " · 恢复于 " + when(a.Resolved) : ""}
                </small>
              )}
            </div>
            <span className="alarmEnd">
              {a.Limit > 0 && a.Kind !== "OFFLINE" && (
                <b className={a.Level}>{fmt(a.Value) + unit(a.Kind)}</b>
              )}
              <small>
                {compact
                  ? age(a.Opened, o)
                  : a.Limit
                    ? "阈值 " +
                      a.Limit +
                      (a.Kind === "OFFLINE" ? " s" : unit(a.Kind))
                    : ""}
              </small>
            </span>
          </button>
          {!compact && !tab && ["operator", "sre"].includes(o.User.Role) && (
            <button
              disabled={busy}
              onClick={() =>
                run(async () => {
                  await acknowledge(a.cluster, a.ID);
                  await ctx.refresh();
                  ctx.notify("告警已确认");
                })
              }
            >
              确认告警
            </button>
          )}
        </div>
      ))}
      {compact && (
        <button className="alarmFooter" onClick={() => ctx.go("alerts")}>
          进入告警中心 <ChevronRight size={15} />
        </button>
      )}
    </Panel>
  );
}
function stats(o: Overview) {
  const sites = o.Clusters.filter((c) => c.State === "ACTIVE" && fresh(c, o));
  const count = Math.min(42, ...sites.map((c) => c.History.length));
  const rows = sites.length
    ? Array.from({ length: count }, (_, i) =>
        sites.map((c) => c.History.at(i - count)!),
      )
    : [];
  return rows.map((samples) => {
    const gpu = samples.reduce((v, m) => v + m.GPUs, 0);
    return [
      samples.filter((m) => m.Healthy).length,
      gpu,
      samples.reduce((v, m) => v + m.RPS, 0),
      gpu
        ? Math.round(
            (samples.reduce((v, m) => v + m.Util * m.GPUs, 0) * 10) / gpu,
          ) / 10
        : 0,
    ];
  });
}
export function OverviewPage(ctx: Context) {
  const rows = stats(ctx.o);
  const distribution = ctx.o.Clusters.filter((c) => c.State !== "RETIRED");
  const registered = distribution.length;
  const values = rows.at(-1);
  return (
    <>
      <div className="cards">
        {[Server, Cpu, Activity, ChartNoAxesCombined].map((Icon, i) => {
          const n = values?.[i],
            prev = rows[0]?.[i],
            color = ["#3475f6", "#785be8", "#0aaf95", "#ef932b"][i];
          const delta = prev > 0 && n != null ? ((n - prev) * 100) / prev : 0;
          const series = rows.map((v) => v[i]);
          return (
            <div className="panel metric" key={i}>
              <div className="flex">
                <span
                  className="metricIcon"
                  style={{ background: color + "13", color }}
                >
                  <Icon />
                </span>
                {["健康集群", "GPU 总数", "实时请求速率", "GPU 平均利用率"][i]}
              </div>
              <div className="number">
                {n === undefined ? "—" : fmt(n)}
                <span>{[" / " + registered, " 张", " RPS", "%"][i]}</span>
              </div>
              <small>
                {i === 0 ? (
                  "已接入 " + registered + " 个集群"
                ) : i === 1 ? (
                  "活跃集群汇总"
                ) : rows.length > 1 && prev ? (
                  <>
                    <b className={delta < 0 ? "down" : "up"}>
                      {delta < 0 ? <ArrowDownRight /> : <ArrowUpRight />}
                      {Math.abs(delta).toFixed(1)}%
                    </b>{" "}
                    较窗口起点
                  </>
                ) : (
                  "等待新数据"
                )}
              </small>
              {i < 2 && registered > 0 && registered <= 16 ? (
                <div
                  className={
                    "distribution " + (i === 0 ? "health" : "capacity")
                  }
                  aria-hidden="true"
                >
                  {distribution.map((c) => {
                    const latest = c.History.at(-1),
                      active = c.State === "ACTIVE" && fresh(c, ctx.o);
                    const peak = Math.max(
                      1,
                      ...distribution.map((d) => d.History.at(-1)?.GPUs ?? 0),
                    );
                    return (
                      <i
                        key={c.ID}
                        title={c.Name}
                        style={{
                          background:
                            active && (i === 1 || latest?.Healthy)
                              ? color
                              : "#dbe3f4",
                          height:
                            i === 0
                              ? "100%"
                              : Math.max(
                                  10,
                                  (100 * (latest?.GPUs ?? 0)) / peak,
                                ) + "%",
                        }}
                      />
                    );
                  })}
                </div>
              ) : (
                series.length > 1 && <Spark values={series} color={color} />
              )}
            </div>
          );
        })}
      </div>
      <div className="overviewGrid">
        <World {...ctx} />
        <Alerts {...ctx} compact />
      </div>
      <Clusters {...ctx} compact />
    </>
  );
}
