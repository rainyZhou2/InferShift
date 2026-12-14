import { useState } from "react";
import {
  actionText,
  alarms,
  Alarm,
  Context,
  Sample,
  latencyText,
  metricName,
  request,
  saveJSON,
  uuid,
  when,
} from "../api";
import { Empty, Panel, Sheet, State, useAction } from "../ui";
import { useResource } from "../useResource";
import "./operations.css";
type Analysis = {
  Trigger?: Sample;
  Alarm: Alarm;
  History: Analysis["Review"][];
  Legacy: boolean;
  GraphStatus: string;
  Revision: number;
  Snapshot: string;
  NextHistory: string;
  DurationSec: number;
  Samples: number;
  Peak: { TTFT: number; TPOT: number; KV: number; Util: number };
  Affected: string[];
  Advice: string;
  Review: {
    Author: string;
    At: number;
    Assignee: string;
    Version: number;
    Cause: string;
    FollowUp: string;
  };
  Timeline: { At: number; Actor: string; Action: string; State: string }[];
};
const events: Record<string, string> = {
  ...actionText,
  SAMPLE: "触发样本采集",
  OPEN: "触发告警",
  RESOLVED: "告警恢复",
};
type IncidentRef = { Cluster: string; Alarm: string; Kind: string };
function Diagnose({
  ctx,
  row,
  close,
}: {
  ctx: Context;
  row: IncidentRef;
  close: () => void;
}) {
  const [after, next] = useState("");
  const {
    data: v,
    error,
    reload,
  } = useResource<Analysis>(
    "incidents/" +
      row.Cluster +
      "/" +
      row.Alarm +
      "?after=" +
      encodeURIComponent(after),
  );
  const save = useAction();
  return (
    <Sheet
      wide
      title={row.Cluster + " · " + (metricName[row.Kind] || "历史复盘")}
      close={close}
    >
      {error && <p className="error">{error}</p>}
      {v && (
        <div className="opsStack">
          <div className="between">
            <span>
              {v.Alarm.Opened
                ? "持续 " +
                  v.DurationSec +
                  " 秒 · " +
                  v.Samples +
                  " 个窗口内样本"
                : "告警原始事实缺失"}
            </span>
            <button onClick={() => saveJSON(v, "incident-" + row.Alarm)}>
              导出复盘
            </button>
          </div>
          <small>事件 {row.Alarm}</small>
          {v.Trigger && (
            <small>
              触发样本采集于 {when(v.Trigger.At)} · 告警产生于{" "}
              {when(v.Alarm.Opened)} · 间隔 {v.Alarm.Opened - v.Trigger.At} 秒
            </small>
          )}
          {v.Legacy && (
            <p className="note">早期复盘，历史采样或事件详情可能缺失。</p>
          )}
          {v.Advice && <p className="note">{v.Advice}</p>}
          <div className="opsFacts">
            {v.Samples > 0 && (
              <>
                <span>
                  TTFT 峰值<b>{latencyText(v.Peak.TTFT)}</b>
                </span>
                <span>
                  TPOT 峰值
                  <b>
                    {latencyText(
                      v.Peak.TPOT,
                      v.Samples === 1 && v.Trigger?.Latency === "SINGLE_TOKEN",
                    )}
                  </b>
                </span>
                <span>
                  GPU 峰值<b>{v.Peak.Util}%</b>
                </span>
                <span>
                  KV 峰值<b>{v.Peak.KV}%</b>
                </span>
              </>
            )}
          </div>
          <div>
            <h3>潜在影响范围</h3>
            <small>
              {v.GraphStatus === "CAPTURED"
                ? "触发时快照 v" + v.Revision + " · " + v.Snapshot
                : "缺少触发时可验证的依赖图"}
            </small>
            <div className="flex wrap">
              {v.Affected.map((k) => (
                <span key={k} className="chip">
                  {k}
                </span>
              ))}
            </div>
          </div>
          <h3>事件时间线</h3>
          <ol className="opsLine">
            {v.Timeline.map((t, i) => (
              <li key={i}>
                <b>{events[t.Action] || t.Action}</b> · {t.Actor}
                <small>{when(t.At)}</small>
              </li>
            ))}
          </ol>
          {v.History.length > 0 && (
            <details>
              <summary>修订历史 · 本页 {v.History.length} 条</summary>
              <ol className="opsLine">
                {v.History.map((h) => (
                  <li key={h.Version}>
                    修订 {h.Version} · {h.Author} · {when(h.At)}
                    <small>原因与证据　{h.Cause || "待核实"}</small>
                    <small>
                      跟进人　{h.Assignee} · {h.FollowUp}
                    </small>
                  </li>
                ))}
              </ol>
              {after && <button onClick={() => next("")}>首页</button>}
              {v.NextHistory && (
                <button onClick={() => next(v.NextHistory)}>下一页</button>
              )}
            </details>
          )}
          <h3>故障复盘</h3>
          <form
            key={v.Review.Version}
            onSubmit={(e) => {
              e.preventDefault();
              const f = new FormData(e.currentTarget);
              save.run(async () => {
                await request(
                  "incidents",
                  {
                    Cluster: row.Cluster,
                    Alarm: row.Alarm,
                    RequestID: uuid(),
                    Review: {
                      Version: v.Review.Version,
                      Assignee: f.get("assignee"),
                      Cause: f.get("cause"),
                      FollowUp: f.get("action"),
                    },
                  },
                  v.Review.Version,
                );
                await reload();
                ctx.notify("复盘已保存");
              });
            }}
          >
            <label>
              跟进人
              <input
                required
                name="assignee"
                defaultValue={v.Review.Assignee || ctx.o.User.Subject}
              />
            </label>
            <label>
              原因与证据
              <textarea
                name="cause"
                defaultValue={v.Review.Cause}
                maxLength={2000}
                placeholder="尚无定论时请留空"
              />
            </label>
            <label>
              跟进行动
              <textarea
                name="action"
                defaultValue={v.Review.FollowUp}
                maxLength={2000}
                required
              />
            </label>
            {v.Review.At > 0 && (
              <small>
                {v.Review.Author} · {when(v.Review.At)} · 修订{" "}
                {v.Review.Version}
              </small>
            )}
            {save.error}
            {["operator", "sre"].includes(ctx.o.User.Role) && (
              <footer>
                <button className="primary" disabled={save.busy}>
                  保存复盘
                </button>
              </footer>
            )}
          </form>
        </div>
      )}
    </Sheet>
  );
}
export function Incidents(ctx: Context) {
  const [selected, open] = useState<IncidentRef>(),
    [archive, toggle] = useState(false),
    [all, set] = useState(false),
    [limit, more] = useState(50);
  const rows = alarms(ctx.o).filter((a) => all || !a.Resolved);
  return (
    <>
      {archive && <Archive open={open} />}
      <Panel
        title={"事件列表 · " + rows.length}
        action={
          <div className="flex wrap">
            <button onClick={() => toggle(!archive)}>
              {archive ? "收起归档" : "历史归档"}
            </button>
            <button onClick={() => set(!all)}>
              {all ? "仅看进行中" : "包含已恢复"}
            </button>
            <button onClick={() => ctx.go("workflows")}>处置工作流</button>
          </div>
        }
      >
        {!rows.length ? (
          <Empty>没有匹配的告警事件</Empty>
        ) : (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  <th>集群</th>
                  <th>触发条件</th>
                  <th>级别</th>
                  <th>首次触发</th>
                  <th>确认人</th>
                  <th>进度</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {rows.slice(0, limit).map((a) => (
                  <tr key={a.ID}>
                    <td>
                      <button
                        className="link"
                        onClick={() => ctx.open(a.cluster)}
                      >
                        {a.cluster.Name}
                      </button>
                      <small>{a.cluster.Pool}</small>
                    </td>
                    <td>
                      {metricName[a.Kind]}
                      {a.Kind === "LATENCY_MISSING" ? (
                        <small>触发时 {a.Value} RPS</small>
                      ) : a.Limit > 0 ? (
                        <small>
                          {a.Value} / {a.Limit}
                        </small>
                      ) : null}
                    </td>
                    <td>
                      <span
                        className={
                          "chip " +
                          (a.Level === "critical" ? "FAILED" : "WARNING")
                        }
                      >
                        {a.Level === "critical" ? "严重" : "警告"}
                      </span>
                    </td>
                    <td>{when(a.Opened)}</td>
                    <td>{a.AckBy || "待确认"}</td>
                    <td>
                      <State value={a.Resolved ? "RESOLVED" : "ONGOING"} />
                    </td>
                    <td>
                      <button
                        onClick={() =>
                          open({
                            Cluster: a.cluster.ID,
                            Alarm: a.ID,
                            Kind: a.Kind,
                          })
                        }
                      >
                        诊断
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        {rows.length > limit && (
          <button onClick={() => more(limit + 50)}>显示更多</button>
        )}
      </Panel>
      {selected && (
        <Diagnose row={selected} ctx={ctx} close={() => open(undefined)} />
      )}
    </>
  );
}

type IncidentIndex = {
  Incidents: (IncidentRef & {
    Opened: number;
    Resolved: number;
    Legacy: boolean;
    Version: number;
    Assignee: string;
  })[];
  Next: string;
};
function Archive({ open }: { open: (row: IncidentRef) => void }) {
  const [query, set] = useState("");
  const [after, next] = useState("");
  const { data, error, reload } = useResource<IncidentIndex>(
    "incidents?after=" + encodeURIComponent(after) + "&" + query,
  );
  return (
    <Panel
      title="历史事件与复盘"
      action={
        <div className="flex">
          {after && <button onClick={() => next("")}>首页</button>}
          {data?.Next && (
            <button onClick={() => next(data.Next)}>下一页</button>
          )}
        </div>
      }
    >
      <form
        className="archiveSearch"
        onSubmit={(e) => {
          e.preventDefault();
          const f = new FormData(e.currentTarget);
          const q = new URLSearchParams({
            cluster: String(f.get("cluster")).trim(),
            alarm: String(f.get("alarm")).trim(),
          }).toString();
          if (!after && q === query) reload();
          next("");
          set(q);
        }}
      >
        <input
          aria-label="集群标识"
          name="cluster"
          placeholder="集群标识"
          maxLength={63}
        />
        <input
          aria-label="事件标识"
          name="alarm"
          placeholder="事件标识（需同时填集群）"
          maxLength={63}
        />
        <button>检索</button>
      </form>
      {error && <p className="error">{error}</p>}
      {data?.Incidents.length ? (
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th>集群与事件</th>
                <th>告警</th>
                <th>首次触发</th>
                <th>复盘</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {data.Incidents.map((row) => (
                <tr key={row.Cluster + "/" + row.Alarm}>
                  <td>
                    {row.Cluster}
                    <small>{row.Alarm}</small>
                  </td>
                  <td>{metricName[row.Kind] || "原始告警缺失"}</td>
                  <td>{row.Opened ? when(row.Opened) : "未知"}</td>
                  <td>
                    {row.Version
                      ? "修订 " + row.Version + " · " + row.Assignee
                      : "未复盘"}
                  </td>
                  <td>
                    <button onClick={() => open(row)}>查看复盘</button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <Empty>{data ? "未找到事件" : "正在读取历史…"}</Empty>
      )}
    </Panel>
  );
}
