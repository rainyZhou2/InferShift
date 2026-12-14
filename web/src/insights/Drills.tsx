import { DomainSelect } from "../planning/DomainSelect";
import { useState, useEffect, useRef } from "react";
import { Context, request, uuid, Run, when } from "../api";
import { Panel, Empty, useAction } from "../ui";
import { DownloadJSON, Rows, Summary, useInsight } from "./shared";
import "./style.css";

type Trial = {
  Domain: string;
  Result?: Run & { State?: string; Reason?: string };
  Error?: string;
  Verdict: string;
};
type Drill = {
  Snapshot: string;
  ThresholdBPS: number;
  Version: number;
  RequestID: string;
  Created: number;
  Requester: string;
  Class: string;
  RPS: number;
  Domains: string[];
  Records: Trial[];
  State: string;
};
const ratio = (good: number, n: number) =>
  n ? ((good * 100) / n).toFixed(2) + "%" : "—";

export function Drills({ o }: Context) {
  const c = o.Catalog;
  const [selected, choose] = useState("");
  const [pulse, tick] = useState(0);
  const { busy, run, error } = useAction();
  const history = useInsight<Drill[]>(o, "drills", Math.floor(o.Now / 10));
  const id = selected || history.value?.[0]?.RequestID || "";
  const data = useInsight<Drill>(o, id ? "drills/" + id : "", pulse);
  const report = data.value;
  const running = report?.State === "RUNNING" || report?.State === "QUEUED";
  const intent = useRef({ id: "", hash: "" });
  const writable = ["automation", "operator", "sre"].includes(o.User.Role);
  useEffect(() => {
    if (!running) return;
    const h = setTimeout(() => tick((n) => n + 1), 750);
    return () => clearTimeout(h);
  }, [running, report, pulse]);
  const states: Record<string, string> = {
    DONE: "演练结束",
    QUEUED: "已排队",
    RUNNING: "演练中",
    STOPPED: "已停止",
  };
  const verdicts: Record<string, string> = {
    UNKNOWN: "未知",
    PASS: "达标",
    FAIL: "未达标",
  };
  const domains = Object.keys(c?.Graph ?? {}).sort();
  const records = report?.Records ?? [];
  return (
    <div className="insight">
      {history.status}
      {data.status}
      {history.value && history.value.length > 0 && (
        <div className="insRow">
          <label>
            最近演练
            <select value={id} onChange={(e) => choose(e.target.value)}>
              {history.value.map((x) => (
                <option key={x.RequestID} value={x.RequestID}>
                  {when(x.Created)} · {x.Class} · {x.Domains.length} 个故障域 ·{" "}
                  {x.RequestID.slice(-8)}
                </option>
              ))}
            </select>
          </label>
          {report && (
            <DownloadJSON
              data={report}
              title="导出演练记录"
              name={"drill-" + report.RequestID}
            />
          )}
        </div>
      )}
      {error}
      {writable && c?.Classes?.length && domains.length ? (
        <Panel title="单故障域演练">
          <form
            className="insPad"
            onSubmit={(e) => {
              e.preventDefault();
              const fd = new FormData(e.currentTarget);
              run(async () => {
                const input = {
                  Class: fd.get("class"),
                  Snapshot: c.Manifest.Snapshot,
                  RPS: Number(fd.get("rps")),
                  ThresholdBPS: Math.round(Number(fd.get("threshold")) * 100),
                  Domains: fd.getAll("domains"),
                };
                if (!input.Domains.length || input.Domains.length > 32)
                  throw Error("每组演练可选择 1 至 32 个故障域");
                const hash = JSON.stringify(input);
                if (intent.current.hash !== hash)
                  intent.current = { id: uuid(), hash };
                const { data: d } = await request<Drill>("insights/drills", {
                  ...input,
                  RequestID: intent.current.id,
                });
                choose(d.RequestID);
                history.reload();
                intent.current = { hash: "", id: "" };
              });
            }}
          >
            <p className="note">
              使用同一快照和种子逐一模拟故障。发流 30 秒，第 8 秒起中断 10
              秒。常规与全冷两组的联合 SLO
              达标率均须达到阈值。不会向在线集群注入故障。
            </p>
            <div className="formGrid">
              <DomainSelect
                key={c.Manifest.Snapshot}
                rows={domains}
                name="domains"
                initial={domains.slice(0, 3)}
              />
              <label>
                业务类
                <select name="class">
                  {c.Classes.map((v) => (
                    <option key={v.Name}>{v.Name}</option>
                  ))}
                </select>
              </label>
              <label>
                逻辑请求 / 秒
                <input
                  type="number"
                  name="rps"
                  defaultValue={40}
                  min={1}
                  max={666}
                  required
                />
              </label>
              <label>
                最低达标率（%）
                <input
                  type="number"
                  name="threshold"
                  defaultValue={99}
                  min={1}
                  max={100}
                  step={0.01}
                  required
                />
              </label>
            </div>
            <div className="flex wrap">
              <button className="primary" disabled={busy || running}>
                开始演练
              </button>
              {running && (
                <button
                  type="button"
                  disabled={busy}
                  onClick={() =>
                    run(async () => {
                      await request(
                        "insights/drills/" + report.RequestID + "/stop",
                        { RequestID: uuid(), Version: report.Version },
                        report.Version,
                      );
                      data.reload();
                      history.reload();
                    })
                  }
                >
                  停止演练
                </button>
              )}
              <small>后台执行，关闭页面后可恢复查看</small>
            </div>
          </form>
        </Panel>
      ) : (
        !report && <Empty>尚无演练记录或可用业务快照</Empty>
      )}
      {report && (
        <>
          <Summary
            items={[
              [
                states[report.State],
                records.length + " / " + report.Domains.length,
                "已运行场景",
              ],
              [
                "达标",
                records.filter((v) => v.Verdict === "PASS").length,
                "阈值 " + report.ThresholdBPS / 100 + "%",
              ],
              [
                "未达标",
                records.filter((v) => v.Verdict === "FAIL").length,
                "需要复核容量",
              ],
              [
                "未知",
                records.filter((v) => v.Verdict === "UNKNOWN").length,
                "缺少有效证据",
              ],
            ]}
          />
          <Panel title="场景结果">
            <Rows
              headers={[
                "故障域",
                "判定",
                "常规达标率",
                "全冷达标率",
                "中断",
                "TTFT P99",
                "TPOT P99",
                "原因",
              ]}
            >
              {records.map((v) => {
                const p = v.Result?.Predicted,
                  k = v.Result?.Cold;
                return (
                  <tr key={v.Domain}>
                    <td>{v.Domain}</td>
                    <td>{verdicts[v.Verdict]}</td>
                    <td>{p && ratio(p.Good, p.Logical)}</td>
                    <td>{k && ratio(k.Good, k.Logical)}</td>
                    <td>{p?.Interrupted}</td>
                    <td>{p?.TTFT99 ? p.TTFT99 + " ms" : "—"}</td>
                    <td>{p?.TPOT99 ? p.TPOT99 + " ms" : "—"}</td>
                    <td>{v.Error || v.Result?.Reason || "—"}</td>
                  </tr>
                );
              })}
            </Rows>
            <div className="insPad">
              <small>
                {report.Requester} · {report.Class} · {report.RPS} RPS · 快照{" "}
                {report.Snapshot}
              </small>
            </div>
          </Panel>
        </>
      )}
    </div>
  );
}
