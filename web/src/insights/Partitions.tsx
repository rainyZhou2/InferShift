import { tr } from "../i18n";
import { DomainSelect } from "../planning/DomainSelect";
import { useState } from "react";
import { Context, sendJSON, request, uuid, when, fmt } from "../api";
import { JsonFile, Panel, useAction } from "../ui";
import { DownloadJSON, Rows, Summary } from "./shared";
import { useResource } from "../useResource";
import "./style.css";

type Report = {
  RequestID: string;
  Requester: string;
  Origin: string;
  Verdict: string;
  Reason: string;
  FrozenDigest: string;
  ResultDigest: string;
  Created: number;
  AsOf: number;
  Demand: number;
  Pools: number;
  Shards: number;
  Assigned: Record<string, number> | null;
  Unassigned: Record<string, number> | null;
  Interrupted: Record<string, number> | null;
};
const label = (r: Report) =>
  r.Origin === "CATALOG" ? tr("项目快照") : tr("导入回放");
export default function Partitions({ o, go }: Context) {
  const c = o.Catalog;
  const [selected, select] = useState<Report>();
  const { busy, run, error } = useAction();
  const history = useResource<Report[]>("insights/partitions", 30000);
  const rows = history.data ?? [];
  // The latest ten reports can change or become unavailable after the POST succeeds.
  const v = selected ?? rows[0];
  const failures = Object.keys(c?.Graph ?? {}).sort();
  async function review(imported?: File, failed?: string) {
    const id = uuid();
    let raw: string | undefined;
    if (imported) {
      if (imported.size > 8 * 1024 * 1024 - 100)
        throw new Error(
          tr("文件超出 8 MiB 请求限制，请改用 scale 命令行复核。"),
        );
      raw = new TextDecoder("utf-8", { fatal: true }).decode(
        await imported.arrayBuffer(),
      );
      JSON.parse(raw);
    }
    const Evaluation =
      failed && c
        ? {
            requestId: id,
            scope: o.User.Scope,
            snapshot: c.Manifest.Snapshot,
            policy: c.Manifest.Policy,
            calibration: c.Manifest.Calibration,
            failedDomains: [failed],
            demandRps: c.Demand,
            horizonSec: 300,
            mode: "Replay",
            seed: 42,
          }
        : undefined;
    // Send the original bytes as JSON so the API can reject duplicate keys and noncanonical numbers.
    const result =
      raw === undefined
        ? await request<Report>("insights/partitions", {
            RequestID: id,
            Evaluation,
          })
        : await sendJSON<Report>("insights/partitions", {
            id,
            json:
              '{"RequestID":' + JSON.stringify(id) + ',"Input":' + raw + "}",
          });
    select(result.data);
    await history.reload();
  }
  return (
    <div className="insight">
      {["sre", "operator", "automation"].includes(o.User.Role) && (
        <Panel
          title={tr("分片容量复核")}
          action={
            <button onClick={() => go("plans")}>{tr("前往评估与审批")}</button>
          }
        >
          <div className="insPad">
            <p>
              {tr(
                "复核报告仅供查阅。导入文件使用文件内的时钟与账本，不能用于授权。 申请跨分片原子授权时，须由 SRE 在「评估与审批」中基于已发布快照新建 Guarded 评估。",
              )}
            </p>
            <div className="reviewSources">
              {c && failures.length > 0 && (
                <form
                  className="reviewSource"
                  onSubmit={(e) => {
                    e.preventDefault();
                    const failed = String(
                      new FormData(e.currentTarget).get("failed"),
                    );
                    run(() => review(undefined, failed));
                  }}
                >
                  <DomainSelect
                    key={c.Manifest.Snapshot}
                    name="failed"
                    rows={failures}
                  />
                  <button className="primary" disabled={busy}>
                    {tr("复核当前快照")}
                  </button>
                </form>
              )}
              <form
                className="reviewSource"
                onSubmit={(e) => {
                  e.preventDefault();
                  const file = new FormData(e.currentTarget).get(
                    "frozen",
                  ) as File;
                  run(() => review(file));
                }}
              >
                <label>
                  {tr("冻结输入")}
                  <JsonFile name="frozen" required />
                </label>
                <button disabled={busy}>{tr("复核导入文件")}</button>
              </form>
            </div>
            <small>
              {tr(
                "可上传 scale -dump 输出的 JSON 文件。单次请求最多 8 MiB，示例文件包含合成数据。",
              )}
            </small>
            {error}
          </div>
        </Panel>
      )}
      {history.error && (
        <p role="alert" className="error">
          {tr("最近复核记录读取失败 · ")}
          {history.error}
        </p>
      )}
      {v && (
        <>
          <Summary
            items={[
              [tr("复核结论"), v.Verdict, label(v)],
              [tr("资源池"), fmt(v.Pools), tr("冻结时刻 ") + when(v.AsOf)],
              [
                tr("计算分片"),
                v.Verdict === "UNKNOWN" ? "—" : fmt(v.Shards),
                tr("只读评估"),
              ],
              [tr("需求"), fmt(v.Demand), tr("逻辑请求 / 秒")],
            ]}
          />
          <Panel
            title={tr("分配与缺口")}
            action={
              <DownloadJSON
                title={tr("导出复核报告")}
                data={v}
                name={"partition-" + v.RequestID}
              />
            }
          >
            {v.Reason && (
              <div className="insPad">
                <strong>{v.Reason}</strong>
                {v.Reason === "unverified-topology" && (
                  <p>
                    {tr(
                      "缺少拓扑基线、逐池来源或校准绑定。无法得出可承接流量。",
                    )}
                  </p>
                )}
              </div>
            )}
            {v.Assigned && (
              <Rows
                headers={[
                  tr("业务类别"),
                  tr("已分配 RPS"),
                  tr("缺口 RPS"),
                  tr("其中不可重放"),
                ]}
              >
                {Object.entries(v.Assigned).map(([k, n]) => (
                  <tr key={k}>
                    <td>{k}</td>
                    <td>{fmt(n)}</td>
                    <td>{fmt(v.Unassigned?.[k] ?? 0)}</td>
                    <td>{fmt(v.Interrupted?.[k] ?? 0)}</td>
                  </tr>
                ))}
              </Rows>
            )}
            <div className="insPad" style={{ overflowWrap: "anywhere" }}>
              <p>
                {tr("复核编号 · ")}
                {v.RequestID} · {v.Requester} · {when(v.Created)}
              </p>
              <p>
                {tr("冻结输入摘要 · ")}
                {v.FrozenDigest || tr("不可用")}
              </p>
              <p>
                {tr("结果摘要 · ")}
                {v.ResultDigest}
              </p>
            </div>
          </Panel>
          <Panel title={tr("最近复核")}>
            <Rows
              headers={[
                tr("提交时间"),
                tr("来源"),
                tr("提交人"),
                tr("资源池"),
                tr("结论"),
                tr("操作"),
              ]}
            >
              {rows.map((row) => (
                <tr
                  key={row.RequestID}
                  data-selected={row.RequestID === v.RequestID}
                >
                  <td>{when(row.Created)}</td>
                  <td>{label(row)}</td>
                  <td>{row.Requester}</td>
                  <td>{fmt(row.Pools)}</td>
                  <td>{row.Verdict}</td>
                  <td>
                    <button onClick={() => select(row)}>{tr("查看")}</button>
                  </td>
                </tr>
              ))}
            </Rows>
          </Panel>
        </>
      )}
    </div>
  );
}
