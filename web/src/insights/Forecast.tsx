import { tr, displayName } from "../i18n";
import { useState } from "react";
import { Context, fmt, when } from "../api";
import { Empty, Panel } from "../ui";
import {
  DownloadJSON,
  Range,
  Rows,
  Summary,
  names,
  useInsight,
} from "./shared";

type Estimate = {
  RPS: number;
  Util: number;
  KV: number;
  ErrorRPS: number;
  ErrorUtil: number;
  ErrorKV: number;
  AddGPUs: number;
  ExhaustSec: number | null;
  Bottleneck: string;
  Advice: string;
};
type Prediction = {
  Cluster: string;
  Reason: string;
  ErrorUtil: number;
  ErrorKV: number;
  Samples: number;
  Holdout: number;
  From: number;
  To: number;
  DataHash: string;
  Estimate: Estimate | null;
};

export function Forecast({ o }: Context) {
  const [horizon, choose] = useState(300),
    [focus, setFocus] = useState("");
  const { value: rows, status } = useInsight<Prediction[]>(
    o,
    "forecast?horizon=" + horizon,
  );
  const valid = rows?.filter((row) => row.Estimate !== null) ?? [];
  const chosen = valid.find((v) => v.Cluster === focus) ?? valid[0];
  const cluster = (id: string) => o.Clusters.find((c) => c.ID === id);
  const risk = valid.filter((row) => row.Estimate?.ExhaustSec != null);
  const rps = valid.reduce((n, row) => n + row.Estimate!.RPS, 0);
  return (
    <div className="insight">
      <div className="insRow">
        <div className="flex wrap">
          <Range
            label={tr("预测跨度")}
            value={horizon}
            select={choose}
            options={[
              [60, tr("未来 1 分钟")],
              [300, tr("未来 5 分钟")],
              [900, tr("未来 15 分钟")],
              [3600, tr("未来 1 小时")],
            ]}
          />
          <small>{tr("只提供容量建议")}</small>
        </div>
        {rows && (
          <DownloadJSON
            data={rows}
            title={tr("导出预测")}
            name={"forecast-" + horizon}
          />
        )}
      </div>
      {status}
      {rows && (
        <>
          <Summary
            items={[
              [
                tr("预测覆盖"),
                valid.length + " / " + rows.length,
                tr("启用且有连续观测的集群"),
              ],
              [
                tr("预测流量"),
                valid.length ? fmt(rps) : "—",
                tr("可预测集群合计 · RPS"),
              ],
              [
                tr("预计触及阈值"),
                valid.length ? risk.length : "—",
                tr("GPU 或 KV 先达到配置上限"),
              ],
              [
                tr("建议新增 GPU"),
                valid.length
                  ? fmt(valid.reduce((n, row) => n + row.Estimate!.AddGPUs, 0))
                  : "—",
                tr("同规格、均匀分摊负载"),
              ],
            ]}
          />
          <Panel
            title={tr("扩容建议")}
            action={<small>{tr("点击集群名称查看误差")}</small>}
          >
            {rows.length ? (
              <Rows
                headers={[
                  tr("集群"),
                  tr("预测 RPS"),
                  tr("GPU 需求"),
                  tr("KV 需求"),
                  tr("预计触及阈值"),
                  tr("新增 GPU"),
                  tr("建议"),
                ]}
              >
                {rows.map((p) => {
                  const e = p.Estimate;
                  const name = displayName(o, cluster(p.Cluster)) ?? p.Cluster;
                  return (
                    <tr
                      key={p.Cluster}
                      data-selected={chosen?.Cluster === p.Cluster}
                    >
                      <td>
                        {e ? (
                          <button
                            className="link"
                            onClick={() => setFocus(p.Cluster)}
                          >
                            {name}
                          </button>
                        ) : (
                          name
                        )}
                      </td>
                      {e ? (
                        <>
                          <td>{fmt(e.RPS)}</td>
                          <td>{e.Util}%</td>
                          <td>{e.KV}%</td>
                          <td>
                            {e.ExhaustSec != null ? (
                              <span className="warning">
                                {e.Bottleneck} ·{" "}
                                {e.ExhaustSec === 0
                                  ? tr("已达上限")
                                  : fmt(e.ExhaustSec) + tr(" 秒")}
                              </span>
                            ) : (
                              tr("预测期内未达到")
                            )}
                          </td>
                          <td>{e.AddGPUs ? "+" + fmt(e.AddGPUs) : "—"}</td>
                          <td>{names[e.Advice]}</td>
                        </>
                      ) : (
                        <td colSpan={6}>
                          {tr("无法预测 · ")}
                          {names[p.Reason] ?? p.Reason}
                          {p.Reason === "trend-diverged" && (
                            <small>
                              {" "}
                              {tr("· GPU / KV 留出误差 ")}
                              {p.ErrorUtil} / {p.ErrorKV} {tr("个百分点")}
                            </small>
                          )}
                        </td>
                      )}
                    </tr>
                  );
                })}
              </Rows>
            ) : (
              <Empty>{tr("尚无可观察集群")}</Empty>
            )}
            <div className="insPad">
              <p className="note">
                {tr(
                  "采用最近 60 个样本中的连续健康区间。预测跨度较长时，改用最近一小时的分钟均值。至少需要 12 个样本，预测跨度不超过观测时长的两倍。需求超过 100% 表示当前容量无法覆盖。扩容数量综合考虑 GPU、KV 的预测值和留出误差，需另行验证模型并行度与集群配额。",
                )}
              </p>
            </div>
          </Panel>
          {chosen && chosen.Estimate && (
            <Panel
              title={tr("留出误差")}
              action={
                <small>
                  {displayName(o, cluster(chosen.Cluster))} · {chosen.Holdout}
                  {tr(" 个留出样本")}
                </small>
              }
            >
              <div className="insPad">
                <p>
                  {tr("从 ")}
                  {when(chosen.From)}
                  {tr(" 到 ")}
                  {when(chosen.To)}
                  {tr("，用前")} {chosen.Samples - chosen.Holdout}{" "}
                  {tr("个样本拟合时间趋势。以下为后续样本的最大绝对误差。")}
                </p>
                <div className="facts">
                  {[
                    [tr("流量"), fmt(chosen.Estimate.ErrorRPS) + " RPS"],
                    ["GPU", chosen.Estimate.ErrorUtil + tr(" 个百分点")],
                    ["KV", chosen.Estimate.ErrorKV + tr(" 个百分点")],
                    [
                      tr("阈值"),
                      "GPU " +
                        cluster(chosen.Cluster)?.Rules.Util +
                        "% · KV " +
                        cluster(chosen.Cluster)?.Rules.KV +
                        "%",
                    ],
                  ].map(([label, v]) => (
                    <div key={label}>
                      <small>{label}</small>
                      <b>{v}</b>
                    </div>
                  ))}
                </div>
                <small>{tr("样本摘要")}</small>
                <code>{chosen.DataHash}</code>
              </div>
            </Panel>
          )}
        </>
      )}
    </div>
  );
}
