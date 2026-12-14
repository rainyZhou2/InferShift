import { tr, displayName } from "../i18n";
import { useState } from "react";
import { Context, fmt, when } from "../api";
import { Empty, Panel } from "../ui";
import {
  DownloadJSON,
  Range,
  Rows,
  Summary,
  Timeline,
  ratio,
  useInsight,
} from "./shared";

type Counts = {
  Count: number;
  Eligible: number;
  Good: number;
  MissingLatency: number;
  SingleToken: number;
};
type Point = Counts & {
  At: number;
  RPS: number;
  Util: number;
  KV: number;
  GPUs: number;
  TTFT: number;
  TPOT: number;
  Active: number;
};
type History = Counts & {
  StepSec: number;
  From: number;
  To: number;
  Series: Point[];
};

export function Metrics({ o }: Context) {
  const [id, pick] = useState(""),
    [hours, set] = useState(1);
  const c = o.Clusters.find((c) => c.ID === id) || o.Clusters[0];
  const { value: h, status } = useInsight<History>(
    o,
    c ? "history?cluster=" + c.ID + "&hours=" + hours : "",
  );
  if (!c) return <Empty>{tr("先登记集群并上报心跳")}</Empty>;
  const rows = h?.Series ?? [];
  const chart = (fields: [keyof Point, string][], unit: string) => {
    const key = fields[0][0];
    const samples =
      key === "TTFT" || key === "TPOT" ? rows.filter((p) => p[key] > 0) : rows;
    return (
      <Timeline
        lines={fields.map(([key, label]) => ({
          label,
          values: samples.map((p) => p[key]),
        }))}
        times={samples.map((v) => v.At)}
        format={when}
        unit={unit}
        step={h?.StepSec}
      />
    );
  };
  return (
    <div className="insight">
      <div className="insRow">
        <div className="flex wrap">
          <select
            aria-label={tr("指标集群")}
            value={c.ID}
            onChange={(e) => pick(e.target.value)}
          >
            {o.Clusters.map((v) => (
              <option key={v.ID} value={v.ID}>
                {displayName(o, v)} · {v.Pool}
              </option>
            ))}
          </select>
          <Range
            label={tr("历史范围")}
            value={hours}
            select={set}
            options={[
              [1, tr("近 1 小时")],
              [6, tr("近 6 小时")],
              [24, tr("近 24 小时")],
              [168, tr("近 7 天")],
            ]}
          />
        </div>
        {h && (
          <DownloadJSON
            data={h}
            name={c.ID + "-metrics"}
            title={tr("导出归档")}
          />
        )}
      </div>
      {status}
      {h && (
        <>
          <Summary
            items={[
              [
                tr("采样点"),
                fmt(h.Count),
                h.StepSec === 60 ? tr("按分钟聚合") : tr("按小时聚合"),
              ],
              [
                tr("时延达标窗口"),
                ratio(h.Good, h.Eligible),
                `${fmt(h.Good)} / ${fmt(h.Eligible)}${tr(" · 缺测 ")}${fmt(h.MissingLatency)}${tr(" · 单 Token ")}${fmt(h.SingleToken)}`,
              ],
              [
                tr("峰值吞吐"),
                rows.length ? fmt(Math.max(...rows.map((p) => p.RPS))) : "—",
                tr("聚合均值 · RPS"),
              ],
              [
                tr("时间桶覆盖率"),
                ratio(rows.length, (hours * 3600) / h.StepSec),
                fmt(rows.length) + tr(" 个有观测的时间桶"),
              ],
            ]}
          />
          <div className="insGrid">
            <Panel
              title={tr("时延与吞吐")}
              action={<small>{tr("逻辑请求 / 秒")}</small>}
            >
              {chart([["RPS", "RPS"]], "")}
            </Panel>
            <Panel
              title={tr("GPU 与 KV")}
              action={<small>{tr("窗口均值")}</small>}
            >
              {chart(
                [
                  ["Util", "GPU"],
                  ["KV", "KV"],
                ],
                "%",
              )}
            </Panel>
            <Panel
              title={tr("首 Token 时延")}
              action={<small>{tr("窗口最高 P99")}</small>}
            >
              {chart([["TTFT", "TTFT"]], " ms")}
            </Panel>
            <Panel
              title={tr("逐 Token 时延")}
              action={<small>{tr("窗口最高 P99")}</small>}
            >
              {chart([["TPOT", "TPOT"]], " ms")}
            </Panel>
          </div>
          <Panel
            title={tr("归档明细")}
            action={<small>{tr("最近 60 个时间桶")}</small>}
          >
            <div className="insTable">
              <Rows
                headers={[
                  tr("时间"),
                  tr("样本数"),
                  tr("GPU 数"),
                  tr("利用率"),
                  "KV",
                  "RPS",
                  tr("在途"),
                  "TTFT",
                  "TPOT",
                  tr("缺测 / 单 Token"),
                  tr("达标窗口"),
                ]}
              >
                {rows
                  .slice(-60)
                  .reverse()
                  .map((p) => (
                    <tr key={p.At}>
                      <td>{when(p.At)}</td>
                      <td>{p.Count}</td>
                      <td>{p.GPUs}</td>
                      <td>{p.Util}%</td>
                      <td>{p.KV}%</td>
                      <td>{fmt(p.RPS)}</td>
                      <td>{fmt(p.Active)}</td>
                      <td>{p.TTFT ? p.TTFT + " ms" : "—"}</td>
                      <td>
                        {p.TPOT
                          ? p.TPOT + " ms"
                          : p.SingleToken && p.SingleToken === p.Eligible
                            ? tr("不适用")
                            : "—"}
                      </td>
                      <td>
                        {p.MissingLatency} / {p.SingleToken}
                      </td>
                      <td>{ratio(p.Good, p.Eligible)}</td>
                    </tr>
                  ))}
              </Rows>
            </div>
            <div className="insPad">
              <p className="note">
                {tr(
                  "分母为有流量且未排空的窗口。健康且适用时延达标才计入分子。单 Token 窗口只检查首 Token。缺测不计达标，缺失时间桶留空。Prometheus 可携带同一作用域的身份抓取 /v1/insights/export。",
                )}
              </p>
            </div>
          </Panel>
        </>
      )}
    </div>
  );
}
