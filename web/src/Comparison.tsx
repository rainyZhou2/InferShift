import { tr } from "./i18n";
import { useState } from "react";
import { fmt, Run } from "./api";

export function Comparison({
  report,
  field,
}: {
  report: Run;
  field: "Queue" | "Completed" | "Running";
}) {
  const [hover, select] = useState<number>();
  const { Predicted, Cold, Scenario } = report;
  const end = Math.max(Predicted.Series.length, Cold.Series.length) - 1;
  const rows = Array.from({ length: end + 1 }, (_, i) => [
    Predicted.Series[i]?.[field] ?? 0,
    Cold.Series[i]?.[field] ?? 0,
  ]);
  const top = Math.max(1, ...rows.flat());
  const x = (i: number) => (1000 * Math.min(end, i)) / Math.max(1, end);
  const line = (k: number) =>
    rows.map((v, i) => [x(i), 124 - (118 * v[k]) / top].join(",")).join(" ");
  const start = x(Scenario.FailureSec);
  const width = x(Scenario.FailureSec + Scenario.DownSec) - start;
  const cursor = hover === undefined ? undefined : Math.min(hover, end);
  const legend = (k: number) =>
    fmt(
      cursor === undefined
        ? Math.max(...rows.map((v) => v[k]))
        : rows[cursor][k],
    );
  return (
    <div className="series">
      <div className="between wrap">
        <small>{cursor === undefined ? tr("峰值") : cursor + " s"}</small>
        <small style={{ color: "#246bea" }}>
          {tr("目标前缀 ")}
          {legend(0)}
        </small>
        <small style={{ color: "#7a55cf" }}>
          {tr("全冷路径 ")}
          {legend(1)}
        </small>
        <small style={{ color: "#ac6316" }}>
          {tr("故障 ")}
          {Scenario.FailureSec}–{Scenario.FailureSec + Scenario.DownSec} s
        </small>
      </div>
      <svg
        className="graph"
        role="img"
        aria-label={tr("目标前缀和全冷路径按秒对比")}
        viewBox="0 0 1000 130"
        preserveAspectRatio="none"
        onPointerMove={(e) => {
          const r = e.currentTarget.getBoundingClientRect();
          select(
            Math.max(0, Math.round(((e.clientX - r.left) * end) / r.width)),
          );
        }}
        onPointerLeave={() => select(undefined)}
      >
        <rect x={start} y={0} height={130} width={width} fill="#ffa52118" />
        <polygon points={"0,130 " + line(0) + " 1000,130"} fill="#3579ed12" />
        <polyline
          points={line(0)}
          fill="none"
          vectorEffect="non-scaling-stroke"
          strokeWidth={2}
          stroke="#3579ed"
        />
        <polyline
          points={line(1)}
          fill="none"
          vectorEffect="non-scaling-stroke"
          strokeWidth={1.7}
          strokeDasharray="5 4"
          stroke="#8660cf"
        />
        {cursor !== undefined && (
          <line
            x1={x(cursor)}
            x2={x(cursor)}
            y1="0"
            y2="130"
            stroke="#75809d"
            strokeWidth={1.5}
          />
        )}
      </svg>
      <div className="between">
        <small>0 s</small>
        <small>{end} s</small>
      </div>
    </div>
  );
}
