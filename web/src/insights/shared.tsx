import { tr, localizedLabels } from "../i18n";
import { useState, useEffect, ReactNode } from "react";
import { Download } from "lucide-react";
import { Overview, request, fmt, saveJSON } from "../api";
import { Empty } from "../ui";

export function useInsight<T>(
  o: Overview,
  path: string,
  tick: string | number = o.Now,
) {
  const [item, set] = useState<{ key: string; value?: T; error?: string }>();
  const [counter, bump] = useState(0);
  const a = o.User;
  const key = [a.Tenant, a.Scope, a.Subject, a.Role, path].join("/");
  const allowed = ["sre", "operator", "auditor", "automation"].includes(a.Role);
  useEffect(() => {
    if (!path || !allowed) return;
    let active = true;
    request<T>("insights/" + path)
      .then((r) => {
        if (active) set({ key, value: r.data });
      })
      .catch((e) => {
        if (active) set({ key, error: e.message });
      });
    return () => {
      active = false;
    };
  }, [key, counter, tick, path, allowed]);
  const current = key === item?.key ? item : undefined;
  const error = !allowed ? tr("当前角色无权查看分析数据") : current?.error;
  return {
    value: current?.value,
    reload: () => bump((n) => n + 1),
    status: error ? (
      <div role="alert" className="error">
        {error}
      </div>
    ) : !current && path ? (
      <Empty>{tr("正在读取…")}</Empty>
    ) : null,
  };
}

export function DownloadJSON({
  data,
  name,
  title,
}: {
  data: unknown;
  name: string;
  title: string;
}) {
  return (
    <button onClick={() => saveJSON(data, name)}>
      <Download />
      {title}
    </button>
  );
}
export function Summary({ items }: { items: [string, ReactNode, string][] }) {
  return (
    <div className="insSummary">
      {items.map(([name, value, detail]) => (
        <div key={name}>
          <small>{name}</small>
          <strong>{value}</strong>
          <small>{detail}</small>
        </div>
      ))}
    </div>
  );
}
export function Rows({
  headers,
  children,
}: {
  headers: string[];
  children: ReactNode;
}) {
  return (
    <div className="scroll">
      <table>
        <thead>
          <tr>
            {headers.map((h) => (
              <th key={h}>{h}</th>
            ))}
          </tr>
        </thead>
        <tbody>{children}</tbody>
      </table>
    </div>
  );
}
export function Range({
  label,
  value,
  select,
  options,
}: {
  label: string;
  value: number;
  select: (n: number) => void;
  options: [number, string][];
}) {
  return (
    <select
      aria-label={label}
      value={value}
      onChange={(e) => select(Number(e.target.value))}
    >
      {options.map(([n, name]) => (
        <option key={n} value={n}>
          {name}
        </option>
      ))}
    </select>
  );
}

const colors = ["#2463eb", "#e09222", "#079d7f", "#8754cc"];
type Line = { label: string; values: number[] };

export function Timeline({
  lines,
  times,
  format,
  unit = "",
  step = 1,
  band,
}: {
  lines: Line[];
  times: number[];
  format: (n: number) => string;
  unit?: string;
  step?: number;
  band?: [number, number];
}) {
  const [hover, setHover] = useState<number>();
  if (!times.length) return <Empty>{tr("暂无采样")}</Empty>;
  const last = times.length - 1;
  const from = times[0],
    to = times[last],
    width = 880,
    height = 140;
  const at = (t: number) => (width * (t - from)) / Math.max(step, to - from);
  const top = Math.max(0, ...lines.flatMap((v) => v.values));
  const pos = (v: number) =>
    height - 7 - ((height - 14) * v) / Math.max(1, top);
  const idx = hover === undefined ? last : Math.min(hover, last);
  return (
    <div className="insChart">
      <div className="between wrap">
        <small>{format(times[idx])}</small>
        <div className="flex wrap">
          {lines.map(({ label, values }, i) => (
            <small key={label} style={{ color: colors[i] }}>
              <b>{label}</b>{" "}
              {values[idx] == null ? "—" : fmt(values[idx]) + unit}
            </small>
          ))}
        </div>
      </div>
      <svg
        role="img"
        aria-label={lines.map((v) => v.label).join(tr("、")) + tr(" 趋势图")}
        viewBox="0 0 880 140"
        preserveAspectRatio="none"
        className="graph"
        onPointerMove={(e) => {
          const rect = e.currentTarget.getBoundingClientRect();
          const t = from + ((e.clientX - rect.left) * (to - from)) / rect.width;
          setHover(
            times.reduce(
              (k, v, i) => (Math.abs(v - t) < Math.abs(times[k] - t) ? i : k),
              0,
            ),
          );
        }}
        onPointerLeave={() => setHover(undefined)}
      >
        {band && (
          <rect
            x={at(band[0])}
            y="0"
            width={Math.max(0, at(Math.min(to, band[1])) - at(band[0]))}
            height={height}
            fill="#ffa52119"
          />
        )}
        {lines.map(({ label, values }, i) => (
          <g key={label}>
            <path
              d={values
                .map(
                  (v, j) =>
                    (j === 0 || times[j] - times[j - 1] > step ? "M" : "L") +
                    at(times[j]) +
                    " " +
                    pos(v),
                )
                .join(" ")}
              stroke={colors[i]}
              fill="none"
              vectorEffect="non-scaling-stroke"
              strokeWidth={2}
              strokeLinejoin="round"
            />
            {values.map(
              (v, j) =>
                (j === idx ||
                  ((j === 0 || times[j] - times[j - 1] > step) &&
                    (j + 1 === values.length ||
                      times[j + 1] - times[j] > step))) && (
                  <circle
                    key={j}
                    cx={at(times[j])}
                    cy={pos(v)}
                    r={4}
                    fill={colors[i]}
                  />
                ),
            )}
          </g>
        ))}
        <line
          x1={at(times[idx])}
          x2={at(times[idx])}
          y1={0}
          y2={height}
          stroke="#8795ad"
          strokeDasharray="4 4"
        />
      </svg>
      <div className="between">
        <small>{format(from)}</small>
        <small>
          {tr("峰值 ")}
          {fmt(top)}
          {unit}
        </small>
        <small>{format(to)}</small>
      </div>
    </div>
  );
}
export const ratio = (v: number, d: number) =>
  d ? fmt((100 * v) / d) + "%" : "—";
export const names: Record<string, string> = localizedLabels({
  "insufficient-data": "观测不足",
  "invalid-thresholds": "未配置有效阈值",
  "stale-or-inactive": "心跳过期、未启用或不健康",
  "horizon-too-long": "请缩短预测跨度",
  "trend-diverged": "最新实测低于阈值，拟合趋势已偏离，暂停扩容建议",
  watch: "继续观察",
  "inspect-latency": "检查延迟",
  "scale-review": "评估扩容",
  "set-rate": "存在未定价用量",
  "check-source": "检查断采",
  "consolidate-review": "评估合并低利用率实例",
  "report-tokens": "补齐 Token 计量",
});
