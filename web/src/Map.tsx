import { tr, displayName } from "./i18n";
import { useMemo, useRef, useState } from "react";
import { feature } from "topojson-client";
import countries from "world-atlas/countries-110m.json";
import type { Topology, GeometryCollection } from "topojson-specification";
import { Minus, Plus, LocateFixed, Maximize2 } from "lucide-react";
import { Cluster, Context, status, stateText, latest, fresh, fmt } from "./api";
import { Panel } from "./ui";

const atlas = countries as unknown as Topology<{
  countries: GeometryCollection;
}>;
const paths = feature(atlas, atlas.objects.countries).features.map((f) => {
  const polygons =
    f.geometry.type === "Polygon"
      ? [f.geometry.coordinates]
      : f.geometry.type === "MultiPolygon"
        ? f.geometry.coordinates
        : [];
  return polygons
    .map((p) =>
      p
        .map(
          (ring) =>
            ring
              .map(
                ([lon, lat], i) =>
                  (i ? "L" : "M") +
                  ((lon + 180) * 2.5).toFixed(1) +
                  "," +
                  ((84 - lat) * 2.5).toFixed(1),
              )
              .join("") + "Z",
        )
        .join(""),
    )
    .join("");
});
const project = (c: Cluster) => ({
  x: c.LonE3 / 400,
  y: (174000 - c.LatE3) / 400,
});
function routePath(from: Cluster, to: Cluster) {
  const a = project(from),
    b = project(to);
  if (Math.abs(b.x - a.x) > 450) b.x += b.x > a.x ? -900 : 900;
  const lift = Math.min(100, Math.abs(a.x - b.x) * 0.33 + 20);
  return (
    "M " +
    a.x +
    " " +
    a.y +
    " Q " +
    (a.x + b.x) / 2 +
    " " +
    Math.max(-10, (a.y + b.y) / 2 - lift) +
    " " +
    b.x +
    " " +
    b.y
  );
}
const world = (
  <g>
    {paths.map((path, i) => (
      <path key={i} d={path} stroke="#f4f8fe" strokeWidth=".7" fill="#d7e3f3" />
    ))}
  </g>
);
export function World(ctx: Context & { full?: boolean }) {
  const { o, open, full } = ctx;
  const [zoom, setZoom] = useState(1),
    [pos, setPos] = useState({ x: 0, y: 0 }),
    [hover, setHover] = useState("");
  const drag = useRef<{ x: number; y: number } | null>(null);
  const nodes = useMemo(
    () => o.Clusters.filter((c) => c.State !== "RETIRED"),
    [o.Clusters],
  );
  const height = 370,
    dense = nodes.length > 64;
  const visible = nodes.find((c) => c.ID === hover);
  const indexes = new Map(nodes.map((c) => [c.ID, c]));
  const pairs = new Map<string, [Cluster, Cluster]>();
  if (!dense || hover)
    for (const c of nodes)
      for (const id of fresh(c, o) ? latest(c)?.Peers || [] : []) {
        const target = indexes.get(id);
        if (
          target &&
          target !== c &&
          (!dense || c.ID === hover || id === hover)
        )
          pairs.set([id, c.ID].sort().join("/"), [c, target]);
      }
  function scale(value: number) {
    setZoom(Math.max(0.8, Math.min(4, value)));
    if (value <= 1) setPos({ x: 0, y: 0 });
  }
  const labels: { x: number; y: number }[] = [];
  return (
    <Panel
      className={"mapPanel " + (full ? "full" : "")}
      title={tr("全球资源拓扑")}
      action={
        <div className="flex">
          <div className="legend">
            <span>
              <i />
              {tr("正常")}
            </span>
            <span>
              <i className="amber" />
              {tr("告警")}
            </span>
            <span>
              <i className="off" />
              {tr("离线")}
            </span>
          </div>
          {!full && (
            <button
              className="icon"
              aria-label={tr("展开拓扑")}
              onClick={() => ctx.go("topology")}
            >
              <Maximize2 size={16} />
            </button>
          )}
        </div>
      }
    >
      <div
        className="world"
        onPointerDown={(e) => {
          if (e.button === 0 && e.target instanceof SVGElement) {
            drag.current = { x: e.clientX - pos.x, y: e.clientY - pos.y };
            e.currentTarget.setPointerCapture(e.pointerId);
          }
        }}
        onPointerMove={(e) => {
          if (drag.current)
            setPos({
              x: e.clientX - drag.current.x,
              y: e.clientY - drag.current.y,
            });
        }}
        onPointerUp={() => (drag.current = null)}
        onPointerCancel={() => (drag.current = null)}
      >
        <div
          className="plane"
          style={{
            transform:
              "translate(" + pos.x + "px," + pos.y + "px) scale(" + zoom + ")",
          }}
        >
          <svg
            viewBox={"0 0 900 " + height}
            preserveAspectRatio="none"
            width="100%"
            height="100%"
          >
            {world}
            {[...pairs.entries()].map(([key, [a, b]]) => (
              <g
                key={key}
                opacity={hover && hover !== a.ID && hover !== b.ID ? 0.17 : 1}
              >
                {[-900, 0, 900].map((n) => (
                  <path
                    key={n}
                    d={routePath(a, b)}
                    transform={"translate(" + n + " 0)"}
                    fill="none"
                    stroke={fresh(a, o) && fresh(b, o) ? "#538fea" : "#abb6ca"}
                    strokeWidth={
                      hover && (hover === a.ID || hover === b.ID) ? 2.3 : 1.4
                    }
                    strokeDasharray="5 3"
                    vectorEffect="non-scaling-stroke"
                  />
                ))}
              </g>
            ))}
          </svg>
          {nodes.map((c) => {
            const { x, y } = project(c),
              s = status(c, o);
            const name = displayName(o, c) ?? c.ID;
            const labelSpace = name.length > 5 ? 145 : 105;
            let offset = x > 800 ? -1 : 1;
            if (
              !dense &&
              nodes.some(
                (v) =>
                  v !== c &&
                  project(v).x > x &&
                  project(v).x - x < labelSpace &&
                  Math.abs(project(v).y - y) < 34,
              )
            )
              offset = -1;
            let yy = 0;
            while (
              !dense &&
              labels.some(
                (p) =>
                  Math.abs(p.x - x - offset * 44) < 70 &&
                  Math.abs(p.y - y - yy) < 29,
              )
            )
              yy += 31;
            if (!dense) labels.push({ x: x + offset * 44, y: y + yy });
            return (
              <button
                className={"pin " + s + (offset < 0 ? " left" : "")}
                key={c.ID}
                aria-label={name}
                style={{
                  left: x / 9 + "%",
                  top: (y / height) * 100 + "%",
                  transform: "scale(" + 1 / zoom + ")",
                }}
                onClick={() => open(c)}
                onMouseEnter={() => setHover(c.ID)}
                onMouseLeave={() => setHover("")}
                onFocus={() => setHover(c.ID)}
                onBlur={() => setHover("")}
              >
                <i />
                {(!dense || hover === c.ID) && (
                  <b style={{ marginTop: yy * 0.8 }}>{name}</b>
                )}
              </button>
            );
          })}
        </div>
        <div className="zoom">
          <button aria-label={tr("放大")} onClick={() => scale(zoom + 0.35)}>
            <Plus />
          </button>
          <button aria-label={tr("缩小")} onClick={() => scale(zoom - 0.35)}>
            <Minus />
          </button>
          <button aria-label={tr("复位")} onClick={() => scale(1)}>
            <LocateFixed />
          </button>
        </div>
        {dense && !visible && (
          <div className="mapInfo">
            {fmt(nodes.length)}
            {tr(" 个集群 · 悬停或聚焦查看名称与链路")}
          </div>
        )}
        {visible && (
          <div className="mapInfo">
            {visible.ID} · {stateText[status(visible, o)]}{" "}
            {fresh(visible, o) && " · " + fmt(latest(visible)!.RPS) + " RPS"}
          </div>
        )}
      </div>
    </Panel>
  );
}
