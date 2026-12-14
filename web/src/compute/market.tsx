import { tr } from "../i18n";
import { useState } from "react";
import { Boxes, Package, Plus, Search } from "lucide-react";
import { type Context } from "../api";
import { Empty, Panel } from "../ui";
import { active, deviceName, type Dashboard } from "./common";
import { compatible } from "./capability";
import "./catalog.css";

export function Catalog({
  data,
  ctx,
  launch,
  publish,
}: {
  data: Dashboard;
  ctx: Context;
  launch: (artifact: string, cluster: string, stage: string) => void;
  publish: () => void;
}) {
  const [query, search] = useState(""),
    [engine, setEngine] = useState(""),
    [stage, setStage] = useState("unified"),
    [cluster, setCluster] = useState(""),
    [page, toPage] = useState(0);
  const operator = ctx.o.User.Role === "operator";
  const sites = data.Clusters.filter(
    (c) =>
      active(ctx, data, c) &&
      c.Hardware.some((h) => !h.PlacementBlocked && h.GPUs > h.Reserved),
  );
  const index = new Map<string, number>();
  for (const c of data.Clusters)
    for (const r of c.Releases) {
      const key = r.Spec.Model + "/" + r.Spec.Version;
      if (r.Reserved) index.set(key, (index.get(key) || 0) + 1);
    }
  const filtered = data.Artifacts.filter(
    (a) =>
      (!engine || a.Engine === engine) &&
      [a.Model, a.Version, a.Image, a.RuntimeVersion || ""].some((v) =>
        v.toLowerCase().includes(query.trim().toLowerCase()),
      ) &&
      (!cluster ||
        sites.some(
          (s) => cluster === s.Cluster && compatible(data, s.Site, a, stage),
        )),
  );
  const pages = Math.max(1, Math.ceil(filtered.length / 12)),
    position = Math.min(page, pages - 1);
  return (
    <Panel
      title={tr("项目模型市场")}
      action={
        operator && (
          <button onClick={publish}>
            <Plus />
            {tr("登记版本")}
          </button>
        )
      }
    >
      <div className="toolbar">
        <div className="search">
          <Search size={15} />
          <input
            aria-label={tr("搜索模型市场")}
            value={query}
            placeholder={tr("搜索模型、版本或镜像摘要")}
            onChange={(e) => {
              search(e.target.value);
              toPage(0);
            }}
          />
        </div>
        <select
          aria-label={tr("筛选市场引擎")}
          value={engine}
          onChange={(e) => {
            setEngine(e.target.value);
            toPage(0);
          }}
        >
          <option value="">{tr("所有引擎")}</option>
          {data.Engines.map((e) => (
            <option value={e.Name} key={e.Name}>
              {e.Title}
            </option>
          ))}
        </select>
        <select
          aria-label={tr("市场服务阶段")}
          value={stage}
          onChange={(e) => {
            setStage(e.target.value);
            toPage(0);
          }}
        >
          <option value="unified">{tr("统一推理")}</option>
          <option value="prefill">Prefill</option>
          <option value="decode">Decode</option>
        </select>
        <select
          aria-label={tr("市场目标集群")}
          value={cluster}
          onChange={(e) => {
            setCluster(e.target.value);
            toPage(0);
          }}
        >
          <option value="">{tr("所有集群")}</option>
          {cluster && !sites.some((s) => s.Cluster === cluster) && (
            <option value={cluster} disabled>
              {cluster}
              {tr(" · 已失效")}
            </option>
          )}
          {sites.map((c) => (
            <option key={c.Cluster}>{c.Cluster}</option>
          ))}
        </select>
        <small>
          {filtered.length}
          {tr(" 个版本")}
        </small>
      </div>
      {!filtered.length ? (
        <Empty>{tr("没有符合条件的模型版本")}</Empty>
      ) : (
        <div className="modelCatalog">
          {filtered.slice(position * 12, (position + 1) * 12).map((a) => {
            const key = a.Model + "/" + a.Version;
            const matches = sites.filter(
              (s) =>
                (!cluster || s.Cluster === cluster) &&
                compatible(data, s.Site, a, stage),
            );
            const products = Array.from(
              new Set(
                matches.flatMap((s) =>
                  s.Hardware.filter(
                    (h) => !h.PlacementBlocked && h.GPUs > h.Reserved,
                  ).map(deviceName),
                ),
              ),
            );
            return (
              <article key={key}>
                <div className="flex">
                  <span className="catalogIcon">
                    <Package size={19} />
                  </span>
                  <div>
                    <h2>{a.Model}</h2>
                    <small>
                      {a.Version} · {a.Engine} {a.RuntimeVersion}
                    </small>
                  </div>
                </div>
                <div className="catalogSummary">
                  <b>
                    {matches.length}
                    {tr(" 个可选集群")}
                  </b>
                  <small>
                    {index.get(key) || 0}
                    {tr(" 个已预留部署")}
                  </small>
                </div>
                <div>
                  {products.length
                    ? products.join(" · ")
                    : tr("当前阶段无匹配资源")}
                </div>
                <details>
                  <summary>{tr("镜像与制品摘要")}</summary>
                  <code>{a.Image}</code>
                  {a.WeightsDigest && (
                    <>
                      <small>{tr("权重")}</small>
                      <code>{a.WeightsDigest}</code>
                      <small>{tr("分词器")}</small>
                      <code>{a.TokenizerDigest}</code>
                    </>
                  )}
                </details>
                {operator && (
                  <button
                    aria-label={tr("部署 ") + a.Model + " / " + a.Version}
                    disabled={!matches.length}
                    onClick={() => launch(key, matches[0].Cluster, stage)}
                  >
                    <Boxes />
                    {tr("部署此版本")}
                  </button>
                )}
              </article>
            );
          })}
        </div>
      )}
      <div className="toolbar">
        <small>
          {tr(
            "仅展示当前业务域已登记的镜像。提交时重新核对设备、运行时和配额。",
          )}
        </small>
        {pages > 1 && (
          <>
            <div className="spacer" />
            <button disabled={!position} onClick={() => toPage(position - 1)}>
              {tr("上一页")}
            </button>
            <small>
              {position + 1} / {pages}
            </small>
            <button
              disabled={position + 1 >= pages}
              onClick={() => toPage(position + 1)}
            >
              {tr("下一页")}
            </button>
          </>
        )}
      </div>
    </Panel>
  );
}
