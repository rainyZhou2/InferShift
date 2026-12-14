import { tr, displayName } from "../i18n";
import { useState } from "react";
import { ChevronRight, Cpu, KeyRound } from "lucide-react";
import { type Context, clock, fmt, saveJSON, when } from "../api";
import { Empty, Panel, Sheet, State, useAction } from "../ui";
import {
  active,
  deviceName,
  type Dashboard,
  Engines,
  type Finish,
  type Inventory,
  Meter,
  useMutation,
  useSnapshot,
  value,
} from "./common";

export function Permit({
  ctx,
  data,
  close,
  finish,
  cloud,
  onApproved,
}: {
  ctx: Context;
  data: Dashboard;
  close: () => void;
  finish: Finish;
  cloud?: string;
  onApproved?: (id: string) => void;
}) {
  const { busy, error, run } = useAction(),
    [id, set] = useState("");
  const mutate = useMutation();
  const existing = ctx.o.Clusters.find((c) => c.ID === id);
  return (
    <Sheet title={tr("授权集群发现")} close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          const f = new FormData(e.currentTarget);
          const get = (name: string) => value(f, name);
          const Config = existing
            ? {
                ID: existing.ID,
                Source: existing.Source,
                Region: existing.Region,
                Name: existing.Name,
                Pool: existing.Pool,
                Engine: existing.Engine,
                LatE3: existing.LatE3,
                LonE3: existing.LonE3,
              }
            : {
                ID: get("ID"),
                Source: get("Source"),
                Region: get("Region"),
                Name: get("Name"),
                Pool: get("Pool"),
                Engine: get("Engine"),
                LatE3: Math.round((+get("Lat") + 90) * 1000),
                LonE3: Math.round((+get("Lon") + 180) * 1000),
              };
          run(async () => {
            await mutate("permits", {
              UID: get("UID"),
              ...(cloud ? { Cloud: cloud } : {}),
              Config,
              Rules: existing?.Rules || {
                Util: 85,
                KV: 85,
                TTFT: 1000,
                TPOT: 50,
              },
            });
            onApproved?.(Config.ID);
            finish(tr("已授权观测身份，等待代理上报"));
          });
        }}
      >
        {cloud && (
          <small>
            {tr("当前云标识 · ")}
            {cloud}
          </small>
        )}
        <label>
          {tr("授权对象")}
          <select value={id} onChange={(e) => set(e.target.value)}>
            <option value="">{tr("新集群")}</option>
            {ctx.o.Clusters.filter(
              (c) =>
                c.State !== "RETIRED" &&
                !data.Clusters.some((v) => v.Cluster === c.ID),
            ).map((c) => (
              <option key={c.ID} value={c.ID}>
                {displayName(ctx.o, c)} · {c.ID}
              </option>
            ))}
          </select>
        </label>
        <label>
          {tr("kube-system 命名空间 UID")}
          <input name="UID" required maxLength={63} />
        </label>
        {!existing && (
          <div className="formGrid">
            {(["ID", "Name", "Source", "Region", "Pool"] as const).map(
              (k, i) => (
                <label key={k}>
                  {
                    [
                      tr("集群 ID"),
                      tr("集群名称"),
                      tr("观测身份"),
                      tr("地域"),
                      tr("资源池"),
                    ][i]
                  }
                  <input name={k} required maxLength={k === "Name" ? 48 : 63} />
                </label>
              ),
            )}
            <Engines data={data} />
            <label>
              {tr("纬度")}
              <input
                name="Lat"
                type="number"
                step=".001"
                min="-90"
                max="90"
                required
              />
            </label>
            <label>
              {tr("经度")}
              <input
                name="Lon"
                type="number"
                step=".001"
                min="-180"
                max="180"
                required
              />
            </label>
          </div>
        )}
        <p className="note">
          {tr(
            "授权会绑定 UID 与观测身份。代理首次接入会自动登记集群，收到健康心跳后可在集群管理中启用。新集群默认 GPU 和 KV 告警阈值为 85%，TTFT 为 1000 ms，TPOT 为 50 ms。",
          )}
        </p>
        {error}
        <footer>
          <button type="button" onClick={close}>
            {tr("取消")}
          </button>
          <button className="primary" disabled={busy}>
            {tr("确认授权")}
          </button>
        </footer>
      </form>
    </Sheet>
  );
}

function NodeView({
  ctx,
  id,
  close,
}: {
  ctx: Context;
  id: string;
  close: () => void;
}) {
  const { data, error } = useSnapshot<Inventory>(
      ctx,
      "compute/inventory/" + id,
    ),
    [uid, select] = useState(""),
    [selected, show] = useState("");
  const node = data?.Nodes.find((n) => n.UID === uid) || data?.Nodes[0];
  const gpu =
    node?.Devices.find((g) => g.UUID === selected) || node?.Devices[0];
  return (
    <Sheet wide title={id + tr(" · 节点与设备")} close={close}>
      {error}
      {data && (
        <div className="between">
          <small>
            {tr("采集于 ")}
            {when(data.At)}
          </small>
          <button onClick={() => saveJSON(data, id + "-inventory")}>
            {tr("导出设备清单")}
          </button>
        </div>
      )}
      {data && (
        <div className="note">
          {data.Site ? (
            <>
              {tr("能力清单 v")}
              {data.Site.Schema} ·{" "}
              {data.Site.Apply ? tr("已开启条件写入") : tr("只读")}
              {tr(" · 已允许")} {data.Site.Images?.length || 0}
              {tr(" 份镜像")}
              {data.Site.Runtimes?.map((v) => (
                <div key={v.Image}>
                  {v.Engine} · {v.Version} · {v.Stages.join(" / ")} ·{" "}
                  {v.Handoff ? tr("已声明交接") : tr("未声明交接")}
                  {v.MaxNodes && tr(" · 并行组最多 ") + v.MaxNodes + tr(" 台")}
                  {v.TokenizerDigest && tr(" · 已绑定权重与分词器")}
                </div>
              ))}
              {!data.Site.Runtimes?.length && (
                <div>{tr("无站点适配器清单，仅支持内置统一推理入口。")}</div>
              )}
            </>
          ) : (
            tr("代理未提供版本化能力清单，请在部署前核对站点适配器。")
          )}
        </div>
      )}
      {data && !node && <Empty>{tr("当前资源池没有可发现的节点")}</Empty>}
      {node && (
        <>
          <label>
            {tr("节点")}
            <select value={node.UID} onChange={(e) => select(e.target.value)}>
              {data?.Nodes.map((n) => (
                <option key={n.UID} value={n.UID}>
                  {n.Name} · {n.Zone || tr("未知可用区")} ·{" "}
                  {n.Ready ? tr("就绪") : tr("未就绪")}
                </option>
              ))}
            </select>
          </label>
          <div className="facts">
            <div>
              <small>{tr("节点 UID")}</small>
              <b>{node.UID}</b>
            </div>
            <div>
              <small>{tr("Kubernetes 可分配设备")}</small>
              <b>{node.GPUs} GPU</b>
            </div>
          </div>
          {!gpu ? (
            <Empty>{tr("未收到新鲜的逐卡证据")}</Empty>
          ) : (
            <>
              <div className="scroll">
                <table>
                  <thead>
                    <tr>
                      {[
                        tr("设备"),
                        "NUMA",
                        "MIG",
                        tr("利用率"),
                        tr("已用 / 总显存 (GiB)"),
                        "NVLink",
                      ].map((s) => (
                        <th key={s}>{s}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {node.Devices.map((d, i) => (
                      <tr key={d.UUID} onClick={() => show(d.UUID)}>
                        <td>
                          <button
                            className="link"
                            aria-pressed={gpu.UUID === d.UUID}
                          >
                            {i + 1} · {d.SKU}
                          </button>
                        </td>
                        <td>{d.NUMA || "—"}</td>
                        <td>{d.MIG || "—"}</td>
                        <td>
                          <Meter value={d.Util} />
                        </td>
                        <td>
                          {fmt(d.UsedMiB / 1024)} / {fmt(d.MemoryMiB / 1024)}
                        </td>
                        <td>
                          {d.NVLink.length}
                          {tr(" 邻接")}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <h3>{tr("设备连接")}</h3>
              <div className="facts">
                <div>
                  <small>UUID</small>
                  <b>{gpu.UUID}</b>
                </div>
                <div>
                  <small>{tr("设备健康")}</small>
                  <b>{gpu.Healthy ? tr("正常") : tr("异常")}</b>
                </div>
                <div>
                  <small>{tr("MIG 父设备")}</small>
                  <b>{gpu.Parent || "—"}</b>
                </div>
                <div>
                  <small>{tr("NVLink 直连设备")}</small>
                  <b>{gpu.NVLink.join(" · ") || "—"}</b>
                </div>
              </div>
            </>
          )}
        </>
      )}
    </Sheet>
  );
}

export function Resources(ctx: Context) {
  const { data, error, reload } = useSnapshot<Dashboard>(ctx);
  const [detail, show] = useState(""),
    [permit, set] = useState(false);
  if (!data) return error;
  const sum = (k: "GPUs" | "Nodes" | "Healthy" | "MemoryMiB") =>
    data.Clusters.reduce(
      (n, c) => n + (k !== "Nodes" && c.DeviceConflict ? 0 : c[k]),
      0,
    );
  return (
    <>
      {error}
      <div className="cards">
        {[
          [
            tr("集群节点"),
            fmt(sum("Nodes")),
            data.Clusters.length + tr(" 个已发现集群"),
          ],
          [
            tr("GPU 设备"),
            fmt(sum("GPUs")),
            fmt(sum("Healthy")) + tr(" 张健康整卡"),
          ],
          [
            tr("已知显存"),
            sum("MemoryMiB") ? fmt(sum("MemoryMiB") / 1048576) + " TiB" : "—",
            tr("不重复累计 MIG 分片"),
          ],
          [
            tr("项目预留"),
            fmt(data.UsedGPUs),
            data.QuotaGPUs
              ? tr("配额 ") + fmt(data.QuotaGPUs) + tr(" 张")
              : tr("未设置项目上限"),
          ],
        ].map(([k, n, x]) => (
          <div className="panel metric" key={k}>
            <div className="flex">{k}</div>
            <div className="number">{n}</div>
            <small>{x}</small>
          </div>
        ))}
      </div>
      <Panel
        title={tr("算力清单")}
        action={
          ctx.o.User.Role === "operator" && (
            <button className="primary" onClick={() => set(true)}>
              <KeyRound />
              {tr("授权发现")}
            </button>
          )
        }
      >
        {data.Clusters.filter((s) => s.DeviceConflict).map((s) => (
          <p key={s.Cluster} className="error" role="alert">
            {s.Cluster}{" "}
            {tr(
              "出现设备归属冲突，已从容量合计中排除。请检查节点重建或其他集群重复上报，原归属退役前禁止交接。",
            )}
          </p>
        ))}
        {data.Clusters.length === 0 ? (
          <Empty>{tr("等待 Kubernetes 代理上报节点和设备")}</Empty>
        ) : (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  {[
                    tr("集群 / 资源池"),
                    tr("状态"),
                    tr("节点"),
                    tr("整卡型号"),
                    tr("健康 / 总卡数"),
                    tr("显存使用率"),
                    tr("最近上报"),
                    "",
                  ].map((k) => (
                    <th key={k}>{k}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {data.Clusters.map((s) => {
                  const c = ctx.o.Clusters.find((c) => c.ID === s.Cluster);
                  return (
                    <tr key={s.Cluster} onClick={() => show(s.Cluster)}>
                      <td>
                        <button
                          className="cell"
                          aria-label={tr("查看 ") + s.Cluster}
                        >
                          <span className="cellIcon">
                            <Cpu />
                          </span>
                          <span>
                            {c ? displayName(ctx.o, c) : s.Cluster}
                            <small>
                              {s.Cluster} · {c?.Pool || "—"}
                              {s.OwnerEpoch &&
                                tr(" · 归属代际 ") + s.OwnerEpoch}
                            </small>
                          </span>
                        </button>
                      </td>
                      <td>
                        <State
                          value={
                            active(ctx, data, s)
                              ? "ACTIVE"
                              : c?.State !== "ACTIVE" && c
                                ? c.State
                                : "OFFLINE"
                          }
                        />
                      </td>
                      <td>{s.Nodes}</td>
                      <td>
                        {s.Hardware.map(deviceName).join(" / ") || tr("未知")}
                      </td>
                      <td>
                        {s.Healthy} / {s.GPUs}
                        {s.DeviceConflict ? (
                          <small>{tr("归属冲突")}</small>
                        ) : (
                          s.Hardware.map((h) => (
                            <small key={deviceName(h)}>
                              {deviceName(h)} ·{" "}
                              {h.PlacementBlocked
                                ? tr("放置受阻")
                                : tr("单机最多可放置 ") +
                                  Math.max(0, ...(h.FreeBins ?? [])) +
                                  (h.MIG ? tr(" 个分片") : tr(" 张"))}
                            </small>
                          ))
                        )}
                        {s.Pending && (
                          <small>
                            {tr("待核销写入 ")}
                            {Object.keys(s.Pending).length}
                            {tr(" 项")}
                          </small>
                        )}
                        {c && "DrainPending" in c && !!c.DrainPending && (
                          <small>{tr("排空待重试")}</small>
                        )}
                      </td>
                      <td>
                        {s.MemoryMiB ? (
                          <Meter value={(s.UsedMiB * 100) / s.MemoryMiB} />
                        ) : (
                          "—"
                        )}
                      </td>
                      <td>{clock(s.At)}</td>
                      <td>
                        <ChevronRight size={15} />
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </Panel>
      {detail && <NodeView id={detail} close={() => show("")} ctx={ctx} />}
      {permit && (
        <Permit
          ctx={ctx}
          data={data}
          close={() => set(false)}
          finish={(msg) => {
            set(false);
            ctx.notify(msg);
            reload();
          }}
        />
      )}
    </>
  );
}
