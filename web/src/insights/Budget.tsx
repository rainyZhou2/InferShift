import { tr, localizedLabels, displayName, locale } from "../i18n";
import { useState } from "react";
import { Context, request, uuid } from "../api";
import { Panel, Sheet, useAction, Empty } from "../ui";
import { Rows, Summary, useInsight, DownloadJSON } from "./shared";
import "./style.css";

type Center = {
  ID: string;
  Parent: string;
  Clusters: string[] | null;
  LimitMicros: number;
};
type Charges = {
  ComputeMicros: number;
  StorageMicros: number;
  NetworkMicros: number;
};
type Row = Center &
  Charges & {
    State: "OVER" | "WARN" | "OK" | "UNKNOWN";
    Incomplete: boolean;
    BilledMicros: number;
    EstimatedMicros: number;
  };
type Report = {
  Version: number;
  Rows: Row[];
  Invoices: (Charges & { ID: string; Day: number; Cluster: string })[] | null;
  Purchases: { Cluster: string; AddGPUs: number; HourlyMicros: number }[];
  Unallocated: string[];
};
const money = (n: number) =>
  "¥" + (n / 1e6).toLocaleString(locale, { maximumFractionDigits: 6 });
const date = (day: number) =>
  new Date(day * 86400000).toISOString().slice(0, 10);
const states = localizedLabels({
  OVER: "已超预算",
  WARN: "接近上限",
  OK: "预算内",
  UNKNOWN: "数据不完整",
});
const center = ({ ID, Parent, Clusters, LimitMicros }: Row) => ({
  ID,
  Parent,
  Clusters,
  LimitMicros,
});

function Editor({
  ctx,
  report,
  mode,
  done,
  close,
}: {
  ctx: Context;
  report: Report;
  mode: string | Row;
  done: () => void;
  close: () => void;
}) {
  const [frozen] = useState(report);
  const { busy, run, error } = useAction();
  const [id] = useState(uuid);
  const invoice = mode === "invoice";
  const target = typeof mode === "string" ? undefined : mode;
  const pool = ctx.o.Clusters.filter(
    (c) =>
      invoice ||
      frozen.Unallocated.includes(c.ID) ||
      target?.Clusters?.includes(c.ID),
  );
  const day = Math.floor(ctx.o.Now / 86400);
  return (
    <Sheet
      title={
        invoice
          ? tr("登记外部账单")
          : target
            ? tr("调整预算")
            : tr("新增成本中心")
      }
      close={close}
    >
      <form
        onSubmit={(e) => {
          e.preventDefault();
          const fd = new FormData(e.currentTarget);
          const micros = (k: string) => Math.round(Number(fd.get(k)) * 1e6);
          const common = { RequestID: id, Version: frozen.Version };
          run(async () => {
            if (invoice) {
              await request(
                "insights/invoices",
                {
                  ...common,
                  ID: fd.get("id"),
                  Cluster: fd.get("cluster"),
                  Day: Date.parse(String(fd.get("day"))) / 86400000,
                  ComputeMicros: micros("compute"),
                  NetworkMicros: micros("network"),
                  StorageMicros: micros("storage"),
                },
                frozen.Version,
              );
            } else {
              const Centers = frozen.Rows.filter(
                (v) => v.ID !== target?.ID,
              ).map(center);
              Centers.push({
                ID: String(fd.get("id")),
                Parent: String(fd.get("parent")),
                Clusters: fd.getAll("cluster").map(String),
                LimitMicros: micros("limit"),
              });
              await request(
                "insights/budget",
                { ...common, Centers },
                frozen.Version,
              );
            }
            done();
          });
        }}
      >
        <label>
          {invoice ? tr("账单行号") : tr("中心标识")}
          <input
            name="id"
            required
            maxLength={63}
            defaultValue={target?.ID}
            readOnly={!!target}
          />
        </label>
        {invoice ? (
          <>
            <label>
              {tr("费用日期（UTC）")}
              <input
                type="date"
                name="day"
                required
                min={date(day - 29)}
                max={date(day)}
                defaultValue={date(day)}
              />
            </label>
            {[
              ["compute", tr("算力")],
              ["network", tr("网络")],
              ["storage", tr("存储")],
            ].map(([k, title]) => (
              <label key={k}>
                {title}
                {tr("费（元）")}
                <input
                  name={k}
                  type="number"
                  min="0"
                  step="0.000001"
                  required
                  defaultValue={0}
                />
              </label>
            ))}
          </>
        ) : (
          <>
            <label>
              {tr("上级中心")}
              <select name="parent" defaultValue={target?.Parent ?? ""}>
                <option value="">{tr("项目直属")}</option>
                {frozen.Rows.filter(
                  (v) => v !== target && v.ID !== target?.ID,
                ).map((v) => (
                  <option key={v.ID}>{v.ID}</option>
                ))}
              </select>
            </label>
            <label>
              {tr("预算上限（元）")}
              <input
                name="limit"
                type="number"
                min="0.000001"
                step="0.000001"
                required
                defaultValue={target ? target.LimitMicros / 1e6 : undefined}
              />
            </label>
          </>
        )}
        <label>
          {tr("计费集群")}
          <select
            name="cluster"
            required={invoice}
            multiple={!invoice}
            defaultValue={invoice ? undefined : (target?.Clusters ?? [])}
          >
            {pool.map((c) => (
              <option key={c.ID} value={c.ID}>
                {displayName(ctx.o, c)} · {c.ID}
              </option>
            ))}
          </select>
        </label>
        <p className="note">
          {invoice
            ? tr("同一项目的账单行号必须唯一。提交后保留原始记录。")
            : tr(
                "可多选。每个集群只归属一个中心。调整归属后按新结构汇总历史费用。",
              )}
        </p>
        {error}
        <button className="primary" disabled={busy}>
          {invoice ? tr("提交账单") : tr("保存预算")}
        </button>
      </form>
    </Sheet>
  );
}

export function Budget(ctx: Context) {
  const { o, notify } = ctx;
  const {
    value: b,
    status,
    reload,
  } = useInsight<Report>(o, "budget", Math.floor(o.Now / 30));
  const [mode, edit] = useState<string | Row>("");
  const write = o.User.Role === "operator";
  if (!b) return status;
  return (
    <div className="insight">
      <div className="insRow">
        <small>
          {o.User.Tenant} / {o.User.Scope}
          {tr(" · 近 30 个 UTC 自然日")}
        </small>
        <div className="flex wrap">
          <DownloadJSON data={b} name="budget" title={tr("导出对账单")} />
          {write && (
            <>
              <button
                disabled={!o.Clusters.length}
                onClick={() => edit("invoice")}
              >
                {tr("登记账单")}
              </button>
              <button className="primary" onClick={() => edit("new")}>
                {tr("新增成本中心")}
              </button>
            </>
          )}
        </div>
      </div>
      <Summary
        items={[
          [tr("成本中心"), b.Rows.length, tr("按当前归属逐级汇总")],
          [
            tr("预算预警"),
            b.Rows.filter((v) => ["WARN", "OVER"].includes(v.State)).length,
            tr("达到 80% 触发提醒"),
          ],
          [tr("待分配集群"), b.Unallocated.length, tr("未分配费用单列")],
          [tr("扩容建议"), b.Purchases.length, tr("基于未来 5 分钟预测")],
        ]}
      />
      <Panel title={tr("组织与项目预算")}>
        {b.Rows.length ? (
          <Rows
            headers={[
              tr("中心"),
              tr("上级"),
              tr("直属集群"),
              tr("预算"),
              tr("计量算力费"),
              tr("账单合计"),
              tr("算力差额"),
              tr("状态"),
              "",
            ]}
          >
            {b.Rows.map((v) => (
              <tr key={v.ID}>
                <td>{v.ID}</td>
                <td>{v.Parent || o.User.Scope}</td>
                <td>{v.Clusters?.join(tr("、")) || "—"}</td>
                <td>{money(v.LimitMicros)}</td>
                <td>{money(v.EstimatedMicros)}</td>
                <td>{money(v.BilledMicros)}</td>
                <td>{money(v.ComputeMicros - v.EstimatedMicros)}</td>
                <td>
                  <strong>{states[v.State]}</strong>
                  {v.Incomplete && <small>{tr(" 采样不足")}</small>}
                </td>
                <td>
                  {write && (
                    <button onClick={() => edit(v)}>{tr("调整预算")}</button>
                  )}
                </td>
              </tr>
            ))}
          </Rows>
        ) : (
          <Empty>{tr("尚未分配预算")}</Empty>
        )}
        <div className="insPad">
          <p className="note">
            {tr(
              "算力费取账单与计量的较大值，再加网络与存储费用。差额为外部算力费减去计量值。预警仅供复核。",
            )}
          </p>
          {b.Unallocated.length > 0 && (
            <small>
              {tr("未分配 · ")}
              {b.Unallocated.join(tr("、"))}
            </small>
          )}
        </div>
      </Panel>
      <Panel title={tr("外部账单")}>
        {b.Invoices?.length ? (
          <Rows
            headers={[
              tr("行号"),
              tr("日期"),
              tr("集群"),
              tr("算力"),
              tr("网络"),
              tr("存储"),
            ]}
          >
            {b.Invoices.map((i) => (
              <tr key={i.ID}>
                <td>{i.ID}</td>
                <td>{date(i.Day)}</td>
                <td>{i.Cluster}</td>
                <td>{money(i.ComputeMicros)}</td>
                <td>{money(i.NetworkMicros)}</td>
                <td>{money(i.StorageMicros)}</td>
              </tr>
            ))}
          </Rows>
        ) : (
          <Empty>{tr("尚无外部费用记录")}</Empty>
        )}
      </Panel>
      <Panel title={tr("采购参考")}>
        {b.Purchases.length ? (
          <Rows headers={[tr("集群"), tr("建议增加 GPU"), tr("每小时增量")]}>
            {b.Purchases.map((p) => (
              <tr key={p.Cluster}>
                <td>{p.Cluster}</td>
                <td>{p.AddGPUs}</td>
                <td>{money(p.HourlyMicros)}</td>
              </tr>
            ))}
          </Rows>
        ) : (
          <Empty>{tr("暂无同时具备可信扩容预测与有效单价的集群")}</Empty>
        )}
      </Panel>
      {mode && (
        <Editor
          ctx={ctx}
          report={b}
          mode={mode}
          close={() => edit("")}
          done={() => {
            edit("");
            reload();
            notify(tr("对账单已更新"));
          }}
        />
      )}
    </div>
  );
}
