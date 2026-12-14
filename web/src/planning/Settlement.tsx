import { tr, localizedLabels } from "../i18n";
import { useEffect, useState, useMemo } from "react";
import { PagedList } from "../PagedList";
import { isDigest, Limit, routeName } from "./atomic";
import { AtomicShard, fmt, request, when, saveJSON, stateText } from "../api";

type Line = {
  ID: string;
  From: string;
  To: string;
  Units: number;
  Direction: string;
  Batch: string;
};
type Statement = {
  Resource: string;
  Cell: string;
  Partition: string;
  Epoch: number;
  Share: number;
  Used: number;
  Total: number;
  Next: string;
  Entries: Line[];
};
type SigningAudit = { Time: number; Action: string; Evidence: string };
type Execution = {
  IssuanceAudit?: SigningAudit;
  PermitAudit?: SigningAudit;
  Plan: string;
  State: string;
  AtomicDigest?: string;
  PermitUntil?: number;
  At: number;
  ObservedAt: number;
  Group: string;
  Windows: number;
  Reserved: boolean;
  Entries: {
    Route: string;
    GrantID: string;
    Status: string;
    Seq: number;
    IntentRPS: number;
    Observed?: {
      Group?: string;
      Digest: string;
      Frozen: boolean;
      Drained: boolean;
      Limit: Limit;
      LeaseUntil?: number;
      Active: number;
      Accepted?: number;
      Completed?: number;
      Settled?: number;
    };
  }[];
};

function useReadback<T>(path: string, refresh: number) {
  const [data, set] = useState<T>(),
    [started, setStart] = useState(0),
    [error, fail] = useState("");
  useEffect(() => {
    let live = true,
      timer: number;
    set(undefined);
    fail("");
    async function read() {
      try {
        const start = performance.now();
        const result = await request<T>(path);
        if (live) {
          setStart(start);
          set(result.data);
          fail("");
        }
      } catch (e) {
        if (live) {
          set(undefined);
          fail(e instanceof Error ? e.message : tr("无法核实读回结果"));
        }
      } finally {
        if (live && refresh > 0) timer = window.setTimeout(read, refresh);
      }
    }
    void read();
    return () => {
      live = false;
      window.clearTimeout(timer);
    };
  }, [path, refresh]);
  return { data, error, started };
}

export function Shares({
  name,
  partition,
}: {
  name: string;
  partition: string;
}) {
  const [after, page] = useState("");
  const { data, error } = useReadback<Statement>(
    "shares/" +
      encodeURIComponent(name) +
      "?after=" +
      encodeURIComponent(after),
    0,
  );
  if (error) return <p role="alert">{error}</p>;
  if (!data) return <p>{tr("读取份额…")}</p>;
  if (data.Partition !== partition)
    return <p role="alert">{tr("分区版本已变更，请刷新")}</p>;
  return (
    <section>
      <h3>
        {data.Resource} · {data.Cell}
        {tr(" · 第 {epoch} 代").replace("{epoch}", String(data.Epoch))}
      </h3>
      <p>
        {tr("总额 ")}
        {fmt(data.Total)}
        {tr(" · 本库份额 ")}
        {fmt(data.Share)}
        {tr(" · 已占用")} {fmt(data.Used)}
      </p>
      <p className="muted">
        {tr("本库记录仅能确认当地扣减或入账。对端入账以联合恢复报告为准。")}
      </p>
      <code>{data.Partition}</code>
      {!!data.Entries.length ? (
        <div className="scroll">
          <table>
            <thead>
              <tr>
                {[
                  tr("调拨单"),
                  tr("来源"),
                  tr("去向"),
                  tr("数量"),
                  tr("本库处理"),
                  tr("批次摘要"),
                ].map((v) => (
                  <th key={v}>{v}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {data.Entries.map((v) => (
                <tr key={v.From + "/" + v.ID}>
                  <td>{v.ID}</td>
                  <td>{v.From}</td>
                  <td>{v.To}</td>
                  <td>{fmt(v.Units)}</td>
                  <td>
                    {v.Direction === "DEBIT" ? tr("已扣减") : tr("已入账")}
                  </td>
                  <td>{v.Batch || tr("单项")}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <p>{tr("没有调拨记录")}</p>
      )}
      {after && <button onClick={() => page("")}>{tr("返回首页")}</button>}
      {data.Next && (
        <button onClick={() => page(data.Next)}>{tr("下一页")}</button>
      )}
      <button onClick={() => saveJSON(data, "shares-" + name + ".json")}>
        {tr("导出本页")}
      </button>
    </section>
  );
}

const statuses: Record<string, string> = localizedLabels({
  LEASED: "租约有效",
  PENDING: "等待读回",
  UNCONFIRMED: "待核实",
  DRAINING: "排空中",
  DRAINED: "已排空",
  FROZEN: "已冻结",
});
function receiptStatus(status: string, active: boolean) {
  if (status === "LEASED" && !active) return statuses.UNCONFIRMED;
  return statuses[status] ?? status;
}
type TicketProps = {
  id: string;
  now: number;
  atomicDigest?: string;
  shards?: AtomicShard[];
  limits?: Limit[];
  charges?: Record<string, number>;
  state: string;
  incomplete: boolean;
};

function Charges({
  label,
  amounts,
}: {
  label: string;
  amounts: Record<string, number>;
}) {
  const rows = useMemo(() => Object.entries(amounts), [amounts]);
  return (
    <PagedList
      label={label}
      rows={rows}
      search={([name], q) => name.includes(q)}
    >
      {(rows) =>
        rows.map(([name, units]) => (
          <div className="between" key={name}>
            <span>{name}</span>
            <b>{fmt(units)}</b>
          </div>
        ))
      }
    </PagedList>
  );
}

function ShardDetails({
  shard,
  routeStatus,
}: {
  shard: AtomicShard;
  routeStatus: (route: string) => string;
}) {
  const [open, setOpen] = useState(false);
  return (
    <details onToggle={(e) => setOpen(e.currentTarget.open)}>
      <summary>
        <b>{shard.Ingress}</b> · {shard.Routes.length}
        {tr(" 条路径 ·")}{" "}
        {[...new Set(shard.Routes.map(routeStatus))].join(tr("、"))}
      </summary>
      {open && (
        <>
          <small>{tr("分片摘要")}</small>
          <code>{shard.Digest}</code>
          <small>{tr("路径与读回状态")}</small>
          <PagedList
            label={tr("分片路径")}
            rows={shard.Routes}
            search={(route, q) =>
              route.includes(q) || routeStatus(route).includes(q)
            }
          >
            {(rows) =>
              rows.map((route) => (
                <div className="between" key={route}>
                  <span>{route}</span>
                  <span>{routeStatus(route)}</span>
                </div>
              ))
            }
          </PagedList>
          <small>{tr("各资源占用")}</small>
          <Charges label={tr("分片资源")} amounts={shard.Charges} />
        </>
      )}
    </details>
  );
}

function AtomicPlan({
  atomicDigest,
  shards,
  limits,
  charges,
  execution: current,
  active,
}: TicketProps & { execution?: Execution; active: boolean }) {
  const [showCharges, expand] = useState(false);
  const routes = useMemo(
    () => new Map(current?.Entries.map((entry) => [entry.Route, entry.Status])),
    [current],
  );
  const poolCount = useMemo(
    () => new Set(limits?.map((l) => l.pool)).size,
    [limits],
  );
  function routeStatus(route: string) {
    const value = routes.get(route);
    return value ? receiptStatus(value, active) : tr("暂无回执");
  }
  return (
    <section className="atomicPlan" aria-label={tr("跨分片原子授权")}>
      <h3>{tr("跨分片原子授权 · 整组摘要")}</h3>
      <code>{atomicDigest}</code>
      {!current ? (
        <p className="error">
          {tr("无法核实整组许可，请检查回执与计划摘要。")}
        </p>
      ) : current.State === "HOLD" ? (
        <p className="error">
          {tr("整组冻结，未决占用保留。请核对各入口回执。")}
        </p>
      ) : (
        <p
          className={
            !active && ["VERIFYING", "COMMITTED"].includes(current.State)
              ? "error"
              : "note"
          }
        >
          {tr("计划状态 ")}
          {stateText[current.State] ?? current.State} ·{" "}
          {active && current.PermitUntil
            ? tr("整组许可有效至 ") + when(current.PermitUntil)
            : tr("未确认有效的整组许可")}
        </p>
      )}
      {current && (current.IssuanceAudit || current.PermitAudit) && (
        <details>
          <summary>{tr("签发与许可审计")}</summary>
          {current.IssuanceAudit && (
            <p>
              {tr("授权签发 · ")}
              {when(current.IssuanceAudit.Time)}
              <br />
              <code>{current.IssuanceAudit.Evidence}</code>
            </p>
          )}
          {current.PermitAudit && (
            <p>
              {current.PermitAudit.Action === "renew"
                ? tr("许可续期")
                : tr("首次发布")}{" "}
              · {when(current.PermitAudit.Time)}
              <br />
              <code>{current.PermitAudit.Evidence}</code>
            </p>
          )}
        </details>
      )}
      {shards && limits && (
        <>
          <b>
            {fmt(shards.length)}
            {tr(" 个入口 · ")}
            {fmt(limits.length)}
            {tr(" 条路径 ·")} {fmt(poolCount)}
            {tr(" 个资源池")}
          </b>
          {charges && (
            <details onToggle={(e) => expand(e.currentTarget.open)}>
              <summary>{tr("整组资源占用")}</summary>
              {showCharges && (
                <Charges label={tr("整组资源")} amounts={charges} />
              )}
            </details>
          )}
          <PagedList
            label={tr("分片")}
            rows={shards}
            size={8}
            search={(shard, q) =>
              shard.Ingress.includes(q) ||
              shard.Digest.includes(q) ||
              shard.Routes.some(
                (r) => r.includes(q) || routeStatus(r).includes(q),
              ) ||
              Object.keys(shard.Charges).some((name) => name.includes(q))
            }
          >
            {(rows) =>
              rows.map((shard) => (
                <ShardDetails
                  key={shard.Ingress}
                  shard={shard}
                  routeStatus={routeStatus}
                />
              ))
            }
          </PagedList>
        </>
      )}
    </section>
  );
}

function confirmed(data: Execution, limits: Limit[], state: string) {
  if (
    !data.Reserved ||
    !isDigest(data.Group) ||
    !data.PermitUntil ||
    data.State !== state ||
    !["VERIFYING", "COMMITTED"].includes(state) ||
    !(data.ObservedAt > 0 && data.ObservedAt <= data.At) ||
    !limits.length ||
    data.Entries.length !== limits.length
  )
    return false;
  const expected = new Map(limits.map((l) => [routeName(l), l]));
  const grants = new Set<string>();
  for (const entry of data.Entries) {
    const l = expected.get(entry.Route),
      r = entry.Observed;
    if (
      !l ||
      entry.Status !== "LEASED" ||
      !entry.GrantID ||
      grants.has(entry.GrantID) ||
      !Number.isSafeInteger(entry.Seq) ||
      entry.Seq < 1 ||
      entry.IntentRPS !== l.incrementRps ||
      !r?.Limit ||
      r.Frozen !== false ||
      r.Drained !== false ||
      !isDigest(r.Digest) ||
      r.Group !== data.Group ||
      (r.LeaseUntil ?? 0) < data.PermitUntil ||
      (Object.keys(l) as (keyof Limit)[]).some(
        (field) => r.Limit[field] !== l[field],
      )
    )
      return false;
    expected.delete(entry.Route);
    grants.add(entry.GrantID);
  }
  return !expected.size;
}

function usePermitExpiry(
  data: Execution | undefined,
  now: number,
  started: number,
) {
  const [expired, mark] = useState(0);
  const until = data?.PermitUntil ?? 0;
  const deadline = started + (until - (data?.At ?? 0)) * 1000;
  useEffect(() => {
    const ms = deadline - performance.now();
    if (ms <= 0 || !Number.isFinite(ms)) return;
    const timer = window.setTimeout(() => mark(started), ms);
    return () => window.clearTimeout(timer);
  }, [deadline, started]);
  return (
    Number.isSafeInteger(until) &&
    until > now &&
    expired !== started &&
    performance.now() < deadline
  );
}

export function Tickets(props: TicketProps) {
  const { id } = props;
  const { data, error, started } = useReadback<Execution>(
    "plans/" + id + "/execution",
    3000,
  );
  const current =
    data?.Plan === id &&
    data.AtomicDigest === props.atomicDigest &&
    Array.isArray(data.Entries) &&
    data.Entries.every((entry) => typeof entry?.Route === "string")
      ? data
      : undefined;
  const live = usePermitExpiry(current, props.now, started);
  const valid = useMemo(
    () => !!current && confirmed(current, props.limits ?? [], props.state),
    [current, props.limits, props.state],
  );
  const active =
    !props.incomplete &&
    !!current &&
    (props.atomicDigest === undefined || (live && !!props.shards && valid));
  return (
    <>
      {props.atomicDigest && (
        <AtomicPlan {...props} execution={current} active={active} />
      )}
      {error && <p role="alert">{error}</p>}
      {!error && !data && <p>{tr("读取网关票据…")}</p>}
      {data && !current && (
        <p role="alert">{tr("回执数据不完整或与计划不一致。")}</p>
      )}
      {current && <Receipts id={id} data={current} active={active} />}
    </>
  );
}

function Receipts({
  id,
  data,
  active,
}: {
  id: string;
  data: Execution;
  active: boolean;
}) {
  return (
    <details open>
      <summary>
        {tr("入口票据 · ")}
        {data.Reserved ? tr("保留额度") : tr("无当前预留")} · {data.Windows}{" "}
        {tr("个验收窗口")}
      </summary>
      {data.Group && (
        <p>
          {tr("整组提交凭据 ")}
          <code>{data.Group}</code>
        </p>
      )}
      <p className="muted">
        {data.ObservedAt
          ? tr("最近读回 ") + when(data.ObservedAt)
          : tr("暂无入口回执")}{" "}
        {tr("· 每 3 秒刷新。计数按本计划累计，包含重试。")}
      </p>
      {data.Entries.length > 0 && (
        <PagedList
          label={tr("入口回执")}
          rows={data.Entries}
          search={(r, q) =>
            [r.Route, r.GrantID, r.Status, receiptStatus(r.Status, active)]
              .join(" ")
              .toLowerCase()
              .includes(q)
          }
        >
          {(rows) => (
            <div className="scroll">
              <table>
                <thead>
                  <tr>
                    {[
                      tr("入口与路径"),
                      tr("授权序号"),
                      tr("状态"),
                      tr("指令 RPS"),
                      tr("读回 RPS"),
                      tr("已接收"),
                      tr("执行中"),
                      tr("已完成"),
                      tr("已核销"),
                      tr("租约到期"),
                    ].map((v) => (
                      <th key={v}>{v}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {rows.map((v, i) => (
                    <tr key={v.Route + "/" + i}>
                      <td>{v.Route}</td>
                      <td title={v.GrantID}>{v.Seq}</td>
                      <td>{receiptStatus(v.Status, active)}</td>
                      <td>{v.IntentRPS}</td>
                      <td>{v.Observed?.Limit?.incrementRps ?? "—"}</td>
                      {(
                        ["Accepted", "Active", "Completed", "Settled"] as const
                      ).map((k) => (
                        <td key={k}>
                          {v.Observed ? fmt(v.Observed[k] ?? 0) : "—"}
                        </td>
                      ))}
                      <td>
                        {v.Observed?.LeaseUntil
                          ? when(v.Observed.LeaseUntil)
                          : "—"}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </PagedList>
      )}
      <button onClick={() => saveJSON(data, "ingress-" + id)}>
        {tr("导出入口回执")}
      </button>
    </details>
  );
}
