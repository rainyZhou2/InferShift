import { tr, locale } from "./i18n";
import { Comparison } from "./Comparison";
import { useEffect, useState, useRef } from "react";
import { DomainSelect } from "./planning/DomainSelect";
import { PagedList } from "./PagedList";
import { completeManifest, isDigest, routeName } from "./planning/atomic";
import { Tickets } from "./planning/Settlement";
import { Capacity } from "./planning/Capacity";
import { Topology } from "./planning/Topology";
import { Download, Play, Plus, FlaskConical, FileJson } from "lucide-react";
import {
  actionText,
  Context,
  Decision,
  PlanEvidence,
  fmt,
  request,
  Run,
  saveJSON,
  Summary,
  uuid,
  when,
} from "./api";
import { JsonFile, Empty, Panel, Sheet, State, useAction } from "./ui";

export function Simulator({ o }: Context) {
  const [result, set] = useState<Run & { State?: string; Reason?: string }>(),
    [tab, select] = useState(0),
    { busy, error, run } = useAction(),
    c = o.Catalog;
  if (!c) return <Empty>{tr("请先发布带有标定信息的快照")}</Empty>;
  if (!["sre", "automation", "operator"].includes(o.User.Role))
    return <Empty>{tr("当前角色无仿真权限")}</Empty>;
  const m = result?.Predicted,
    base = result?.Cold;
  const field = (["Completed", "Queue", "Running"] as const)[tab];
  return (
    <div className="planning">
      <Panel title={tr("仿真参数")}>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            const fd = new FormData(e.currentTarget);
            run(async () => {
              const file = fd.get("trace") as File;
              if (file.size > 900000)
                throw new Error(tr("文件过大，请使用 900 KB 以内的轨迹"));
              const body = Object.fromEntries(
                [
                  "RPS",
                  "Seconds",
                  "FailureSec",
                  "DownSec",
                  "DeadlineMS",
                  "Retries",
                  "Seed",
                ].map((k) => [k, Number(fd.get(k))]),
              );
              const res = await request<Run>("simulations", {
                ...body,
                Failure: fd.get("failure"),
                Class: fd.get("class"),
                RequestID: uuid(),
                Snapshot: c.Manifest.Snapshot,
                Trace: file.size ? JSON.parse(await file.text()) : [],
              });
              set(res.data);
            });
          }}
        >
          <div className="formGrid">
            <DomainSelect
              key={c.Manifest.Snapshot}
              name="failure"
              rows={Object.keys(c.Graph).sort()}
              initial={c.Pools[0].ID}
            />
            <label>
              {tr("业务类")}
              <select name="class">
                {c.Classes.map((a) => (
                  <option key={a.Name}>{a.Name}</option>
                ))}
              </select>
            </label>
            {(
              [
                ["RPS", tr("逻辑请求 / 秒"), 60, 1, 4000],
                ["Seconds", tr("发流时长 (s)"), 60, 5, 180],
                ["FailureSec", tr("故障时刻 (s)"), 10, 0, 179],
                ["DownSec", tr("故障时长 (s)"), 30, 1, 180],
                ["DeadlineMS", tr("超时 (ms)"), 9000, 100, 60000],
                ["Retries", tr("重试上限"), 1, 0, 3],
                ["Seed", tr("随机种子"), 42, 0, 2147483647],
              ] as const
            ).map(([k, label, value, min, max]) => (
              <label key={k}>
                {label}
                <input
                  type="number"
                  name={k}
                  required
                  min={min}
                  max={max}
                  defaultValue={value}
                />
              </label>
            ))}
          </div>
          <label>
            {tr("导入到达轨迹（可选）")}
            <JsonFile name="trace" />
          </label>
          <p className="muted">
            {tr(
              "使用同一轨迹对比目标前缀与全冷路径。导入后替代生成流量，最多 20,000 条请求。",
            )}
          </p>
          {error}
          <button
            className="primary"
            disabled={
              busy || !["sre", "operator", "automation"].includes(o.User.Role)
            }
          >
            <Play />
            {busy ? tr("正在计算") : tr("运行仿真")}
          </button>
        </form>
      </Panel>
      <Panel
        title={tr("仿真报告")}
        action={
          result ? (
            <button onClick={() => saveJSON(result, result.Scenario.RequestID)}>
              <Download />
              {tr("导出 JSON")}
            </button>
          ) : null
        }
      >
        {result?.Reason === "partition-unavailable" ? (
          <Empty>{tr("缺少分区份额证据，请在对照实验中绑定候选计划。")}</Empty>
        ) : m && base && result ? (
          <>
            <div className="simTop">
              <span>
                {result.Scenario.Failure} · {result.Scenario.Seconds}s · Seed{" "}
                {result.Scenario.Seed}
              </span>
              <span>
                {result.State === "UNKNOWN"
                  ? tr("证据不足 · 部分策略无完成样本")
                  : tr("仅供演练")}
              </span>
            </div>
            <div className="tabs">
              {[tr("每秒完成"), tr("排队请求"), tr("在途执行")].map((k, i) => (
                <button
                  key={k}
                  className={i === tab ? "selected" : ""}
                  onClick={() => select(i)}
                >
                  {k}
                </button>
              ))}
            </div>
            <Comparison report={result} field={field} />
            <div className="scroll">
              <table>
                <thead>
                  <tr>
                    <th>{tr("指标")}</th>
                    <th>{tr("目标前缀")}</th>
                    <th>{tr("全冷路径")}</th>
                  </tr>
                </thead>
                <tbody>
                  {(
                    [
                      ["Logical", tr("原始请求")],
                      ["Delivered", tr("完整交付")],
                      ["Good", tr("SLO 达标")],
                      ["TTFT99", "TTFT P99 (ms)"],
                      ["TPOT99", "TPOT P99 (ms)"],
                      ["PeakQueue", tr("排队峰值")],
                      ["PeakKV", tr("KV 峰值 (B)")],
                      ["GeneratedTokens", tr("生成 Token")],
                      ["ReusedTokens", tr("复用 Token")],
                      ["PrefillTokens", tr("重算 Token")],
                      ["Attempts", tr("执行尝试")],
                      ["Retries", tr("重试")],
                      ["Interrupted", tr("流中断")],
                      ["Rejected", tr("拒绝")],
                      ["Timeout", tr("超时")],
                      ["Cancelled", tr("取消")],
                    ] as const
                  ).map(([k, name]) => (
                    <tr key={k}>
                      <td>{name}</td>
                      {[m, base].map((r, i) => (
                        <td key={i}>
                          {(k === "TTFT99" || k === "TPOT99") && !r[k]
                            ? "—"
                            : fmt(r[k])}
                        </td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </>
        ) : (
          <Empty>
            <FlaskConical />
            {tr("运行仿真后查看队列、首 Token 延迟和交付情况")}
          </Empty>
        )}
      </Panel>
    </div>
  );
}

function Create({ ctx, close }: { ctx: Context; close: () => void }) {
  const { busy, run, error } = useAction(),
    [mode, setMode] = useState("Replay"),
    [atomic, setAtomic] = useState(false),
    [replaces, setReplaces] = useState(""),
    intent = useRef({ hash: "", id: "" }),
    c = ctx.o.Catalog!,
    guarded = c.Guarded && ctx.o.User.Role === "sre",
    canAtomic =
      guarded &&
      c.AtomicShards &&
      new Set(c.Pools.map((p) => p.Ingress)).size >= 2;
  return (
    <Sheet title={tr("新建容量评估")} close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          const data = new FormData(e.currentTarget);
          run(async () => {
            if (atomic && (mode !== "Guarded" || !canAtomic || replaces))
              throw new Error(
                tr("当前快照不支持此跨分片授权申请，请核对条件。"),
              );
            const failedDomains = data.getAll("domains");
            if (!failedDomains.length || failedDomains.length > 64)
              throw new Error(tr("请选择 1 至 64 个故障域。"));
            const input = {
              atomicShards: atomic || undefined,
              replaces: mode === "Guarded" ? replaces || undefined : undefined,
              scope: ctx.o.User.Scope,
              snapshot: c.Manifest.Snapshot,
              policy: c.Manifest.Policy,
              calibration: c.Manifest.Calibration,
              failedDomains,
              demandRps: c.Demand,
              horizonSec: Number(data.get("horizon")),
              seed: 42,
              mode,
              shadowSource:
                mode === "Shadow" ? data.get("shadowSource") : undefined,
            };
            const hash = JSON.stringify(input);
            if (intent.current.hash !== hash)
              intent.current = { hash, id: uuid() };
            await request("evaluations", {
              ...input,
              requestId: intent.current.id,
            });
            close();
            ctx.notify(tr("已提交评估"));
            await ctx.refresh();
          });
        }}
      >
        <label>
          {tr("运行模式")}
          <select
            name="mode"
            value={mode}
            onChange={(e) => {
              setMode(e.target.value);
              setAtomic(false);
              setReplaces("");
            }}
          >
            {[
              "Replay",
              "Shadow",
              "Advisory",
              ...(guarded ? ["Guarded"] : []),
            ].map((k) => (
              <option key={k}>{k}</option>
            ))}
          </select>
        </label>
        {mode === "Guarded" && (
          <div className="atomicChoice">
            <label>
              <input
                type="checkbox"
                name="atomicShards"
                checked={atomic}
                disabled={!atomic && (!canAtomic || !!replaces)}
                onChange={(e) => setAtomic(e.target.checked)}
              />
              {tr("跨分片原子授权")}
            </label>
            <p className="muted">
              {replaces
                ? tr("请先清空原计划 ID。跨分片授权须独立申请。")
                : canAtomic
                  ? tr(
                      "至少两个入口共同审批、预留和激活。每入口最多 256 条路径，整组最多 4,096 条。若有分片未确认，整组冻结并保留占用。",
                    )
                  : tr("当前不可用。需受管区域、严格观测和至少两个可用入口。")}
            </p>
          </div>
        )}
        {mode === "Guarded" && (
          <label>
            {tr("关联待补偿或已撤销的原计划（可选）")}
            <input
              list="previous"
              name="replaces"
              placeholder={tr("完整计划 ID")}
              value={replaces}
              onChange={(e) => setReplaces(e.target.value)}
              disabled={atomic}
            />
            <datalist id="previous">
              {ctx.o.Plans.filter(
                (v) =>
                  v.Mode === "Guarded" && ["HOLD", "REVOKED"].includes(v.State),
              ).map((v) => (
                <option key={v.ID} value={v.ID}>
                  {v.State}
                </option>
              ))}
            </datalist>
            <span className="muted">
              {tr("原预留保持记账，新计划按当前余量计算并独立审批。")}
            </span>
          </label>
        )}
        {mode === "Shadow" && (
          <label>
            {tr("旁路观测集群")}
            <select required name="shadowSource" defaultValue="">
              <option disabled value="">
                {tr("请选择已上报旁路流量的集群")}
              </option>
              {ctx.o.Clusters.filter((v) => v.State === "ACTIVE").map((v) => (
                <option key={v.ID} value={v.ID}>
                  {v.ID}
                </option>
              ))}
            </select>
          </label>
        )}
        <DomainSelect
          key={c.Manifest.Snapshot}
          name="domains"
          rows={Object.keys(c.Graph).sort()}
          initial={[c.Pools[0].ID]}
        />
        <label>
          {tr("预测时长 (s)")}
          <input
            type="number"
            required
            name="horizon"
            defaultValue="300"
            min="1"
            max="3600"
          />
        </label>
        <p className="note">
          {fmt(c.Pools.length)}
          {tr(" 个资源池 · 冻结需求 ")}
          {fmt(c.Demand)}
          {tr(" RPS · 版本")} {c.Manifest.Revision}
          {tr("。仅 Guarded 候选可进入分权审批。")}
        </p>
        {error}
        <footer>
          <button onClick={close} type="button">
            {tr("取消")}
          </button>
          <button
            disabled={
              busy || (mode === "Guarded" && !guarded) || (atomic && !canAtomic)
            }
            className="primary"
          >
            {tr("提交评估")}
          </button>
        </footer>
      </form>
    </Sheet>
  );
}

function Details({
  ctx,
  p,
  close,
}: {
  ctx: Context;
  p: Summary;
  close: () => void;
}) {
  const [info, set] = useState<{
    d: Decision;
    digest: string;
    version: number;
    state: string;
    proof?: PlanEvidence;
    incomplete: boolean;
    evidenceError?: string;
    audit: Record<string, unknown>[];
    auditError?: string;
  }>();
  const { busy, error, run } = useAction(),
    [confirm, ask] = useState("");
  const role = ctx.o.User.Role;
  useEffect(() => {
    if (p.State === "PENDING") return;
    let current = true;
    run(async () => {
      const { data: d, headers } = await request<Decision>(
        "decisions/" + p.RequestID,
      );
      const digest = headers.get("Plan-Digest"),
        state = headers.get("Plan-State");
      if (
        !digest ||
        !state ||
        !isDigest(digest) ||
        !isDigest(d.proof) ||
        d.planId !== p.ID ||
        d.requestId !== p.RequestID ||
        d.mode !== p.Mode ||
        d.scope !== ctx.o.User.Scope
      )
        throw new Error(tr("返回的计划与当前请求不一致，请刷新。"));
      let proof: PlanEvidence | undefined, evidenceError: string | undefined;
      let incomplete = true;
      try {
        proof = (await request<PlanEvidence>("evidence/" + d.proof)).data;
        incomplete =
          !proof ||
          ((d.atomicDigest !== undefined || proof.AtomicShards !== undefined) &&
            !(await completeManifest(d, proof, digest)));
      } catch (e) {
        evidenceError = e instanceof Error ? e.message : tr("无法读取评估证据");
      }
      const audit: Record<string, unknown>[] = [];
      let auditError: string | undefined;
      if (["sre", "operator", "auditor"].includes(role)) {
        try {
          while (current && audit.length < p.Version) {
            const after = audit.length ? "?after=" + audit.length : "";
            const rows = (
              await request<Record<string, unknown>[]>(
                "plans/" + p.ID + "/audit" + after,
              )
            ).data;
            if (!rows.length) throw new Error(tr("审计记录不完整"));
            audit.push(...rows.slice(0, p.Version - audit.length));
          }
        } catch (e) {
          auditError =
            tr("审计记录不可用 · ") +
            (e instanceof Error ? e.message : tr("读取失败"));
        }
      }
      if (current)
        set({
          d,
          digest,
          state,
          version: Number(headers.get("etag")?.replaceAll('"', "")),
          proof,
          incomplete,
          evidenceError,
          audit,
          auditError,
        });
    });
    return () => {
      current = false;
    };
  }, [p.ID, p.Version, p.State, role]);
  const actions: string[] = [];
  if (
    info &&
    info.d.mode === "Guarded" &&
    info.version === p.Version &&
    info.state === p.State
  ) {
    if (!info.incomplete && info.d.verdict === "CANDIDATE") {
      if (
        role === "approver" &&
        info.state === "PROPOSED" &&
        p.Requester !== ctx.o.User.Subject
      )
        actions.push("APPROVE");
      if (role === "executor" && info.state === "APPROVED")
        actions.push("RESERVE");
      if (role === "executor" && info.state === "RESERVED")
        actions.push("APPLY");
    }
    if (
      ["sre", "executor", "operator"].includes(role) &&
      ["RESERVED", "APPLYING", "VERIFYING", "COMMITTED", "HOLD"].includes(
        info.state,
      )
    )
      actions.push(info.state === "HOLD" ? "COMPENSATE" : "HOLD", "REVOKE");
  }
  return (
    <Sheet title={tr("计划详情")} close={close} wide>
      {p.State === "PENDING" && (
        <Empty>{tr("正在计算容量，完成后自动更新")}</Empty>
      )}
      {error}
      {info && (
        <>
          <div className="between">
            <b>
              {p.Mode} · {fmt(p.Demand)} RPS
            </b>
            <State value={info.state} />
          </div>
          <p className="muted">
            {tr("有效期至 ")}
            {new Date(info.d.validUntil).toLocaleString(locale)}
            {tr(" · 申请人")} {p.Requester}
          </p>
          <code>{info.digest}</code>
          {info.incomplete && (
            <p className="error" role="alert">
              {info.d.atomicDigest !== undefined ||
              info.proof?.AtomicShards !== undefined
                ? tr("缺少完整的分片证据")
                : tr("缺少完整的评估证据")}
              {info.evidenceError && <small> · {info.evidenceError}</small>}
            </p>
          )}
          {p.Mode === "Guarded" &&
            ["sre", "operator", "approver", "auditor", "executor"].includes(
              role,
            ) && (
              <Tickets
                key={p.ID + "/" + info.version}
                id={p.ID}
                atomicDigest={info.d.atomicDigest}
                shards={info.incomplete ? undefined : info.proof?.AtomicShards}
                limits={info.d.steps[0]?.limits}
                charges={info.proof?.Charges}
                state={info.state}
                incomplete={info.incomplete}
                now={ctx.o.Now}
              />
            )}
          {info.proof?.PoolSources && (
            <details>
              <summary>{tr("资源池资格来源")}</summary>
              <PagedList
                rows={Object.entries(info.proof.PoolSources)}
                label={tr("资源池来源")}
                search={([id, source], q) =>
                  (id + " " + source).toLowerCase().includes(q)
                }
              >
                {(rows) =>
                  rows.map(([id, source]) => (
                    <div className="between" key={id}>
                      <span>{id}</span>
                      <span>{source}</span>
                    </div>
                  ))
                }
              </PagedList>
            </details>
          )}
          {info.proof?.Previous && (
            <details open>
              <summary>{tr("原计划与待释放占用")}</summary>
              <pre>{JSON.stringify(info.proof.Previous, null, 2)}</pre>
            </details>
          )}
          {p.Mode === "Shadow" && (
            <details open>
              <summary>{tr("旁路观测依据")}</summary>
              <pre>
                {JSON.stringify(
                  info.proof?.Shadow ?? tr("缺少有效旁路样本"),
                  null,
                  2,
                )}
              </pre>
            </details>
          )}
          {info.d.reasons.map((k) => (
            <p className="note" key={k}>
              {k === "atomic-shards-unavailable" &&
                tr(
                  "无法组成授权组。请核对受管区域、严格观测、入口数量及各入口和整组的路径数。 ",
                )}
              {k}
            </p>
          ))}
          {info.proof?.Optimization && (
            <p className="note">
              {tr("调度目标")} ·{" "}
              {tr(
                (
                  {
                    capacity: "容量优先",
                    cost: "成本优先",
                    latency: "时延优先",
                  } as const
                )[info.proof.Optimization.Objective],
              )}
              {" · "}
              {tr("基线与选定方案")} {info.proof.Optimization.BaselineRPS} →{" "}
              {info.proof.Optimization.SelectedRPS} RPS
              {info.proof.Optimization.MicrosPerSec !== undefined && (
                <>
                  {" "}
                  · {tr("每秒微单位成本")}{" "}
                  {info.proof.Optimization.MicrosPerSec}
                </>
              )}
            </p>
          )}
          {info.proof?.Disposition && (
            <details open>
              <summary>{tr("未分配流量与等价模型")}</summary>
              <p className="note">
                {tr(
                  "限流、延期和中断合计为当前缺口。等价模型流量已计入承接量。延期仅为预测，恢复后需重新评估和审批。",
                )}
              </p>
              <div className="scroll">
                <table>
                  <thead>
                    <tr>
                      <th>{tr("业务类")}</th>
                      <th>{tr("限流 RPS")}</th>
                      <th>{tr("延期 RPS")}</th>
                      <th>{tr("中断 RPS")}</th>
                      <th>{tr("等价模型 RPS")}</th>
                      <th>{tr("重新评估")}</th>
                    </tr>
                  </thead>
                  <tbody>
                    {Object.entries(info.proof.Disposition).map(([name, d]) => (
                      <tr key={name}>
                        <td>{name}</td>
                        <td>{d.LimitedRPS}</td>
                        <td>{d.DeferredRPS}</td>
                        <td>{d.InterruptedRPS}</td>
                        <td>{d.AlternateRPS}</td>
                        <td>
                          {d.ReevaluateSec ? "+" + d.ReevaluateSec + "s" : "—"}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </details>
          )}
          {info.d.steps.map((step) => (
            <div key={step.offsetSec}>
              <h3>
                {step.offsetSec
                  ? tr("条件预测 +") + step.offsetSec + "s"
                  : tr("第一步")}{" "}
                {tr("· 未分配 ")}
                {step.unassignedRps} RPS
              </h3>
              <PagedList
                rows={step.limits}
                label={
                  step.offsetSec
                    ? tr("预测路径 +") + step.offsetSec + "s"
                    : tr("第一步路径")
                }
                search={(l, q) => routeName(l).includes(q)}
              >
                {(rows) => (
                  <div className="scroll">
                    <table>
                      <thead>
                        <tr>
                          {info.d.atomicDigest && <th>{tr("入口")}</th>}
                          <th>{tr("资源池")}</th>
                          <th>{tr("业务类")}</th>
                          <th>{tr("新增 RPS")}</th>
                          <th>{tr("并发")}</th>
                          <th>{tr("重试")}</th>
                        </tr>
                      </thead>
                      <tbody>
                        {rows.map((l, i) => (
                          <tr key={i}>
                            {info.d.atomicDigest && <td>{l.ingress}</td>}
                            <td>{l.pool}</td>
                            <td>{l.trafficClass}</td>
                            <td>{l.incrementRps}</td>
                            <td>{l.maxInFlight}</td>
                            <td>{l.retryRps}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </PagedList>
            </div>
          ))}
          <button onClick={() => saveJSON(info, p.ID)}>
            <FileJson />
            {tr("导出证据")}
          </button>
          {info.auditError && (
            <p className="error" role="alert">
              {info.auditError}
            </p>
          )}
          <PagedList
            label={tr("审计记录")}
            rows={info.audit}
            search={(a, q) =>
              [a.Action, a.Actor, a.State, a.Operation]
                .join(" ")
                .toLowerCase()
                .includes(q)
            }
          >
            {(rows) => (
              <div className="history">
                {rows.map((a, i) => (
                  <div className="between" key={i}>
                    <b>{String(a.Action)}</b>
                    <span>{String(a.Actor)}</span>
                    <small>{when(Number(a.Time))}</small>
                  </div>
                ))}
              </div>
            )}
          </PagedList>
          <footer>
            {actions.map((a) => (
              <button key={a} onClick={() => ask(a)}>
                {actionText[a]}
              </button>
            ))}
          </footer>
          {actions.includes(confirm) && (
            <div className="note">
              <p>
                {tr("确认{action}当前计划？").replace(
                  "{action}",
                  actionText[confirm],
                )}
                {info.d.atomicDigest
                  ? tr("此操作将变更整组分片的授权状态。")
                  : tr("此操作将变更授权状态。")}
              </p>
              <button
                className="primary"
                disabled={busy}
                onClick={() =>
                  run(async () => {
                    await request(
                      "plans/" + p.ID + "/transitions",
                      {
                        requestId: uuid(),
                        action: confirm,
                        step: 0,
                        planDigest: info.digest,
                        evidence: info.d.proof,
                      },
                      info.version,
                    );
                    ask("");
                    await ctx.refresh();
                    ctx.notify(tr("已提交操作"));
                  })
                }
              >
                {tr("确认")}
                {actionText[confirm]}
              </button>
            </div>
          )}
        </>
      )}
    </Sheet>
  );
}
export function Plans(ctx: Context) {
  const [selected, pick] = useState(""),
    [add, create] = useState(false),
    [page, setPage] = useState<{ Plans: Summary[]; Next: string }>(),
    [query, setQuery] = useState(""),
    { busy, error, run } = useAction();
  const { o } = ctx,
    rows = page?.Plans ?? o.Plans,
    p =
      o.Plans.find((v) => v.ID === selected) ??
      rows.find((v) => v.ID === selected);
  function search(filters: string, after = "") {
    run(async () => {
      const params = new URLSearchParams(filters);
      params.set("after", after);
      const result = await request<{ Plans: Summary[]; Next: string }>(
        "plans?" + params.toString(),
      );
      pick("");
      setPage(result.data);
      setQuery(filters);
    });
  }
  return (
    <Panel
      title={tr("容量评估与预留")}
      action={
        <div className="between">
          <Capacity {...ctx} />
          <Topology {...ctx} />
          {["sre", "automation"].includes(o.User.Role) ||
          o.Environment === "lab" ? (
            <button
              className="primary"
              disabled={!o.Catalog}
              onClick={() => create(true)}
            >
              <Plus />
              {tr("新建容量评估")}
            </button>
          ) : null}
        </div>
      }
    >
      <form
        className="between"
        onSubmit={(e) => {
          e.preventDefault();
          const data = new FormData(e.currentTarget);
          search(
            new URLSearchParams({
              id: String(data.get("id")).trim(),
              state: String(data.get("state")),
            }).toString(),
          );
        }}
      >
        <input
          name="id"
          aria-label={tr("完整计划 ID")}
          placeholder={tr("完整计划 ID")}
        />
        <select name="state" aria-label={tr("计划状态")}>
          <option value="">{tr("全部状态")}</option>
          {[
            "PENDING",
            "PROPOSED",
            "APPROVED",
            "RESERVED",
            "APPLYING",
            "VERIFYING",
            "COMMITTED",
            "HOLD",
            "COMPENSATING",
            "REVOKED",
            "EXPIRED",
            "BLOCKED",
            "UNKNOWN",
          ].map((k) => (
            <option key={k}>{k}</option>
          ))}
        </select>
        <button disabled={busy}>{tr("查找计划")}</button>
        {page?.Next && (
          <button
            type="button"
            disabled={busy}
            onClick={() => search(query, page.Next)}
          >
            {tr("下一页")}
          </button>
        )}
        <button
          type="reset"
          disabled={busy}
          onClick={() => {
            setPage(undefined);
            pick("");
          }}
        >
          {tr("最近 50 个及全部预留")}
        </button>
      </form>
      {error}
      <div className="scroll">
        <table>
          <thead>
            <tr>
              <th>{tr("计划 ID")}</th>
              <th>{tr("模式")}</th>
              <th>{tr("申请人")}</th>
              <th>{tr("创建时间")}</th>
              <th>{tr("迁入需求")}</th>
              <th>{tr("状态")}</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((v) => (
              <tr key={v.ID} onClick={() => pick(v.ID)}>
                <td>
                  <button className="link">{v.ID.slice(0, 12)}</button>
                </td>
                <td>{v.Mode}</td>
                <td>{v.Requester}</td>
                <td>{when(v.Created)}</td>
                <td>{v.Demand} RPS</td>
                <td>
                  <State value={v.State} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {!rows.length && (
        <Empty>
          {page
            ? tr("本页无匹配计划")
            : o.Catalog
              ? tr("尚无评估记录")
              : tr("等待发布输入快照")}
        </Empty>
      )}
      {p && (
        <Details
          key={[p.ID, p.Version, p.State, o.User.Role, o.User.Subject].join(
            "/",
          )}
          ctx={ctx}
          p={p}
          close={() => pick("")}
        />
      )}
      {add && o.Catalog && (
        <Create
          key={[
            o.Catalog.Manifest.Snapshot,
            o.Catalog.Manifest.Policy,
            o.Catalog.Manifest.Calibration,
          ].join("/")}
          ctx={ctx}
          close={() => create(false)}
        />
      )}
    </Panel>
  );
}
