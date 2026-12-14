import { tr, localizedLabels } from "../i18n";
import { useState } from "react";
import { Summary, fmt, request } from "../api";
import { Panel, useAction } from "../ui";
import { Rows, ratio } from "./shared";

export type Candidate = {
  RequestID: string;
  PlanID: string;
  Digest: string;
  Snapshot: string;
  Failed: string[];
  Classes: string[];
  Domains: string[];
  Pools: string[];
};

export function CandidatePicker({
  plans,
  value,
  choose,
  pending,
  setPending,
}: {
  plans: Summary[];
  value?: Candidate;
  choose: (v?: Candidate) => void;
  pending: string;
  setPending: (v: string) => void;
}) {
  const { run, busy, error } = useAction();
  return (
    <details className="insFields">
      <summary>
        {tr("绑定候选计划回放")}
        {value ? " · " + value.PlanID.slice(0, 12) : ""}
      </summary>
      <div className="formGrid">
        <label>
          {tr("计划请求 ID")}
          <input
            list="candidate-options"
            value={pending}
            disabled={busy}
            placeholder={tr("输入或选取原评估请求 ID")}
            onChange={(e) => {
              setPending(e.target.value.trim());
              choose(undefined);
            }}
          />
          <datalist id="candidate-options">
            {plans
              .filter(
                (p) => !["PENDING", "UNKNOWN", "BLOCKED"].includes(p.State),
              )
              .map((p) => (
                <option key={p.ID} value={p.RequestID}>
                  {p.Mode} · {p.ID.slice(0, 12)}
                </option>
              ))}
          </datalist>
        </label>
        <div className="flex wrap">
          <button
            type="button"
            disabled={busy || !/^[a-z0-9][a-z0-9-]{0,62}$/.test(pending)}
            onClick={() =>
              run(async () => {
                const { data } = await request<Candidate>(
                  "insights/candidates/" + pending,
                );
                if (data.RequestID !== pending || !data.Classes.length)
                  throw Error(tr("该计划没有可回放的业务类"));
                choose(data);
              })
            }
          >
            {tr("读取候选")}
          </button>
          {pending && (
            <button
              type="button"
              disabled={busy}
              onClick={() => {
                setPending("");
                choose(undefined);
              }}
            >
              {tr("取消绑定")}
            </button>
          )}
        </div>
        {value && (
          <>
            <label>
              {tr("传播时延（ms）")}
              <input
                name="PropagationMS"
                type="number"
                required
                min="0"
                max="60000"
                defaultValue="100"
              />
            </label>
            <label>
              {tr("排空确认时延（ms）")}
              <input
                name="DrainMS"
                type="number"
                required
                min="0"
                max="60000"
                defaultValue="100"
              />
            </label>
          </>
        )}
      </div>
      {error}
      {value && (
        <>
          <p>
            {tr("已锁定计划 ")}
            {value.PlanID}
            {tr(
              "。按原始快照的每个情景分别运行最少在途、全冷和候选限额。可上传其他业务类与受保护请求的同步轨迹。",
            )}
          </p>
          <small>{tr("决策摘要")}</small>
          <code>{value.Digest}</code>
        </>
      )}
    </details>
  );
}

type Result = {
  Logical: number;
  Delivered: number;
  Good: number;
  Retries: number;
  Rejected: number;
  Timeout: number;
  Interrupted: number;
  Cancelled: number;
};
type Stage = {
  Delivered?: number;
  OffsetMS: number;
  StartMS: number;
  LastReleaseMS: number;
  Attempts: number;
  Retries: number;
  UnassignedRPS: number;
  Charges: Record<string, number>;
  Routes: {
    Limit: {
      ingress: string;
      trafficClass: string;
      pool: string;
      incrementRps: number;
      retryRps: number;
      maxInFlight: number;
    };
    Starts: number;
    Retries: number;
    PeakInFlight: number;
  }[];
};
export type Validation = {
  Scenario: string;
  State: string;
  Gaps: string[];
  Candidate: Result;
  Baseline: Result;
  Cold: Result;
  First: {
    Sequence: number;
    AtMS: number;
    ArrivalMS: number;
    Pool: string;
    Reason: string;
    Resource: string;
    Actual: number;
    Limit: number;
  } | null;
  Stages: Stage[];
};
const labels: Record<string, string> = localizedLabels({
  OBSERVED: "轨迹内未见违规",
  UNKNOWN: "证据不足",
  VIOLATION: "发现反例",
  "expired-plan": "超过计划有效期",
  "stage-unobserved": "部分阶段无接收",
  "other-traffic-classes": "其余业务类未回放",
  "insufficient-samples": "样本不足",
  "calibration-unverified": "校准未验证",
  ttft: "首 Token 时延（ms）",
  tpot: "逐 Token 时延（ms）",
  interrupted: "流中断前生成量",
  "resource-budget": "资源需求",
  deadline: "截止时间（ms）",
  "retry-limit": "重试次数",
});
export function Evidence({
  items,
  plan,
}: {
  items: Validation[];
  plan: string;
}) {
  const [index, pick] = useState(0);
  const selected = items[index] ?? items[0];
  const first = selected.First;
  return (
    <Panel
      title={tr("候选计划验证")}
      action={<small>{tr("同轨迹对比 · 仅用于离线复核")}</small>}
    >
      <div className="insPad">
        <p>
          {tr("计划 ")}
          {plan}
          {tr(" · 每个情景独立重建共享资源。后续阶段为条件预测。")}
        </p>
      </div>
      <Rows
        headers={[
          tr("情景"),
          tr("结论"),
          tr("原策略达标率"),
          tr("全冷达标率"),
          tr("候选达标率"),
          tr("重试"),
          tr("缺口"),
        ]}
      >
        {items.map((v, i) => (
          <tr key={v.Scenario} data-selected={selected === v}>
            <td>
              <button className="link" onClick={() => pick(i)}>
                {v.Scenario}
              </button>
            </td>
            <td>{labels[v.State]}</td>
            {[v.Baseline, v.Cold, v.Candidate].map((run, n) => (
              <td key={n}>{ratio(run.Good, run.Logical)}</td>
            ))}
            <td>{v.Candidate.Retries}</td>
            <td>{v.Gaps.map((k) => labels[k] ?? k).join(tr("、")) || "—"}</td>
          </tr>
        ))}
      </Rows>
      <div className="insPad">
        <p>
          <b>
            {selected.Scenario}
            {tr(" · 阶段明细")}
          </b>
        </p>
        {first && (
          <p className="warning">
            {tr("首个反例 · 第 ")}
            {first.Sequence}
            {tr(" 个请求在 ")}
            {fmt(first.ArrivalMS)}
            {tr(" ms 到达，")}
            {fmt(first.AtMS)}
            {tr(" ms 记录异常。")}
            {first.Pool} {first.Resource} {labels[first.Reason] ?? first.Reason}
            {tr("，实际 ")}
            {fmt(first.Actual)}
            {tr("，约束 ")}
            {fmt(first.Limit)}
            {tr("。")}
          </p>
        )}
        {selected.Stages.map((s) => (
          <details className="insFields" key={s.OffsetMS}>
            <summary>
              {fmt(s.OffsetMS)} ms ·{" "}
              {s.Attempts
                ? tr("实际启用 ") + fmt(s.StartMS) + " ms"
                : tr("无接收")}{" "}
              · {s.Attempts}
              {tr(" 次执行 · ")}
              {s.Delivered ?? 0}
              {tr(" 次交付 · 未分配")} {s.UnassignedRPS} RPS
            </summary>
            <Rows
              headers={[
                tr("入口 / 资源池"),
                tr("首试 / 重试限额（RPS）"),
                tr("首试 / 重试次数"),
                tr("峰值在途 / 上限"),
              ]}
            >
              {s.Routes.map((r) => (
                <tr key={r.Limit.pool + "/" + r.Limit.trafficClass}>
                  <td>
                    {r.Limit.ingress} / {r.Limit.pool} / {r.Limit.trafficClass}
                  </td>
                  <td>
                    {r.Limit.incrementRps} / {r.Limit.retryRps}
                  </td>
                  <td>
                    {r.Starts} / {r.Retries}
                  </td>
                  <td>
                    {r.PeakInFlight} / {r.Limit.maxInFlight}
                  </td>
                </tr>
              ))}
            </Rows>
            <p>
              {tr("最后释放 ")}
              {s.LastReleaseMS ? fmt(s.LastReleaseMS) + " ms" : "—"}
              {tr(" · 回放业务类共享预算")}
            </p>
            <code>
              {Object.entries(s.Charges)
                .map(([k, n]) => k + " " + fmt(n))
                .join(" · ")}
            </code>
          </details>
        ))}
      </div>
    </Panel>
  );
}
