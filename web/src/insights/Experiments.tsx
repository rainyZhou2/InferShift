import { useEffect, useState } from "react";
import { Plus } from "lucide-react";
import { Context, Metrics, fmt, request, uuid, when } from "../api";
import { Empty, Panel, useAction } from "../ui";
import { Create, strategies, workloads } from "./Create";
import { Evidence, Validation } from "./Candidate";
import { DownloadJSON, Rows, Timeline, ratio, useInsight } from "./shared";

import { CalibrationRelease, Release } from "./Release";

type Job = {
  Releases?: Release[];
  ReportHash?: string;
  Review?: { Candidate?: string; Actor: string; Action: string; At: number };
  ID: string;
  Failure: string;
  Workload: string;
  State: string;
  Requester: string;
  Created: number;
  Version: number;
  Attempt: number;
  Completed: number;
  Total: number;
  Code: string;
};
type Fit = {
  Status?: string;
  Source: string;
  TrainingFrom: number;
  TrainingTo: number;
  HoldoutFrom: number;
  HoldoutTo: number;
  SafeRPS: number;
  ValidUntil: number;
  DataHash: string;
  DeploymentHash: string;
  HardwareHash: string;
  Key: string;
  Training: number;
  Holdout: number;
  TTFTMS: number;
  TPOTMS: number;
  MaxRPS: number;
  TTFTErrorMS: number;
  TPOTErrorMS: number;
  RPSError: number;
};
type Detail = Job & {
  Input: {
    Candidate?: { PlanID: string };
    Seed: number;
    Seconds: number;
    FailureSec: number;
    DownSec: number;
    Class: string;
    MaxBatch: number;
    BatchTokens: number;
  };
  Report: {
    State?: string;
    Reason?: string;
    TraceHash: string;
    Version: string;
    Runs: (Metrics & {
      Strategy: string;
      HandoffBytes?: number;
      Evictions?: number;
      MediaTokens?: number;
      CollectiveBytes?: number;
      Handoffs?: number;
      Groups?: Record<
        string,
        {
          Logical: number;
          Delivered: number;
          Good: number;
          LowPPM: number;
          HighPPM: number;
        }
      >;
    })[];
    Validation?: Validation[];
    Fits: Fit[];
  } | null;
};
const states: Record<string, string> = {
  QUEUED: "排队中",
  RUNNING: "计算中",
  CANCELLED: "已取消",
  FAILED: "失败",
  SUCCEEDED: "已完成",
};
const active = (j: Job) => j.State === "QUEUED" || j.State === "RUNNING";

const strategyLabel = (k: string) =>
  k === "candidate" ? "候选限额" : strategies[k];

function CalibrationReview({
  job,
  user,
  reload,
}: {
  job: Detail;
  user: Context["o"]["User"];
  reload: () => void;
}) {
  const { run, busy, error } = useAction();
  const [keys] = useState(() => ({ APPROVE: uuid(), REJECT: uuid() }));
  const eligible = job.Report?.Fits.every(
    (f) => f.Status === "VALIDATED" && f.SafeRPS > 0,
  );
  const review = (Action: keyof typeof keys) =>
    run(async () => {
      await request(
        "insights/jobs/" + job.ID + "/review",
        {
          RequestID: keys[Action],
          Action,
          ReportHash: job.ReportHash,
          Version: job.Version,
        },
        job.Version,
      );
      reload();
    });
  return (
    <div className="insPad">
      {job.Report?.Fits.map(
        (f) =>
          f.Status && (
            <details className="insFields" key={f.Key}>
              <summary>
                {f.Key} ·{" "}
                {f.Status === "VALIDATED"
                  ? "留出检验通过"
                  : f.Status === "DRIFT"
                    ? "误差超限"
                    : "来源或硬件不全"}{" "}
                · {f.SafeRPS ? fmt(f.SafeRPS) + " RPS" : "无推荐上限"}
              </summary>
              <p>
                来源 {f.Source || "未提供"} · 有效至 {when(f.ValidUntil)}
              </p>
              <p>
                训练 {when(f.TrainingFrom)} 至 {when(f.TrainingTo)} · 留出{" "}
                {when(f.HoldoutFrom)} 至 {when(f.HoldoutTo)}
              </p>
              <small>数据 / 部署 / 硬件摘要</small>
              <code>{f.DataHash}</code>
              <code>{f.DeploymentHash}</code>
              <code>{f.HardwareHash || "未提供"}</code>
            </details>
          ),
      )}
      <p className="note">复核通过后生成待发布版本。发布需由操作员单独确认。</p>
      {job.Review ? (
        <p>
          {job.Review.Actor} · {when(job.Review.At)} ·{" "}
          {job.Review.Action === "APPROVE" ? "复核通过" : "已驳回"}
        </p>
      ) : job.ReportHash &&
        user.Subject !== job.Requester &&
        ["operator", "sre"].includes(user.Role) ? (
        <div className="flex wrap">
          <button disabled={busy} onClick={() => review("REJECT")}>
            驳回校准
          </button>
          <button
            disabled={!eligible || busy}
            onClick={() => review("APPROVE")}
          >
            通过校准复核
          </button>
        </div>
      ) : (
        <small>待独立复核</small>
      )}
      <CalibrationRelease
        job={job}
        operator={user.Role === "operator"}
        reload={reload}
      />
      {error}
    </div>
  );
}

function Report({
  job,
  user,
  reload,
}: {
  job: Detail;
  user: Context["o"]["User"];
  reload: () => void;
}) {
  const [field, set] = useState<"Queue" | "Running" | "Completed">("Completed");
  const r = job.Report;
  if (!r) return null;
  if (r.Reason === "partition-unavailable")
    return (
      <Empty>
        缺少分区份额证据，无法计算可用容量。请绑定包含份额的候选计划。
      </Empty>
    );
  const input = job.Input;
  const end = Math.max(...r.Runs.map((v) => v.Series.length));
  const lines = r.Runs.map((v) => ({
    label: strategyLabel(v.Strategy),
    values: v.Series.map((p) => p[field]),
  }));
  return (
    <>
      {r.State === "UNKNOWN" && (
        <p className="warning">证据不足，部分策略没有有效完成样本。</p>
      )}
      {r.Validation?.length && input.Candidate && (
        <Evidence items={r.Validation} plan={input.Candidate.PlanID} />
      )}
      <Panel
        title="策略对比"
        action={
          <DownloadJSON
            data={job}
            name={"experiment-" + job.ID}
            title="导出实验"
          />
        }
      >
        <div className="insPad">
          <small>
            {input.Class} · {input.Seconds} 秒 · Seed {input.Seed} · 批量上限{" "}
            {input.MaxBatch} · 每步 {fmt(input.BatchTokens)} Token · 主故障{" "}
            {job.Failure} 在 {input.FailureSec}–
            {input.FailureSec + input.DownSec} 秒
          </small>
        </div>
        <Rows
          headers={[
            "策略",
            "交付 / 请求",
            "联合达标率",
            "TTFT P99",
            "TPOT P99",
            "中断",
            "重试",
            "排队峰值",
            "KV 峰值 (MiB)",
            "复用 Token",
            "交接次数 / MiB",
          ]}
        >
          {r.Runs.map((v) => (
            <tr key={v.Strategy}>
              <td>{strategyLabel(v.Strategy)}</td>
              <td>
                {fmt(v.Delivered)} / {fmt(v.Logical)}
              </td>
              <td>{ratio(v.Good, v.Logical)}</td>
              <td>{v.TTFT99 ? fmt(v.TTFT99) + " ms" : "—"}</td>
              <td>{v.TPOT99 ? fmt(v.TPOT99) + " ms" : "—"}</td>
              <td>{fmt(v.Interrupted)}</td>
              <td>{fmt(v.Retries)}</td>
              <td>{fmt(v.PeakQueue)}</td>
              <td>{fmt(v.PeakKV / 1048576)}</td>
              <td>{fmt(v.ReusedTokens)}</td>
              <td>
                {v.HandoffBytes
                  ? fmt(v.Handoffs ?? 0) + " / " + fmt(v.HandoffBytes / 1048576)
                  : "—"}
              </td>
            </tr>
          ))}
        </Rows>
        {r.Version === "surface-10ms-v1" && (
          <Rows
            headers={[
              "性能曲面",
              "缓存驱逐次数",
              "媒体 Token",
              "集合通信 (MiB)",
            ]}
          >
            {r.Runs.map((v) => (
              <tr key={v.Strategy}>
                <td>{strategyLabel(v.Strategy)}</td>
                <td>{fmt(v.Evictions ?? 0)}</td>
                <td>{fmt(v.MediaTokens ?? 0)}</td>
                <td>{fmt((v.CollectiveBytes ?? 0) / 1048576)}</td>
              </tr>
            ))}
          </Rows>
        )}
        {r.Runs.some((v) => v.Groups) && (
          <>
            <div className="insPad">
              <b>分组覆盖</b>
              <p className="note">
                区间描述当前轨迹的达标比例及样本量影响，不能代替现场验收。
              </p>
            </div>
            <Rows
              headers={[
                "策略",
                "请求组",
                "交付 / 请求",
                "联合达标率",
                "Wilson 95% 区间",
              ]}
            >
              {r.Runs.flatMap((v) =>
                Object.entries(v.Groups ?? {}).map(([name, g]) => (
                  <tr key={v.Strategy + ":" + name}>
                    <td>{strategyLabel(v.Strategy)}</td>
                    <td>{name}</td>
                    <td>
                      {fmt(g.Delivered)} / {fmt(g.Logical)}
                    </td>
                    <td>{ratio(g.Good, g.Logical)}</td>
                    <td>
                      {ratio(g.LowPPM, 1000000)} – {ratio(g.HighPPM, 1000000)}
                    </td>
                  </tr>
                )),
              )}
            </Rows>
          </>
        )}
        <div className="tabs">
          {(
            [
              ["Completed", "每秒完成"],
              ["Queue", "排队请求"],
              ["Running", "在途执行"],
            ] as const
          ).map(([k, label]) => (
            <button
              key={k}
              className={field === k ? "selected" : ""}
              onClick={() => set(k)}
            >
              {label}
            </button>
          ))}
        </div>
        <Timeline
          lines={lines}
          times={Array.from({ length: end }, (_, i) => i)}
          format={(v) => v + " s"}
          band={[input.FailureSec, input.FailureSec + input.DownSec]}
        />
        <div className="insPad">
          <small>轨迹摘要 · {r.Version}</small>
          <code>{r.TraceHash}</code>
          {r.Validation?.length && (
            <small>曲线与策略表对应首个情景 {r.Validation[0].Scenario}</small>
          )}
        </div>
      </Panel>
      {r.Fits.length > 0 && (
        <Panel title="实测校准" action={<small>留出集最大绝对误差</small>}>
          <Rows
            headers={[
              "标定键",
              "训练 / 留出",
              "修正 TTFT",
              "修正 TPOT",
              "修正 RPS",
              "TTFT 误差",
              "TPOT 误差",
              "RPS 误差",
            ]}
          >
            {r.Fits.map((v) => (
              <tr key={v.Key}>
                <td>{v.Key}</td>
                <td>
                  {v.Training} / {v.Holdout}
                </td>
                <td>{v.TTFTMS} ms</td>
                <td>{v.TPOTMS} ms</td>
                <td>{v.MaxRPS}</td>
                <td>{v.TTFTErrorMS} ms</td>
                <td>{v.TPOTErrorMS} ms</td>
                <td>{v.RPSError}</td>
              </tr>
            ))}
          </Rows>
          <CalibrationReview job={job} user={user} reload={reload} />
        </Panel>
      )}
    </>
  );
}

export function Experiments({ o, notify }: Context) {
  const [show, set] = useState(false),
    [selected, pick] = useState("");
  const [pulse, tick] = useState(0);
  const {
    value: jobs,
    status,
    reload,
  } = useInsight<Job[]>(o, "jobs", o.Now + ":" + pulse);
  const current = jobs?.find((j) => j.ID === selected) ?? jobs?.[0];
  const { value: detail, status: detailStatus } = useInsight<Detail>(
    o,
    current?.State === "SUCCEEDED" ? "jobs/" + current.ID : "",
    current?.Version,
  );
  const { run, busy, error } = useAction();
  const canRun = ["sre", "operator", "automation"].includes(o.User.Role);
  const running = jobs?.some(active);
  useEffect(() => {
    if (!running) return;
    const id = window.setInterval(() => tick((n) => n + 1), 1800);
    return () => clearInterval(id);
  }, [running]);
  return (
    <div className="insight">
      <Panel
        title="实验队列"
        action={
          <div className="flex wrap">
            <small>最近 50 项</small>
            {canRun && (
              <button
                className="primary"
                onClick={() => set(true)}
                disabled={!o.Catalog}
              >
                <Plus />
                新建实验
              </button>
            )}
          </div>
        }
      >
        {status}
        {jobs &&
          (jobs.length ? (
            <div className="insTable">
              <Rows
                headers={[
                  "实验",
                  "到达模式",
                  "故障域",
                  "状态",
                  "策略进度",
                  "尝试",
                  "提交人",
                  "提交时间",
                  "操作",
                ]}
              >
                {jobs.map((j) => (
                  <tr key={j.ID} data-selected={current?.ID === j.ID}>
                    <td>
                      <button
                        className="link"
                        title={j.ID}
                        onClick={() => pick(j.ID)}
                      >
                        {j.ID.slice(0, 12)}
                      </button>
                    </td>
                    <td>{workloads[j.Workload]}</td>
                    <td>{j.Failure}</td>
                    <td>
                      <span
                        className={
                          "chip " +
                          (j.State === "SUCCEEDED" ? "ACTIVE" : j.State)
                        }
                      >
                        <i />
                        {states[j.State]}
                      </span>
                    </td>
                    <td>
                      <div className="flex">
                        <progress
                          aria-label="策略进度"
                          value={j.Completed}
                          max={j.Total}
                        />
                        {j.Completed} / {j.Total}
                      </div>
                    </td>
                    <td>{j.Attempt}</td>
                    <td>{j.Requester}</td>
                    <td>{when(j.Created)}</td>
                    <td>
                      {active(j) &&
                      canRun &&
                      (j.Requester === o.User.Subject ||
                        o.User.Role !== "automation") ? (
                        <button
                          disabled={busy}
                          onClick={() =>
                            run(async () => {
                              await request(
                                "insights/jobs/" + j.ID + "/cancel",
                                { RequestID: uuid(), Version: j.Version },
                                j.Version,
                              );
                              notify("实验已取消");
                              reload();
                            })
                          }
                        >
                          取消实验
                        </button>
                      ) : (
                        <button className="link" onClick={() => pick(j.ID)}>
                          查看
                        </button>
                      )}
                    </td>
                  </tr>
                ))}
              </Rows>
            </div>
          ) : (
            <Empty>
              {o.Catalog
                ? "创建离线实验，用同一到达轨迹比较多种策略。"
                : "请先发布带标定的快照。"}
            </Empty>
          ))}
        {error}
      </Panel>
      {current &&
        (active(current) ||
          current.State === "FAILED" ||
          current.State === "CANCELLED") && (
          <Panel title={states[current.State]}>
            <div className="insPad">
              {active(current) ? (
                <p>
                  第 {current.Attempt} 次尝试 · 已完成 {current.Completed} /{" "}
                  {current.Total} 种策略，结果将自动更新。
                </p>
              ) : (
                <p>
                  {current.Code
                    ? "计算停止 · " + current.Code
                    : "已停止计算，未发布报告。"}
                </p>
              )}
            </div>
          </Panel>
        )}
      {detailStatus}
      {detail && (
        <Report job={detail} key={detail.ID} user={o.User} reload={reload} />
      )}
      {show && o.Catalog && (
        <Create
          catalog={o.Catalog}
          plans={o.Plans}
          close={() => set(false)}
          done={(id) => {
            set(false);
            pick(id);
            reload();
            notify("实验已排队");
          }}
        />
      )}
    </div>
  );
}
