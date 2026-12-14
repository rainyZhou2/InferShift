import { useState } from "react";
import {
  alarms,
  Context,
  fresh,
  latest,
  saveJSON,
  request,
  stateText,
  when,
} from "../api";
import { useResource } from "../useResource";
import { Panel, Empty, Sheet, useAction } from "../ui";

type PlanCheck = {
  ID: string;
  State: string;
  AgeSec: number;
  ReadbackSec: number;
  Window: string;
  Routes: number;
  Covered: number;
  Regional: boolean;
  Serving: boolean;
};
type Readiness = {
  At: number;
  Plans: PlanCheck[];
  Next: string;
  JobsReady: boolean;
  Jobs: { Queue: string; Workers: number }[];
};
const queueNames: Record<string, string> = {
  plan: "规划",
  flow: "流程",
  schedule: "触发",
  stop: "收紧",
  deliver: "下发",
  watch: "监测",
};
type History = {
  Runs: {
    ID: string;
    Recipe: { Name: string };
    State: string;
    Evidence?: {
      RequestID: string;
      Kind: string;
      Result: string;
      Plan: string;
    }[];
  }[];
  Next: string;
};
function WorkflowHistory({ id, close }: { id: string; close: () => void }) {
  const [after, next] = useState("");
  const { data, error } = useResource<History>(
    "workflows?plan=" +
      encodeURIComponent(id) +
      "&after=" +
      encodeURIComponent(after),
  );
  const task = useAction();
  return (
    <Sheet title="关联工作流" close={close}>
      <div className="opsStack">
        <small>计划 {id}</small>
        {error && <p className="error">{error}</p>}
        {data?.Runs.map((run) => (
          <section key={run.ID}>
            <b>
              {run.Recipe.Name} · {stateText[run.State] || run.State}
            </b>
            <small>{run.ID}</small>
            {run.Evidence?.filter((step) => step.Plan === id).map((step) => (
              <div className="between" key={step.RequestID}>
                <span>
                  {step.Kind} · {step.Result}
                </span>
                <button
                  disabled={task.busy}
                  onClick={() =>
                    task.run(async () => {
                      const result = await request(
                        "workflows/" + run.ID + "/steps/" + step.RequestID,
                      );
                      saveJSON(result.data, "step-" + step.RequestID);
                    })
                  }
                >
                  导出步骤证据
                </button>
              </div>
            ))}
          </section>
        ))}
        {data && !data.Runs.length && <Empty>本页没有关联的处置记录</Empty>}
        {task.error}
        <div className="flex">
          {after && <button onClick={() => next("")}>最新记录</button>}
          {data?.Next && (
            <button onClick={() => next(data.Next)}>更早记录</button>
          )}
        </div>
      </div>
    </Sheet>
  );
}
type Queue = {
  Totals: {
    Pending: number;
    Retrying: number;
    Blocked: number;
    Behind: number;
    Oldest: number;
  };
};
const seconds = (n: number) => (n >= 0 ? n + " 秒" : "未知");
const windows: Record<string, string> = {
  FRESH: "有效",
  STALE: "过期",
  MISSING: "缺失",
  INACTIVE: "未进入观测",
};
export function Checks({ o }: Context) {
  const [after, next] = useState("");
  const [plan, select] = useState("");
  const { data: report, error } = useResource<Readiness>(
    "checks?after=" + after,
    5000,
  );
  const queue = useResource<Queue>("channels", 15000);
  const active = o.Clusters.filter((c) => c.State === "ACTIVE");
  const healthy = active.filter((c) => fresh(c, o) && latest(c)?.Healthy);
  const regions = new Set(healthy.map((c) => c.Region).filter(Boolean));
  const held = o.Plans.filter((p) =>
    ["COMPENSATING", "HOLD"].includes(p.State),
  );
  const totals = queue.data?.Totals;
  const recent = !!report && !error && Math.abs(o.Now - report.At) < 15;
  const unresolved = alarms(o).filter((a) => !a.Resolved).length;
  const validSnapshot =
    !!o.Catalog && o.Now >= o.Catalog.AsOf && o.Now < o.Catalog.Until;
  const checks: [string, boolean, string][] = [
    [
      "进程响应",
      !!report && !error,
      error ||
        (report
          ? "管理 API 最近一次响应 " + when(report.At)
          : "正在连接管理 API"),
    ],
    [
      "服务可读",
      recent,
      recent ? "已读取计划和任务登记" : "当前无法确认数据时效",
    ],
    [
      "任务进度",
      recent && !!report?.JobsReady,
      report?.Jobs?.map(
        (q) => (queueNames[q.Queue] || q.Queue) + " " + q.Workers,
      ).join(" · ") || "缺少有效的任务登记",
    ],
    [
      "业务接流",
      recent && !!report?.Plans.length && report.Plans.every((p) => p.Serving),
      !recent
        ? "尚未取得有效期内的接流核验结果"
        : report?.Plans.length
          ? "本页已核实 " +
            report.Plans.filter((p) => p.Serving).length +
            " / " +
            report.Plans.length +
            " 个占用计划"
          : "没有可核验的占用计划",
    ],
    [
      "输入快照",
      validSnapshot,
      !o.Catalog
        ? "当前项目未发布快照"
        : validSnapshot
          ? "当前快照与标定在有效期内"
          : "快照或标定已过期，或快照时间晚于控制面时钟",
    ],
    [
      "区域观测",
      regions.size >= 3 && healthy.length === active.length,
      "健康集群 " +
        healthy.length +
        " / " +
        active.length +
        "，覆盖 " +
        regions.size +
        " 个地域，要求至少三个不同地域",
    ],
    [
      "告警处置",
      !!active.length && !unresolved,
      unresolved
        ? "仍有 " + unresolved + " 条告警未恢复"
        : active.length
          ? "当前没有未恢复的告警"
          : "当前没有已启用的集群",
    ],
    [
      "执行配置",
      !!o.Catalog?.Guarded,
      o.Catalog?.Guarded
        ? "控制面与策略均开启 Guarded"
        : "未确认控制面与策略同时开启 Guarded",
    ],
    [
      "冻结与回收",
      held.length === 0,
      "仍在冻结 " +
        held.filter((p) => p.State === "HOLD").length +
        " 项，回收中 " +
        held.filter((p) => p.State === "COMPENSATING").length +
        " 项",
    ],
    [
      "通知积压",
      !!totals &&
        !queue.error &&
        !totals.Blocked &&
        !totals.Pending &&
        !totals.Retrying,
      queue.error ||
        (!totals
          ? "正在查询队列"
          : "待投递 " +
            totals.Pending +
            " · 重试 " +
            totals.Retrying +
            " · 阻塞 " +
            totals.Blocked +
            " · 排队 " +
            totals.Behind +
            (totals.Oldest ? " · 最早 " + when(totals.Oldest) : "")),
    ],
  ];
  return (
    <>
      <Panel
        title="运行条件自检"
        action={
          <button
            onClick={() =>
              saveJSON(
                {
                  at: o.Now,
                  environment: o.Environment,
                  checks,
                  report,
                  error,
                },
                "readiness",
              )
            }
          >
            导出本页检查
          </button>
        }
      >
        <div className="checklist">
          {checks.map(([name, ok, detail]) => (
            <div key={name} className="between">
              <div>
                <b>{name}</b>
                <small>{detail}</small>
              </div>
              <span className={ok ? "up" : "warning"}>
                {ok ? "满足" : "未满足"}
              </span>
            </div>
          ))}
          <p className="note">
            任务数仅计入登记有效且近期有扫描进度的副本。单副本扫描进度由 /workz
            探针检查。接流状态仅针对本页，需逐页核对。现场
            GPU、故障演练和压力测试仍需独立验收。
          </p>
        </div>
      </Panel>
      <Panel
        title="占用计划核验"
        action={
          <div className="flex">
            {after && <button onClick={() => next("")}>首页</button>}
            {report?.Next && (
              <button onClick={() => next(report.Next)}>下一页</button>
            )}
          </div>
        }
      >
        {error ? (
          <p className="error">{error}</p>
        ) : !report?.Plans.length ? (
          <Empty>
            {report ? "当前没有占用计划，无法核验实际业务路径" : "正在核验…"}
          </Empty>
        ) : (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  <th>计划</th>
                  <th>当前状态</th>
                  <th>状态持续</th>
                  <th>下发至读回</th>
                  <th>验收窗口</th>
                  <th>服务路径覆盖</th>
                  <th>业务接流</th>
                  <th>处置证据</th>
                </tr>
              </thead>
              <tbody>
                {report.Plans.map((p) => (
                  <tr key={p.ID}>
                    <td>{p.ID}</td>
                    <td>{stateText[p.State] || p.State}</td>
                    <td>{seconds(p.AgeSec)}</td>
                    <td>{seconds(p.ReadbackSec)}</td>
                    <td>{windows[p.Window]}</td>
                    <td>
                      {p.Regional
                        ? p.Covered + " / " + p.Routes
                        : "外部路径未核验"}
                    </td>
                    <td>{recent && p.Serving ? "已核验" : "未核验"}</td>
                    <td>
                      <button onClick={() => select(p.ID)}>关联工作流</button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Panel>
      {plan && <WorkflowHistory id={plan} close={() => select("")} />}
    </>
  );
}
