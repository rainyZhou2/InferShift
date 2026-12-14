import { useState } from "react";
import { ArrowDown, ArrowUp, Plus, X } from "lucide-react";
import {
  actionText,
  Context,
  metricName,
  request,
  saveJSON,
  uuid,
  when,
  Decision,
} from "../api";
import { Empty, Panel, Sheet, State, useAction } from "../ui";
import { useResource } from "../useResource";
import "./operations.css";
import { useSubmission } from "./submission";
type Step = { Kind: string; When: string; DelaySec: number };
type Recipe = {
  ID: string;
  Name: string;
  Version: number;
  Trigger: string;
  Signal: string;
  Target: string;
  EverySec: number;
  Steps: Step[];
  Enabled: boolean;
  Plan: string;
};
type Definition = Recipe & { Owner: { Subject: string }; Active: string };
type Evidence = {
  Index: number;
  Kind: string;
  TargetVersion: number;
  RequestID: string;
  SampleStatus: string;
  Digest: string;
  Approver: string;
  ReceiptID: string;
  ReceiptState: string;
  ReceiptVersion: number;
  Readback: string;
  ReadbackAt: number;
  ObservedAt: number;
  SubmittedAt: number;
  ApprovedAt: number;
  Result: string;
  Proof: string;
};
type Execution = {
  Evidence?: Evidence[];
  ID: string;
  Source: string;
  Due: number;
  Deadline: number;
  ApprovedUntil: number;
  TargetVersion: number;
  Created: number;
  State: string;
  Version: number;
  Digest: string;
  Owner: { Subject: string };
  Recipe: Recipe;
  Index: number;
  Preview?: Decision;
  History: { At: number; Actor: string; Action: string; Result: string }[];
};
type Board = { Recipes: Definition[]; Runs: Execution[]; Next: string };
const kinds: Record<string, string> = {
  CHECK: "健康检查",
  EVALUATE: "故障评估",
  WAIT: "等待",
  REPORT: "记录现场",
  DRAIN: "排空",
  MAINTAIN: "维护",
  ACTIVATE: "启用",
  HOLD: "冻结计划",
  REVOKE: "撤销计划",
  COMPENSATE: "补偿回收",
};
const conditions: Record<string, string> = {
  ALWAYS: "始终",
  HEALTHY: "健康时",
  UNHEALTHY: "异常时",
  CRITICAL: "存在严重告警",
};
const triggers: Record<string, string> = {
  MANUAL: "手动",
  INTERVAL: "定时",
  ALARM: "告警触发",
};
const labels: Record<string, string> = {
  ...actionText,
  ...kinds,
  ...triggers,
  START: "启动",
  APPROVAL: "等待审批",
  AUTHORIZED: "已批准",
  STOP: "停止",
  CANCEL: "取消",
  SKIPPED: "条件不满足，已跳过",
  SUBMITTED: "已提交，等待读回",
  SAMPLE_MISSING: "没有可用样本",
  SAMPLE_STALE: "样本已过期",
  VERIFIED: "已核实",
  DELAYED_RECEIPT: "截止前已完成，回执延迟",
  "readback-late": "逾期读回，已停止后续动作",
  "readback-unconfirmed": "到期未取得读回证明",
  "approval-expired": "审批已过期",
  "workflow-expired": "执行期限已过",
  MISSING: "缺失",
  STALE: "过期",
  FRESH: "有效",
};
const options = (values: Record<string, string>) =>
  Object.entries(values).map(([k, v]) => (
    <option key={k} value={k}>
      {v}
    </option>
  ));
const step = (Kind: string): Step => ({ Kind, When: "ALWAYS", DelaySec: 30 });
function Editor({
  ctx,
  item,
  close,
  save,
}: {
  ctx: Context;
  item?: Definition;
  close: () => void;
  save: () => Promise<void>;
}) {
  const [steps, set] = useState(item?.Steps || [step("CHECK"), step("REPORT")]);
  const [trigger, choose] = useState(item?.Trigger || "MANUAL");
  const task = useAction();
  const { pending, submit } = useSubmission("workflows");
  const clusters = ctx.o.Clusters.filter((c) => c.State !== "RETIRED");
  const plans = ctx.o.Plans.filter(
    (p) =>
      p.Mode === "Guarded" &&
      [
        "RESERVED",
        "APPLYING",
        "VERIFYING",
        "COMMITTED",
        "COMPENSATING",
        "HOLD",
      ].includes(p.State),
  );
  const [target, setTarget] = useState(item?.Target ?? clusters[0]?.ID ?? "");
  const [plan, setPlan] = useState(item?.Plan ?? "");
  const needsPlan = steps.some((s) =>
    ["HOLD", "COMPENSATE", "REVOKE"].includes(s.Kind),
  );
  const missingTarget = !clusters.some((c) => c.ID === target);
  const missingPlan = needsPlan && !plans.some((p) => p.ID === plan);
  const blocked = missingTarget || missingPlan;
  function update(i: number, value: Partial<Step>) {
    set(steps.map((s, j) => (i === j ? { ...s, ...value } : s)));
  }
  function move(i: number, j: number) {
    const next = [...steps];
    [next[i], next[j]] = [next[j], next[i]];
    set(next);
  }
  return (
    <Sheet wide title={item ? "编辑工作流" : "新建工作流"} close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          const f = new FormData(e.currentTarget);
          if (blocked && !pending) return;
          task.run(async () => {
            await submit(() => {
              const Recipe: Recipe = {
                ID: item?.ID || uuid(),
                Name: String(f.get("name")),
                Version: item?.Version || 0,
                Enabled: f.has("enabled"),
                Target: target,
                Plan: needsPlan ? plan : "",
                Trigger: trigger,
                Signal: String(f.get("signal") || ""),
                EverySec: Number(f.get("interval")),
                Steps: steps,
              };
              return {
                id: Recipe.ID,
                body: { Action: "SAVE", RequestID: uuid(), Recipe },
                version: Recipe.Version,
              };
            });
            await save();
            close();
            ctx.notify("流程已保存");
          });
        }}
      >
        <fieldset
          style={{ display: "contents" }}
          disabled={task.busy || !!pending}
        >
          <div className="formGrid">
            <label>
              流程名称
              <input
                name="name"
                required
                maxLength={60}
                defaultValue={item?.Name}
              />
            </label>
            <label>
              目标集群
              <select
                name="cluster"
                value={target}
                onChange={(e) => setTarget(e.target.value)}
                required
              >
                {missingTarget && (
                  <option value={target} disabled>
                    {target || "目标集群"} · 不可用
                  </option>
                )}
                {clusters.map((c) => (
                  <option key={c.ID} value={c.ID}>
                    {c.Name} · {c.Pool}
                  </option>
                ))}
              </select>
            </label>
            <label>
              触发方式
              <select value={trigger} onChange={(e) => choose(e.target.value)}>
                {options(triggers)}
              </select>
            </label>
            {trigger === "ALARM" && (
              <label>
                告警类型
                <select name="signal" defaultValue={item?.Signal}>
                  {options(metricName)}
                </select>
              </label>
            )}
            {trigger === "INTERVAL" && (
              <label>
                间隔秒数
                <input
                  type="number"
                  name="interval"
                  min="60"
                  max="2592000"
                  defaultValue={item?.EverySec || 3600}
                  required
                />
              </label>
            )}
            {needsPlan && (
              <label>
                绑定计划
                <select
                  name="plan"
                  required
                  value={plan}
                  onChange={(e) => setPlan(e.target.value)}
                >
                  {missingPlan && (
                    <option value={plan} disabled>
                      {plan ? plan + " · 不可用" : "请选择占用中的计划"}
                    </option>
                  )}
                  {plans.map((p) => (
                    <option key={p.ID} value={p.ID}>
                      {p.ID} · {p.State}
                    </option>
                  ))}
                </select>
              </label>
            )}
          </div>
          <div className="between">
            <h3>执行步骤</h3>
            <button
              type="button"
              disabled={steps.length >= 24}
              onClick={() => set([...steps, step("CHECK")])}
            >
              <Plus />
              添加步骤
            </button>
          </div>
          <ol className="opsLine">
            {steps.map((s, i) => (
              <li key={i}>
                <div className="opStep">
                  <select
                    aria-label={"步骤 " + (i + 1)}
                    value={s.Kind}
                    onChange={(e) => update(i, { Kind: e.target.value })}
                  >
                    {options(kinds)}
                  </select>
                  <select
                    aria-label="执行条件"
                    value={s.When || "ALWAYS"}
                    onChange={(e) => update(i, { When: e.target.value })}
                  >
                    {options(conditions)}
                  </select>
                  <div className="flex">
                    <button
                      type="button"
                      aria-label="上移"
                      className="icon"
                      disabled={!i}
                      onClick={() => move(i, i - 1)}
                    >
                      <ArrowUp />
                    </button>
                    <button
                      type="button"
                      aria-label="下移"
                      className="icon"
                      disabled={i === steps.length - 1}
                      onClick={() => move(i, i + 1)}
                    >
                      <ArrowDown />
                    </button>
                    <button
                      type="button"
                      className="icon"
                      aria-label="移除步骤"
                      disabled={steps.length === 1}
                      onClick={() => set(steps.filter((_, j) => j !== i))}
                    >
                      <X />
                    </button>
                  </div>
                </div>
                {s.Kind === "WAIT" && (
                  <label>
                    等待秒数
                    <input
                      value={s.DelaySec}
                      type="number"
                      min={1}
                      max={3600}
                      onChange={(e) =>
                        update(i, { DelaySec: Number(e.target.value) })
                      }
                    />
                  </label>
                )}
              </li>
            ))}
          </ol>
          <small>
            改变集群状态或收回计划前，每一步均需独立审批。编辑不会改变正在执行的版本。
          </small>
          <label className="opToggle">
            <input
              type="checkbox"
              name="enabled"
              defaultChecked={item?.Enabled ?? true}
            />
            启用此流程
          </label>
        </fieldset>
        {blocked && (
          <div role="alert" className="error">
            目标集群或绑定计划不可用，请核对原标识并重新选择。
          </div>
        )}
        {task.error}
        <footer>
          <button type="button" onClick={close}>
            取消
          </button>
          <button
            className="primary"
            disabled={task.busy || (blocked && !pending)}
          >
            保存流程
          </button>
        </footer>
      </form>
    </Sheet>
  );
}
export function Workflows(ctx: Context) {
  const [edit, show] = useState<Definition | null>(),
    [id, select] = useState(""),
    [after, next] = useState("");
  const {
    data: v,
    error,
    reload,
  } = useResource<Board>("workflows?after=" + after, 2500);
  const task = useAction(),
    operator = ctx.o.User.Role === "operator";
  const command = (
    Action: string,
    item: { ID: string; Version: number; Digest?: string },
  ) =>
    task.run(async () => {
      await request(
        "workflows",
        {
          RequestID: uuid(),
          Action,
          ID: item.ID,
          Version: item.Version,
          Digest: item.Digest || undefined,
        },
        item.Version,
      );
      if (Action === "START") next("");
      await reload();
      ctx.notify("操作已提交");
    });
  const run = v?.Runs.find((r) => r.ID === id);
  if (!v) return <Empty>{error || "正在读取工作流…"}</Empty>;
  return (
    <>
      {error && <p className="error">{error}</p>}
      {!run && task.error}
      <Panel
        title={"流程定义 · " + v.Recipes.length}
        action={
          operator && (
            <button
              className="primary"
              disabled={!ctx.o.Clusters.length}
              onClick={() => show(null)}
            >
              <Plus />
              新建工作流
            </button>
          )
        }
      >
        {v.Recipes.length ? (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  <th>名称</th>
                  <th>目标</th>
                  <th>触发方式</th>
                  <th>步骤</th>
                  <th>状态</th>
                  <th>操作</th>
                </tr>
              </thead>
              <tbody>
                {v.Recipes.map((r) => (
                  <tr key={r.ID}>
                    <td>
                      {r.Name}
                      <small>
                        v{r.Version} · {r.Owner.Subject}
                      </small>
                    </td>
                    <td>{r.Target}</td>
                    <td>
                      {triggers[r.Trigger]}
                      <small>
                        {r.Trigger === "INTERVAL"
                          ? r.EverySec + " 秒"
                          : metricName[r.Signal]}
                      </small>
                    </td>
                    <td>{r.Steps.map((v) => kinds[v.Kind]).join(" → ")}</td>
                    <td>{r.Enabled ? "启用" : "暂停"}</td>
                    <td>
                      {operator && (
                        <div className="flex">
                          <button onClick={() => show(r)}>编辑</button>
                          <button
                            disabled={!r.Enabled || !!r.Active || task.busy}
                            onClick={() => command("START", r)}
                          >
                            立即运行
                          </button>
                        </div>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <Empty>创建手动、定时或告警触发的处置流程</Empty>
        )}
      </Panel>
      <Panel
        title="执行记录"
        action={
          <div className="flex">
            {after && <button onClick={() => next("")}>最新记录</button>}
            {v.Next && <button onClick={() => next(v.Next)}>下一页</button>}
          </div>
        }
      >
        {v.Runs.length ? (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  <th>流程</th>
                  <th>发起时间</th>
                  <th>发起人</th>
                  <th>执行进度</th>
                  <th>状态</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {v.Runs.map((r) => (
                  <tr key={r.ID}>
                    <td>
                      {r.Recipe.Name}
                      <small>{r.ID.slice(0, 12)}</small>
                    </td>
                    <td>{when(r.Created)}</td>
                    <td>{r.Owner.Subject}</td>
                    <td>
                      {r.Index} / {r.Recipe.Steps.length}
                    </td>
                    <td>
                      {r.State === "READBACK" ? (
                        <span className="chip ONGOING">等待读回</span>
                      ) : (
                        <State value={r.State} />
                      )}
                    </td>
                    <td>
                      <button onClick={() => select(r.ID)}>执行详情</button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <Empty>尚无执行记录</Empty>
        )}
      </Panel>
      {edit !== undefined && (
        <Editor
          ctx={ctx}
          item={edit || undefined}
          close={() => show(undefined)}
          save={reload}
        />
      )}
      {run && (
        <Sheet
          wide
          title={run.Recipe.Name + " · v" + run.Recipe.Version}
          close={() => select("")}
        >
          <div className="opsStack">
            <div className="between">
              {run.State === "READBACK" ? (
                <span className="chip ONGOING">等待读回</span>
              ) : (
                <State value={run.State} />
              )}
              <button onClick={() => saveJSON(run, "workflow-" + run.ID)}>
                导出执行记录
              </button>
            </div>
            <span>
              {run.Recipe.Target} ·{" "}
              {run.Recipe.Steps.map((s) => kinds[s.Kind]).join(" → ")}
            </span>
            <small>
              执行截止 {when(run.Deadline)}
              {run.State === "AUTHORIZED" &&
                " · 批准有效至 " + when(run.ApprovedUntil)}
            </small>
            <h3>执行时间线</h3>
            <ol className="opsLine">
              {run.History.map((h, i) => (
                <li key={i}>
                  <b>{labels[h.Action] || h.Action}</b> ·{" "}
                  {labels[h.Result] || h.Result}
                  <small>
                    {when(h.At)} · {h.Actor}
                  </small>
                </li>
              ))}
            </ol>
            {run.Evidence?.length ? (
              <>
                <h3>步骤证据</h3>
                {run.Evidence.map((v) => (
                  <div key={v.RequestID}>
                    <div className="between">
                      <b>
                        {v.Index + 1} · {kinds[v.Kind]} ·{" "}
                        {labels[v.Result] || v.Result}
                      </b>
                      <button
                        disabled={task.busy}
                        onClick={() =>
                          task.run(async () => {
                            const res = await request(
                              "workflows/" + run.ID + "/steps/" + v.RequestID,
                            );
                            saveJSON(res.data, "step-" + v.RequestID);
                          })
                        }
                      >
                        导出步骤证据
                      </button>
                    </div>
                    <small>
                      目标版本 {v.TargetVersion || "未知"} · 样本
                      {labels[v.SampleStatus] || "未采集"}
                    </small>
                    {v.Proof && <small>证据 {v.Proof}</small>}
                    {v.Digest && (
                      <small>
                        审批人 {v.Approver || "待审批"} · {v.Digest}
                      </small>
                    )}
                    {v.ReceiptID && (
                      <small>
                        提交回执 {v.ReceiptID} · v{v.ReceiptVersion} ·{" "}
                        {v.ReceiptState}
                      </small>
                    )}
                    {!!v.ApprovedAt && <small>批准 {when(v.ApprovedAt)}</small>}
                    {!!v.SubmittedAt && (
                      <small>提交 {when(v.SubmittedAt)}</small>
                    )}
                    {!!v.ObservedAt && (
                      <small>现场采集 {when(v.ObservedAt)}</small>
                    )}
                    {!!v.ReadbackAt && (
                      <small>读回核对 {when(v.ReadbackAt)}</small>
                    )}
                    {v.Readback && <small>读回摘要 {v.Readback}</small>}
                  </div>
                ))}
              </>
            ) : null}
            {run.Preview && (
              <p className="note">
                只读评估 · {run.Preview.verdict} ·{" "}
                {run.Preview.reasons?.join(" / ")}{" "}
                {run.Preview.steps?.[0]?.limits
                  .map((l) => l.pool + " +" + l.incrementRps + " RPS")
                  .join(" / ")}
              </p>
            )}
            {run.State === "APPROVAL" && (
              <p className="note">
                待批准 {kinds[run.Recipe.Steps[run.Index].Kind]} · 目标版本{" "}
                {run.TargetVersion} · 到期 {when(run.Due)}
                <br />
                {run.Recipe.Plan}
                <br />
                {run.Digest}
              </p>
            )}
            {task.error}
            <footer>
              {operator && ["RUNNING", "APPROVAL"].includes(run.State) && (
                <button
                  disabled={task.busy}
                  onClick={() => command("CANCEL", run)}
                >
                  取消执行
                </button>
              )}
              {ctx.o.User.Role === "approver" &&
                run.Owner.Subject !== ctx.o.User.Subject &&
                run.State === "APPROVAL" && (
                  <button
                    className="primary"
                    disabled={task.busy || !!error || ctx.o.Now >= run.Due}
                    onClick={() => command("APPROVE", run)}
                  >
                    批准当前步骤
                  </button>
                )}
            </footer>
          </div>
        </Sheet>
      )}
    </>
  );
}
