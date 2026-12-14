import { tr, localizedLabels, type Message } from "../i18n";
import { useState } from "react";
import { Catalog, Summary, request, uuid } from "../api";
import { JsonFile, Sheet, useAction } from "../ui";
import { Candidate, CandidatePicker } from "./Candidate";

export const strategies: Record<string, string> = localizedLabels({
  queue: "最少在途",
  cold: "全冷基线",
  affinity: "前缀优先",
  "round-robin": "轮询",
});
export const workloads: Record<string, string> = localizedLabels({
  steady: "平稳负载",
  burst: "突发流量",
  "long-tail": "长尾请求",
  ramp: "逐步升压",
  trace: "实测轨迹",
});
const basic: [string, Message, number, number, number][] = [
  ["RPS", "平均逻辑请求 / 秒", 40, 1, 4000],
  ["Seconds", "发流时长（秒）", 30, 5, 180],
  ["FailureSec", "故障起点（秒）", 8, 0, 179],
  ["DownSec", "故障时长（秒）", 10, 1, 180],
  ["DeadlineMS", "超时（ms）", 9000, 100, 60000],
  ["Retries", "首 Token 前重试上限", 1, 0, 3],
  ["MaxBatch", "每池最大在途批量", 128, 1, 20000],
  ["BatchTokens", "每池每步 Token 预算", 4096, 1, 10000000],
  ["Seed", "随机种子", 42, 0, 2147483647],
];
const hardware: [string, Message, number, number, number][] = [
  ["GPUs", "卡数", 8, 1, 4096],
  ["MemoryMiB", "单卡显存（MiB）", 81920, 1, 1000000],
  ["ParametersM", "模型参数（百万）", 70000, 1, 10000000],
  ["TP", "张量并行度", 4, 1, 256],
  ["PP", "流水并行度", 1, 1, 256],
  ["KVBytesPerToken", "每 Token 的 KV（B）", 32768, 1, 10000000],
  ["PageTokens", "每页 Token 数", 16, 1, 4096],
  ["RTTMS", "往返时延（ms）", 10, 0, 60000],
  ["LinkMBps", "链路（MB/s）", 1000, 1, 10000000],
];
function Fields({ items }: { items: typeof basic }) {
  return (
    <>
      {items.map(([k, name, value, min, max]) => (
        <label key={k}>
          {tr(name)}
          <input
            name={k}
            type="number"
            defaultValue={value}
            required
            min={min}
            max={max}
          />
        </label>
      ))}
    </>
  );
}
async function upload(data: FormData, key: string) {
  const file = data.get(key) as File | null;
  if (!file?.size) return [];
  if (file.size > 900000) throw Error(tr("单个文件限 900 KB"));
  const value = JSON.parse(await file.text());
  if (!Array.isArray(value)) throw Error(tr("请上传 JSON 数组"));
  return value;
}
export function Create({
  catalog,
  plans,
  close,
  done,
}: {
  catalog: Catalog;
  plans: Summary[];
  close: () => void;
  done: (id: string) => void;
}) {
  const { run, busy, error } = useAction();
  const [c] = useState(catalog);
  const [pending, setPending] = useState("");
  const [candidate, choose] = useState<Candidate>();
  const [split, setSplit] = useState(false);
  const [id] = useState(uuid);
  const [workload, setLoad] = useState("steady"),
    [pool, setPool] = useState("");
  const domains = (candidate?.Domains ?? Object.keys(c.Graph))
    .sort()
    .map((d) => <option key={d}>{d}</option>);
  return (
    <Sheet wide title={tr("新建实验")} close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          const fd = new FormData(e.currentTarget);
          const number = (key: string) => Number(fd.get(key));
          const values = (fields: typeof basic) =>
            Object.fromEntries(fields.map(([key]) => [key, number(key)]));
          run(async () => {
            if (pending && !candidate)
              throw Error(tr("请先读取候选或取消绑定"));
            const selected = candidate
              ? ["queue", "cold"]
              : fd.getAll("Strategies");
            if (!selected.length) throw Error(tr("至少选择一种策略"));
            const trace = await upload(fd, "Trace");
            if (workload === "trace" && !trace.length)
              throw Error(tr("请上传非空轨迹"));
            if (
              workload !== "trace" &&
              number("Seconds") * number("RPS") > 20000
            )
              throw Error(tr("逻辑请求总量不能超过 20,000"));
            if (number("FailureSec") >= number("Seconds"))
              throw Error(tr("故障起点须早于发流结束"));
            const profiles = pool
              ? [
                  {
                    ...values(hardware),
                    Pool: pool,
                    GPU: fd.get("GPU"),
                    WeightBits: number("WeightBits"),
                    Split: split
                      ? {
                          PrefillGPUs: number("PrefillGPUs"),
                          HandoffMS: number("HandoffMS"),
                        }
                      : undefined,
                  },
                ]
              : await upload(fd, "Hardware");
            const extra = fd.get("Additional");
            const traffic = await upload(fd, "Traffic");
            const contexts = await upload(fd, "Contexts");
            if (
              contexts.length &&
              (contexts.length !== trace.length || traffic.length)
            )
              throw Error(tr("前缀与媒体记录须和单业务到达轨迹逐条对应"));
            const body = {
              ...values(basic),
              RequestID: id,
              Snapshot: candidate?.Snapshot ?? c.Manifest.Snapshot,
              Candidate: candidate
                ? {
                    RequestID: candidate.RequestID,
                    PlanID: candidate.PlanID,
                    Digest: candidate.Digest,
                    PropagationMS: number("PropagationMS"),
                    DrainMS: number("DrainMS"),
                  }
                : undefined,
              Failure: fd.get("Failure"),
              Class: fd.get("Class"),
              Trace: trace,
              Contexts: contexts.length ? contexts : undefined,
              Traffic: traffic.length ? traffic : undefined,
              Workload: workload,
              Strategies: selected,
              Hardware: profiles,
              Faults: extra
                ? [
                    {
                      Domain: extra,
                      StartSec: number("StartSec"),
                      DownSec: number("Duration"),
                    },
                  ]
                : [],
              Measurements: await upload(fd, "Measurements"),
              MeasurementSource: fd.get("MeasurementSource") || undefined,
            };
            if (new Blob([JSON.stringify(body)]).size > 1048576)
              throw Error(tr("实验输入总量超过 1 MiB"));
            await request("insights/jobs", body);
            done(id);
          });
        }}
      >
        <CandidatePicker
          plans={plans}
          value={candidate}
          pending={pending}
          setPending={setPending}
          choose={(v) => {
            choose(v);
            setPool("");
            setSplit(false);
          }}
        />
        <div className="formGrid">
          <label>
            {tr("到达模式")}
            <select value={workload} onChange={(e) => setLoad(e.target.value)}>
              {Object.entries(workloads).map(([k, v]) => (
                <option key={k} value={k}>
                  {v}
                </option>
              ))}
            </select>
          </label>
          <label>
            {tr("业务类")}
            <select key={candidate?.PlanID ?? "catalog"} name="Class">
              {(candidate?.Classes ?? c.Classes.map((a) => a.Name)).map(
                (name) => (
                  <option key={name}>{name}</option>
                ),
              )}
            </select>
          </label>
          <label>
            {tr("故障域")}
            <select
              key={candidate?.PlanID ?? "catalog"}
              name="Failure"
              defaultValue={candidate?.Failed[0] ?? c.Pools[0].ID}
            >
              {candidate
                ? candidate.Failed.map((k) => <option key={k}>{k}</option>)
                : domains}
            </select>
          </label>
          <Fields items={basic} />
        </div>
        {workload === "trace" && (
          <label>
            {tr("实测到达轨迹（替代平均速率）")}
            <JsonFile name="Trace" required />
            <small>
              {tr(
                "每行数据包含 AtMS、Input、Output、CancelMS。仅接收去标识的时间与 Token 数，最多 20,000 条。",
              )}
            </small>
          </label>
        )}
        {workload === "trace" && (
          <label>
            {tr("前缀与媒体记录（可选）")}
            <JsonFile name="Contexts" />
            <small>
              {tr(
                "按到达顺序提供 Prefix、SharedTokens、MediaTokens 和 MediaBytes。输入总量已包含媒体 Token，禁止上传原始内容。",
              )}
            </small>
          </label>
        )}
        <label>
          {tr("其他业务类与受保护流量（可选）")}
          <JsonFile name="Traffic" />
          <small>
            {tr(
              "JSON 数组中每组包含 Class、Protected 和 Trace。各组共用发流时钟，合计最多 20,000 条。受保护请求从保底容量扣减。",
            )}
          </small>
        </label>
        {!candidate && (
          <div className="insChecks" role="group" aria-label={tr("路由策略")}>
            <b>{tr("对比策略")}</b>
            {Object.entries(strategies).map(([k, v]) => (
              <label key={k}>
                <input
                  type="checkbox"
                  defaultChecked
                  name="Strategies"
                  value={k}
                />
                {v}
              </label>
            ))}
          </div>
        )}
        <details className="insFields">
          <summary>{tr("叠加故障")}</summary>
          <div className="formGrid">
            <label>
              {tr("第二故障域")}
              <select name="Additional" key={candidate?.PlanID ?? "catalog"}>
                <option value="">{tr("无")}</option>
                {domains}
              </select>
            </label>
            <Fields
              items={[
                ["StartSec", "起点（秒）", 12, 0, 179],
                ["Duration", "时长（秒）", 6, 1, 180],
              ]}
            />
          </div>
        </details>
        <details className="insFields">
          <summary>{tr("硬件、模型与网络")}</summary>
          <label>
            {tr("覆盖资源池")}
            <select value={pool} onChange={(e) => setPool(e.target.value)}>
              <option value="">{tr("沿用标定或上传画像")}</option>
              {candidate
                ? candidate.Pools.map((id) => <option key={id}>{id}</option>)
                : c.Pools.map((v) => (
                    <option key={v.ID} value={v.ID}>
                      {v.ID} · {v.Model}
                    </option>
                  ))}
            </select>
          </label>
          {pool ? (
            <>
              <p className="muted">
                {tr(
                  "输入离线假设。卡数必须能组成完整的 TP × PP 副本，显存先扣除量化权重。",
                )}
              </p>
              <div className="formGrid">
                <label>
                  {tr("GPU 型号标识")}
                  <input
                    name="GPU"
                    pattern="[a-z0-9][a-z0-9\-]{0,62}"
                    required
                    placeholder={tr("小写字母、数字和短横线")}
                  />
                </label>
                <label>
                  {tr("权重精度（bit）")}
                  <select name="WeightBits" defaultValue={16}>
                    {[2, 3, 4, 8, 16, 32].map((v) => (
                      <option key={v}>{v}</option>
                    ))}
                  </select>
                </label>
                <Fields items={hardware} />
                <label>
                  {tr("推理阶段")}
                  <select
                    value={split ? "split" : "unified"}
                    onChange={(e) => setSplit(e.target.value === "split")}
                  >
                    <option value="unified">{tr("统一推理")}</option>
                    <option value="split">{tr("同池分离推理")}</option>
                  </select>
                </label>
                {split && (
                  <Fields
                    items={[
                      ["PrefillGPUs", "预填充 GPU 数", 4, 1, 4095],
                      ["HandoffMS", "交接确认（ms）", 10, 1, 60000],
                    ]}
                  />
                )}
              </div>
            </>
          ) : (
            <label>
              {tr("多池画像（可选）")}
              <small>
                {tr(
                  "支持在 Performance 中提供批量与上下文测量点、并行拓扑、互联带宽及缓存上限。",
                )}
              </small>
              <JsonFile name="Hardware" />
            </label>
          )}
        </details>
        <details className="insFields">
          <summary>{tr("实测校准与留出验证")}</summary>
          <label>
            {tr("测量来源标识")}
            <input
              name="MeasurementSource"
              pattern="[a-z0-9][a-z0-9-]{0,62}"
              placeholder={tr("复核需注明来源并提供完整硬件画像")}
            />
          </label>
          <label>
            {tr("测量数组（可选）")}
            <JsonFile name="Measurements" />
          </label>
          <p className="muted">
            {tr(
              "每个标定键至少 3 个训练事故、1 个时间更晚的独立留出事故。实验仅修正这次回放。格式参见 docs/14-insights.md。",
            )}
          </p>
        </details>
        {error}
        <footer>
          <small>
            {candidate
              ? tr("已绑定 ") + candidate.PlanID.slice(0, 12)
              : tr("冻结快照 v") + c.Manifest.Revision}{" "}
            {tr("· 离线计算")}
          </small>
          <button type="button" onClick={close}>
            {tr("关闭表单")}
          </button>
          <button
            className="primary"
            disabled={busy || (!!pending && !candidate)}
          >
            {tr("提交实验")}
          </button>
        </footer>
      </form>
    </Sheet>
  );
}
