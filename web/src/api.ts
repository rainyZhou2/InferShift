import { tr, localizedLabels, locale, type Locale } from "./i18n";
export type Rules = { Util: number; KV: number; TTFT: number; TPOT: number };
export type Sample = Rules & {
  Latency?: "MEASURED" | "SINGLE_TOKEN" | "MISSING";
  At: number;
  GPUs: number;
  RPS: number;
  Active: number;
  Healthy: boolean;
  Drained: boolean;
  Peers: string[];
};
export type Config = {
  ID: string;
  Name: string;
  Region: string;
  Pool: string;
  Source: string;
  Engine: string;
  LatE3: number;
  LonE3: number;
};
export type Alarm = {
  ID: string;
  Kind: string;
  Level: string;
  Opened: number;
  Resolved: number;
  AckAt: number;
  AckBy: string;
  Value: number;
  Limit: number;
};
export type Cluster = Config & {
  Generation: number;
  CanActivate: boolean;
  DrainConfirmed: boolean;
  Version: number;
  State: string;
  Rules: Rules;
  History: Sample[];
  Alarms: Alarm[];
  Events: { Actor: string; Action: string; State: string; At: number }[];
};
export type AlarmRow = Alarm & { cluster: Cluster };
export type Summary = {
  TelemetryUntil?: number;
  ID: string;
  RequestID: string;
  Mode: string;
  Requester: string;
  State: string;
  Version: number;
  Demand: number;
  Created: number;
};
export type Catalog = {
  Manifest: {
    Snapshot: string;
    Policy: string;
    Calibration: string;
    Revision: number;
  };
  Demand: number;
  Guarded: boolean;
  AtomicShards?: boolean;
  AsOf: number;
  Until: number;
  Classes: { Name: string; Demand: number; Input: number; Output: number }[];
  Graph: Record<string, string[]>;
  Pools: {
    ID: string;
    Zone: string;
    Model: string;
    Ingress: string;
    Resources: string[];
  }[];
};
export type Overview = {
  Next: string;
  User: { Tenant: string; Subject: string; Role: string; Scope: string };
  Environment: string;
  Now: number;
  Freshness: number;
  Clusters: Cluster[];
  Plans: Summary[];
  Catalog: Catalog | null;
};
export type Decision = {
  requestId: string;
  planId: string;
  scope: string;
  atomicDigest?: string;
  verdict: string;
  proof: string;
  mode: string;
  validUntil: string;
  reasons: string[];
  steps: {
    offsetSec: number;
    holdSec: number;
    unassignedRps: number;
    limits: {
      ingress: string;
      pool: string;
      trafficClass: string;
      incrementRps: number;
      burstRequests: number;
      maxInFlight: number;
      retryRps: number;
      bottleneck: string;
    }[];
  }[];
};
export type AtomicShard = {
  Ingress: string;
  Routes: string[];
  Charges: Record<string, number>;
  Digest: string;
};
export type PlanEvidence = {
  Optimization?: {
    Objective: "capacity" | "latency" | "cost";
    BaselineRPS: number;
    SelectedRPS: number;
    MicrosPerSec?: number;
  };
  Disposition?: Record<
    string,
    {
      LimitedRPS: number;
      DeferredRPS: number;
      InterruptedRPS: number;
      AlternateRPS: number;
      ReevaluateSec: number;
    }
  >;
  PoolSources?: Record<string, string>;
  Cells?: Record<string, string[]>;
  Charges?: Record<string, number>;
  Previous?: object;
  Shadow?: unknown;
  AtomicShards?: AtomicShard[];
};
export type Metrics = {
  Logical: number;
  Attempts: number;
  Retries: number;
  Delivered: number;
  Good: number;
  Rejected: number;
  Timeout: number;
  Interrupted: number;
  Cancelled: number;
  TTFT99: number;
  TPOT99: number;
  PeakKV: number;
  PeakQueue: number;
  PrefillTokens: number;
  GeneratedTokens: number;
  ReusedTokens: number;
  Series: {
    Second: number;
    Queue: number;
    Running: number;
    Completed: number;
  }[];
  ByPool: Record<string, number>;
};
export type Run = {
  Predicted: Metrics;
  Cold: Metrics;
  Version: string;
  TraceHash: string;
  Scenario: {
    RequestID: string;
    Failure: string;
    FailureSec: number;
    DownSec: number;
    Seconds: number;
    Seed: number;
  };
};
let token = "";
export function signIn(value: string) {
  token = value.trim();
}
const messages: Record<string, string> = localizedLabels({
  "atomic-manifest-conflict": "分片清单与当前计划不一致，请重新核对评估证据。",
  "atomic-not-ready": "尚未确认整组授权，请检查入口回执。",
  "organization-budget":
    "此项目受组织分配约束。请保留成员限制、项目与组织名称，并在已分配额度内设置正数上限。",
  "invalid-directory":
    "请核对上级、项目标识与分配额度，单元不得形成环或超出父级额度。",
  "directory-denied": "此身份没有组织目录权限。",
  "review-busy": "已有复核正在计算，请稍后重试。",
  "changed-catalog": "快照已变更，请刷新后再试。",
  "stale-version": "版本已更新，请刷新后重试",
  "topology-drift": "现场依赖或容量已变化，请重新生成预览。",
  "active-reservation": "仍有未释放的预留，无法发布。",
  "prior-active": "只能关联本域处于 HOLD 或 REVOKED 的受控计划。",
  "incomplete-topology": "观测缺失、已过期或共享依赖数据不一致。",
  "deployment-active": "仍有部署、预留或代际未核验，请先完成清理。",
  "route-unconfirmed": "区域执行端尚未确认全部路径，请检查路由和后端。",
  "invalid-state": "当前状态不允许该操作",
  "invalid-config": "集群配置不正确",
  "invalid-rules": "告警阈值超出范围",
  "heartbeat-required": "请先等待新的健康心跳",
  "budget-active": "仍有未释放的授权，请先完成撤销",
  "drain-unconfirmed": "尚未收到排空完成的观测证据",
  "pool-bound": "该资源池已绑定集群",
  "invalid-scenario": "请检查仿真参数，逻辑请求总数不得超过 20,000",
  "invalid-trace": "轨迹顺序、时间或 Token 数超出适用范围",
  forbidden: "当前身份没有操作权限",
  "invalid-id": "标识符格式错误",
  "expired-plan": "计划已过期",
  "snapshot-mismatch": "快照已更新，请刷新重试",
  "not-ready": "计划仍在计算中",
  "simulation-timeout": "仿真超出计算预算，请缩小负载",
  unavailable: "服务暂时不可用",
  "scope-conflict": "业务域已绑定其他租户",
});
export class ApiError extends Error {
  constructor(
    public status: number,
    readonly code: string,
  ) {
    super();
  }
  get message() {
    return messages[this.code] || this.code || tr("请求失败 ") + this.status;
  }
}
export function uuid() {
  return crypto.randomUUID();
}
export function authHeaders() {
  const headers = new Headers({ "X-InferShift": "console" });
  if (token) headers.set("Authorization", "Bearer " + token);
  return headers;
}
export async function request<T>(
  path: string,
  body?: Record<string, unknown>,
  version?: number,
) {
  return sendJSON<T>(
    path,
    body
      ? {
          id: String(body.RequestID || body.requestId),
          json: JSON.stringify(body),
        }
      : undefined,
    version,
  );
}
export async function sendJSON<T>(
  path: string,
  body?: { id: string; json: string },
  version?: number,
) {
  const headers = authHeaders();
  if (body) {
    headers.set("Content-Type", "application/json");
    headers.set("Idempotency-Key", body.id);
  }
  if (version !== undefined) headers.set("If-Match", '"' + version + '"');
  const res = await fetch("/v1/" + path, {
    method: body ? "POST" : "GET",
    headers,
    body: body?.json,
    signal: AbortSignal.timeout(
      /^(?:console$|capacity$|surveys(?:\/|$)|decisions\/|evidence\/|plans\/[^/]+\/(?:execution|transitions)$)/.test(
        path,
      )
        ? 30000
        : 9500,
    ),
    cache: "no-store",
  });
  if (!res.ok) {
    const detail = await res.json().catch(() => ({}));
    throw new ApiError(res.status, detail.code || "");
  }
  return { data: (await res.json()) as T, headers: res.headers };
}
export const latest = (c: Cluster) => c.History.at(-1);
export const fresh = (c: Cluster, o: Overview) =>
  !!c.History.length &&
  o.Now - latest(c)!.At < o.Freshness &&
  o.Now >= latest(c)!.At;
export function status(c: Cluster, o: Overview) {
  if (c.State !== "ACTIVE") return c.State;
  if (!fresh(c, o)) return "OFFLINE";
  if (!latest(c)?.Healthy) return "UNHEALTHY";
  return c.Alarms.some((a) => !a.Resolved) ? "WARNING" : "ACTIVE";
}
export const stateText: Record<string, string> = localizedLabels({
  RUNNING: "执行中",
  APPROVAL: "等待审批",
  AUTHORIZED: "已批准",
  DONE: "已完成",
  CANCELLED: "已取消",
  RESOLVED: "已恢复",
  ONGOING: "进行中",
  REGISTERED: "待启用",
  ACTIVE: "正常",
  DRAINING: "排空中",
  MAINTENANCE: "维护中",
  RETIRED: "已退役",
  OFFLINE: "失联",
  UNHEALTHY: "异常",
  WARNING: "告警",
  PENDING: "计算中",
  PROPOSED: "待审批",
  APPROVED: "已批准",
  RESERVED: "已预留",
  APPLYING: "下发中",
  VERIFYING: "验证中",
  COMMITTED: "已生效",
  COMPENSATING: "回收中",
  HOLD: "已冻结",
  REVOKED: "已撤销",
  UNKNOWN: "证据不足",
  BLOCKED: "已阻断",
  EXPIRED: "已过期",
  FAILED: "失败",
});
export const actionText: Record<string, string> = localizedLabels({
  REGISTER: "接入集群",
  EDIT: "编辑配置",
  ACTIVATE: "启用集群",
  DRAIN: "开始排空",
  MAINTAIN: "进入维护",
  RETIRE: "退役集群",
  ACK: "确认告警",
  RULES: "告警规则",
  APPROVE: "批准",
  RESERVE: "预留资源",
  APPLY: "执行首步",
  HOLD: "冻结",
  REVOKE: "撤销",
  COMPENSATE: "补偿回收",
});
export const fmt = (n: number) =>
  n.toLocaleString(locale, { maximumFractionDigits: 1 });
export const latencyText = (ms: number, singleToken = false) =>
  ms > 0 ? fmt(ms) + " ms" : singleToken ? tr("不适用") : tr("缺测");
export const clock = (ts: number) =>
  new Date(ts * 1000).toLocaleTimeString(locale, { hour12: false });
export const when = (ts: number, language: Locale = locale) =>
  new Date(ts * 1000).toLocaleString(language, { hour12: false });
export const age = (ts: number, o: Overview) => {
  const d = o.Now - ts;
  return d < 5
    ? tr("刚刚")
    : d < 60
      ? d + tr(" 秒前")
      : d < 3600
        ? Math.floor(d / 60) + tr(" 分钟前")
        : when(ts);
};
export function alarms(o: Overview): AlarmRow[] {
  return o.Clusters.flatMap((cluster) =>
    cluster.Alarms.map((a) => ({ ...a, cluster })),
  ).sort((a, b) => b.Opened - a.Opened);
}
export const metricName: Record<string, string> = localizedLabels({
  LATENCY_MISSING: "时延观测缺失",
  TTFT: "首 Token 延迟",
  TPOT: "逐 Token 延迟",
  GPU: "GPU 利用率",
  KV: "KV 缓存占用",
  UNHEALTHY: "健康检查失败",
  OFFLINE: "集群心跳超时",
});
export const unit = (k: string) =>
  ["GPU", "KV", "Util"].includes(k) ? "%" : " ms";
export type Context = {
  o: Overview;
  refresh: () => Promise<void>;
  go: (page: string) => void;
  open: (cluster: Cluster) => void;
  notify: (message: string) => void;
};
export function saveJSON(data: unknown, name: string) {
  const a = document.createElement("a");
  a.href = URL.createObjectURL(
    new Blob([JSON.stringify(data, null, 2)], { type: "application/json" }),
  );
  a.download = name + ".json";
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}
