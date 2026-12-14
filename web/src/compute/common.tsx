import { tr, localizedLabels } from "../i18n";
import { useEffect, useState, useRef } from "react";
import { request, uuid, type Context, fresh, latest } from "../api";
import { Empty } from "../ui";

export type Artifact = {
  RuntimeVersion?: string;
  WeightsDigest?: string;
  TokenizerDigest?: string;
  Model: string;
  Version: string;
  Engine: string;
  Image: string;
};
export type Scaling = {
  TargetActive?: number;
  MaxStep?: number;
  Priority?: number;
  PrewarmAt?: number;
  PrewarmUntil?: number;
  PrewarmReplicas?: number;
  Min: number;
  Max: number;
  TargetQueue: number;
  CooldownSec: number;
};
export type Release = {
  Hosts?: string[];
  Source?: string;
  SourceGeneration?: number;
  Service: string;
  Frozen?: boolean;
  PriorRevision?: number;
  Criteria?: { MinRequests: number; MaxErrorBPS: number; MinJointBPS: number };
  Cancel?: boolean;
  Spec: {
    ID: string;
    Cluster: string;
    Model: string;
    Version: string;
    Stage: string;
    SKU: string;
    MIG?: string;
    MinMemoryMiB?: number;
    MinReadySec?: number;
    Pack?: boolean;
    Topology?: string;
    Zone?: string;
    NodesPerReplica?: number;
    Parallel: number;
    Replicas: number;
    Auto: Scaling;
  };
  Artifact: Artifact;
  Version: number;
  Reserved: number;
  Generation: number;
  Weight: number;
  Changed: number;
  Prior: string;
  State: string;
  Observed: {
    Ready: number;
    Actual: number;
    Issue: string;
    RuntimeVersion?: string;
    VerifiedRanks?: number;
    PodHosts?: Record<string, number>;
    WeightsDigest?: string;
    TokenizerDigest?: string;
    Cleanup?: "ABSENT" | "STOPPED";
    Warm: boolean;
    Active: number;
    Queue: number;
    Measured: boolean;
  };
};
export type DeploymentWindow = {
  ID: string;
  Revision: number;
  From: number;
  Until: number;
  Requests: number;
  GroupRequests: number;
  Errors: number;
  Joint: number;
};
export type Site = {
  Schema: number;
  Apply: boolean;
  Images?: string[];
  Runtimes?: {
    Engine: string;
    Version: string;
    Image: string;
    Stages: string[];
    Handoff: boolean;
    MaxNodes?: number;
    WeightsDigest?: string;
    TokenizerDigest?: string;
  }[];
};
export type Snapshot = {
  DeviceConflict?: boolean;
  OwnerEpoch?: number;
  DeviceHash?: string;
  Pending?: Record<string, { RequestID: string; ResourceVersion: string }>;
  Principals?: Record<
    string,
    {
      ID: string;
      Version: string;
      Image: string;
      State: string;
      Changed: number;
    }
  >;
  Site?: Site;
  Windows?: Record<string, DeploymentWindow>;
  Cluster: string;
  UID: string;
  Source: string;
  Generation: number;
  At: number;
  DeviceUntil: number;
  Nodes: number;
  GPUs: number;
  Healthy: number;
  UsedMiB: number;
  MemoryMiB: number;
  ScalePlans?: {
    ID: string;
    Reason: string;
    Desired: number;
    Current: number;
  }[];
  Hardware: {
    MIG?: string;
    Hosts?: {
      Name: string;
      Zone: string;
      Units: number;
      NUMA: boolean;
      NVLink: boolean;
      MemoryMiB: number;
    }[];
    FreeBins?: number[];
    PlacementBlocked?: boolean;
    SKU: string;
    GPUs: number;
    Reserved: number;
    MemoryMiB: number;
  }[];
  Releases: Release[];
};
export type Dashboard = {
  Engines: { Name: string; Title: string; Entrypoint: string }[];
  Clusters: Snapshot[];
  Artifacts: Artifact[];
  UsedGPUs: number;
  QuotaGPUs: number;
  Freshness: number;
};
export type Inventory = {
  Site?: Site;
  At: number;
  Nodes: {
    UID: string;
    Name: string;
    Zone: string;
    Ready: boolean;
    GPUs: number;
    Devices: {
      UUID: string;
      SKU: string;
      NUMA: string;
      MIG: string;
      Parent: string;
      NVLink: string[];
      MemoryMiB: number;
      UsedMiB: number;
      Util: number;
      Healthy: boolean;
    }[];
  }[];
};

export function useSnapshot<T>(ctx: Context, path = "compute") {
  const [data, set] = useState<T>(),
    [error, fail] = useState(""),
    [key, reload] = useState(0);
  useEffect(() => {
    let stopped = false;
    request<T>(path)
      .then(({ data }) => {
        if (!stopped) {
          set(data);
          fail("");
        }
      })
      .catch((e) => {
        if (!stopped) fail(e.message);
      });
    return () => {
      stopped = true;
    };
  }, [ctx.o.Now, path, key]);
  return {
    data,
    error: error ? (
      <div className="error" role="alert">
        {error}
      </div>
    ) : !data ? (
      <Empty>{tr("正在读取算力清单…")}</Empty>
    ) : null,
    reload: () => reload((k) => k + 1),
  };
}
export function active(ctx: Context, data: Dashboard, s: Snapshot) {
  const c = ctx.o.Clusters.find((c) => c.ID === s.Cluster);
  return (
    !s.DeviceConflict &&
    c?.State === "ACTIVE" &&
    !("DrainPending" in c && c.DrainPending) &&
    (c.Generation || c.Version) === s.Generation &&
    fresh(c, ctx.o) &&
    latest(c)?.Healthy &&
    latest(c)?.GPUs === s.GPUs &&
    ctx.o.Now < s.DeviceUntil &&
    ctx.o.Now - s.At < data.Freshness &&
    s.Source === c.Source
  );
}

export type Finish = (message: string) => void;
export function value(fd: FormData, name: string) {
  return String(fd.get(name) || "").trim();
}
export function deviceName(v: { SKU: string; MIG?: string }) {
  return v.SKU + (v.MIG ? "/" + v.MIG : "");
}
export const reason: Record<string, string> = localizedLabels({
  "source-unavailable": "源部署已变化或尚未通过健康检查，请刷新后重选。",
  "destination-unavailable":
    "确认目标已转正并持续健康至少 30 秒，核对双方代际和版本后再试。",
  "drain-unconfirmed": "请先停流并等待旧路由过期后的空闲读回。",
  "budget-active": "资源池仍有授权占用，请先核销。",
  "no-placement": "允许的目标无法容纳全部部署。请核对设备余量、拓扑和运行时。",
  "invalid-schedule": "请检查批次内的部署标识、资源需求和备选范围。",
  "deployment-limit": "集群活跃部署数量已达上限。",
  "deployment-write-pending":
    "尚有未核实的 Kubernetes 写入。请等待代理读回或隔离旧写入后重试。",
  "device-conflict": "设备归属冲突，已暂停新增。请核对源集群和节点身份。",

  "model-referenced": "该版本仍被部署或回退记录引用。",
  "business-evidence-required":
    "当前修订缺少达标的业务窗口，请核对样本、错误率和联合达标率。",
  "invalid-criteria":
    "请核对验收标准，最高错误率和最低联合达标率之和不能超过 100%。",
  "group-frozen": "该发布组已停止接流。请先确认排空，再在原主版本上恢复。",
  "site-capability-required":
    "站点未开放此镜像或服务阶段。请核对代理权限和运行时清单。",
  "stale-target": "集群代际已更新，请重新核对部署目标。",
  "cluster-bound": "这个集群或 UID 已绑定，请核对授权记录。",
  "warmup-required": "预热尚未完成，或缺少完整的设备证据。",
  "readback-required": "请等待集群读回当前代际的副本数。",
  "canary-evidence-required":
    "请先执行灰度，等待至少 30 秒后收到新的健康证据。",
  "invalid-canary": "灰度需要同集群、同模型、同阶段的健康主版本。",
  "canary-in-progress": "同组仍有灰度部署，请先回退或转正。",
  "rollback-unavailable": "原部署已不可用，无法安全回退。",
  "version-exists": "该模型版本已经登记。",
  "invalid-artifact": "请检查版本和包含 sha256 摘要的镜像地址。",
  "deployment-exists": "该部署标识已被占用。",
  "invalid-deployment": "请检查部署标识、并行度和扩缩容范围。",
  "insufficient-devices": "当前硬件无法容纳所有副本及其并行组。",
  "gpu-quota": "项目 GPU 配额不足。",
  "invalid-replicas": "请输入与当前副本数不同且符合扩缩容策略的值。",
});
export function useMutation() {
  const last = useRef<{ signature: string; id: string } | null>(null);
  return async function mutate(
    path: string,
    body: Record<string, unknown>,
    version = 0,
  ) {
    const signature = JSON.stringify([path, version, body]);
    if (last.current?.signature !== signature)
      last.current = { signature, id: uuid() };
    try {
      await request(
        "compute/" + path,
        { ...body, RequestID: last.current.id, Version: version },
        version,
      );
      last.current = null;
    } catch (e) {
      if (e instanceof Error && reason[e.message])
        throw Error(reason[e.message]);
      throw e;
    }
  };
}
export function Engines({ data }: { data: Dashboard }) {
  return (
    <label>
      {tr("推理引擎")}
      <select name="Engine">
        {data.Engines.map((e) => (
          <option key={e.Name} value={e.Name}>
            {e.Title}
          </option>
        ))}
      </select>
    </label>
  );
}
export function Meter({ value }: { value: number }) {
  const v = Math.round(value);
  return (
    <div className="meter">
      <span>
        <i style={{ width: v + "%" }} />
      </span>
      {v}%
    </div>
  );
}
