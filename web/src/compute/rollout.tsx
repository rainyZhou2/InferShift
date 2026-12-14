import { tr, localizedLabels } from "../i18n";
import { fmt, when } from "../api";
import { type Dashboard, type Release, value } from "./common";

const messages: Record<string, string> = localizedLabels({
  ABORT:
    "同集群、同模型和同阶段的所有接流部署将停止接收新流量。预留与既有授权需单独核验。",
  CANCEL:
    "取消后无法再次扩容。代理将隔离旧代际，等实际副本和 Pod 归零后释放预留。",
  RESTORE: "仅恢复最近已验收的版本及镜像。请先等待排空后的健康读回。",
  RESUME:
    "恢复原主版本的候选权重。需所有冻结成员排空、原主版本健康且无授权占用。",
  SCALE:
    "扩容只保留尚未过期且已验证的存量。新一轮读回不完整时将暂停接流，建议预先准备冗余。缩容前先将权重降至零。旧快照 8 秒有效期结束后，须收到新的空闲读回才可缩容，确认实际副本数后才释放预留。",
  ARCHIVE:
    "需确认实际和期望副本为零、无预留且没有回退引用。归档后保留证据与部署标识，不再下发任务。",
  PREPARE:
    "蓝绿预备会锁定验收标准和当前主版本。新版本权重保持为零，由站点在隔离入口采集业务验证窗口。",
  BLUE_GREEN:
    "切换前将核验预备时锁定的主版本、实际业务窗口和双方健康证据。原版本保持预热以供回退。",
  DRAIN: "停止向此版本分配新请求。请另行确认存量请求排空。",
  ROLLBACK: "确认原版本仍可用后，将当前版本候选权重降至零并恢复原版本。",
});

export function rolloutHint(action: string) {
  return (
    messages[action] ||
    tr(
      "候选权重不保证流量比例。替换主版本需双方持续健康至少 30 秒，并由独立观测窗口证明达到验收标准。",
    )
  );
}

export function CriteriaFields({ peer }: { peer: Release }) {
  return (
    <>
      <small>
        {tr("锁定原主版本 ")}
        {peer.Spec.ID}
        {tr(" · 修订 ")}
        {peer.Version}
      </small>
      <div className="formGrid">
        <label>
          {tr("最低请求数")}
          <input
            name="MinRequests"
            type="number"
            min="1"
            max="1000000000"
            required
          />
        </label>
        <label>
          {tr("最高错误率（%）")}
          <input
            name="MaxError"
            type="number"
            min="0"
            max="99.99"
            step="0.01"
            required
          />
        </label>
        <label>
          {tr("最低联合达标率（%）")}
          <input
            name="MinJoint"
            type="number"
            min="0.01"
            max="100"
            step="0.01"
            required
          />
        </label>
      </div>
    </>
  );
}

export function criteria(form: FormData, peer: Release) {
  return {
    Peer: peer.Spec.ID,
    PeerVersion: peer.Version,
    Criteria: {
      MinRequests: +value(form, "MinRequests"),
      MaxErrorBPS: Math.round(+value(form, "MaxError") * 100),
      MinJointBPS: Math.round(+value(form, "MinJoint") * 100),
    },
  };
}

export function Evidence({
  release,
  data,
  now,
}: {
  release: Release;
  data: Dashboard;
  now: number;
}) {
  const w = data.Clusters.find((c) => c.Cluster === release.Spec.Cluster)
    ?.Windows?.[release.Spec.ID];
  const current =
    w &&
    w.Revision === release.Version &&
    w.Until <= now &&
    now - w.Until < data.Freshness;
  const c = release.Criteria;
  const pct = (n: number, d: number) => ((100 * n) / d).toFixed(2) + "%";
  return (
    <>
      <h3>{tr("业务验证")}</h3>
      {c && (
        <small>
          {tr("至少 ")}
          {fmt(c.MinRequests)}
          {tr(" 个请求 · 错误率 ≤ ")}
          {c.MaxErrorBPS / 100}
          {tr("% · 联合达标率 ≥ ")}
          {c.MinJointBPS / 100}%
        </small>
      )}
      {current && w.Requests > 0 ? (
        <p className="note">
          {when(w.From)} – {when(w.Until)}
          {tr(" · 实际请求 ")}
          {fmt(w.Requests)}
          {tr(" / 组内")} {fmt(w.GroupRequests)}
          {tr(" · 占比 ")}
          {pct(w.Requests, w.GroupRequests)}
          {tr(" · 错误率 ")}
          {pct(w.Errors, w.Requests)}
          {tr(" · 联合达标率")} {pct(w.Joint, w.Requests)}
        </p>
      ) : (
        <p className="note">{tr("待验证 · 当前修订暂无有效业务样本")}</p>
      )}
    </>
  );
}
