import { tr, localizedLabels } from "../i18n";
import { useState } from "react";
import { request, uuid, when } from "../api";
import { useAction } from "../ui";

const actions = localizedLabels({
  PUBLISH: "发布标定",
  INVALIDATE: "因漂移停用",
  WITHDRAW: "撤回并恢复前版",
});
type Action = keyof typeof actions;
export type Release = {
  Actor: string;
  At: number;
  Action: Action;
  Manifest: { Calibration: string; CalibrationVersion: number };
};

export function CalibrationRelease({
  job,
  operator,
  reload,
}: {
  job: {
    ID: string;
    Version: number;
    ReportHash?: string;
    Review?: { Candidate?: string };
    Releases?: Release[];
  };
  operator: boolean;
  reload: () => void;
}) {
  const { busy, run, error } = useAction();
  const [keys] = useState(() => ({
    PUBLISH: uuid(),
    INVALIDATE: uuid(),
    WITHDRAW: uuid(),
  }));
  const [pending, choose] = useState<Action>();
  const candidate = job.Review?.Candidate;
  if (!candidate) return null;
  const history = job.Releases ?? [];
  const last = history[history.length - 1]?.Action;
  const allowed: Action[] = !last
    ? ["PUBLISH"]
    : last === "PUBLISH"
      ? ["INVALIDATE", "WITHDRAW"]
      : last === "INVALIDATE"
        ? ["WITHDRAW"]
        : [];
  const submit = (Action: Action) =>
    run(async () => {
      await request(
        "insights/jobs/" + job.ID + "/release",
        {
          RequestID: keys[Action],
          Action,
          ReportHash: job.ReportHash,
          Candidate: candidate,
          Version: job.Version,
        },
        job.Version,
      );
      choose(undefined);
      reload();
    });
  return (
    <div>
      <small>{tr("复核版本摘要")}</small>
      <code>{candidate}</code>
      {history.map((r) => (
        <p key={r.Action}>
          {when(r.At)} · {r.Actor} · {actions[r.Action]}
          {tr(" · 标定版本")} {r.Manifest.CalibrationVersion}
          <code>{r.Manifest.Calibration}</code>
        </p>
      ))}
      {!last && (
        <p className="note">
          {tr(
            "发布需每个标定键至少 3 个留出样本，占比不低于 20%，且最近一次留出测量仍在快照时效内。",
          )}
        </p>
      )}
      {operator && (
        <div className="flex wrap">
          {allowed.map((k) => (
            <button disabled={busy} key={k} onClick={() => choose(k)}>
              {actions[k]}
            </button>
          ))}
        </div>
      )}
      {pending && allowed.includes(pending) && (
        <div role="alert">
          <p className="warning">
            {pending === "PUBLISH"
              ? tr("新标定将用于后续容量规划。原有配额需独立核验。")
              : pending === "INVALIDATE"
                ? tr("停用后，缺少有效标定的规划会返回证据不足。")
                : tr("将按更高版本号发布此前标定。部署和负载必须仍然匹配。")}
          </p>
          <div className="flex wrap">
            <button disabled={busy} onClick={() => choose(undefined)}>
              {tr("取消")}
            </button>
            <button disabled={busy} onClick={() => submit(pending)}>
              {tr("确认{action}").replace("{action}", actions[pending])}
            </button>
          </div>
        </div>
      )}
      {error}
    </div>
  );
}
