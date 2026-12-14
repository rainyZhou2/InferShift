import { tr } from "../i18n";
import { useState } from "react";
import {
  type Artifact,
  type Dashboard,
  type Site,
  type Snapshot,
  value,
} from "./common";

export function ArtifactFields() {
  const [bind, setBind] = useState(false);
  return (
    <>
      <label>
        <span>
          <input
            type="checkbox"
            checked={bind}
            onChange={(e) => setBind(e.target.checked)}
          />{" "}
          {tr("绑定运行时和模型文件")}
        </span>
      </label>
      {bind && (
        <>
          <label>
            {tr("运行时版本")}
            <input
              name="RuntimeVersion"
              pattern="[a-zA-Z0-9][a-zA-Z0-9_.+\-]{0,63}"
              maxLength={64}
              required
            />
          </label>
          <label>
            {tr("权重摘要")}
            <input
              name="WeightsDigest"
              pattern="sha256:[0-9a-f]{64}"
              placeholder="sha256:…"
              required
            />
          </label>
          <label>
            {tr("分词器摘要")}
            <input
              name="TokenizerDigest"
              pattern="sha256:[0-9a-f]{64}"
              placeholder="sha256:…"
              required
            />
          </label>
          <small>
            {tr(
              "配置以后，站点清单和运行中每个 Pod 的读回都必须匹配。多节点部署必须填写这三项。",
            )}
          </small>
        </>
      )}
    </>
  );
}

export function binding(f: FormData) {
  return f.has("RuntimeVersion")
    ? {
        RuntimeVersion: value(f, "RuntimeVersion"),
        WeightsDigest: value(f, "WeightsDigest"),
        TokenizerDigest: value(f, "TokenizerDigest"),
      }
    : {};
}

export function runtimeFor(
  site: Site | undefined,
  a: Artifact | undefined,
  stage: string,
) {
  if (!a || !site?.Apply) return;
  return site.Runtimes?.find(
    (v) =>
      v.Engine === a.Engine &&
      v.Image === a.Image &&
      v.Stages.includes(stage) &&
      (!a.RuntimeVersion || a.RuntimeVersion === v.Version) &&
      a.WeightsDigest === v.WeightsDigest &&
      a.TokenizerDigest === v.TokenizerDigest,
  );
}

export function Fragmentation({
  hardware,
}: {
  hardware?: Snapshot["Hardware"][number];
}) {
  if (!hardware) return null;
  const free = hardware.FreeBins ?? [];
  if (hardware.PlacementBlocked || !free.length)
    return <small>{tr("当前型号缺少可用放置证据。")}</small>;
  const largest = Math.max(...free);
  return (
    <small>
      {tr("单节点最大连续可放置 ")}
      {largest} {hardware.MIG ? tr("个分片") : tr("张整卡")}
      {tr(" · 还有")} {free.filter((n) => n > 0).length}{" "}
      {tr("台节点有空位。按当前预留估算，实际放置以集群读回为准。")}
    </small>
  );
}

export function compatible(
  data: Dashboard,
  site: Site | undefined,
  artifact: Artifact | undefined,
  stage: string,
) {
  if (!artifact) return false;
  if (!site) return !artifact.RuntimeVersion;
  if (!site.Apply || (site.Images && !site.Images.includes(artifact.Image)))
    return false;
  return site.Runtimes?.length
    ? !!runtimeFor(site, artifact, stage)
    : !artifact.RuntimeVersion &&
        stage === "unified" &&
        !!data.Engines.find((e) => e.Name === artifact.Engine)?.Entrypoint;
}
