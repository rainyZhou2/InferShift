// Catalog samples have at most ten seconds of validity. A subsequent sample
// cannot extend a recommendation computed from an earlier observation.
export function previewWarning(
  result: {
    Version: number;
    At: number;
    Paths: { Target: string; Decode: string }[];
  },
  version: number,
  nodes: { ID: string; Until: number }[],
  now: number,
) {
  if (result.Version !== version)
    return "策略已变更，以下是旧版本的预览。请按当前策略重新预览。";
  if (now < result.At) return "预览时间晚于当前控制面时间，请核对时钟。";
  const active = new Set(nodes.filter((n) => n.Until > now).map((n) => n.ID));
  if (
    result.Paths.some(
      (p) => !active.has(p.Target) || (p.Decode && !active.has(p.Decode)),
    )
  )
    return "候选部署已过期或移出就绪列表。以下仅保留历史预览。";
  if (now - result.At >= 10) return "这次预览的观测已过期，请重新预览。";
  return "";
}
