import type { Decision, PlanEvidence } from "../api";

export type Limit = Decision["steps"][number]["limits"][number];

export const routeName = (l: Limit) =>
  [l.ingress, l.pool, l.trafficClass].join("/");

export const isDigest = (s?: string | null) =>
  typeof s === "string" && /^sha256:[0-9a-f]{64}$/.test(s);

// Control-plane hashes use lexicographic key ordering, including numeric pool IDs.
function canonical(value: unknown): string {
  if (!value || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return "[" + value.map(canonical).join(",") + "]";
  const row = value as Record<string, unknown>;
  return (
    "{" +
    Object.keys(row)
      .sort()
      .map((key) => JSON.stringify(key) + ":" + canonical(row[key]))
      .join(",") +
    "}"
  );
}

async function matches(value: unknown, digest: string) {
  const bytes = new TextEncoder().encode(canonical(value));
  const sum = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
  return (
    digest ===
    "sha256:" + Array.from(sum, (n) => n.toString(16).padStart(2, "0")).join("")
  );
}

export async function completeManifest(
  d: Decision,
  proof: PlanEvidence,
  planDigest: string,
) {
  const shards = proof?.AtomicShards,
    first = d.steps[0];
  if (
    d.mode !== "Guarded" ||
    d.verdict !== "CANDIDATE" ||
    !d.atomicDigest ||
    !isDigest(d.atomicDigest) ||
    first?.offsetSec !== 0 ||
    !Array.isArray(first.limits) ||
    first.limits.length > 4096 ||
    !Array.isArray(shards) ||
    shards.length < 2 ||
    shards.length > 2000 ||
    !proof.Cells ||
    Object.keys(proof.Cells).length !== shards.length ||
    !proof.Charges ||
    !crypto.subtle
  )
    return false;

  const routes = new Map<string, string[]>(),
    unique = new Set<string>();
  for (const l of first.limits) {
    const name = routeName(l);
    if (unique.has(name)) return false;
    unique.add(name);
    if (!routes.has(l.ingress)) routes.set(l.ingress, []);
    routes.get(l.ingress)!.push(name);
  }
  const totals = new Map<string, number>();
  let last = "";
  for (const shard of shards) {
    if (!shard || !isDigest(shard.Digest) || shard.Ingress <= last)
      return false;
    last = shard.Ingress;
    const rows = routes.get(last),
      cell = proof.Cells[last];
    if (
      !rows ||
      rows.length > 256 ||
      !Array.isArray(shard.Routes) ||
      shard.Routes.length !== rows.length ||
      !Array.isArray(cell) ||
      cell.length !== rows.length ||
      !shard.Charges ||
      !Object.keys(shard.Charges).length ||
      rows.some((r, i) => r !== shard.Routes[i] || r !== cell[i])
    )
      return false;
    for (const [key, n] of Object.entries(shard.Charges)) {
      const sum = (totals.get(key) ?? 0) + n;
      if (!Number.isSafeInteger(n) || n <= 0 || !Number.isSafeInteger(sum))
        return false;
      totals.set(key, sum);
    }
    routes.delete(last);
  }
  if (routes.size || totals.size !== Object.keys(proof.Charges).length)
    return false;
  for (const [key, total] of totals)
    if (proof.Charges[key] !== total) return false;
  return (
    (await matches(d, planDigest)) &&
    (await matches(proof, d.proof)) &&
    (await matches(shards, d.atomicDigest))
  );
}
