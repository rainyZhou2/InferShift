import { tr } from "./i18n";
import { authHeaders, request, Overview, Cluster } from "./api";

// Older stored cluster records can contain null slices. Normalize only
// collection fields, leaving missing measurements and timestamps untouched.
function normalizeCluster(c: Cluster) {
  c.History ??= [];
  c.Alarms ??= [];
  c.Events ??= [];
}

export async function snapshot() {
  const { data } = await request<Overview>("console");
  let next = data.Next;
  while (next) {
    const page = await request<{ Next: string; Clusters: Cluster[] }>(
      "fleet?after=" + encodeURIComponent(next),
    );
    if (page.data.Next && page.data.Next <= next)
      throw new Error(tr("集群分页游标未推进"));
    data.Clusters.push(...page.data.Clusters);
    next = page.data.Next;
  }
  data.Clusters.forEach(normalizeCluster);
  data.Next = "";
  return data;
}
export function merge(
  o: Overview,
  delta: { Now: number; Clusters: Cluster[] },
) {
  const rows = new Map(o.Clusters.map((c) => [c.ID, c]));
  for (const c of delta.Clusters) {
    normalizeCluster(c);
    const old = rows.get(c.ID);
    if (
      !old ||
      c.Version > old.Version ||
      (c.Version === old.Version &&
        (c.History.at(-1)?.At ?? 0) >= (old.History.at(-1)?.At ?? 0))
    )
      rows.set(c.ID, c);
  }
  return {
    ...o,
    Now: Math.max(o.Now, delta.Now),
    Clusters: [...rows.values()],
  };
}
export function subscribe(
  refresh: () => Promise<boolean>,
  patch: (delta: { Now: number; Clusters: Cluster[] }) => boolean,
  pulse: (now: number) => void,
) {
  const ctl = new AbortController();
  let after = "",
    resync = false,
    backoff = 500,
    timer = 0;
  async function listen() {
    let delay = 500;
    try {
      if (resync) {
        if (!(await refresh())) throw new Error("snapshot-incomplete");
        if (ctl.signal.aborted) return;
        resync = false;
      }
      const headers = authHeaders();
      if (after) headers.set("Last-Event-ID", after);
      const response = await fetch("/v1/stream", {
        headers,
        cache: "no-store",
        signal: AbortSignal.any([ctl.signal, AbortSignal.timeout(39000)]),
      });
      if (!response.ok || !response.body) throw new Error();
      const reader = response.body
        .pipeThrough(new TextDecoderStream())
        .getReader();
      let buffer = "";
      try {
        while (!ctl.signal.aborted) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += value;
          const frames = buffer.split("\n\n");
          buffer = frames.pop()!;
          for (const frame of frames) {
            if (ctl.signal.aborted) return;
            const event = frame.match(/^event: (.*)$/m)?.[1],
              id = frame.match(/^id: (\d+)$/m)?.[1];
            const data = JSON.parse(
              frame.match(/^data: (.*)$/m)?.[1] ?? "null",
            );
            if (event === "refresh" || event === "reauth") {
              if (!(await refresh())) throw new Error("snapshot-incomplete");
            } else if (event === "clusters") {
              if (!after || !patch(data)) throw new Error("snapshot-required");
            } else if (event === "pulse") {
              backoff = 500;
              pulse(data);
              continue;
            } else if (id) throw new Error("unknown-change");
            if (id) after = id;
            backoff = 500;
          }
        }
      } finally {
        await reader.cancel();
      }
    } catch {
      if (ctl.signal.aborted) return;
      after = "";
      resync = true;
      delay = backoff;
      backoff = Math.min(5000, backoff * 2);
    }
    if (!ctl.signal.aborted) timer = window.setTimeout(listen, delay);
  }
  listen();
  return () => {
    ctl.abort();
    clearTimeout(timer);
  };
}
