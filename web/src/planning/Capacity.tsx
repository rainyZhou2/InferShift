import { PagedList } from "../PagedList";
import { useEffect, useState, useMemo } from "react";
import { Context, request, when, fmt } from "../api";
import { Shares } from "./Settlement";
import { Sheet, State } from "../ui";

type Reading = {
  Snapshot: string;
  State: string;
  At: number;
  Resources: Record<
    string,
    {
      Kind: string;
      Partition?: string;
      PhysicalFree: number;
      Reason: string;
      Protected: number;
      Pending: number;
      Backlog: number;
      Ceiling: number;
      Used: number;
      Free: number;
      Deficit: number;
    }
  >;
};

function Contents({ snapshot }: { snapshot: string }) {
  const [resource, choose] = useState("");
  const [result, set] = useState<Reading>(),
    [error, fail] = useState("");
  useEffect(() => {
    let active = true,
      timer: number;
    const read = async () => {
      try {
        const { data } = await request<Reading>("capacity");
        if (active) {
          if (data.Snapshot !== snapshot)
            throw new Error("规划版本已变更，等待控制台同步");
          set(data);
          fail("");
        }
      } catch (e) {
        if (active) {
          set(undefined);
          fail(e instanceof Error ? e.message : "容量不可用");
        }
      } finally {
        if (active) timer = window.setTimeout(read, 5000);
      }
    };
    void read();
    return () => {
      active = false;
      window.clearTimeout(timer);
    };
  }, [snapshot]);
  const rows = useMemo(
    () =>
      Object.entries(result?.Resources ?? {}).sort(
        ([a, x], [b, y]) => y.Deficit - x.Deficit || a.localeCompare(b),
      ),
    [result],
  );
  if (error) return <p role="alert">{error}</p>;
  if (!result) return <p>读取最新预留…</p>;
  return (
    <>
      <div className="between">
        <span>{when(result.At)} · 每 5 秒刷新</span>
        <State value={result.State} />
      </div>
      <p className="muted">
        PREFILL、DECODE 按 Token/s，LINK 按字节/s，KV
        按字节。承诺含在途，已占用含未释放的预留。余量仅供核对。
      </p>
      {resource && result.Resources[resource]?.Partition && (
        <>
          <button onClick={() => choose("")}>收起调拨记录</button>
          <Shares
            key={resource}
            name={resource}
            partition={result.Resources[resource].Partition!}
          />
        </>
      )}
      <PagedList
        label="资源"
        rows={rows}
        always
        search={([key, v], q) => (key + " " + v.Kind).toLowerCase().includes(q)}
      >
        {(page) => (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  {[
                    "资源",
                    "类型",
                    "保底",
                    "承诺",
                    "积压",
                    "新增上限",
                    "已占用",
                    "物理余量",
                    "可用余量",
                    "限制原因",
                    "超额",
                  ].map((k) => (
                    <th key={k}>{k}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {page.map(([key, r]) => (
                  <tr key={key}>
                    <td>
                      {r.Partition ? (
                        <button onClick={() => choose(key)}>
                          {key} · 调拨
                        </button>
                      ) : (
                        key
                      )}
                    </td>
                    <td>{r.Kind}</td>
                    {[r.Protected, r.Pending, r.Backlog, r.Ceiling, r.Used].map(
                      (v, i) => (
                        <td key={i}>{fmt(v)}</td>
                      ),
                    )}
                    <td>{fmt(r.PhysicalFree)}</td>
                    <td>{result.State === "UNKNOWN" ? "—" : fmt(r.Free)}</td>
                    <td>
                      {new Map([
                        ["pool-excluded", "关联池均已退出"],
                        ["resource-failed", "资源故障"],
                        ["exhausted", "无可用份额"],
                        ["unknown", "证据不足"],
                      ]).get(r.Reason) ?? "—"}
                    </td>
                    <td className={r.Deficit > 0 ? "critical" : undefined}>
                      {fmt(r.Deficit)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </PagedList>
    </>
  );
}
export function Capacity(ctx: Context) {
  const [open, toggle] = useState(false);
  if (
    !ctx.o.Catalog ||
    !["sre", "auditor", "approver", "operator", "executor"].includes(
      ctx.o.User.Role,
    )
  )
    return null;
  return (
    <>
      <button onClick={() => toggle(true)}>资源占用</button>
      {open && (
        <Sheet title="共享资源与预留" wide close={() => toggle(false)}>
          <Contents
            key={ctx.o.Catalog.Manifest.Snapshot}
            snapshot={ctx.o.Catalog.Manifest.Snapshot}
          />
        </Sheet>
      )}
    </>
  );
}
