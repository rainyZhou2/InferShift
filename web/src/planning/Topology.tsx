import { tr } from "../i18n";
import { PagedList } from "../PagedList";
import { useRef, useState } from "react";
import { Context, request, uuid, when, saveJSON } from "../api";
import { Sheet, useAction } from "../ui";

type Resource = {
  Kind: string;
  Capacity: number;
  Protected: number;
  Pending: number;
  Backlog: number;
};
type Preview = {
  Snapshot: string;
  Digest: string;
  Requester: string;
  Revision: number;
  AsOf: number;
  Excluded: string[];
  Added: string[];
  Removed: string[];
  Sources: Record<
    string,
    { Cluster: string; Generation: number; Sequence: number; Watermark: number }
  >;
  Deltas: { Key: string; Before: Resource; After: Resource }[];
};

function amount(v: Resource) {
  return [v.Capacity, v.Protected, v.Pending, v.Backlog].join(" / ");
}
export function Topology(ctx: Context) {
  const [open, setOpen] = useState(false),
    [preview, set] = useState<Preview>(),
    [digest, change] = useState("");
  const { busy, error, run } = useAction(),
    id = useRef(uuid());
  const o = ctx.o,
    approver = o.User.Role === "approver";
  if (
    !o.Catalog ||
    !["sre", "approver"].includes(o.User.Role) ||
    o.Environment === "lab"
  )
    return null;
  const snapshot = o.Catalog.Manifest.Snapshot;
  function read() {
    run(async () => {
      const v = approver
        ? (await request<Preview>("surveys/" + encodeURIComponent(digest))).data
        : (
            await request<Preview>("surveys", {
              Action: "PREVIEW",
              Snapshot: snapshot,
              RequestID: id.current,
              Digest: "",
            })
          ).data;
      id.current = uuid();
      if (approver && v.Digest !== digest)
        throw new Error(tr("返回的快照摘要与待审摘要不一致。"));
      set(v);
    });
  }
  function publish(v: Preview) {
    run(async () => {
      await request("surveys", {
        Action: "PUBLISH",
        Snapshot: v.Snapshot,
        Digest: v.Digest,
        RequestID: id.current,
      });
      id.current = uuid();
      setOpen(false);
      ctx.notify(tr("规划输入已发布"));
      await ctx.refresh();
    });
  }
  return (
    <>
      <button
        onClick={() => {
          set(undefined);
          setOpen(true);
        }}
      >
        {tr("拓扑快照")}
      </button>
      {open && (
        <Sheet
          wide
          title={tr("物理拓扑与容量快照")}
          close={() => setOpen(false)}
        >
          <p className="muted">
            {tr("当前版本 ")}
            {o.Catalog.Manifest.Revision}
            {tr(" · 新版本须经独立审批，有预留时禁止切换。")}
          </p>
          {approver && (
            <label>
              {tr("待审快照摘要")}
              <input
                value={digest}
                onChange={(e) => {
                  change(e.target.value.trim());
                  set(undefined);
                }}
              />
            </label>
          )}
          <button
            disabled={
              busy || (approver && !/^sha256:[a-f0-9]{64}$/.test(digest))
            }
            onClick={read}
          >
            {approver ? tr("读取待审差异") : tr("生成差异预览")}
          </button>
          {error}
          {preview && (
            <>
              <h3>
                {tr("版本 ")}
                {preview.Revision} · {preview.Requester}
                {tr(" · 水位")} {when(preview.AsOf)}
              </h3>
              <code>{preview.Digest}</code>
              {(
                [
                  [tr("新增或变更的依赖节点"), preview.Added],
                  [tr("移除的节点"), preview.Removed],
                  [tr("停用的资源池"), preview.Excluded],
                ] as const
              ).map(([label, list]) => (
                <div key={label}>
                  <strong>
                    {label} · {list.length}
                  </strong>
                  <PagedList
                    label={label}
                    rows={list}
                    search={(id, q) => id.includes(q)}
                  >
                    {(rows) => <p>{rows.join(tr("、")) || tr("无")}</p>}
                  </PagedList>
                </div>
              ))}
              <PagedList
                label={tr("采集来源")}
                rows={Object.entries(preview.Sources)}
                search={([id, v], q) => id.includes(q) || v.Cluster.includes(q)}
              >
                {(rows) => (
                  <div className="scroll">
                    <table>
                      <thead>
                        <tr>
                          <th>{tr("资源池")}</th>
                          <th>{tr("集群")}</th>
                          <th>{tr("代际 / 序号")}</th>
                          <th>{tr("采集水位")}</th>
                        </tr>
                      </thead>
                      <tbody>
                        {rows.map(([id, v]) => (
                          <tr key={id}>
                            <td>{id}</td>
                            <td>{v.Cluster}</td>
                            <td>
                              {v.Generation} / {v.Sequence}
                            </td>
                            <td>{when(v.Watermark)}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </PagedList>
              <h3>{tr("容量 / 保底 / 外部与在途 / 积压")}</h3>
              <PagedList
                label={tr("容量差异")}
                rows={preview.Deltas}
                search={(d, q) =>
                  d.Key.includes(q) || d.After.Kind.toLowerCase().includes(q)
                }
              >
                {(rows) => (
                  <div className="scroll">
                    <table>
                      <thead>
                        <tr>
                          <th>{tr("资源")}</th>
                          <th>{tr("变更前")}</th>
                          <th>{tr("变更后")}</th>
                        </tr>
                      </thead>
                      <tbody>
                        {rows.map((d) => (
                          <tr key={d.Key}>
                            <td>
                              {d.Key} · {d.After.Kind}
                            </td>
                            <td>{amount(d.Before)}</td>
                            <td>{amount(d.After)}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </PagedList>
              <footer>
                <button
                  onClick={() => saveJSON(preview, preview.Digest.slice(-12))}
                >
                  {tr("下载差异")}
                </button>
                {approver && (
                  <button
                    className="primary"
                    disabled={
                      busy ||
                      preview.Requester === o.User.Subject ||
                      preview.Snapshot !== snapshot ||
                      preview.Digest !== digest
                    }
                    onClick={() => publish(preview)}
                  >
                    {tr("审批并发布当前摘要")}
                  </button>
                )}
              </footer>
            </>
          )}
        </Sheet>
      )}
    </>
  );
}
