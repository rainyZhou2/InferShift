import { tr } from "../i18n";
import { useState } from "react";
import { type Context, saveJSON, when } from "../api";
import { Empty, Sheet, useAction } from "../ui";
import {
  type Artifact,
  type Finish,
  type Release,
  useMutation,
  useSnapshot,
} from "./common";

type RecordRow = {
  RequestID: string;
  Actor: string;
  At: number;
  Digest: string;
  Artifact: Artifact;
  Deployment?: Release;
};

export function History({ ctx, close }: { ctx: Context; close: () => void }) {
  const [after, set] = useState("");
  return (
    <Sheet title={tr("发布归档")} close={close}>
      <HistoryPage key={after} ctx={ctx} after={after} jump={set} />
    </Sheet>
  );
}

function HistoryPage({
  ctx,
  after,
  jump,
}: {
  ctx: Context;
  after: string;
  jump: (s: string) => void;
}) {
  const { data, error } = useSnapshot<{ Items: RecordRow[]; Next: string }>(
    ctx,
    "compute/history?after=" + encodeURIComponent(after),
  );
  return (
    <>
      {error}
      {data &&
        (data.Items.length ? (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  <th>{tr("归档对象")}</th>
                  <th>{tr("操作人")}</th>
                  <th>{tr("归档时间")}</th>
                  <th>{tr("校验证据")}</th>
                </tr>
              </thead>
              <tbody>
                {data.Items.map((row) => (
                  <tr key={row.RequestID}>
                    <td>
                      {row.Deployment?.Spec.ID ||
                        row.Artifact.Model + " · " + row.Artifact.Version}
                    </td>
                    <td>{row.Actor}</td>
                    <td>{when(row.At)}</td>
                    <td>
                      <button
                        className="link"
                        title={row.Digest}
                        onClick={() => saveJSON(row, row.RequestID)}
                      >
                        {tr("导出")}
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <Empty>{tr("暂无发布归档")}</Empty>
        ))}
      <footer>
        {after && <button onClick={() => jump("")}>{tr("首页")}</button>}
        {data?.Next && (
          <button onClick={() => jump(data.Next)}>{tr("下一页")}</button>
        )}
      </footer>
    </>
  );
}

export function ArchiveModel({
  name,
  finish,
  close,
}: {
  name: string;
  finish: Finish;
  close: () => void;
}) {
  const { busy, error, run } = useAction();
  const mutate = useMutation();
  const [Model, ArtifactVersion] = name.split("/");
  return (
    <Sheet title={tr("归档模型版本")} close={close}>
      <p>
        {tr("归档 ")}
        {name}{" "}
        {tr(
          "后，该版本将退出可部署列表，原版本号不可复用。请先归档引用它的部署。",
        )}
      </p>
      {error}
      <footer>
        <button onClick={close}>{tr("取消")}</button>
        <button
          className="primary"
          disabled={busy}
          onClick={() =>
            run(async () => {
              await mutate("model-archives", { Model, ArtifactVersion }, 1);
              finish(tr("模型版本已归档"));
            })
          }
        >
          {tr("确认归档")}
        </button>
      </footer>
    </Sheet>
  );
}
