import { tr, localizedLabels } from "../i18n";
import { useState, useRef } from "react";
import { Context, request, uuid } from "../api";
import { Panel, Sheet, useAction } from "../ui";
import { useResource } from "../useResource";
import { DownloadJSON, Rows, Summary } from "../insights/shared";
import "../insights/style.css";
import "./admin.css";

type Unit = {
  ID: string;
  Name: string;
  Parent: string;
  Owner: string;
  Quota: { GPUs: number; RPS: number; InFlight: number };
};
type Directory = { Version: number; Units: Unit[] };
const dimensions = ["GPUs", "RPS", "InFlight"] as const;
const names = localizedLabels({
  GPUs: "GPU 张数",
  RPS: "授权 RPS",
  InFlight: "授权并发",
});
const pattern = "[a-z0-9][a-z0-9\\-]{0,62}";
function Editor({
  d,
  unit,
  close,
  saved,
}: {
  d: Directory;
  unit?: Unit;
  close: () => void;
  saved: () => Promise<void>;
}) {
  const { busy, run, error } = useAction();
  const last = useRef({ hash: "", id: "" });
  const root = unit ? !unit.Parent : !d.Units.length;
  return (
    <Sheet title={unit ? tr("编辑单元") : tr("新增单元")} close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          const f = new FormData(e.currentTarget);
          const Unit = {
            ID: f.get("id"),
            Name: f.get("name"),
            Parent: f.get("parent") || "",
            Owner: f.get("owner") || "",
            Quota: Object.fromEntries(
              dimensions.map((k) => [k, Number(f.get(k))]),
            ),
          };
          const hash = JSON.stringify(Unit);
          if (hash !== last.current.hash) last.current = { hash, id: uuid() };
          run(async () => {
            await request(
              "organization",
              { RequestID: last.current.id, Version: d.Version, Unit },
              d.Version,
            );
            await saved();
            close();
          });
        }}
      >
        <div className="formGrid">
          <label>
            {tr("单元标识")}
            <input
              name="id"
              required
              pattern={pattern}
              readOnly={!!unit}
              defaultValue={unit?.ID}
            />
          </label>
          <label>
            {tr("单元名称")}
            <input
              name="name"
              required
              maxLength={80}
              defaultValue={unit?.Name}
            />
          </label>
        </div>
        {!root && (
          <>
            <div className="formGrid">
              <label>
                {tr("上级组织")}
                <select name="parent" defaultValue={unit?.Parent} required>
                  {d.Units.filter((v) => !v.Owner && v.ID !== unit?.ID).map(
                    (v) => (
                      <option key={v.ID} value={v.ID}>
                        {v.Name} · {v.ID}
                      </option>
                    ),
                  )}
                </select>
              </label>
              <label>
                {tr("初始管理员")}
                <input
                  name="owner"
                  pattern={pattern}
                  readOnly={!!unit}
                  defaultValue={unit?.Owner}
                  placeholder={tr("留空创建子组织")}
                />
              </label>
            </div>
            <small>
              {tr(
                "填写初始管理员会启用同标识项目的成员限制。后续成员由项目管理员维护。",
              )}
            </small>
          </>
        )}
        <div className="quotaGrid">
          {dimensions.map((k) => (
            <label key={k}>
              {names[k]}
              <input
                name={k}
                type="number"
                min="1"
                max={k === "GPUs" ? 1e8 : 1e9}
                required
                defaultValue={unit?.Quota[k] ?? 1}
              />
            </label>
          ))}
        </div>
        <small>{tr("子级额度之和不得超过上级。已占用的额度须先回收。")}</small>
        {error}
        <footer>
          <button className="primary" disabled={busy}>
            {tr("保存单元")}
          </button>
        </footer>
      </form>
    </Sheet>
  );
}

export default function Organization({ o }: Context) {
  const {
    data: d,
    error,
    reload,
  } = useResource<Directory>("organization", 15000);
  const [editing, edit] = useState<{ d: Directory; unit?: Unit }>();
  if (error || !d)
    return (
      <Panel title={tr("组织目录")}>
        <p className="insPad">
          {error
            ? tr("只有当前租户配置的目录管理员可以查看和分配额度。") + error
            : tr("正在读取组织目录…")}
        </p>
      </Panel>
    );
  const root = d.Units.find((v) => !v.Parent);
  const children = d.Units.filter((v) => v.Parent === root?.ID);
  function rows(parent: string, depth: number): React.ReactNode {
    return d!.Units.filter((v) => v.Parent === parent).flatMap((v) => [
      <tr key={v.ID}>
        <td style={{ paddingLeft: 18 + depth * 18 }}>{v.Name}</td>
        <td>{v.ID}</td>
        <td>{v.Owner ? tr("项目") : tr("组织")}</td>
        <td>{v.Owner || "—"}</td>
        {dimensions.map((k) => (
          <td key={k}>{v.Quota[k]}</td>
        ))}
        <td>
          <button onClick={() => edit({ d: d!, unit: v })}>{tr("编辑")}</button>
        </td>
      </tr>,
      rows(v.ID, depth + 1),
    ]);
  }
  return (
    <div className="insight">
      <Summary
        items={[
          [tr("租户"), o.User.Tenant, tr("目录版本 ") + d.Version],
          ...dimensions.map((k): [string, string, string] => [
            names[k],
            root ? String(root.Quota[k]) : "—",
            tr("一级已分配 ") + children.reduce((n, v) => n + v.Quota[k], 0),
          ]),
        ]}
      />
      <Panel
        title={tr("组织目录")}
        action={
          <div className="insRow">
            <DownloadJSON title={tr("导出目录")} data={d} name="organization" />
            <button className="primary" onClick={() => edit({ d })}>
              {tr("新增单元")}
            </button>
          </div>
        }
      >
        {root ? (
          <Rows
            headers={[
              tr("名称"),
              tr("标识"),
              tr("类型"),
              tr("初始管理员"),
              ...dimensions.map((k) => names[k]),
              tr("操作"),
            ]}
          >
            {rows("", 0)}
          </Rows>
        ) : (
          <p className="insPad">
            {tr(
              "先为租户设置根组织和总额度，再向子组织或项目分配。仅管理已入册的项目。",
            )}
          </p>
        )}
      </Panel>
      {editing && (
        <Editor {...editing} close={() => edit(undefined)} saved={reload} />
      )}
    </div>
  );
}
