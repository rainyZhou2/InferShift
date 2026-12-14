import { tr, localizedLabels } from "../i18n";
import { useState } from "react";
import { Context, fmt, request, saveJSON, uuid, when } from "../api";
import { Panel, Sheet, Empty, useAction } from "../ui";
import { useResource } from "../useResource";
import {
  Activity,
  ArrowRight,
  KeyRound,
  UsersRound,
  ShieldCheck,
} from "lucide-react";
import "./admin.css";
import { useSubmission } from "../operations/submission";

type Quota = { GPUs: number; RPS: number; InFlight: number };
type Member = {
  Subject: string;
  Role: string;
  Disabled: boolean;
  External: string;
};
type Profile = {
  Version: number;
  Project: string;
  Organization: string;
  Enforced: boolean;
  Quota: Quota;
  Members: Member[];
};
type Key = {
  ID: string;
  Role: string;
  Subject: string;
  Certificate: string;
  Expires: number;
  Revoked: number;
};
type AccessView = {
  OrganizationCap?: Quota;
  Profile: Profile;
  Usage: Quota;
  Credentials: Key[];
  Certificate: string;
  Next: string;
};
const roles: Record<string, string> = localizedLabels({
  operator: "项目管理员",
  sre: "可靠性工程师",
  approver: "审批员",
  executor: "执行员",
  auditor: "审计员",
  observer: "采集服务",
  automation: "自动化服务",
});
const limits = localizedLabels({
  GPUs: "GPU 张数",
  RPS: "授权 RPS",
  InFlight: "授权并发",
});
const dimensions = Object.keys(limits) as (keyof Quota)[];
const pattern = "[a-z0-9][a-z0-9\\-]{0,62}";
function Edit({
  p,
  cap,
  close,
  save,
}: {
  p: Profile;
  cap?: Quota;
  close: () => void;
  save: () => Promise<void>;
}) {
  const [members, change] = useState(p.Members ?? []);
  const { busy, run, error } = useAction();
  return (
    <Sheet wide title={tr("编辑项目")} close={close}>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          const f = new FormData(e.currentTarget);
          const Profile = {
            ...p,
            Organization: f.get("org"),
            Project: f.get("project"),
            Enforced: !!cap || f.has("enforced"),
            Members: members.map((_, i) => ({
              Subject: f.get("member" + i),
              Role: f.get("role" + i),
              External: f.get("external" + i),
              Disabled: f.has("off" + i),
            })),
            Quota: Object.fromEntries(
              dimensions.map((k) => [k, Number(f.get(k))]),
            ),
          };
          run(async () => {
            await request("access", { Profile, RequestID: uuid() }, p.Version);
            await save();
            close();
          });
        }}
      >
        <div className="formGrid">
          <label>
            {tr("组织名称")}
            <input
              name="org"
              readOnly={!!cap}
              defaultValue={p.Organization}
              maxLength={80}
              required
            />
          </label>
          <label>
            {tr("项目名称")}
            <input
              name="project"
              readOnly={!!cap}
              defaultValue={p.Project}
              maxLength={80}
              required
            />
          </label>
        </div>
        <div className="quotaGrid">
          {dimensions.map((k) => (
            <label key={k}>
              {limits[k]}
              <input
                name={k}
                defaultValue={p.Quota[k]}
                type="number"
                min={cap ? 1 : 0}
                max={cap?.[k]}
                required
              />
            </label>
          ))}
        </div>
        <small>
          {cap
            ? tr("组织已分配额度。项目上限必须为正且不能超出分配。")
            : tr("配额为 0 表示不设项目上限。")}
          {tr("已占用的授权须先回收。")}
        </small>
        <div className="between">
          <h3>{tr("项目成员")}</h3>
          <button
            type="button"
            onClick={() =>
              change([
                ...members,
                {
                  Subject: "",
                  External: "",
                  Disabled: false,
                  Role: "observer",
                },
              ])
            }
          >
            {tr("添加成员")}
          </button>
        </div>
        {members.map((m, i) => (
          <div className="memberRow" key={i}>
            <label>
              {tr("身份标识")}
              <input
                name={"member" + i}
                required
                pattern={pattern}
                defaultValue={m.Subject}
              />
            </label>
            <label>
              {tr("角色")}
              <select name={"role" + i} defaultValue={m.Role}>
                {Object.entries(roles).map(([key, label]) => (
                  <option key={key} value={key}>
                    {label}
                  </option>
                ))}
              </select>
            </label>
            <label>
              OIDC sub
              <input
                maxLength={255}
                name={"external" + i}
                defaultValue={m.External}
              />
            </label>
            <label className="toggleRow">
              <input
                name={"off" + i}
                type="checkbox"
                defaultChecked={m.Disabled}
              />
              {tr("停用")}
            </label>
          </div>
        ))}
        <label className="toggleRow">
          <input
            type="checkbox"
            name="enforced"
            disabled={!!cap}
            defaultChecked={p.Enforced}
          />
          {tr("仅允许名单内成员访问，包含采集和自动化服务")}
        </label>
        {error}
        <footer>
          <button type="button" onClick={close}>
            {tr("取消")}
          </button>
          <button className="primary" disabled={busy}>
            {tr("保存项目")}
          </button>
        </footer>
      </form>
    </Sheet>
  );
}
function hex(v: Uint8Array) {
  return Array.from(v, (b) => b.toString(16).padStart(2, "0")).join("");
}
function recoveryKey({ o: { User: u } }: Context) {
  return ["pending-credential", u.Tenant, u.Scope, u.Subject].join("/");
}
function Issue({
  ctx,
  cert,
  close,
  save,
}: {
  ctx: Context;
  cert: string;
  close: () => void;
  save: () => Promise<void>;
}) {
  const [key, show] = useState("");
  const recovery = recoveryKey(ctx);
  const { pending, submit } = useSubmission("access/keys", () =>
    sessionStorage.removeItem(recovery),
  );
  const { busy, error, run } = useAction();
  return (
    <Sheet
      title={tr("签发凭据")}
      close={() => {
        if (key) sessionStorage.removeItem(recovery);
        close();
      }}
    >
      {key ? (
        <>
          <p className="note">
            {tr("请立即复制并妥善保管。关闭后无法再次查看。")}
          </p>
          <input
            aria-label={tr("一次性凭据")}
            readOnly
            value={key}
            onFocus={(e) => e.target.select()}
          />
        </>
      ) : (
        <form
          onSubmit={(e) => {
            e.preventDefault();
            const f = new FormData(e.currentTarget);
            run(async () => {
              const result = await submit(async () => {
                const ID = uuid(),
                  secret = hex(crypto.getRandomValues(new Uint8Array(32)));
                const digest = await crypto.subtle.digest(
                  "SHA-256",
                  new TextEncoder().encode(secret),
                );
                sessionStorage.setItem(recovery, ID);
                return {
                  id: ID,
                  secret,
                  body: {
                    Action: "ISSUE",
                    RequestID: uuid(),
                    ID,
                    Subject: f.get("subject"),
                    Role: f.get("role"),
                    Certificate: f.get("cert"),
                    Digest: "sha256:" + hex(new Uint8Array(digest)),
                    Expires: ctx.o.Now + Number(f.get("days")) * 86400,
                  },
                };
              });
              show(
                [
                  "isk",
                  ctx.o.User.Tenant,
                  ctx.o.User.Scope,
                  result.id,
                  result.secret,
                ].join("."),
              );
              await save();
            });
          }}
        >
          <fieldset
            style={{ display: "contents" }}
            disabled={busy || !!pending}
          >
            <label>
              {tr("服务身份")}
              <input name="subject" required pattern={pattern} />
            </label>
            <div className="formGrid">
              <label>
                {tr("服务角色")}
                <select name="role">
                  {["automation", "auditor", "observer"].map((k) => (
                    <option key={k} value={k}>
                      {roles[k]}
                    </option>
                  ))}
                </select>
              </label>
              <label>
                {tr("有效天数")}
                <input
                  type="number"
                  name="days"
                  defaultValue={7}
                  min="1"
                  max="30"
                  required
                />
              </label>
            </div>
            <label>
              {tr("客户端证书摘要")}
              <input
                name="cert"
                defaultValue={cert}
                placeholder="sha256:…"
                required
                pattern="sha256:[0-9a-f]{64}"
              />
            </label>
            <small>
              {tr(
                "使用服务端已信任的客户端证书 DER 的 SHA-256 摘要。只存储密钥摘要。",
              )}
            </small>
          </fieldset>
          {error}
          <footer>
            <button className="primary" disabled={busy}>
              {tr("确认签发")}
            </button>
          </footer>
        </form>
      )}
    </Sheet>
  );
}
export function Access(ctx: Context) {
  const recovery = recoveryKey(ctx);
  const [lookup, check] = useState(
    () => sessionStorage.getItem(recovery) || "",
  );
  const [page, to] = useState(""),
    [editing, edit] = useState(""),
    [selected, select] = useState<Key>();
  const {
    data: v,
    error,
    reload,
  } = useResource<AccessView>(
    lookup
      ? "access?credential=" + encodeURIComponent(lookup)
      : "access?after=" + page,
  );
  const action = useAction(),
    write = ctx.o.User.Role === "operator";
  if (!v) return <Empty>{error || tr("正在读取项目…")}</Empty>;
  const p = v.Profile;
  return (
    <>
      {error && <div className="error">{error}</div>}
      <Panel
        title={p.Project}
        action={
          write && (
            <button onClick={() => edit("profile")}>{tr("编辑项目")}</button>
          )
        }
      >
        <div className="projectBody">
          <div className="flex wrap">
            <ShieldCheck size={17} />
            {p.Organization}
            <ArrowRight size={14} />
            {ctx.o.User.Scope}
            <span className="chip">
              {p.Enforced ? tr("成员名单生效") : tr("接受受信任令牌")}
            </span>
            <small>
              {tr("修订 ")}
              {p.Version}
            </small>
          </div>
          <div className="quotaGrid">
            {dimensions.map((k) => {
              const q = p.Quota[k],
                usage = v.Usage[k];
              return (
                <div className="quotaStat" key={k}>
                  <small>{limits[k]}</small>
                  <strong>
                    {fmt(usage)} <small>/ {q ? fmt(q) : tr("未设上限")}</small>
                  </strong>
                  {v.OrganizationCap && (
                    <small>
                      {tr("组织上限 ")}
                      {fmt(v.OrganizationCap[k])}
                    </small>
                  )}
                  {!!q && <progress value={usage} max={q} />}
                </div>
              );
            })}
          </div>
        </div>
      </Panel>
      <Panel
        title={tr("成员与角色 · ") + (p.Members?.length ?? 0)}
        action={<UsersRound size={18} />}
      >
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th>{tr("身份")}</th>
                <th>{tr("角色")}</th>
                <th>{tr("外部账号")}</th>
                <th>{tr("状态")}</th>
              </tr>
            </thead>
            <tbody>
              {p.Members?.map((m) => (
                <tr key={m.Subject}>
                  <td>{m.Subject}</td>
                  <td>{roles[m.Role]}</td>
                  <td>{m.External || tr("未绑定")}</td>
                  <td className={m.Disabled ? "warning" : "up"}>
                    {m.Disabled ? tr("已停用") : tr("启用")}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </Panel>
      <Panel
        title={tr("API 凭据")}
        action={
          write && (
            <button
              className="primary"
              disabled={!!lookup}
              onClick={() => edit("issue")}
            >
              <KeyRound />
              {tr("签发凭据")}
            </button>
          )
        }
      >
        {lookup && (
          <div className="note">
            {tr("此前签发的密钥已无法再次查看，请核对凭据 ")}
            {lookup} {tr("并吊销仍有效的条目。")}
            <button onClick={reload}>{tr("重新核对")}</button>
            {!error &&
              !v.Credentials.some(
                (c) => !c.Revoked && c.Expires > ctx.o.Now,
              ) && (
                <button
                  onClick={() => {
                    sessionStorage.removeItem(recovery);
                    check("");
                  }}
                >
                  {tr("已核对，返回凭据列表")}
                </button>
              )}
          </div>
        )}
        {!v.Credentials.length ? (
          <Empty>{tr("暂无服务凭据")}</Empty>
        ) : (
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  <th>{tr("身份")}</th>
                  <th>{tr("角色")}</th>
                  <th>{tr("证书指纹")}</th>
                  <th>{tr("过期时间")}</th>
                  <th>{tr("状态")}</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {v.Credentials.map((c) => (
                  <tr key={c.ID}>
                    <td>
                      {c.Subject}
                      <small>{c.ID}</small>
                    </td>
                    <td>{roles[c.Role]}</td>
                    <td title={c.Certificate}>{c.Certificate.slice(0, 18)}…</td>
                    <td>{when(c.Expires)}</td>
                    <td>
                      {c.Revoked
                        ? tr("已吊销")
                        : c.Expires <= ctx.o.Now
                          ? tr("已过期")
                          : tr("有效")}
                    </td>
                    <td>
                      {write && !c.Revoked && (
                        <button onClick={() => select(c)}>{tr("吊销")}</button>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        <Pager after={page} next={v.Next} to={to} />
      </Panel>
      {editing === "profile" && (
        <Edit
          p={p}
          cap={v.OrganizationCap}
          close={() => edit("")}
          save={reload}
        />
      )}
      {editing === "issue" && (
        <Issue
          cert={v.Certificate}
          ctx={ctx}
          close={() => {
            edit("");
            check(sessionStorage.getItem(recovery) || "");
          }}
          save={reload}
        />
      )}
      {selected && (
        <Sheet title={tr("吊销凭据")} close={() => select(undefined)}>
          <p>
            {tr("吊销 ")}
            {selected.Subject}
            {tr(" 的凭据 ")}
            {selected.ID} {tr("后，使用此密钥的新请求将被拒绝。")}
          </p>
          {action.error}
          <footer>
            <button
              disabled={action.busy}
              onClick={() =>
                action.run(async () => {
                  await request("access/keys", {
                    Action: "REVOKE",
                    RequestID: uuid(),
                    ID: selected.ID,
                  });
                  select(undefined);
                  await reload();
                })
              }
            >
              {tr("确认吊销")}
            </button>
          </footer>
        </Sheet>
      )}
    </>
  );
}
function Pager({
  after,
  next,
  to,
}: {
  after: string;
  next: string;
  to: (x: string) => void;
}) {
  return after || next ? (
    <footer className="projectBar">
      {after && <button onClick={() => to("")}>{tr("首页")}</button>}
      {next && <button onClick={() => to(next)}>{tr("下一页")}</button>}
    </footer>
  ) : null;
}
type Row = {
  Trace: string;
  Span: string;
  RequestID: string;
  Actor: string;
  Role: string;
  Method: string;
  Path: string;
  At: number;
  DurationMS: number;
  Status: number;
};
export function Audit() {
  const [after, to] = useState(""),
    [q, query] = useState("");
  const { data, error, reload } = useResource<{ Rows: Row[]; Next: string }>(
    "activity?q=" + encodeURIComponent(q) + "&after=" + after,
  );
  return (
    <Panel
      title={tr("操作记录")}
      action={
        <button
          disabled={!data}
          onClick={() => saveJSON(data?.Rows, "activity")}
        >
          {tr("导出本页")}
        </button>
      }
    >
      <form
        className="projectBar"
        onSubmit={(e) => {
          e.preventDefault();
          const v = String(new FormData(e.currentTarget).get("q")).trim();
          to("");
          query(v);
          if (!after && q === v) reload();
        }}
      >
        <Activity size={18} />
        <input
          name="q"
          placeholder={tr("操作人、请求 ID、路径或状态码")}
          aria-label={tr("检索条件")}
          maxLength={128}
        />
        <button>{tr("检索")}</button>
      </form>
      {error && <p className="error">{error}</p>}
      {!data?.Rows.length ? (
        <Empty>{data ? tr("本页没有匹配的记录") : tr("正在检索…")}</Empty>
      ) : (
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th>{tr("时间")}</th>
                <th>{tr("操作人")}</th>
                <th>{tr("路径")}</th>
                <th>{tr("状态码")}</th>
                <th>{tr("耗时")}</th>
                <th>{tr("追踪 ID")}</th>
              </tr>
            </thead>
            <tbody>
              {data.Rows.map((r) => (
                <tr key={r.Span}>
                  <td>{when(r.At)}</td>
                  <td>
                    {r.Actor}
                    <small>{roles[r.Role]}</small>
                  </td>
                  <td>{r.Path}</td>
                  <td>
                    <span
                      className={
                        "chip " + (r.Status >= 400 ? "FAILED" : "ACTIVE")
                      }
                    >
                      {r.Status || tr("待核实")}
                    </span>
                  </td>
                  <td>{r.DurationMS} ms</td>
                  <td>
                    <button
                      className="link"
                      title={r.Trace}
                      onClick={() => {
                        query(r.Trace);
                        to("");
                      }}
                    >
                      {r.Trace.slice(0, 12)}…
                    </button>
                    <small>{r.RequestID}</small>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {data && <Pager after={after} next={data.Next} to={to} />}
    </Panel>
  );
}
type ChannelsView = {
  Relay: boolean;
  Channels: {
    ID: string;
    Kind: string;
    Level: string;
    Paused: boolean;
    Version: number;
  }[];
  Next: string;
  Totals: {
    Pending: number;
    Retrying: number;
    Blocked: number;
    Behind: number;
    Oldest: number;
  };
  Destinations: string[];
  Queue: {
    State: string;
    Due: number;
    FailedAt: number;
    Behind: number;
    At: number;
    Attempts: number;
    Event: {
      Channel: string;
      Cluster: string;
      ID: string;
      Phase: string;
      Alarm: { Kind: string };
    };
  }[];
};
export function Channels({ o, notify }: Context) {
  const [state, status] = useState(""),
    [channel, filter] = useState(""),
    [after, next] = useState("");
  const phases: Record<string, string> = {
    PENDING: tr("待投递"),
    RETRYING: tr("重试中"),
    BLOCKED: tr("阻塞"),
  };
  const query = new URLSearchParams();
  if (state) query.set("state", state);
  if (channel) query.set("channel", channel);
  if (after) query.set("after", after);
  const {
    data: v,
    error,
    reload,
  } = useResource<ChannelsView>("channels?" + query.toString(), 15000);
  const task = useAction();
  const names: Record<string, string> = {
    feishu: tr("飞书"),
    wecom: tr("企业微信"),
    dingtalk: tr("钉钉"),
    pagerduty: "PagerDuty",
    email: tr("邮件"),
  };
  function send(Action: string, ID: string, Version = 0) {
    task.run(async () => {
      await request(
        "channels",
        { Action, ID, Version, RequestID: uuid() },
        Version,
      );
      await reload();
      notify(tr("投递配置已更新"));
    });
  }
  if (!v) return <Empty>{error || tr("正在读取通道…")}</Empty>;
  return (
    <>
      {task.error}
      {error && <p className="error">{error}</p>}
      <Panel
        title={tr("通知通道")}
        action={
          <span className="chip">
            {v.Relay ? tr("中继已启用") : tr("中继未配置")}
          </span>
        }
      >
        <p className="note">
          {tr(
            "通过部署密钥挂载飞书、企业微信、钉钉、PagerDuty 及邮件通道，控制台不接收目标地址和密钥。暂停仅阻止新事件入队。",
          )}
        </p>
        <div className="checklist">
          {v.Channels.map((c) => (
            <div key={c.ID} className="between">
              <div>
                <b>
                  {names[c.Kind]} · {c.ID}
                </b>
                <small>
                  {c.Level ? tr("仅严重告警") : tr("全部告警")} ·{" "}
                  {c.Paused ? tr("已暂停") : tr("已启用")}
                </small>
              </div>
              {o.User.Role === "operator" && (
                <button
                  disabled={task.busy}
                  onClick={() =>
                    send(c.Paused ? "RESUME" : "PAUSE", c.ID, c.Version)
                  }
                >
                  {c.Paused ? tr("恢复") : tr("暂停")}
                </button>
              )}
            </div>
          ))}
        </div>
        {!v.Channels.length && (
          <Empty>
            {o.Environment === "lab"
              ? tr("本地演练不会发送外部消息")
              : tr("当前作用域未配置通知通道")}
          </Empty>
        )}
      </Panel>
      <Panel
        title={tr("投递队列")}
        action={
          <div className="flex wrap">
            <select
              aria-label={tr("通知通道筛选")}
              value={channel}
              onChange={(e) => {
                filter(e.target.value);
                next("");
              }}
            >
              <option value="">{tr("所有通道")}</option>
              {Array.from(
                new Set([
                  ...v.Destinations,
                  ...v.Channels.map((c) => c.ID),
                  ...(channel ? [channel] : []),
                  ...(v.Relay ? ["~"] : []),
                ]),
              ).map((k) => (
                <option key={k} value={k}>
                  {k === "~" ? tr("中继") : k}
                </option>
              ))}
            </select>
            <select
              aria-label={tr("投递状态")}
              value={state}
              onChange={(e) => {
                status(e.target.value);
                next("");
              }}
            >
              <option value="">{tr("所有状态")}</option>
              {Object.entries(phases).map(([k, n]) => (
                <option key={k} value={k}>
                  {n}
                </option>
              ))}
            </select>
          </div>
        }
      >
        <p className="note">
          {tr("待投递 ")}
          {v.Totals.Pending}
          {tr(" · 重试中 ")}
          {v.Totals.Retrying}
          {tr(" · 阻塞")} {v.Totals.Blocked}
          {tr(" · 排在同一告警之后 ")}
          {v.Totals.Behind}
          {v.Totals.Oldest > 0
            ? tr(" · 最早事件 ") + when(v.Totals.Oldest)
            : ""}
        </p>
        {!v.Queue.length ? (
          <Empty>{tr("没有匹配的通知")}</Empty>
        ) : (
          <div className="checklist">
            {v.Queue.map(
              ({ Event: e, At, State, Attempts, Behind, Due, FailedAt }) => (
                <div key={e.ID} className="between">
                  <div>
                    {e.Channel || tr("中继")} · {e.Cluster} · {e.Alarm.Kind} ·{" "}
                    {e.Phase === "opened" ? tr("告警") : tr("恢复")} ·{" "}
                    {phases[State]}
                    <small>
                      {when(At)}
                      {tr(" · 已尝试 ")}
                      {Attempts}
                      {tr(" 次 · 后续 ")}
                      {Behind}
                      {tr(" 条")}
                      {State === "RETRYING"
                        ? tr(" · 下次投递 ") + when(Due)
                        : FailedAt
                          ? tr(" · 重试耗尽 ") + when(FailedAt)
                          : ""}
                    </small>
                    <small>{e.ID}</small>
                  </div>
                  {o.User.Role === "operator" && State === "BLOCKED" && (
                    <button
                      disabled={task.busy}
                      onClick={() => send("RETRY", e.ID)}
                    >
                      {tr("重新入队")}
                    </button>
                  )}
                </div>
              ),
            )}
          </div>
        )}
        <Pager after={after} next={v.Next} to={next} />
      </Panel>
    </>
  );
}
