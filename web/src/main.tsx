import {
  tr,
  localizedLabels,
  locale,
  switchLanguage,
  displayName,
} from "./i18n";
import {
  lazy,
  Suspense,
  useEffect,
  useState,
  useCallback,
  useRef,
} from "react";
import { createRoot } from "react-dom/client";
import {
  Split,
  Building2,
  ShoppingBag,
  Calculator,
  Plug,
  Siren,
  Cpu,
  Boxes,
  Route,
  ChartNoAxesCombined,
  ChartSpline,
  Wallet,
  ScanSearch,
  Workflow,
  Activity,
  Users,
  Send,
  Layers,
  LayoutDashboard,
  Network,
  Server,
  FlaskConical,
  FileCheck2,
  Bell,
  ShieldCheck,
  Menu,
  ChevronRight,
  RefreshCw,
  Plus,
  Radio,
  LogOut,
  BookOpen,
  CheckCircle2,
  ChevronDown,
  BellRing,
  Languages,
} from "lucide-react";
import {
  alarms,
  ApiError,
  clock,
  Context,
  metricName,
  Overview,
  signIn,
} from "./api";
import { Clusters, ClusterDetail, Topology } from "./Clusters";
import { Alerts, OverviewPage } from "./Overview";
import { World } from "./Map";
import { Sheet } from "./ui";
import "./style.css";
import { merge, snapshot, subscribe } from "./live";
const pages: Record<string, React.ComponentType<Context>> = {
  plans: lazy(() => import("./Planning").then((m) => ({ default: m.Plans }))),
  simulation: lazy(() =>
    import("./Planning").then((m) => ({ default: m.Simulator })),
  ),
  checks: lazy(() =>
    import("./operations/checks").then((m) => ({ default: m.Checks })),
  ),
  market: lazy(() =>
    import("./compute").then((m) => ({ default: m.Marketplace })),
  ),
  onboarding: lazy(() =>
    import("./compute").then((m) => ({ default: m.Onboarding })),
  ),
  drills: lazy(() =>
    import("./insights/Drills").then((m) => ({ default: m.Drills })),
  ),
  budget: lazy(() =>
    import("./insights/Budget").then((m) => ({ default: m.Budget })),
  ),
  partitions: lazy(() => import("./insights/Partitions")),
  organization: lazy(() => import("./admin/Organization")),
  access: lazy(() => import("./admin").then((m) => ({ default: m.Access }))),
  activity: lazy(() => import("./admin").then((m) => ({ default: m.Audit }))),
  channels: lazy(() =>
    import("./admin").then((m) => ({ default: m.Channels })),
  ),
  incidents: lazy(() =>
    import("./operations/incidents").then((m) => ({ default: m.Incidents })),
  ),
  workflows: lazy(() =>
    import("./operations/workflows").then((m) => ({ default: m.Workflows })),
  ),
  resources: lazy(() =>
    import("./compute").then((m) => ({ default: m.Resources })),
  ),
  models: lazy(() => import("./compute").then((m) => ({ default: m.Models }))),
  routing: lazy(() =>
    import("./routing").then((m) => ({ default: m.Routing })),
  ),
  experiments: lazy(() =>
    import("./insights").then((m) => ({ default: m.Experiments })),
  ),
  metrics: lazy(() =>
    import("./insights").then((m) => ({ default: m.Metrics })),
  ),
  forecast: lazy(() =>
    import("./insights").then((m) => ({ default: m.Forecast })),
  ),
  costs: lazy(() => import("./insights").then((m) => ({ default: m.Costs }))),
};
const groups: Record<string, string> = localizedLabels({
  overview: "算力资源中心",
  models: "模型服务中心",
  routing: "智能流量中心",
  simulation: "容量与仿真中心",
  alerts: "可靠性中心",
  costs: "运营治理中心",
});

const navigation = [
  ["overview", "全局概览", LayoutDashboard],
  ["onboarding", "接入向导", Plug],
  ["clusters", "集群管理", Server],
  ["topology", "资源拓扑", Network],
  ["resources", "节点与设备", Cpu],
  ["models", "模型部署", Boxes],
  ["market", "模型市场", ShoppingBag],
  ["routing", "智能路由", Route],
  ["metrics", "历史指标", ChartNoAxesCombined],
  ["simulation", "推理仿真", FlaskConical],
  ["experiments", "对照实验", Layers],
  ["forecast", "容量预测", ChartSpline],
  ["partitions", "分片复核", Split],
  ["plans", "评估与审批", FileCheck2],
  ["drills", "演练中心", Siren],
  ["alerts", "告警中心", Bell],
  ["incidents", "事件诊断", ScanSearch],
  ["workflows", "处置工作流", Workflow],
  ["checks", "上线检查", ShieldCheck],
  ["channels", "通知通道", Send],
  ["costs", "成本分析", Wallet],
  ["budget", "预算与账单", Calculator],
  ["organization", "组织与项目", Building2],
  ["access", "权限与配额", Users],
  ["activity", "操作审计", Activity],
] as const;
function Logo() {
  return (
    <div className="logo">
      <svg width="34" height="34" viewBox="0 0 36 36" aria-hidden="true">
        <path fill="#64caff" d="M3 9L18 1l15 8-7 4-8-4-8 4z" />
        <path
          fill="#397eff"
          d="M3 13l7 4v7l8 4v8L3 28zm30 0-7 4v7l-5 3v8l12-7z"
        />
        <path fill="#90dfff" d="M12 16l6-3 6 3-6 4z" />
        <path fill="#72a2ff" d="M12 18l6 4 6-4v5l-6 3-6-3z" />
      </svg>
      InferShift
    </div>
  );
}
const currentPage = () =>
  navigation.some(([k]) => k === location.hash.slice(1))
    ? location.hash.slice(1)
    : "overview";
function App() {
  const [language, setLanguage] = useState(locale);
  const languageSwitch = (
    <button
      type="button"
      className="language"
      title={tr("切换语言")}
      onClick={() => setLanguage(switchLanguage())}
    >
      <Languages aria-hidden="true" />
      {language === "en" ? (
        <span lang="zh-CN">简体中文</span>
      ) : (
        <span lang="en">English</span>
      )}
    </button>
  );
  const [o, set] = useState<Overview>(),
    [page, pageTo] = useState(currentPage),
    [menu, toggle] = useState(false),
    [info, show] = useState(false),
    [selected, select] = useState(""),
    [error, fail] = useState(""),
    [login, requireLogin] = useState(false),
    [busy, loading] = useState(false),
    [toast, message] = useState(""),
    [desktop, allow] = useState(false);
  const [manualRefresh, bump] = useState(0);
  const latest = useRef<Overview | undefined>(undefined);
  const [oidc, setOIDC] = useState(false);
  useEffect(() => {
    fetch("/auth/config")
      .then((r) => r.json())
      .then((c) => setOIDC(c.OIDC))
      .catch(() => setOIDC(false));
  }, []);
  useEffect(() => {
    document
      .querySelector("aside nav button.active")
      ?.scrollIntoView({ block: "nearest" });
  }, [page, !!o, menu]);
  const previous = useRef<Set<string> | null>(null);
  const sequence = useRef(0),
    timer = useRef(0);
  const notify = useCallback((s: string) => {
    message(s);
    clearTimeout(timer.current);
    timer.current = window.setTimeout(() => message(""), 3200);
  }, []);
  const logout = useCallback(() => {
    sequence.current++;
    latest.current = undefined;
    signIn("");
    set(undefined);
    requireLogin(true);
    select("");
    show(false);
    previous.current = null;
    loading(false);
  }, []);
  const accept = useCallback(
    (data: Overview) => {
      latest.current = data;
      const live = alarms(data).filter((a) => !a.Resolved && !a.AckAt);
      const added = live.filter(
        (a) => previous.current && !previous.current.has(a.ID),
      );
      previous.current = new Set(live.map((a) => a.ID));
      if (added.length) {
        const alert = added[0],
          title =
            displayName(data, alert.cluster) + " · " + metricName[alert.Kind];
        notify(title);
        if (
          typeof Notification === "function" &&
          desktop &&
          "Notification" in window &&
          Notification.permission === "granted"
        )
          try {
            new Notification("InferShift", { body: title, tag: alert.ID });
          } catch {
            allow(false);
            notify(title + tr(" · 当前浏览器不支持桌面通知"));
          }
      }
      set(data);
      fail("");
      requireLogin(false);
    },
    [desktop, notify],
  );
  const readSnapshot = useCallback(async () => {
    const index = ++sequence.current;
    const before = latest.current;
    loading(true);
    try {
      const data = await snapshot();
      if (sequence.current !== index) return false;
      const current = latest.current;
      accept(current && current !== before ? merge(data, current) : data);
      return true;
    } catch (e) {
      if (index !== sequence.current) return false;
      if (e instanceof ApiError && [401, 403].includes(e.status)) {
        logout();
        fail("");
      } else fail(e instanceof Error ? e.message : tr("连接失败"));
      return false;
    } finally {
      if (index === sequence.current) loading(false);
    }
  }, [accept, logout]);
  const refresh = useCallback(async () => {
    await readSnapshot();
  }, [readSnapshot]);

  useEffect(() => {
    if (login) return;
    return subscribe(
      readSnapshot,
      (delta) => {
        if (!latest.current) return false;
        accept(merge(latest.current, delta));
        return true;
      },
      (now) => {
        if (latest.current) {
          latest.current = { ...latest.current, Now: now };
          set(latest.current);
        }
      },
    );
  }, [readSnapshot, accept, login]);
  useEffect(() => {
    const change = () => {
      pageTo(currentPage());
      toggle(false);
      select("");
      window.scrollTo(0, 0);
    };
    window.addEventListener("hashchange", change);
    return () => window.removeEventListener("hashchange", change);
  }, []);
  function go(k: string) {
    location.hash = k;
    toggle(false);
  }
  if (!o)
    return (
      <div className="login">
        <div>
          <div className="between wrap">
            <Logo />
            {languageSwitch}
          </div>
          <h2>{tr("推理集群控制台")}</h2>
          <p>
            {error ||
              (login
                ? tr("请输入当前客户端证书绑定的短时访问令牌")
                : tr("正在连接控制面…"))}
          </p>
          {login && oidc && (
            <p>
              <a href="/auth/start">{tr("通过组织账号登录")}</a>
            </p>
          )}
          {login ? (
            <form
              onSubmit={(e) => {
                e.preventDefault();
                signIn(String(new FormData(e.currentTarget).get("jwt")));
                refresh();
              }}
            >
              <input
                aria-label={tr("访问令牌")}
                type="password"
                name="jwt"
                autoComplete="off"
                required
              />
              <button disabled={busy} className="primary">
                {tr("登录")}
              </button>
            </form>
          ) : (
            error && <button onClick={refresh}>{tr("重新连接")}</button>
          )}
        </div>
      </div>
    );
  const lab = o.Environment === "lab",
    ctx: Context = { o, refresh, go, notify, open: (c) => select(c.ID) };
  const Extra = pages[page];
  const title = tr(navigation.find(([k]) => k === page)![1]);
  const count = alarms(o).filter((a) => !a.Resolved && !a.AckAt).length;
  const active = o.Clusters.find((c) => c.ID === selected);
  return (
    <div className={"shell " + (menu ? "menu" : "")}>
      {menu && (
        <button
          className="shade"
          aria-label={tr("关闭导航")}
          onClick={() => toggle(false)}
        />
      )}
      <aside>
        <Logo />
        <nav>
          {navigation.map(([k, t, Icon], i) => (
            <div key={k}>
              {groups[k] && <small>{groups[k]}</small>}
              <button
                className={page === k ? "active" : ""}
                onClick={() => go(k)}
              >
                <Icon />
                {tr(t)}
                {k === "alerts" && count > 0 && <em>{count}</em>}
              </button>
            </div>
          ))}
        </nav>
        <div className="asideBottom">
          <button onClick={() => show(true)}>
            <BookOpen />
            {tr("使用指南")}
          </button>
          <div className="version">
            <i />
            InferShift <span>v1.0.0-rc.7</span>
          </div>
        </div>
      </aside>
      <main>
        <div className="bar">
          <button
            className="icon mobile"
            aria-label={tr("导航")}
            onClick={() => toggle(true)}
          >
            <Menu />
          </button>
          <div className="bread">
            {tr("控制台")}
            <ChevronRight />
            {title}
          </div>
          <div className="spacer" />
          {languageSwitch}
          <button className="env" onClick={() => show(true)}>
            <Radio />
            {lab ? tr("本地演练") : o.User.Scope}
            <ChevronDown />
          </button>
          <button
            className="icon bell"
            aria-label={tr("告警中心")}
            onClick={() => go("alerts")}
          >
            <Bell />
            {count > 0 && <i />}
          </button>
          <div className="identity">
            <span>{o.User.Subject.slice(0, 1).toUpperCase()}</span>
            {lab ? tr("本地管理员") : o.User.Subject}
          </div>
          {!lab && (
            <button
              aria-label={tr("退出")}
              className="icon"
              onClick={async () => {
                if (oidc) {
                  try {
                    const res = await fetch("/auth/logout", {
                      method: "POST",
                      headers: { "X-InferShift": "console" },
                    });
                    if (!res.ok) throw Error();
                  } catch {
                    notify(tr("退出登录失败，请重试"));
                    return;
                  }
                }
                logout();
              }}
            >
              <LogOut />
            </button>
          )}
        </div>
        <div className="content">
          <div className="heading">
            <h1>{title}</h1>
            <div className="flex refresh">
              <small>
                <i className={error ? "off" : ""} />
                {error ? tr("连接中断") : tr("更新于 ") + clock(o.Now)}
              </small>
              <button
                onClick={() => {
                  void refresh();
                  bump((x) => x + 1);
                }}
                title={tr("刷新")}
                disabled={busy}
              >
                <RefreshCw className={busy ? "spin" : ""} />
                {tr("刷新")}
              </button>
              {page === "overview" && (
                <button className="primary" onClick={() => go("simulation")}>
                  <Plus />
                  {tr("新建仿真")}
                </button>
              )}
              {page === "alerts" && (
                <button
                  onClick={async () => {
                    if (!("Notification" in window)) {
                      notify(tr("当前浏览器不支持系统通知"));
                      return;
                    }
                    if (
                      !desktop &&
                      (await Notification.requestPermission()) !== "granted"
                    ) {
                      notify(tr("系统通知未授权"));
                      return;
                    }
                    allow(!desktop);
                  }}
                >
                  <BellRing />
                  {desktop ? tr("关闭桌面通知") : tr("开启桌面通知")}
                </button>
              )}
            </div>
          </div>
          {error && (
            <div className="error">
              {error}
              {tr(" · 正在显示上次成功获取的数据")}
            </div>
          )}
          {page === "overview" && <OverviewPage {...ctx} />}
          {page === "clusters" && <Clusters {...ctx} />}
          {page === "topology" && (
            <>
              <World {...ctx} full />
              <Topology {...ctx} />
            </>
          )}
          {page === "alerts" && <Alerts {...ctx} />}
          {Extra && (
            <Suspense fallback={<p>{tr("正在加载…")}</p>}>
              <Extra key={manualRefresh} {...ctx} />
            </Suspense>
          )}
        </div>
      </main>
      {active && (
        <ClusterDetail
          key={active.ID}
          ctx={ctx}
          c={active}
          close={() => select("")}
        />
      )}
      {info && (
        <Sheet title={tr("使用指南")} close={() => show(false)}>
          <div className="guide">
            <h3>
              {tr("当前工作区 · ")}
              {o.User.Scope}
            </h3>
            <p>
              {lab
                ? tr(
                    "本地演练使用合成数据和独立内存存储。所有操作只影响本地进程，重启后复位。",
                  )
                : tr(
                    "数据来自已授权的控制面。访问令牌仅保存在当前页面内存中。",
                  )}
            </p>
            <h3>{tr("01　接入资源")}</h3>
            <p>
              {tr(
                "在集群管理中登记集群，等待观测身份上报健康心跳后启用。点选地图节点查看指标和状态。",
              )}
              {lab ? tr("演练环境中的新集群使用 lab-agent。") : ""}
            </p>
            <h3>{tr("02　验证故障")}</h3>
            <p>
              {tr(
                "推理仿真使用已发布的标定和物理资源图，对照缓存前缀与全冷路径。仿真结果不产生授权。",
              )}
            </p>
            <h3>{tr("03　评估与处置")}</h3>
            <p>
              {tr(
                "评估与审批中可查看决策和导出证据。只有 Guarded 计划可由不同角色签批、执行。排空后，实际在途和未决授权均归零才能进入维护。",
              )}
            </p>
            <p>
              {tr("租户 ")}
              {o.User.Tenant}
              {tr(" · 角色 ")}
              {o.User.Role}
            </p>
          </div>
        </Sheet>
      )}
      {toast && (
        <div className="toast" role="status">
          <CheckCircle2 />
          {toast}
        </div>
      )}
    </div>
  );
}
createRoot(document.getElementById("root")!).render(<App />);
