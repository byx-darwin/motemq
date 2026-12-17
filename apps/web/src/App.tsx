import { lazy, Suspense, useCallback, useEffect, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Navigate, NavLink, Route, Routes, useMatch, useNavigate } from "react-router-dom";
import { Button } from "@astryxdesign/core/Button";
import { Boxes, ChartNoAxesCombined, Eye, EyeOff, LogOut, Server, Cable, ListTree, Archive, KeyRound, ShieldCheck, Ban, Activity, ListFilter, BellRing, Workflow, Webhook } from "lucide-react";
import * as api from "./api";
import type { Session } from "./generated/admin";
import { Subscriptions } from "./Subscriptions";
import { Access } from "./Access";
import { Retained } from "./Retained";
import { Clients } from "./Clients";
import { RuleEngine } from "./RuleEngine";
import { Alarms } from "./Alarms";
import { RefreshBar, Overview, NodeDetails, type Sample } from "./Monitor";

const Trace = lazy(() => import("./Trace"));
const Diagnostic = lazy(() => import("./Diagnostic"));
const sessionKey = ["admin", "session"];
const overviewKey = ["monitor", "overview"];

function Brand() {
  return <div className="brand"><Boxes size={29} aria-hidden />MoteMQ</div>;
}

function Login() {
  const client = useQueryClient();
  const [visible, setVisible] = useState(false);
  const login = useMutation({
    mutationFn: api.login,
    gcTime: 0,
    onSuccess: session => client.setQueryData(sessionKey, session),
  });
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (login.isPending) return;
    const form = new FormData(event.currentTarget);
    login.mutate({ username: String(form.get("username")), password: String(form.get("password")) });
  }
  return <main className="login">
    <Brand />
    <form onSubmit={submit}>
      <h1>登录控制台</h1>
      <p>使用本地管理账户查看 MQTT 节点和消息指标。</p>
      <label htmlFor="username">本地账户</label>
      <input id="username" name="username" autoComplete="username" required defaultValue="admin" />
      <label htmlFor="password">密码</label>
      <div className="password">
        <input id="password" name="password" type={visible ? "text" : "password"}
          autoComplete="current-password" required />
        <button type="button" aria-label={visible ? "隐藏密码" : "显示密码"} onClick={() => setVisible(!visible)}>
          {visible ? <EyeOff size={17} /> : <Eye size={17} />}
        </button>
      </div>
      {login.error && <p role="alert">{api.unauthorized(login.error) ? "账户或密码不正确，请重新输入。"
        : login.error instanceof api.ApiError && login.error.status === 429 ? "尝试次数过多，请在一分钟后再试。"
        : "无法登录，请检查管理服务后重试。"}</p>}
      <button className="primary" type="submit" disabled={login.isPending}>{login.isPending ? "登录中…" : "本地登录"}</button>
    </form>
  </main>;
}

function Console({ session }: { session: Session }) {
  const client = useQueryClient();
  const [interval, setIntervalMs] = useState(5000);
  const tracePage = useMatch("/log-trace");
  const diagnosticPage = useMatch("/websocket") || tracePage;
  const canDiagnose = session.permissions.includes("diagnostic:use");
  const nodePage = useMatch("/nodes");
  const accountsPage = useMatch("/authentication");
  const rulesPage = useMatch("/authorization");
  const bansPage = useMatch("/banned-clients");
  const accessPage = accountsPage ? "accounts" : rulesPage ? "rules" : bansPage ? "bans" : null;
  const canReadPolicy = session.permissions.includes("mqtt-auth:read");
  const retainedPage = useMatch("/retained");
  const clientPage = useMatch("/clients");
  const webhookPage = useMatch("/webhooks");
  const enginePage = useMatch("/rules") || webhookPage;
  const canReadRules = session.permissions.includes("rule:read");
  const alarmPage = useMatch("/alarms");
  const [alarmClient, setAlarmClient] = useState("");
  useEffect(() => { if (!clientPage) setAlarmClient(""); }, [clientPage]);
  function openClient(id: string) {
    setAlarmClient(id);
    navigate("/clients");
  }
  const subscriptionsPage = useMatch("/subscriptions");
  const navigate = useNavigate();
  const [traceClient, setTraceClient] = useState("");
  useEffect(() => { if (!tracePage) setTraceClient(""); }, [tracePage]);
  function openTrace(id: string) {
    setTraceClient(id);
    navigate("/log-trace");
  }
  const [clientFilter, setClientFilter] = useState("");
  const canRead = session.permissions.includes("monitor:read");
  function openSubscriptions(id: string) {
    setClientFilter(id);
    navigate("/subscriptions");
  }
  useEffect(() => { if (!subscriptionsPage) setClientFilter(""); }, [subscriptionsPage]);
  const [samples, setSamples] = useState<Sample[]>([]);
  const clearSession = useCallback(() => {
    client.removeQueries({ queryKey: ["diagnostic"] });
    client.removeQueries({ queryKey: ["traces"] });
    client.removeQueries({ queryKey: ["mqtt-policy"] });
    client.removeQueries({ queryKey: ["clients"] });
    client.removeQueries({ queryKey: ["rules"] });
    client.removeQueries({ queryKey: ["alarms"] });
    client.removeQueries({ queryKey: ["subscriptions"] });
    client.removeQueries({ queryKey: ["retained"] });
    client.removeQueries({ queryKey: ["retained-body"] });
    client.removeQueries({ queryKey: overviewKey });
    client.setQueryData(sessionKey, null);
  }, [client]);
  const logout = useMutation({
    mutationFn: api.logout,
    onSuccess: clearSession,
    onError: error => { if (api.unauthorized(error)) clearSession(); },
  });
  const query = useQuery({
    queryKey: overviewKey,
    queryFn: ({ signal }) => api.overview(signal),
    enabled: !diagnosticPage && !accessPage && !enginePage && !alarmPage && !clientPage && !subscriptionsPage && !retainedPage && canRead,
    refetchOnMount: "always",
    refetchInterval: interval || false,
    refetchOnWindowFocus: true,
  });
  const { data, dataUpdatedAt, error } = query;
  useEffect(() => {
    if (api.unauthorized(error)) clearSession();
  }, [clearSession, error]);
  useEffect(() => {
    if (!data) return;
    setSamples(previous => {
      const last = previous[previous.length - 1];
      if (last?.at === dataUpdatedAt) return previous;
      const sample = { at: dataUpdatedAt, data };
      if (!last || BigInt(last.data.uptimeSeconds) > BigInt(data.uptimeSeconds)
          || BigInt(last.data.published) > BigInt(data.published)
          || BigInt(last.data.delivered) > BigInt(data.delivered)) return [sample];
      return [...previous.slice(-59), sample];
    });
  }, [data, dataUpdatedAt]);
  const stale = Boolean(error);
  const offline = error instanceof api.ApiError && error.status === 503;
  return <div className="console">
    <header>
      <Brand />
      <span className="heading">MQTT 控制台</span>
      <span className="identity">{session.username}</span>
      <button className="logout" disabled={logout.isPending} onClick={() => logout.mutate()}>
        <LogOut size={16} />退出
      </button>
    </header>
    <nav aria-label="控制台导航" className={canDiagnose ? "with-diagnostic" : canReadPolicy ? "with-access" : undefined}>
      <span>监控</span>
      <NavLink to="/overview"><ChartNoAxesCombined size={18} />集群概览</NavLink>
      <NavLink to="/nodes"><Server size={18} />节点信息</NavLink>
      {canRead && <>
        <NavLink to="/clients"><Cable size={18} />客户端</NavLink>
        <NavLink to="/subscriptions"><ListTree size={18} />订阅管理</NavLink>
        <NavLink to="/retained"><Archive size={18} />保留消息</NavLink>
        <NavLink to="/alarms"><BellRing size={18} />告警中心</NavLink>
      </>}
      {canReadPolicy && <>
        <span className="access-nav">访问控制</span>
        <NavLink to="/authentication"><KeyRound size={18} />客户端认证</NavLink>
        <NavLink to="/authorization"><ShieldCheck size={18} />客户端授权</NavLink>
        <NavLink to="/banned-clients"><Ban size={18} />黑名单</NavLink>
      </>}
      {canDiagnose && <>
        <span className="access-nav">诊断工具</span>
        <NavLink to="/websocket"><Activity size={18} />WebSocket 客户端</NavLink>
        <NavLink to="/log-trace"><ListFilter size={18} />日志追踪</NavLink>
      </>}
      {canReadRules && <>
        <span className="access-nav">集成</span>
        <NavLink to="/rules"><Workflow size={18} />规则引擎</NavLink>
        <NavLink to="/webhooks"><Webhook size={18} />Webhooks</NavLink>
      </>}
      <small>MQTT 3.1.1 / 5.0 · 单机</small>
    </nav>
    <main className="workspace">
      {logout.isError && <p role="alert">退出失败，请检查管理服务并重试。</p>}
      {enginePage ? canReadRules
        ? <RuleEngine key={enginePage.pathname} webhooks={!!webhookPage} canWrite={session.permissions.includes("rule:write")}
            interval={interval} setIntervalMs={setIntervalMs} onUnauthorized={clearSession} />
        : <p className="unavailable" role="alert">当前账户没有规则权限。</p>
        : diagnosticPage ? canDiagnose
        ? <Suspense fallback={<p role="status">正在加载诊断工具…</p>}>
            {tracePage ? <Trace initialClient={traceClient} onUnauthorized={clearSession} /> : <Diagnostic onUnauthorized={clearSession} />}
          </Suspense>
        : <p className="unavailable" role="alert">当前账户没有诊断权限。</p>
        : accessPage ? canReadPolicy
        ? <Access key={accessPage} page={accessPage} canWrite={session.permissions.includes("mqtt-auth:write")}
            interval={interval} setIntervalMs={setIntervalMs} onUnauthorized={clearSession} />
        : <p className="unavailable" role="alert">当前账户没有访问权限，无法查看 MQTT 认证与授权策略。</p>
        : retainedPage && canRead
        ? <Retained canRead={session.permissions.includes("retained:read")} canWrite={session.permissions.includes("retained:write")}
            interval={interval} setIntervalMs={setIntervalMs} onUnauthorized={clearSession} />
        : subscriptionsPage && canRead
        ? <Subscriptions canWrite={session.permissions.includes("subscription:write")} initialClient={clientFilter}
            interval={interval} setIntervalMs={setIntervalMs} onUnauthorized={clearSession} />
        : alarmPage && canRead
        ? <Alarms onClient={openClient} onTrace={canDiagnose ? openTrace : undefined} interval={interval}
            setIntervalMs={setIntervalMs} onUnauthorized={clearSession} />
        : clientPage && canRead
        ? <Clients initialQuery={alarmClient} onManage={openSubscriptions} onTrace={canDiagnose ? openTrace : undefined} canKick={session.permissions.includes("client:kick")} interval={interval}
            setIntervalMs={setIntervalMs} onUnauthorized={clearSession} />
        : <>
          <RefreshBar title={nodePage ? "节点信息" : "集群概览"} query={query}
            interval={interval} setIntervalMs={setIntervalMs} />
          {stale && <p className="unavailable" role="alert">{offline ? "Broker 不可用。" : "无法读取管理服务数据。"}
            {data ? "以下为上次采样结果。" : "请检查服务后刷新。"}</p>}
          {!canRead ? <p>当前账户没有监控权限。</p>
            : data && !api.unauthorized(error) ? <Routes>
              <Route path="/overview" element={<Overview data={data} samples={samples} stale={stale} />} />
              <Route path="/nodes" element={<NodeDetails data={data} stale={stale} />} />
              <Route path="*" element={<Navigate to="/overview" replace />} />
            </Routes> : query.isPending && <p role="status">正在读取节点状态…</p>}
        </>}
    </main>
  </div>;
}

export default function App() {
  const session = useQuery({ queryKey: sessionKey, queryFn: api.session });
  if (session.isPending) return <main className="login">正在检查会话…</main>;
  if (session.isError) return <main className="login"><Brand />
    <p role="alert">管理服务不可用，请检查服务后重试。</p>
    <Button label="重试" onClick={() => void session.refetch()} /></main>;
  return session.data ? <Console session={session.data} /> : <Login />;
}
