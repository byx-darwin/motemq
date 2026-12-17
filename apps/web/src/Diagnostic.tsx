import { useEffect, useMemo, useRef, useState, type FormEvent } from "react";
import { useQuery } from "@tanstack/react-query";
import { ArrowDownToLine, ArrowUpFromLine, Plug, Send, X } from "lucide-react";
import * as api from "./api";
import type { MqttListener } from "./generated/admin";
import { encodePayload, formats, Payload, type Format } from "./Payload";
import { useDiagnostic, type Event, type QoS } from "./useDiagnostic";

const length = (text: string) => new TextEncoder().encode(text).length;
const address = (item: MqttListener) => item.transport.toLowerCase() + "://127.0.0.1:" + item.port + "/mqtt";
const levels = [0, 1, 2].map(qos => <option key={qos} value={qos}>QoS {qos}</option>);

function validFilter(filter: string) {
  if (!filter || length(filter) > 512 || filter.includes("\0")) return false;
  const parts = filter.split("/");
  if (filter.startsWith("$share/")) {
    const group = parts[1];
    if (!group || /[+#]/.test(group)) return false;
    parts.splice(0, 2);
    if (!parts.join("/") || parts.join("/").startsWith("$share/")) return false;
  }
  return parts.every((part, i) => part === "+" || (part === "#" && i === parts.length - 1) || !/[+#]/.test(part));
}

function prepare(text: string, format: Format) {
  try {
    const body = encodePayload(text, format, true);
    return { body, size: atob(body).length };
  } catch (error) {
    return { error: error instanceof Error ? error.message : "正文编码失败" };
  }
}

function Viewer({ event, close }: { event: Event; close: () => void }) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const el = dialog.current;
    el?.showModal();
    return () => el?.close();
  }, []);
  return <dialog className="subscription-editor retained-editor" ref={dialog} onCancel={close} aria-labelledby="diag-heading">
    <div className="detail-heading">
      <h2 id="diag-heading">{event.label}的消息</h2>
      <button type="button" aria-label="关闭" onClick={close}><X size={18} /></button>
    </div>
    <div className="retained-body">
      <div className="subscription-summary">{event.time} · {event.detail}<code><bdi>{event.topic}</bdi></code></div>
      {event.body ? <Payload base64={event.body} /> : <p>空消息 · 0 字节</p>}
    </div>
  </dialog>;
}

function Records({ events, clear }: { events: Event[]; clear: () => void }) {
  const [selected, setSelected] = useState<Event>();
  return <section className="diag-records">
    <div className="subscription-title">
      <h2>消息记录 <small>· {events.length} 条</small></h2>
      <button type="button" disabled={!events.length} onClick={clear}>清空记录</button>
    </div>
    {!events.length ? <div className="client-empty"><p className="hint">连接后显示收发和协议确认，离开页面会清空。</p></div> :
      <div className="client-table">
        <div className="diag-columns client-head"><span>时间</span><span>事件</span><span>主题</span><span>结果</span><span>正文</span></div>
        {events.map(item => <div key={item.id} className={"diag-columns diag-event" + (item.failed ? " rejected" : "")}>
          <time>{item.time}</time>
          <strong className={item.label === "收到" ? "received" : ""}>{item.label}</strong>
          <code><bdi>{item.topic ?? "—"}</bdi></code>
          <span>{item.detail}</span>
          {item.body !== undefined && <button type="button" onClick={() => setSelected(item)}>查看正文</button>}
        </div>)}
      </div>}
    <p className="hint">按时间倒序保留最近 100 条记录，编码后的正文合计不超过 1 MiB。发布确认只表示 Broker 的处理结果。</p>
    {selected && <Viewer event={selected} close={() => setSelected(undefined)} />}
  </section>;
}

function Workspace({ listeners }: { listeners: MqttListener[] }) {
  const client = useDiagnostic();
  const [protocolVersion, setProtocolVersion] = useState<4 | 5>(5);
  const [url, setUrl] = useState(() => address(listeners.find(l => l.transport === "WSS") ?? listeners[0]));
  const [clientId, setClientId] = useState(() => "diag-" + crypto.randomUUID().slice(0, 12));
  const [username, setUsername] = useState("local");
  const [filter, setFilter] = useState("local/+");
  const [subQos, setSubQos] = useState<QoS>(1);
  const [topic, setTopic] = useState("local/demo");
  const [qos, setQos] = useState<QoS>(1);
  const [format, setFormat] = useState<Format>("UTF-8");
  const [text, setText] = useState("");
  const [retain, setRetain] = useState(false);
  const [invalid, setInvalid] = useState({ area: "", message: "" });
  const listener = listeners.find(item => address(item) === url);
  const idle = client.state === "idle";
  const online = client.state === "online";
  const busy = !online || client.busy;
  const prepared = useMemo(() => prepare(text, format), [text, format]);
  const invalidAt = (area: string) => invalid.area === area && <p role="alert">{invalid.message}</p>;
  const reset = () => setInvalid({ area: "", message: "" });
  function connect(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    reset();
    if (!idle) return client.disconnect();
    if (!listener) return;
    const form = event.currentTarget;
    const password = String(new FormData(form).get("password") ?? "");
    if (!clientId || !username.trim() || [clientId, username].some(v => length(v) > 128 || v.includes("\0")) || !password) {
      return setInvalid({ area: "connect", message: "请填写 MQTT 账户、密码和客户端 ID。用户名与 ID 各限 128 字节。" });
    }
    form.reset();
    client.open({ url, clientId, username, password, protocolVersion });
  }
  function subscribe(event: FormEvent) {
    event.preventDefault();
    reset();
    if (!validFilter(filter)) return setInvalid({ area: "subscribe",
      message: "请填写有效过滤器，最多 512 字节。+ 须独占一层，# 只能位于末级。" });
    client.subscribe(filter, subQos);
  }
  function publish(event: FormEvent) {
    event.preventDefault();
    reset();
    const fail = (message: string) => setInvalid({ area: "publish", message });
    if (!topic || /[+#\0]/.test(topic) || length(topic) > 512) return fail("请填写 1 至 512 字节的具体主题，不能包含 +、# 或空字符。");
    if (prepared.body === undefined) return fail(prepared.error);
    // At the packet limit the fixed header takes four bytes. Only v5 includes a property length.
    const overhead = 6 + (qos ? 2 : 0) + (protocolVersion === 5 ? 1 : 0);
    if (prepared.size + length(topic) + overhead > 65536) return fail("主题、正文和协议头总计不能超过 65,536 字节。");
    if (retain && !prepared.size) return fail("空保留消息会删除已有保留值。请取消保留，或在保留消息页面核对后删除。");
    client.publish(topic, qos, prepared.body, retain);
  }

  return <div className="diagnostic">
    <div className="toolbar">
      <h1>WebSocket 客户端</h1>
      <select aria-label="MQTT 协议版本" value={protocolVersion} disabled={!idle}
        onChange={event => { reset(); setProtocolVersion(event.target.value === "4" ? 4 : 5); }}>
        <option value="5">MQTT 5.0</option>
        <option value="4">MQTT 3.1.1</option>
      </select>
      <span className={"client-state" + (online ? "" : " offline")} role="status">{online ? "已连接" : idle ? "未连接" : "连接中…"}</span>
    </div>
    <form className="diag-connect" autoComplete="off" onSubmit={connect} onChange={reset}>
      <label>连接地址<select aria-label="连接地址" value={url} disabled={!idle} onChange={e => setUrl(e.target.value)}>
        {listeners.map(item => <option key={address(item)} value={address(item)}>{address(item)}</option>)}
      </select></label>
      <label>客户端 ID<input spellCheck={false} value={clientId} disabled={!idle} onChange={e => setClientId(e.target.value)} /></label>
      <label>MQTT 用户名<input spellCheck={false} value={username} disabled={!idle} onChange={e => setUsername(e.target.value)} /></label>
      <label>MQTT 密码<input name="password" type="password" disabled={!idle} autoComplete="new-password" placeholder={idle ? "独立 MQTT 口令" : "已清空"} /></label>
      <button className={idle ? "sub-primary" : "sub-danger"} type="submit"><Plug size={16} />{idle ? "连接" : online ? "断开" : "取消连接"}</button>
      <p className="hint">{listener?.mutualTls ? "浏览器需提供已绑定的客户端证书。" : listener?.transport === "WS" ? "WS 明文传输，仅使用本机测试凭据。" : "使用浏览器信任的服务端证书。"}
        临时会话，连接时清除同 ID 旧会话，请使用独立 ID。断线后不自动重连。</p>
      {invalidAt("connect")}
      {client.failure && <p role="alert">{client.failure}</p>}
    </form>
    <div className="diag-panels">
      <section className="panel">
        <h2><ArrowDownToLine size={18} />订阅</h2>
        <form onSubmit={subscribe} onChange={reset}>
          <div className="diag-line">
            <label>主题过滤器<input value={filter} spellCheck={false} onChange={e => setFilter(e.target.value)} /></label>
            <label>订阅 QoS<select aria-label="订阅 QoS" value={subQos} onChange={e => setSubQos(Number(e.target.value) as QoS)}>{levels}</select></label>
          </div>
          {invalidAt("subscribe")}
          <button className="sub-primary" type="submit" disabled={busy}>订阅</button>
        </form>
        <div className="diag-subs">
          <strong>本次已确认的订阅 · {client.subscriptions.size}</strong>
          {!client.subscriptions.size && <p className="hint">支持通配符和共享订阅，如 <code>$share/workers/local/+</code></p>}
          {Array.from(client.subscriptions, ([key, level]) => <div key={key}>
            <code><bdi>{key}</bdi></code><small>QoS {level}</small>
            <button disabled={busy} onClick={() => client.unsubscribe(key)}>取消订阅</button>
          </div>)}
        </div>
      </section>
      <section className="panel">
        <h2><ArrowUpFromLine size={18} />发布</h2>
        <form onSubmit={publish} onChange={reset}>
          <div className="diag-line">
            <label>发布主题<input value={topic} spellCheck={false} onChange={e => setTopic(e.target.value)} /></label>
            <label>发布 QoS<select aria-label="发布 QoS" value={qos} onChange={e => setQos(Number(e.target.value) as QoS)}>{levels}</select></label>
          </div>
          <div className="diag-format">
            <label htmlFor="diag-message">消息正文</label>
            <select aria-label="正文格式" value={format} onChange={e => setFormat(e.target.value as Format)}>
              {formats.map(item => <option key={item}>{item}</option>)}
            </select>
          </div>
          <textarea id="diag-message" rows={3} value={text} onChange={e => setText(e.target.value)} spellCheck={false} placeholder="保留首尾空格，可发送空消息" />
          {invalidAt("publish")}
          <div className="diag-send">
            <small>{prepared.size ?? "—"} 字节</small>
            <label><input type="checkbox" checked={retain} onChange={e => setRetain(e.target.checked)} />保留消息</label>
            <button className="sub-primary" type="submit" disabled={busy}><Send size={16} />发布</button>
          </div>
          {retain && <small>将替换主题上现有的保留值，并投递给匹配的订阅者。</small>}
        </form>
      </section>
    </div>
    <Records events={client.events} clear={client.clear} />
  </div>;
}

export default function Diagnostic({ onUnauthorized }: { onUnauthorized: () => void }) {
  const query = useQuery({
    queryKey: ["diagnostic"], queryFn: ({ signal }) => api.diagnosticContext(signal),
    refetchInterval: 5000, refetchIntervalInBackground: true, refetchOnWindowFocus: "always", gcTime: 0,
  });
  useEffect(() => {
    if (api.unauthorized(query.error)) onUnauthorized();
  }, [query.error, onUnauthorized]);
  const { data } = query;
  if (query.error || !data?.listeners.length) {
    return <>
      <div className="toolbar"><h1>WebSocket 客户端</h1></div>
      {query.isPending ? <p role="status">正在读取监听地址…</p>
        : query.error ? <p role="alert">无法读取诊断配置，请检查登录、诊断权限和 Broker。</p>
        : <div className="client-empty"><Plug size={26} /><h2>当前节点未启用 WebSocket</h2>
          <p className="hint">启动 Broker 时配置 MOTEMQ_WS_PORT 或 MOTEMQ_WSS_PORT。页面会自动刷新。</p></div>}
    </>;
  }
  const key = data.workspaceId + data.listeners.map(address).join(",");
  return <Workspace key={key} listeners={data.listeners} />;
}
