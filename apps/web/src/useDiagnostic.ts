import { useEffect, useRef, useState } from "react";
import { connect, type MqttClient } from "mqtt";
import { Buffer } from "buffer";

export type QoS = 0 | 1 | 2;
export type Event = {
  id: number;
  time: string;
  label: string;
  detail: string;
  topic?: string;
  body?: string;
  failed?: boolean;
};
type Entry = Omit<Event, "id" | "time">;
type Connection = {
  client: MqttClient;
  pending?: number;
  failure?: string;
};
type Login = { protocolVersion: 4 | 5; url: string; clientId: string; username: string; password: string };

const reasons: Record<number, string> = {
  0x10: "没有匹配的订阅者", 0x11: "订阅已不存在", 0x81: "报文格式错误", 0x82: "协议错误",
  0x85: "客户端 ID 无效或已在线", 0x86: "用户名、密码错误或账户已停用", 0x87: "未获授权",
  0x88: "服务不可用", 0x89: "服务繁忙", 0x8a: "客户端 ID 已封禁", 0x8b: "Broker 正在关闭",
  0x8c: "不支持此认证方式", 0x8d: "心跳超时", 0x8f: "过滤器无效", 0x90: "主题无效",
  0x95: "报文过大", 0x96: "消息频率过高", 0x97: "超出配额", 0x98: "管理员断开连接",
  0x9f: "连接频率过高",
};
const legacyRefusals: Record<number, string> = {
  1: "不支持此协议版本", 2: "客户端 ID 无效或已在线", 3: "服务不可用",
  4: "用户名、密码错误或账户已停用", 5: "未获授权",
};
function reason(code: number, refusal = false) {
  if (refusal && legacyRefusals[code]) return "0x0" + code + " · " + legacyRefusals[code];
  return "0x" + code.toString(16).toUpperCase().padStart(2, "0") + " · " + (reasons[code] ?? (code < 128 ? "成功" : "请求被拒绝"));
}

function stop(connection: Connection) {
  window.clearTimeout(connection.pending);
  const client = connection.client;
  client.options.password = undefined;
  if (!client.disconnecting) client.end(!client.connected || connection.pending !== undefined);
}

export function useDiagnostic() {
  const current = useRef<Connection | undefined>(undefined);
  const sequence = useRef(0);
  const [state, setState] = useState<"idle" | "opening" | "online">("idle");
  const [events, setEvents] = useState<Event[]>([]);
  const [subscriptions, setSubscriptions] = useState<Map<string, QoS>>(new Map());
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState("");

  function log(item: Entry) {
    const event = { ...item, id: ++sequence.current, time: new Date().toLocaleTimeString("zh-CN", { hour12: false }) };
    setEvents(previous => {
      const next = [event, ...previous.slice(0, 99)];
      // Limit the transcript by encoded size as well as message count.
      let size = 0;
      const end = next.findIndex(entry => (size += entry.body?.length ?? 0) > 1024 * 1024);
      return end < 0 ? next : next.slice(0, end);
    });
  }

  function disconnect(message?: string) {
    const connection = current.current;
    if (!connection) return;
    current.current = undefined;
    const detail = (message ?? "已主动断开") + (connection.pending ? " · 在途操作结果未确认" : "");
    stop(connection);
    setBusy(false);
    setState("idle");
    setSubscriptions(new Map());
    setFailure(message ? detail : "");
    log({ label: "断开", detail, failed: !!message });
  }

  useEffect(() => () => {
    const connection = current.current;
    current.current = undefined;
    if (connection) stop(connection);
  }, []);

  function open({ url, clientId, username, password, protocolVersion }: Login) {
    if (current.current) return;
    setState("opening");
    setFailure("");
    log({ label: "CONNECT", detail: clientId + " · MQTT " + (protocolVersion === 5 ? "5.0" : "3.1.1") + " · " + url });
    let client: MqttClient;
    try {
      client = connect(url, {
        protocolVersion, clientId, username, password, clean: true, keepalive: 30,
        reconnectPeriod: 0, resubscribe: false, queueQoSZero: false, connectTimeout: 6000,
        timerVariant: "native", properties: protocolVersion === 5 ? { sessionExpiryInterval: 0, maximumPacketSize: 65536 } : undefined,
      });
    } catch {
      setState("idle");
      setFailure("无法建立 WebSocket 连接，请核对监听地址和浏览器证书。");
      return;
    }
    const connection: Connection = { client };
    current.current = connection;
    client.on("connect", packet => {
      if (current.current !== connection) return;
      client.options.password = undefined;
      setState("online");
      log({ label: "CONNACK", detail: "0x00 · 已连接 · 心跳 " + (packet.properties?.serverKeepAlive ?? 30) + " 秒" });
    });
    client.on("message", (topic, payload, packet) => {
      if (current.current !== connection) return;
      log({ label: "收到", topic, body: payload.toString("base64"),
        detail: "QoS " + packet.qos + " · " + payload.length + " B" + (packet.retain ? " · 保留" : "") + (packet.dup ? " · DUP" : "") });
    });
    client.on("disconnect", packet => {
      connection.failure = "DISCONNECT · " + reason(packet.reasonCode ?? 0);
    });
    client.on("error", error => {
      const code = "code" in error ? error.code : undefined;
      connection.failure ??= typeof code === "number" ? "CONNACK · " + reason(code, protocolVersion === 4)
        : "连接失败，请检查监听器、页面来源和证书。";
    });
    client.on("close", () => {
      if (current.current === connection) disconnect(connection.failure ?? "连接已关闭，请检查网络或 Broker。");
    });
  }

  // Serialize interactive requests and never retry a message after an uncertain result.
  function begin() {
    const connection = current.current;
    if (!connection?.client.connected || connection.pending !== undefined) return;
    setBusy(true);
    connection.pending = window.setTimeout(() => {
      if (current.current === connection) disconnect("等待 MQTT 确认超时");
    }, 10000);
    return connection;
  }
  function finish(connection: Connection, item: Entry) {
    if (current.current !== connection || connection.pending === undefined) return false;
    window.clearTimeout(connection.pending);
    connection.pending = undefined;
    setBusy(false);
    log(item);
    return true;
  }

  function subscribe(topic: string, qos: QoS) {
    const connection = begin();
    if (!connection) return;
    connection.client.subscribe(topic, { qos }, (error, granted, packet) => {
      const grantedCode = packet?.granted[0] ?? granted?.[0]?.qos;
      const code = typeof grantedCode === "number" ? grantedCode : undefined;
      const failed = !!error || code == null || code > 2;
      const detail = code == null ? "订阅未确认" : failed ? reason(code) : reason(code) + " · QoS " + code;
      if (finish(connection, { label: "SUBACK", topic, detail, failed }) && !failed) {
        setSubscriptions(old => new Map(old).set(topic, code as QoS));
      }
    });
  }
  function unsubscribe(topic: string) {
    const connection = begin();
    if (!connection) return;
    connection.client.unsubscribe(topic, (error, packet) => {
      const code = packet?.cmd === "unsuback" ? packet.granted?.[0] : undefined;
      const legacyAck = !error && packet?.cmd === "unsuback" && connection.client.options.protocolVersion === 4;
      const failed = !legacyAck && (!!error || code == null || code >= 128);
      const detail = legacyAck ? "退订已确认" : code == null ? "退订未确认" : reason(code);
      if (finish(connection, { label: "UNSUBACK", topic, failed, detail }) && !failed) {
        setSubscriptions(old => { const copy = new Map(old); copy.delete(topic); return copy; });
      }
    });
  }
  function publish(topic: string, qos: QoS, body: string, retain: boolean) {
    const connection = begin();
    if (!connection) return;
    const bytes = Buffer.from(body, "base64");
    log({ label: "发出", topic, body, detail: "QoS " + qos + " · " + bytes.length + " B" + (retain ? " · 保留" : "") });
    connection.client.publish(topic, bytes, { qos, retain }, (error, packet) => {
      const code = error && "code" in error && typeof error.code === "number" ? error.code : undefined;
      const label = qos === 0 ? "QoS 0" : packet?.cmd === "pubrec" ? "PUBREC" : qos === 2 ? "PUBCOMP" : "PUBACK";
      const success = connection.client.options.protocolVersion === 4 ? "发布已确认" : reason(0);
      const detail = error ? (code == null ? "发布未确认" : reason(code)) : qos === 0 ? "已发送 · Broker 不确认" : success;
      finish(connection, { label, topic, detail, failed: !!error });
    });
  }
  return { state, busy, failure, open, disconnect, events, subscriptions, subscribe, unsubscribe, publish, clear: () => setEvents([]) };
}
