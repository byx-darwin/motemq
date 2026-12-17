import { ArrowDownToLine, ArrowRight, ArrowUpFromLine, BookOpen, Cable, Server, TriangleAlert } from "lucide-react";
import { Button } from "@astryxdesign/core/Button";
import type { UseQueryResult } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import type { GetOverviewResponse as Snapshot } from "./generated/admin";

export type Sample = { at: number; data: Snapshot };
type Props = { data: Snapshot; stale: boolean };

export function RefreshBar({ title, query, interval, setIntervalMs }: {
  title: string;
  query: Pick<UseQueryResult, "dataUpdatedAt" | "isFetching" | "refetch">;
  interval: number;
  setIntervalMs: (n: number) => void;
}) {
  return <div className="toolbar">
    <h1>{title}</h1>
    <span className="stamp">{query.dataUpdatedAt ? `最近采样 ${new Date(query.dataUpdatedAt).toLocaleTimeString("zh-CN", { hour12: false })}` : ""}</span>
    <select aria-label="自动刷新" value={interval} onChange={event => setIntervalMs(Number(event.target.value))}>
      <option value={2000}>每 2 秒</option><option value={5000}>每 5 秒</option>
      <option value={15000}>每 15 秒</option><option value={0}>手动刷新</option>
    </select>
    <Button label="刷新" variant="secondary" isDisabled={query.isFetching} onClick={() => void query.refetch()} />
  </div>;
}

function duration(raw: string) {
  const seconds = Number(raw);
  return [Math.floor(seconds / 3600), Math.floor(seconds / 60) % 60, seconds % 60]
    .map(value => String(value).padStart(2, "0")).join(":");
}

function Rates({ samples }: { samples: Sample[] }) {
  const rates = samples.slice(1).map(({ data, at }, i) => {
    const last = samples[i];
    const seconds = (at - last.at) / 1000;
    const diff = (key: "published" | "delivered") =>
      Number(BigInt(data[key]) - BigInt(last.data[key])) / seconds;
    return { at, published: diff("published"), delivered: diff("delivered") };
  });
  const last = rates[rates.length - 1];
  const max = Math.max(1, ...rates.flatMap(r => [r.published, r.delivered]));
  return <section className="rates panel">
    <h2>消息速率 <small>条 / 秒</small></h2>
    {!last ? <p>等待下一次采样计算速率</p> : <>
      {(["published", "delivered"] as const).map(key => (
        <div key={key} className={key}>
          <div className="rate-title">{key === "published" ? "流入" : "流出"}<strong>{last[key].toFixed(2)}</strong></div>
          <div className="bars" aria-hidden>
            {rates.map(rate => <i key={rate.at} style={{ height: `${rate[key] / max * 100}%` }}
              title={`${new Date(rate.at).toLocaleTimeString()} · ${rate[key].toFixed(2)} 条/秒`} />)}
          </div>
        </div>
      ))}
      <small>最近 {rates.length} 个采样间隔</small>
    </>}
  </section>;
}

function NodePanel({ data, stale, link }: Props & { link?: boolean }) {
  const extra = data.mqttListeners?.slice(1) ?? [];
  return <section className={link ? "node panel" : "node panel details"}>
    <div className="node-title">
      <Server size={18} /><h2>本机节点</h2>
      <span className={stale ? "state stale" : "state"}>{stale ? "状态未知" : "在线"}</span>
      {link && <Link to="/nodes">查看节点 <ArrowRight size={15} /></Link>}
    </div>
    <dl>
      <div><dt>{extra.length ? "主监听地址" : "监听地址"}</dt><dd>{data.mqttListeners?.[0]?.address || "127.0.0.1"}:{data.mqttPort}</dd></div>
      <div><dt>协议</dt><dd>MQTT 3.1.1、5.0 / {data.mqttTransport}</dd></div>
      <div><dt>Broker 版本</dt><dd>v{data.version}</dd></div>
      <div><dt>运行时长</dt><dd>{duration(data.uptimeSeconds)}</dd></div>
      {!link && extra.some(item => item.path) && <div><dt>WebSocket 子协议</dt><dd>mqtt</dd></div>}
      {!link && extra.map(({ address, port, path, transport, mutualTls }) => {
        const prefix = path ? transport.toLowerCase() + "://" : "";
        const security = mutualTls ? "双向证书" : ["TLS", "WSS"].includes(transport) ? "服务端证书" : "明文";
        return <div key={address + ":" + port}>
          <dt>{transport} · {security}</dt>
          <dd>{prefix}{address || "127.0.0.1"}:{port}{path}</dd>
        </div>;
      })}
    </dl>
  </section>;
}

export function Overview({ data, stale, samples }: Props & { samples: Sample[] }) {
  const cards = [
    [Cable, "在线连接", data.connections],
    [BookOpen, "有效订阅", data.subscriptions],
    [ArrowDownToLine, "累计流入", data.published],
    [ArrowUpFromLine, "累计流出", data.delivered],
    [TriangleAlert, "丢弃计数", data.dropped],
  ] as const;
  return <>
    {!stale && Boolean(data.activeAlarms) && <Link className="alarm-link" to="/alarms">
      <TriangleAlert size={17} />当前有 {data.activeAlarms} 条告警<span>查看告警 <ArrowRight size={15} /></span>
    </Link>}
    <section className="metrics" aria-label="节点指标">
      {cards.map(([Icon, title, value]) => <div className="panel metric" key={title}>
        <span><Icon size={17} />{title}</span><strong>{BigInt(value).toLocaleString()}</strong>
      </div>)}
    </section>
    <div className="panels">
      <Rates samples={samples} />
      <NodePanel data={data} stale={stale} link />
    </div>
    <p className="hint">流入统计 Broker 接受的发布，流出统计写给订阅端的消息。累计值从本次 Broker 启动时开始计算。</p>
  </>;
}

function Throttles({ limits }: { limits: NonNullable<Snapshot["mqttLimits"]> }) {
  const rate = (value: number, unit: string) => value ? value.toLocaleString() + " " + unit : "未启用";
  return <section className="limits throttles panel">
    <h2>连接与消息限流 <small>累计值从本次启动算起</small></h2>
    <dl>
      <div><dt>并发连接上限</dt><dd><span>{limits.maxConnections} 条连接</span>
        <small>已占用 {limits.occupiedConnections} 条 · 拒绝 {limits.rejectedConnections} 次</small></dd></div>
      <div><dt>新接入速率</dt><dd><span>{rate(limits.connectPerSecond, "次 / 秒")}</span>
        <small>拦截 {limits.throttledConnects} 次</small></dd></div>
      <div><dt>节点发布速率</dt><dd><span>{rate(limits.publishPerSecond, "条 / 秒")}</span>
        <small>每账户 {rate(limits.accountPublishPerSecond, "条 / 秒")}</small>
        <small>共拦截 {limits.throttledPublishes} 条</small></dd></div>
      <div><dt>每账户认证失败上限</dt><dd><span>{rate(limits.authFailuresPerMinute, "次 / 分钟")}</span>
        <small>失败 {limits.authFailures} 次 · 拦截 {limits.throttledAuth} 次</small></dd></div>
    </dl>
  </section>;
}

function Storage({ stats }: { stats: NonNullable<Snapshot["mqttStorage"]> }) {
  const bytes = (raw: string) => {
    const value = Number(raw);
    if (value < 1024) return value + " B";
    if (value < 1024 * 1024) return (value / 1024).toFixed(1) + " KiB";
    return (value / (1024 * 1024)).toFixed(2) + " MiB";
  };
  return <section className="limits panel">
    <h2>Fjall 持久化 <small>同步提交按本次启动累计，含会话检查点</small></h2>
    <dl>
      <div><dt>持久会话待投递与确认</dt><dd>{stats.pendingDeliveries.toLocaleString()} 条</dd></div>
      <div><dt>写缓冲</dt><dd>{bytes(stats.writeBufferBytes)}</dd></div>
      <div><dt>块缓存</dt><dd>{bytes(stats.cacheBytes)}</dd></div>
      <div><dt>同步提交</dt><dd>{BigInt(stats.commits).toLocaleString()} 次</dd></div>
    </dl>
  </section>;
}

export function NodeDetails({ data, stale }: Props) {
  const hasPlaintext = data.mqttListeners?.some(item => ["TCP", "WS"].includes(item.transport));
  const hint = {
    TCP: "当前使用明文传输。请仅在隔离网络使用测试凭据。",
    TLS: "请在客户端验证服务端证书。两个协议版本均可使用密码，MQTT 5.0 还可使用 SCRAM。",
    mTLS: "请验证服务端证书，并使用已绑定的客户端证书、私钥及 MQTT 账户凭据连接。",
  }[data.mqttTransport];
  return <>
    <NodePanel data={data} stale={stale} />
    <p className="hint">{stale || !hint ? "当前接入方式未知，请先确认 Broker 状态。" : <>
      {hint}{hasPlaintext && data.mqttTransport !== "TCP" && " 明文端口仅供本机测试。"}
    </>}</p>
    {data.mqttLimits && <Throttles limits={data.mqttLimits} />}
    {data.mqttStorage && <Storage stats={data.mqttStorage} />}
    <section className="limits panel">
      <h2>本地接入限制</h2>
      <dl>
        <div><dt>在线连接</dt><dd>{data.connections} 条</dd></div>
        <div><dt>客户端账户</dt><dd>独立 MQTT 账户</dd></div>
        <div><dt>主题范围</dt><dd>由账户的发布和订阅规则决定</dd></div>
        <div><dt>服务质量</dt><dd>{data.maximumQos == null ? "未知" :
          ["QoS 0", "QoS 0、QoS 1", "QoS 0、QoS 1、QoS 2"][data.maximumQos]}</dd></div>
        <div><dt>会话</dt><dd>按会话期限保留</dd></div>
        <div><dt>MQTT 3.1.1 心跳间隔</dt><dd>按客户端设置</dd></div>
        <div><dt>MQTT 5.0 心跳间隔</dt><dd>{data.serverKeepAliveSeconds == null ? "按客户端设置"
          : data.serverKeepAliveSeconds === 0 ? "已关闭超时检查" : data.serverKeepAliveSeconds + " 秒"}</dd></div>
        <div><dt>最大入站报文</dt><dd>64 KiB</dd></div>
        <div><dt>MQTT 5.0 上行主题别名上限</dt><dd>{data.topicAliasMaximum == null
          ? "未知" : "每条连接 " + data.topicAliasMaximum + " 个"}</dd></div>
        <div><dt>保留消息</dt><dd>{data.retainedMessages == null ? "未知" : data.retainedMessages + " 条"}</dd></div>
        <div><dt>待发布遗嘱</dt><dd>{data.pendingWills == null ? "未知" : data.pendingWills + " 条"}</dd></div>
        <div><dt>共享订阅</dt><dd>{data.sharedSubscriptions == null || data.sharedConsumers == null
          ? "未知" : data.sharedSubscriptions + " 组 · " + data.sharedConsumers + " 个在线消费者"}</dd></div>
        <div><dt>MQTT 5.0 订阅标识符</dt><dd>{data.subscriptionIdentifiersAvailable == null
          ? "未知" : data.subscriptionIdentifiersAvailable ? "支持" : "不支持"}</dd></div>
      </dl>
    </section>
  </>;
}
