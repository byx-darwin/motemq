import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { RefreshBar } from "./Monitor";
import { ChevronLeft, ChevronRight, Gauge, Search, X } from "lucide-react";
import type { DownlinkAck, ListClientsResponse, MqttClient } from "./generated/admin";
import * as api from "./api";

type Options = {
  initialQuery?: string;
  canKick: boolean;
  onManage: (id: string) => void;
  onTrace?: (id: string) => void;
  interval: number;
  setIntervalMs: (n: number) => void;
  onUnauthorized: () => void;
};

const filters = [["all", "全部"], ["online", "在线"], ["offline", "离线"], ["slow", "慢订阅者"]] as const;
const defaults = { queueThreshold: 8, ackTimeoutMs: 5000 };
const duration = (ms: number) => ms < 1000 ? ms + " 毫秒" : (Math.floor(ms / 100) / 10) + " 秒";

function Acknowledgement({ ack }: { ack: DownlinkAck }) {
  return <span className="slow-wait">{duration(Number(ack.elapsedMs))}<small>{ack.expected} · #{ack.packetId}</small></span>;
}

function Alerts({ client, page }: { client: MqttClient; page: ListClientsResponse }) {
  return <div className="slow-alerts">
    {client.queued >= page.queueThreshold && <span>待发积压</span>}
    {client.oldestAck && Number(client.oldestAck.elapsedMs) >= page.ackTimeoutMs && <span className="overdue">确认超时</span>}
  </div>;
}

const timestamp = (ms: string) => new Date(Number(ms)).toLocaleString("zh-CN", { hour12: false });
const expiry = (client: MqttClient) => client.sessionExpiry === 0 ? "断开即清除"
  : client.expiresAtMs ? timestamp(client.expiresAtMs) + " 到期"
  : client.sessionExpiry === 4294967295 ? "永久保留" : "断开后保留 " + client.sessionExpiry + " 秒";

function Badge({ client }: { client: MqttClient }) {
  return <span className={client.connection ? "client-state" : "client-state offline"}>
    {client.connection ? "在线" : "离线"}
  </span>;
}

function Details({ selected, interval, canKick, onClose, onManage, onTrace, onUnauthorized }: Pick<Options, "onTrace" | "onManage" | "canKick" | "interval" | "onUnauthorized"> & {
  selected: MqttClient;
  onClose: (requested?: boolean) => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [confirm, setConfirm] = useState(false);
  const clientId = selected.clientId;
  const detail = useQuery({
    queryKey: ["clients", "detail", clientId],
    queryFn: ({ signal }) => api.clientDetails(clientId, signal),
    refetchInterval: interval || false,
    gcTime: 0,
  });
  const kick = useMutation({
    mutationFn: api.kickClient, retry: false, networkMode: "always",
    onSuccess: () => onClose(true),
  });
  const data = detail.data;
  const current = data?.client;
  const net = current?.connection;
  const changed = Boolean(current && net?.connectionId !== selected.connection?.connectionId);
  const conflict = kick.error instanceof api.ApiError && kick.error.status === 409;
  const gone = detail.error instanceof api.ApiError && detail.error.status === 404;
  const actionable = canKick && net && !changed && !detail.error && !kick.error;
  useEffect(() => {
    const el = dialog.current;
    el?.showModal();
    return () => el?.close();
  }, []);
  useEffect(() => {
    if (api.unauthorized(detail.error) || api.unauthorized(kick.error)) onUnauthorized();
  }, [detail.error, kick.error, onUnauthorized]);
  function disconnect() {
    if (!actionable || !net || kick.isPending) return;
    kick.mutate({ clientId, connectionId: net.connectionId });
  }
  return <dialog className="client-dialog" ref={dialog} aria-labelledby="detail-heading"
    onCancel={event => { event.preventDefault(); if (!kick.isPending) onClose(); }}>
    <div className="detail-heading">
      <h2 id="detail-heading">客户端详情</h2>
      <button aria-label="关闭详情" disabled={kick.isPending} onClick={() => onClose()}><X size={19} /></button>
    </div>
    <div className="detail-body">
      <div className="client-name"><bdi>{clientId}</bdi>{current && !detail.error && <Badge client={current} />}</div>
      {detail.isPending && <p role="status">正在读取会话…</p>}
      {detail.error && <p role="alert">{gone ? "该会话已结束或过期。" : "无法读取当前会话，请关闭后重试。"}</p>}
      {data && current && !detail.error && <>
        <dl>
          <div><dt>MQTT 账户</dt><dd><bdi>{current.username}</bdi></dd></div>
          <div><dt>会话期限</dt><dd>{expiry(current)}</dd></div>
          {net && <>
            <div><dt>客户端地址</dt><dd>{net.ip}:{net.peerPort}</dd></div>
            <div><dt>协议版本</dt><dd>{net.protocolVersion ? "MQTT " + net.protocolVersion : "未知"}</dd></div>
            <div><dt>监听端口</dt><dd>{net.transport} · {net.port}</dd></div>
            <div><dt>连接时间</dt><dd>{timestamp(net.connectedAtMs)}</dd></div>
            <div><dt>认证方式</dt><dd>{net.authentication === "password" ? "密码" : net.authentication}{net.mutualTls && " + 客户端证书"}</dd></div>
            <div><dt>心跳间隔</dt><dd>{net.keepAlive ? net.keepAlive + " 秒" : "已关闭"}</dd></div>
            <div><dt>{net.protocolVersion === "3.1.1" ? "清理会话（Clean Session）" : "清理启动（Clean Start）"}</dt>
              <dd>{net.cleanStart ? "是" : "否"}</dd></div>
            {net.protocolVersion !== "3.1.1" && <>
              <div><dt>客户端接收最大值</dt><dd>{net.receiveMaximum}</dd></div>
              <div><dt>客户端报文上限</dt><dd>{net.maxPacketSize === 4294967295 ? "未指定" : net.maxPacketSize + " 字节"}</dd></div>
            </>}
          </>}
          <div><dt>下行待发 / 在途</dt><dd>{current.queued} / {current.inflight}</dd></div>
          {current.oldestAck && <div><dt>下行最长等待</dt><dd><Acknowledgement ack={current.oldestAck} /></dd></div>}
          <div><dt>上行待 PUBREL</dt><dd>{current.incomingQos2}</dd></div>
          <div><dt>遗嘱</dt><dd>{current.hasWill ? (net ? "已登记" : "待发布") : "无"}</dd></div>
          {net && <div><dt>连接编号</dt><dd className="connection-id">{net.connectionId}</dd></div>}
        </dl>
        {onTrace && <button className="manage-subscriptions" onClick={() => onTrace(clientId)}>追踪此客户端</button>}
        <h3>订阅关系 · {current.subscriptionCount}
          <button className="manage-subscriptions" onClick={() => onManage(clientId)}>订阅管理</button>
        </h3>
        {data.subscriptions.length === 0 && <p className="hint">此会话没有订阅。</p>}
        <ul>{data.subscriptions.map(sub => <li key={sub.filter}>
          <bdi>{sub.filter}</bdi><small>{[
            "QoS " + sub.qos, sub.identifier && "标识符 " + sub.identifier,
            sub.noLocal && "不接收自身发布", sub.retainAsPublished && "保留发布标志",
          ].filter(Boolean).join(" · ")}</small>
        </li>)}</ul>
      </>}
    </div>
    {(changed || conflict) && <p role="alert" className="kick-error">连接已变化，请重新打开详情核对后操作。</p>}
    {kick.error && !conflict && <p role="alert" className="kick-error">操作未确认，请刷新列表核对连接状态。</p>}
    {actionable && current && <footer>
      {!confirm ? <button className="danger" onClick={() => setConfirm(true)}>踢除连接</button>
        : <>
          <p>确认断开 <bdi>{clientId}</bdi> 的当前连接？{current.sessionExpiry === 0
            ? "会话和订阅将被清除。" : "会话和订阅按原期限保留。"}
            {current.hasWill && "已登记的遗嘱可能发布。"}设备仍可重新连接。</p>
          <button disabled={kick.isPending} onClick={() => setConfirm(false)}>取消</button>
          <button className="danger solid" disabled={kick.isPending} onClick={disconnect}>
            {kick.isPending ? "正在提交…" : "确认踢除"}</button>
        </>}
    </footer>}
  </dialog>;
}

export function Clients({ initialQuery = "", interval, setIntervalMs, canKick, onManage, onTrace, onUnauthorized }: Options) {
  const cache = useQueryClient();
  const [selection, setSelection] = useState<MqttClient>();
  const [notice, setNotice] = useState("");
  const [draft, setDraft] = useState(initialQuery);
  const [filter, setFilter] = useState({ query: initialQuery, status: "all", page: 1, ...defaults });
  const slow = filter.status === "slow";
  const limits = (values: Partial<typeof defaults>) => setFilter(old => ({ ...old, ...values, page: 1 }));
  const list = useQuery({
    queryKey: ["clients", "list", filter],
    queryFn: ({ signal }) => api.clients(filter, signal),
    refetchInterval: interval || false,
    gcTime: 0,
  });
  const { data } = list;
  useEffect(() => { if (api.unauthorized(list.error)) onUnauthorized(); }, [list.error, onUnauthorized]);
  useEffect(() => {
    if (data && filter.page !== data.page) setFilter(previous => ({ ...previous, page: data.page }));
  }, [data, filter.page]);
  const count = data ? [data.online + data.offline, data.online, data.offline, data.slow] : [];
  useEffect(() => {
    // The broker acknowledges a kick before the socket task finishes cleanup.
    if (!notice) return;
    const timer = window.setTimeout(() => void cache.invalidateQueries({ queryKey: ["clients", "list"] }), 1000);
    return () => window.clearTimeout(timer);
  }, [notice, cache]);
  const search = (value: string) => {
    setNotice("");
    setFilter(old => ({ ...old, query: value, page: 1 }));
  };
  function close(requested?: boolean) {
    setSelection(undefined);
    if (requested) setNotice("已请求踢除 " + selection?.clientId + "，设备仍可重新连接。");
    void cache.invalidateQueries({ queryKey: ["clients", "list"] });
  }
  return <>
    <RefreshBar title="客户端" query={list} interval={interval} setIntervalMs={setIntervalMs} />
    <div className="client-filters">
      <div role="group" aria-label="会话状态">
        {filters.map(([status, label], i) => <button key={status} aria-pressed={filter.status === status}
          onClick={() => setFilter({ ...filter, status, page: 1 })}>{label} <span>{count[i] ?? "–"}</span></button>)}
      </div>
      <form role="search" onSubmit={event => { event.preventDefault(); search(draft); }}>
        <input type="search" aria-label="搜索客户端" placeholder="Client ID、账户或 IP" value={draft}
          onChange={event => { setDraft(event.target.value); if (!event.target.value) search(""); }} />
        <button type="submit" aria-label="搜索"><Search size={17} /></button>
      </form>
    </div>
    {slow && <section className="slow-settings" aria-label="慢订阅者筛选">
      <div className="slow-controls">
        <h2><Gauge size={17} />监测阈值</h2>
        <label>待发阈值<select value={filter.queueThreshold} onChange={e => limits({ queueThreshold: Number(e.target.value) })}>
          {[1, 4, 8, 16, 24, 32].map(n => <option key={n} value={n}>{n} 条</option>)}
        </select></label>
        <label>确认等待阈值<select value={filter.ackTimeoutMs} onChange={e => limits({ ackTimeoutMs: Number(e.target.value) })}>
          {[100, 500, 1000, 5000, 10000, 30000, 60000].map(n => <option key={n} value={n}>{duration(n)}</option>)}
        </select></label>
        <button type="button" onClick={() => limits(defaults)}>恢复默认</button>
      </div>
      <p>在线客户端的待发数量或确认等待时间达到阈值即列出。仅影响本页筛选，恢复后自动移出。</p>
      {data && !list.error && <div className="slow-counts">
        <span>命中 <strong>{data.slow}</strong> / {data.online} 个在线客户端</span>
        <span>待发积压 <strong>{data.backlogged}</strong></span>
        <span>确认超时 <strong>{data.overdue}</strong></span>
      </div>}
    </section>}
    {notice && <p className="client-notice" role="status">{notice}</p>}
    {list.error && <p role="alert" className="unavailable">{list.error instanceof api.ApiError && list.error.status === 400
      ? "查询条件过长，请缩短到 128 字节以内。" : "无法查询客户端，请检查 Broker 和本机控制通道后刷新。"}</p>}
    {list.isPending && <p role="status">正在读取客户端…</p>}
    {data && !list.error && <>
      {!data.clients.length ? <div className="client-empty"><Search size={28} aria-hidden />
        <h2>{filter.query ? "没有符合条件的会话" : slow ? "当前没有慢订阅者" : "当前没有" + (filter.status === "offline" ? "离线会话" : filter.status === "online" ? "在线连接" : "客户端")}</h2>
        <p className="hint">{filter.query ? "请检查搜索条件，或清空搜索框。" : slow ? "当前在线客户端均未达到监测阈值。" : "设备接入或会话状态变化后，刷新即可查看。"}</p>
      </div> : <div className={slow ? "client-table slow-table" : "client-table"}>
        <div className="client-row client-head"><span>Client ID / 账户</span><span>{slow ? "触发原因" : "状态"}</span>
          <span>客户端地址 / 监听端口</span><span>{slow ? "接收上限" : "订阅"}</span><span>待发 / 在途</span>
          <span>{slow ? "最长等待 ↓" : "会话期限"}</span></div>
        {data.clients.map(row => <div className="client-row" key={row.clientId}>
          <div className="client-key"><button onClick={() => { setNotice(""); setSelection(row); }}><bdi>{row.clientId}</bdi></button><small><bdi>{row.username}</bdi></small></div>
          {slow ? <Alerts client={row} page={data} /> : <Badge client={row} />}
          <div className="client-address">{row.connection ? <>{row.connection.ip}:{row.connection.peerPort}
            <small>{row.connection.transport} · {row.connection.port}</small></> : "—"}</div>
          {slow ? <span><em>接收上限 </em>{row.connection?.protocolVersion === "3.1.1" ? "—" : row.connection?.receiveMaximum}</span>
            : <span><em>订阅 </em>{row.subscriptionCount}</span>}
          <span><em>待发 / 在途 </em>{row.queued} / {row.inflight}</span>
          {slow ? <div className="slow-longest"><em>最长等待 </em>{row.oldestAck ? <Acknowledgement ack={row.oldestAck} /> : "—"}</div>
            : <span className="session-expiry">{expiry(row)}</span>}
        </div>)}
      </div>}
      <div className="client-pages">
        <span>共 {data.total} 个会话</span>
        <button aria-label="上一页" disabled={data.page <= 1} onClick={() => setFilter({ ...filter, page: data.page - 1 })}><ChevronLeft size={16} /></button>
        <span>{data.page} / {Math.max(1, Math.ceil(data.total / data.pageSize))}</span>
        <button aria-label="下一页" disabled={data.page * data.pageSize >= data.total} onClick={() => setFilter({ ...filter, page: data.page + 1 })}><ChevronRight size={16} /></button>
      </div>
    </>}
    {selection && <Details onManage={onManage} onTrace={onTrace} selected={selection} interval={interval} canKick={canKick} onClose={close} onUnauthorized={onUnauthorized} />}
  </>;
}
