import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { Bell, CheckCircle2, ChevronLeft, ChevronRight, Search } from "lucide-react";
import { RefreshBar } from "./Monitor";
import type { MqttAlarm } from "./generated/admin";
import * as api from "./api";

const kinds: Record<string, string> = {
  backlog: "待发积压", slow_ack: "确认超时", connection_lost: "异常断开",
  connection_rejected: "接入被拒", auth_failure: "认证失败", auth_throttled: "认证限流",
};
const endings: Record<string, string> = { recovered: "已恢复", offline: "离线结束", quiet: "未再发生" };
const date = (ms: string) => new Date(Number(ms)).toLocaleString("zh-CN", { hour12: false });
const value = (kind: string, raw: string) => {
  if (kind === "slow_ack") return (Number(raw) / 1000).toFixed(1) + " 秒";
  return BigInt(raw).toLocaleString() + (kind === "backlog" ? " 条" : " 次");
};

type Actions = { onClient: (id: string) => void; onTrace?: (id: string) => void };
type Options = Actions & { interval: number; setIntervalMs: (ms: number) => void; onUnauthorized: () => void };

function AlarmRow({ row, onClient, onTrace }: Actions & { row: MqttAlarm }) {
  return <div className="alarm-row">
    <div className="alarm-type">
      <strong>{kinds[row.kind] ?? row.kind}</strong>
      <span className={row.endedBy || "active"}>{endings[row.endedBy] ?? "进行中"}</span>
    </div>
    <div className="alarm-target">{row.clientId
      ? <button onClick={() => onClient(row.clientId)}><bdi>{row.clientId}</bdi></button>
      : <Link to="/nodes">本机节点</Link>}
      {row.expected && <small>{row.expected} · #{row.packetId}</small>}
      {row.clientId && onTrace && !row.endedMs && <button onClick={() => onTrace(row.clientId)}>日志追踪</button>}
    </div>
    <div className="alarm-measure"><em>{row.clientId ? "最近 " : "累计 "}</em><strong>{value(row.kind, row.value)}</strong>
      {row.clientId && <small>峰值 {value(row.kind, row.peak)}</small>}
    </div>
    <span><em>首次触发 </em>{date(row.startedMs)}</span>
    <span><em>{row.endedMs ? "结束时间 " : "最近触发 "}</em>{date(row.endedMs ?? row.lastMs)}</span>
  </div>;
}

export function Alarms({ interval, setIntervalMs, onUnauthorized, onClient, onTrace }: Options) {
  const [draft, setDraft] = useState("");
  const [filter, setFilter] = useState({ status: "active", kind: "", query: "", page: 1 });
  const list = useQuery({
    queryKey: ["alarms", filter], queryFn: ({ signal }) => api.alarms(filter, signal),
    refetchInterval: interval || false, gcTime: 0,
  });
  const data = list.error ? undefined : list.data;
  const history = filter.status === "history";
  const pages = data ? Math.max(1, Math.ceil(data.total / data.pageSize)) : 1;
  const filtered = Boolean(filter.query || filter.kind);
  useEffect(() => {
    if (api.unauthorized(list.error)) onUnauthorized();
    if (data && filter.page !== data.page) setFilter(old => ({ ...old, page: data.page }));
  }, [list.error, data, filter.page, onUnauthorized]);

  return <section className="alarms">
    <RefreshBar title="告警中心" query={list} interval={interval} setIntervalMs={setIntervalMs} />
    <div className="client-filters">
      <div role="group" aria-label="告警状态">
        <button aria-pressed={!history} onClick={() => setFilter({ ...filter, status: "active", page: 1 })}>
          当前告警 <span>{data?.active ?? "–"}</span></button>
        <button aria-pressed={history} onClick={() => setFilter({ ...filter, status: "history", page: 1 })}>
          历史告警 <span>{data?.history ?? "–"}</span></button>
      </div>
      <select aria-label="告警类型" value={filter.kind} onChange={e => setFilter({ ...filter, kind: e.target.value, page: 1 })}>
        <option value="">全部类型</option>
        {Object.entries(kinds).map(([kind, label]) => <option key={kind} value={kind}>{label}</option>)}
      </select>
      <form role="search" onSubmit={e => { e.preventDefault(); setFilter({ ...filter, query: draft, page: 1 }); }}>
        <input type="search" aria-label="搜索客户端 ID" placeholder="按客户端 ID 搜索" value={draft}
          onChange={e => { setDraft(e.target.value); if (!e.target.value) setFilter({ ...filter, query: "", page: 1 }); }} />
        <button aria-label="搜索" type="submit"><Search size={17} /></button>
      </form>
    </div>
    {list.isPending && <p role="status">正在读取告警…</p>}
    {list.error && <p role="alert" className="unavailable">{list.error instanceof api.ApiError && list.error.status === 400
      ? "请将客户端 ID 缩短到 128 字节以内。" : "告警状态未知，请检查 Broker 和本机控制通道后刷新。"}</p>}
    {data && <>
      <p className="alarm-note"><Bell size={16} />{history
        ? "保留最近 200 条结束记录。离线结束表示连接已断开，无法判断原有积压是否消除。"
        : <>待发达到 {data.queueThreshold} 条或等待确认达到 {data.ackTimeoutMs / 1000} 秒时告警。节点异常按类型合并，连续 {data.quietSeconds} 秒未再发生时结束。</>}</p>
      {data.archiveState === "pending" && <p role="status">正在保存历史告警…</p>}
      {["unavailable", "failed"].includes(data.archiveState) && <p role="alert" className="unavailable">
        {data.archiveState === "failed" ? "历史告警保存失败，正在重试。" : "历史告警无法载入，本次启动仅保留内存记录。"}
        重启可能丢失新记录。</p>}
      {data.sampledMs === "0" && !history ? <p role="status">等待首次采样…</p>
        : !data.alarms.length ? <div className="client-empty">
          {filtered ? <Search size={28} /> : history ? <Bell size={28} /> : <CheckCircle2 size={28} />}
          <h2>{filtered ? "没有匹配的告警" : history ? "暂无历史告警" : "当前没有告警"}</h2>
          <p className="hint">{filtered ? "请切换类型或清空搜索条件。节点告警没有客户端 ID。" : history ? "告警结束后会在这里显示。" : "本次采样未发现达到阈值的异常。"}</p>
        </div> : <>
          <div className="client-table">
            <div className="alarm-head"><span>类型 / 状态</span><span>告警对象</span><span>最近值 / 累计</span><span>首次触发</span>
              <span>{history ? "结束时间" : "最近触发"}</span></div>
            {data.alarms.map(row => <AlarmRow key={row.id} row={row} onClient={onClient} onTrace={onTrace} />)}
          </div>
          <div className="client-pages"><span>共 {data.total} 条告警</span>
            <button aria-label="上一页" disabled={data.page <= 1} onClick={() => setFilter({ ...filter, page: data.page - 1 })}><ChevronLeft size={16} /></button>
            <span>{data.page} / {pages}</span>
            <button aria-label="下一页" disabled={data.page >= pages} onClick={() => setFilter({ ...filter, page: data.page + 1 })}><ChevronRight size={16} /></button>
          </div>
        </>}
    </>}
  </section>;
}
