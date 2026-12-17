import { useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ChevronLeft, ChevronRight, ListTree, Plus, X } from "lucide-react";
import { RefreshBar } from "./Monitor";
import type { ListSubscriptionsRequest, SubscriptionEntry } from "./generated/admin";
import * as api from "./api";

type Options = {
  interval: number;
  setIntervalMs: (n: number) => void;
  canWrite: boolean;
  initialClient: string;
  onUnauthorized: () => void;
};
type Edit = { kind: "add" } | { kind: "update" | "remove"; row: SubscriptionEntry };
const qosOptions = [0, 1, 2].map(q => <option key={q} value={q}>QoS {q}</option>);
const empty: ListSubscriptionsRequest = { clientId: "", filter: "", group: "", qos: undefined, page: 1 };
const outcomes: Record<string, string> = {
  added: "已添加订阅", updated: "已修改 QoS", removed: "已取消订阅", unchanged: "订阅设置没有变化",
};

function explanation(error: unknown) {
  if (error instanceof api.ApiError) {
    switch (error.status) {
      case 400: return "主题过滤器无效。+ 只能占一层，# 必须单独出现在最后一层，长度上限为 512 字节。";
      case 403: return "当前账户或目标客户端没有相应的订阅权限，请核对管理权限和 MQTT 主题授权。";
      case 404: return "会话或订阅已结束，请返回列表核对。";
      case 409: return "客户端连接或订阅已变化，请返回列表重新确认。";
      case 429: return "订阅数量或保留消息投递队列已达上限，本次修改未生效。";
    }
  }
  return "操作结果未确认，请返回列表核对后再操作。";
}

function Editor({ edit, onClose, onUnauthorized }: {
  edit: Edit;
  onClose: (notice?: string) => void;
  onUnauthorized: () => void;
}) {
  const row = edit.kind === "add" ? undefined : edit.row;
  const remove = edit.kind === "remove";
  const dialog = useRef<HTMLDialogElement>(null);
  const [clientId, setClientId] = useState(row?.clientId ?? "");
  const [filter, setFilter] = useState(row?.filter ?? "");
  const [qos, setQos] = useState(row?.qos ?? 1);
  const [lookup, setLookup] = useState({ query: "", page: 1 });
  const online = useQuery({
    queryKey: ["clients", "targets", lookup],
    queryFn: ({ signal }) => api.clients({ ...lookup, status: "online", queueThreshold: undefined, ackTimeoutMs: undefined }, signal),
    enabled: !row,
    gcTime: 0,
  });
  const selected = online.data?.clients.find(c => c.clientId === clientId);
  const detail = useQuery({
    queryKey: ["clients", "current-target", clientId],
    queryFn: ({ signal }) => api.clientDetails(clientId, signal),
    enabled: !row && !!selected,
    gcTime: 0,
  });
  const previous = row ?? detail.data?.subscriptions.find(s => s.filter === filter);
  const version = row?.subscriptionVersion ?? selected?.subscriptionVersion;
  const changed = !row && detail.data && detail.data.client.subscriptionVersion !== version;
  const action = useMutation({
    mutationFn: api.changeSubscription, retry: false, networkMode: "always",
    onSuccess: response => onClose((outcomes[response.result] ?? "请核对订阅结果") + " · " + clientId + " · " + filter),
  });
  const blocked = action.isError && !(action.error instanceof api.ApiError && [400, 403, 429].includes(action.error.status));
  const ready = !action.isPending && !blocked && !changed && !!version && !!filter &&
    (row || (detail.data && !detail.error && !online.error));
  useEffect(() => {
    const el = dialog.current;
    el?.showModal();
    return () => el?.close();
  }, []);
  useEffect(() => {
    if ([online.error, detail.error, action.error].some(api.unauthorized)) onUnauthorized();
  }, [online.error, detail.error, action.error, onUnauthorized]);
  function submit(event: FormEvent) {
    event.preventDefault();
    if (!ready || !version) return;
    action.mutate({ target: { clientId, subscriptionVersion: version, filter }, qos: remove ? null : qos });
  }
  function changeLookup(query: string, page: number) {
    setLookup({ query, page });
    setClientId("");
  }
  const targets = online.data;
  return <dialog ref={dialog} className="subscription-editor" aria-labelledby="editor-title"
    onCancel={event => { event.preventDefault(); if (!action.isPending) onClose(); }}>
    <form onSubmit={submit}>
      <div className="detail-heading">
        <h2 id="editor-title">{remove ? "取消订阅" : row ? "修改 QoS" : "添加订阅"}</h2>
        <button type="button" aria-label="关闭" disabled={action.isPending} onClick={() => onClose()}><X size={18} /></button>
      </div>
      <fieldset disabled={action.isPending || blocked} onChange={() => { if (action.isError) action.reset(); }}>
        {row ? <div className="subscription-summary">
          <bdi>{clientId}</bdi> · {row.online ? "在线" : "离线"} · QoS {row.qos}
          <code><bdi>{filter}</bdi></code>
        </div> : <>
          <label>查找在线客户端<input type="search" placeholder="Client ID、账户或 IP" value={lookup.query}
            onChange={e => changeLookup(e.target.value, 1)} /></label>
          <label>目标客户端<select aria-label="目标客户端" value={clientId} onChange={e => setClientId(e.target.value)}>
            <option value="">{online.isPending ? "正在查询…" : !targets?.total ? "没有匹配的在线客户端" : "请选择在线客户端"}</option>
            {targets?.clients.map(c => <option key={c.clientId} value={c.clientId}>{c.clientId} · {c.username}</option>)}
          </select></label>
          {targets && targets.total > targets.pageSize && <div className="client-pages">
            <span>共 {targets.total} 个在线客户端</span>
            <button type="button" aria-label="上一批" disabled={targets.page <= 1}
              onClick={() => changeLookup(lookup.query, targets.page - 1)}><ChevronLeft size={16} /></button>
            <button type="button" aria-label="下一批" disabled={targets.page * targets.pageSize >= targets.total}
              onClick={() => changeLookup(lookup.query, targets.page + 1)}><ChevronRight size={16} /></button>
          </div>}
          <label>主题过滤器<input value={filter} placeholder="local/+/data" autoComplete="off"
            onChange={e => setFilter(e.target.value)} /></label>
          <small>共享订阅示例 <code>$share/workers/local/+</code>，首尾空格会保留。</small>
        </>}
        {!remove && <label>订阅 QoS<select aria-label="订阅 QoS" value={qos} onChange={e => setQos(Number(e.target.value))}>{qosOptions}</select></label>}
        <p className="subscription-note">{remove
          ? "取消后停止匹配新消息，在途消息继续完成。" + (row?.group ? "尚未发出的共享任务将尝试转交给同组其他成员。" : "")
          : previous ? "已有订阅，QoS " + previous.qos + " → " + qos + "。其他订阅选项保持不变。"
          : "按目标客户端的 MQTT 授权检查。新增普通订阅可能立即收到保留消息。"}</p>
        {online.error && <p role="alert">无法读取在线客户端，请检查查询条件或稍后重试。</p>}
        {(detail.error || changed) && <p role="alert">客户端状态已变化，请重新选择。</p>}
        {action.error && <p role="alert">{explanation(action.error)}</p>}
      </fieldset>
      <footer>
        <button type="button" disabled={action.isPending} onClick={() => onClose()}>返回</button>
        <button className={remove ? "sub-danger" : "sub-primary"} disabled={!ready} type="submit">
          {action.isPending ? "正在提交…" : remove ? "确认取消订阅" : row ? "保存修改" : "确认订阅"}
        </button>
      </footer>
    </form>
  </dialog>;
}

export function Subscriptions({ interval, setIntervalMs, canWrite, initialClient, onUnauthorized }: Options) {
  const cache = useQueryClient();
  const [draft, setDraft] = useState({ ...empty, clientId: initialClient });
  const [params, setParams] = useState(draft);
  const [edit, setEdit] = useState<Edit>();
  const [notice, setNotice] = useState("");
  const query = useQuery({
    queryKey: ["subscriptions", params],
    queryFn: ({ signal }) => api.subscriptions(params, signal),
    refetchInterval: interval || false,
    gcTime: 0,
  });
  const { data, error } = query;
  useEffect(() => { if (api.unauthorized(error)) onUnauthorized(); }, [error, onUnauthorized]);
  useEffect(() => {
    if (data && params.page !== data.page) setParams(old => ({ ...old, page: data.page }));
  }, [data, params.page]);
  function close(message?: string) {
    setEdit(undefined);
    setNotice(message ?? "");
    void cache.invalidateQueries({ queryKey: ["subscriptions"] });
    void cache.invalidateQueries({ queryKey: ["clients"] });
    void cache.invalidateQueries({ queryKey: ["monitor", "overview"] });
  }
  function search(filters: ListSubscriptionsRequest) {
    setNotice("");
    setDraft(filters);
    setParams({ ...filters, page: 1 });
  }
  return <>
    <RefreshBar title="订阅管理" query={query} interval={interval} setIntervalMs={setIntervalMs} />
    <form className="subscription-filters" onSubmit={event => { event.preventDefault(); search(draft); }}>
      <label>客户端 ID<input value={draft.clientId} placeholder="全部客户端" onChange={e => setDraft({ ...draft, clientId: e.target.value })} /></label>
      <label>主题过滤器<input value={draft.filter} placeholder="按原文查找，如 local/+" onChange={e => setDraft({ ...draft, filter: e.target.value })} /></label>
      <label>共享组<input value={draft.group} placeholder="完整组名" onChange={e => setDraft({ ...draft, group: e.target.value })} /></label>
      <label>QoS<select aria-label="QoS" value={draft.qos ?? ""} onChange={e => setDraft({ ...draft, qos: e.target.value === "" ? undefined : Number(e.target.value) })}>
        <option value="">全部 QoS</option>{qosOptions}
      </select></label>
      <div><button type="submit" className="sub-primary">查询</button>
        <button type="button" onClick={() => search(empty)}>重置</button></div>
    </form>
    <div className="subscription-title">
      <h2>订阅列表 {data && !error && <small>· {data.total} 条</small>}</h2>
      {canWrite && <button className="sub-primary" onClick={() => setEdit({ kind: "add" })}><Plus size={16} />添加订阅</button>}
    </div>
    {notice && <p className="client-notice" role="status">{notice}</p>}
    {error && <p role="alert" className="unavailable">{error instanceof api.ApiError && error.status === 400
      ? "请检查输入长度和共享组名称，组名不能含有 /、+ 或 #。" : "无法查询订阅，请检查 Broker 后刷新。"}</p>}
    {query.isPending && <p role="status">正在读取订阅…</p>}
    {data && !error && <>
      {!data.subscriptions.length ? <div className="client-empty">
        <ListTree size={28} aria-hidden /><h2>没有符合条件的订阅</h2>
        <p className="hint">可以重置查询条件，或等待客户端订阅后刷新。</p>
      </div> : <div className={"client-table subscription-list" + (canWrite ? " writable" : "")}>
        <div className="subscription-row client-head"><span>主题过滤器</span><span>客户端 ID / 账户</span>
          <span>状态</span><span>共享组</span><span>QoS</span>{canWrite && <span>操作</span>}</div>
        {data.subscriptions.map(item => <div key={JSON.stringify([item.clientId, item.filter])} className="subscription-row">
          <div className="subscription-filter">
            <code><bdi>{item.filter}</bdi></code>
            <small>{[item.identifier && "标识符 " + item.identifier, item.noLocal && "不接收自身发布",
              item.retainAsPublished && "保留发布标志"].filter(Boolean).join(" · ")}</small>
          </div>
          <div className="subscription-account"><bdi>{item.clientId}</bdi><small><bdi>{item.username}</bdi></small></div>
          <span className={item.online ? "client-state" : "client-state offline"}>{item.online ? "在线" : "离线"}</span>
          <div className="subscription-group">{item.group
            ? <button title="按共享组筛选" onClick={() => search({ ...params, group: item.group })}><bdi>{item.group}</bdi></button>
            : <small>普通订阅</small>}</div>
          <span className="subscription-qos">QoS {item.qos}</span>
          {canWrite && <div className="subscription-ops">
            {item.online && <button onClick={() => setEdit({ kind: "update", row: item })}>修改 QoS</button>}
            <button onClick={() => setEdit({ kind: "remove", row: item })}>取消订阅</button>
          </div>}
        </div>)}
      </div>}
      <div className="client-pages">
        <span>共 {data.total} 条订阅</span>
        <button aria-label="上一页" disabled={data.page <= 1} onClick={() => setParams({ ...params, page: data.page - 1 })}><ChevronLeft size={16} /></button>
        <span>{data.page} / {Math.max(1, Math.ceil(data.total / data.pageSize))}</span>
        <button aria-label="下一页" disabled={data.page * data.pageSize >= data.total} onClick={() => setParams({ ...params, page: data.page + 1 })}><ChevronRight size={16} /></button>
      </div>
    </>}
    {edit && <Editor edit={edit} onClose={close} onUnauthorized={onUnauthorized} />}
  </>;
}
