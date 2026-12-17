import { useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ExternalLink, ListFilter, Pause, Play, RefreshCw, Trash2 } from "lucide-react";
import * as api from "./api";
import type { TraceEvent, TraceTask } from "./generated/admin";

const categories: Record<string, string> = { protocol: "协议", authorization: "授权", management: "管理" };
const labels: Record<string, string> = {
  REVOKE_SUBSCRIPTION: "撤销订阅", KICK: "踢除连接", SET_SUBSCRIPTION: "设置订阅", REMOVE_SUBSCRIPTION: "移除订阅",
  SET_RETAINED: "设置保留消息", DELETE_RETAINED: "删除保留消息", BAN: "封禁", UNBAN: "解除封禁",
};
const results: Record<string, string> = {
  ok: "已受理", denied: "拒绝", error: "失败", conflict: "状态已变化", invalid: "参数无效",
  added: "已添加", removed: "已移除", updated: "已更新", unchanged: "未变化", offline: "已离线",
  missing: "目标不存在", limit: "超出限制", limited: "触发限流", published: "已发布", deleted: "已删除",
};
const clock = (ms: string) => new Date(Number(ms)).toLocaleTimeString("zh-CN", { hour12: false });
const size = (s: string) => new TextEncoder().encode(s).length;

function failure(error: unknown) {
  const status = error instanceof api.ApiError && error.status;
  switch (status) {
    case 400: return "参数无效，请检查任务名称和匹配值。";
    case 403: return "当前账户没有诊断权限。";
    case 404: return "任务已过期、被删除或 Broker 已重启。";
    case 409: return "任务名称已使用，请换一个名称。";
    case 429: return "追踪任务已达上限，请删除不用的任务或等待过期。";
    default: return "未能确认追踪状态，请检查 Broker 并刷新。";
  }
}

function EventRow({ event: e }: { event: TraceEvent }) {
  const direction = e.direction === "in" ? "↑" : e.direction === "out" ? "↓" : "";
  const info = [
    e.packetId != null && "#" + e.packetId,
    e.previousQos != null ? "原 QoS " + e.previousQos : "",
    e.qos != null && (e.category === "management" ? "申请 QoS " : "QoS ") + e.qos,
    e.reason != null && "0x" + e.reason.toString(16).padStart(2, "0").toUpperCase(),
    e.result && (results[e.result] ?? e.result),
  ].filter(Boolean).join(" · ");
  return <div className="trace-grid trace-event">
    <time>{clock(e.timeMs)}<small>.{e.timeMs.slice(-3)}</small></time>
    <span className={"trace-type " + e.category}>{categories[e.category]}</span>
    <strong>{direction} {labels[e.operation] ?? e.operation}</strong>
    <code><bdi>{e.clientId || "—"}</bdi>{e.actor && <small>操作人 {e.actor === "local" ? "本机工具" : e.actor}</small>}</code>
    <code><bdi>{e.topic || "—"}</bdi></code>
    <span className={Number(e.reason) >= 128 || e.result === "denied" ? "trace-rejected" : ""}>{info || "—"}</span>
  </div>;
}

function TaskButton({ task, selected, choose, disabled }: {
  task: TraceTask; selected: boolean; choose: () => void; disabled: boolean;
}) {
  return <button type="button" className="trace-task" aria-pressed={selected} onClick={choose} disabled={disabled}>
    <span><strong>{task.name}</strong><small className={task.active ? "trace-active" : ""}>{task.active ? "追踪中" : "已暂停"}</small></span>
    <code><bdi>{task.value}</bdi></code>
    <span><small>{task.kind === "client" ? "客户端 ID" : "主题"} · {task.total} 条</small><small>{clock(task.expiresMs)} 到期</small></span>
  </button>;
}

export default function Trace({ initialClient, onUnauthorized }: { initialClient: string; onUnauthorized: () => void }) {
  const cache = useQueryClient();
  const [id, setId] = useState("");
  const [name, setName] = useState(initialClient ? "客户端追踪" : "");
  const [kind, setKind] = useState("client");
  const [value, setValue] = useState(initialClient);
  const [category, setCategory] = useState("");
  const [confirmation, setConfirmation] = useState("");
  const [notice, setNotice] = useState("");
  const [invalid, setInvalid] = useState("");
  const owner = useRef("");
  const query = useQuery({
    queryKey: ["traces", id], queryFn: ({ signal }) => api.traces(id, signal),
    gcTime: 0, refetchInterval: 3000, refetchOnWindowFocus: "always", refetchIntervalInBackground: true,
  });
  const data = query.error ? undefined : query.data;
  const current = data?.tasks.find(task => task.id === id);
  const events = data?.events.filter(e => !category || e.category === category) ?? [];

  function select(next: string) {
    setId(next);
    setCategory("");
    setConfirmation("");
  }

  const change = useMutation({
    mutationFn: api.changeTrace, gcTime: 0, retry: false,
    onMutate: () => cache.cancelQueries({ queryKey: ["traces"] }),
    onSuccess: async (result, input) => {
      await cache.cancelQueries({ queryKey: ["traces"] });
      cache.setQueryData(["traces", result.selectedId], result);
      if (input.action === "start") { setName(""); setValue(""); }
      if (input.id !== result.selectedId || input.action === "clear") select(result.selectedId);
      setNotice("");
    },
    onError: error => {
      if (api.unauthorized(error)) return onUnauthorized();
      setInvalid(failure(error));
      void query.refetch();
    },
  });
  useEffect(() => {
    if (api.unauthorized(query.error)) return onUnauthorized();
    if (query.error instanceof api.ApiError && query.error.status === 404 && id) {
      setNotice(failure(query.error));
      select("");
    }
    if (!data) return;
    if (owner.current && owner.current !== data.workspaceId) {
      setName(""); setValue(""); setInvalid(""); setConfirmation(""); setCategory("");
    }
    owner.current = data.workspaceId;
    if (!id && data.tasks.length) select(data.tasks[0].id);
  }, [data, id, query.error, onUnauthorized]);

  const busy = change.isPending;
  function execute(action: string) {
    setInvalid(""); setConfirmation("");
    change.mutate({ action, id, name: "", kind: "", value: "" });
  }
  function start(event: FormEvent) {
    event.preventDefault();
    if (!name.trim() || size(name.trim()) > 80) return setInvalid("请填写 1 至 80 字节的任务名称。");
    if (kind === "client" && (!value || size(value) > 128 || value.includes("\0"))) return setInvalid("客户端 ID 应为 1 至 128 字节。");
    if (kind === "topic") {
      const parts = value.split("/");
      if (!value || size(value) > 512 || value.includes("\0") || value.startsWith("$share/")
        || parts.some((v, i) => v !== "+" && !(v === "#" && i === parts.length - 1) && /[+#]/.test(v))) {
        return setInvalid("请填写有效主题过滤器，如 local/+ 或 local/#。追踪共享订阅时请填写实际发布主题。");
      }
    }
    setInvalid(""); setConfirmation("");
    change.mutate({ action: "start", id: "", name: name.trim(), kind, value });
  }

  return <section className="trace">
    <div className="toolbar">
      <h1>日志追踪</h1>
      <a href="/websocket" target="_blank" rel="noopener">打开 WebSocket 客户端 <ExternalLink size={14} /></a>
      <button onClick={() => void query.refetch()} disabled={busy}><RefreshCw size={15} />刷新</button>
    </div>
    <form className="trace-form" onSubmit={start} onChange={() => setInvalid("")}>
      <label>任务名称<input placeholder="如 车间网关联调" value={name} onChange={e => setName(e.target.value)} /></label>
      <label>追踪方式<select aria-label="追踪方式" value={kind} onChange={e => { setKind(e.target.value); setValue(""); }}>
        <option value="client">客户端 ID</option><option value="topic">主题</option>
      </select></label>
      <label>匹配值<input spellCheck={false} placeholder={kind === "client" ? "完整客户端 ID，保留首尾空格" : "如 local/+"}
        value={value} onChange={e => setValue(e.target.value)} /></label>
      <button className="sub-primary" disabled={busy || !data}><Play size={15} />开始追踪</button>
      <p className="hint">本次登录最多 4 个任务，每个任务保留 15 分钟。只记录启动后的事件，不收集消息正文和口令。退出登录或重启 Broker 后清空。</p>
      {invalid && <p role="alert">{invalid}</p>}
    </form>
    {notice && <p className="unavailable" role="status">{notice}</p>}
    {query.error && <p role="alert" className="unavailable">{failure(query.error)}</p>}
    {query.isPending && <p role="status">正在读取任务…</p>}
    {data && <>
      <div className="trace-tasks">
        {data.tasks.map(task => <TaskButton key={task.id} task={task} selected={task.id === id} disabled={busy}
          choose={() => { select(task.id); setNotice(""); setInvalid(""); }} />)}
      </div>
      {!data.tasks.length && <div className="client-empty"><ListFilter size={28} /><h2>暂无追踪任务</h2>
        <p className="hint">按客户端 ID 查看连接与鉴权，或按主题查看消息在不同客户端间的流向。</p></div>}
      {current && <>
        <div className="trace-controls">
          <h2>追踪记录 <small>· {events.length} 条</small></h2>
          <select value={category} aria-label="事件类型" onChange={e => setCategory(e.target.value)}>
            <option value="">全部事件</option>
            {Object.entries(categories).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
          </select>
          <button disabled={busy} onClick={() => execute(current.active ? "pause" : "resume")}>
            {current.active ? <Pause size={15} /> : <Play size={15} />}{current.active ? "暂停追踪" : "恢复追踪"}
          </button>
          <button disabled={busy || !data.events.length} onClick={() => setConfirmation("clear")}>清空记录</button>
          <button disabled={busy} onClick={() => setConfirmation("delete")}><Trash2 size={15} />删除任务</button>
        </div>
        {confirmation && <div className="trace-confirm">
          <span>将{confirmation === "clear" ? "清空记录，保留任务" : "删除任务及全部记录"}「{current.name}」，无法恢复。</span>
          <button onClick={() => setConfirmation("")}>取消</button>
          <button className="sub-danger" onClick={() => execute(confirmation)}>{confirmation === "clear" ? "确认清空" : "确认删除"}</button>
        </div>}
        <p className="hint">↑ 客户端发出　↓ Broker 发出　# 报文编号　·　按时间倒序显示最近 100 条，每 3 秒刷新。</p>
        {events.length ? <div className="client-table">
          <div className="trace-grid client-head"><span>时间</span><span>类型</span><span>事件</span><span>客户端 ID / 操作人</span><span>主题或过滤器</span><span>编号 / QoS / 结果</span></div>
          {events.map(e => <EventRow key={e.sequence} event={e} />)}
        </div> : <div className="client-empty"><h2>{category ? "没有此类事件" : current.active ? "等待匹配的事件" : "追踪已暂停"}</h2></div>}
      </>}
    </>}
  </section>;
}
