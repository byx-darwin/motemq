import { useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Archive, ChevronLeft, ChevronRight, Plus, Search, X } from "lucide-react";
import type { RetainedMessage } from "./generated/admin";
import { RefreshBar } from "./Monitor";
import { encodePayload, formats, Payload, type Format } from "./Payload";
import * as api from "./api";

type Options = {
  interval: number;
  setIntervalMs: (value: number) => void;
  canRead: boolean;
  canWrite: boolean;
  onUnauthorized: () => void;
};
type Edit = { kind: "create" } | { kind: "view" | "replace" | "delete"; row: RetainedMessage };
const titles = { create: "发布保留消息", view: "查看正文", replace: "覆盖保留消息", delete: "删除保留消息" };
const results: Record<string, string> = { created: "已发布", replaced: "已覆盖", deleted: "已删除" };

function timestamp(ms: string | undefined, fallback: string) {
  return ms ? new Date(Number(ms)).toLocaleString("sv-SE") : fallback;
}

function explanation(error: unknown) {
  if (error instanceof api.ApiError) {
    switch (error.status) {
      case 400: return "请检查主题和正文。完整 MQTT 报文不能超过 65,536 字节。";
      case 403: return "当前账户没有相应的保留消息权限。";
      case 404: return "消息已过期或被删除，请返回列表核对。";
      case 409: return "消息已变化，请返回列表重新核对。";
      case 429: return "发布频率、保留主题数或投递队列达到上限，本次操作未生效。";
    }
  }
  return "操作结果未确认，请返回列表核对后再操作。";
}

function Editor({ edit, onClose, onUnauthorized }: {
  edit: Edit;
  onClose: (notice?: string) => void;
  onUnauthorized: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const row = edit.kind === "create" ? undefined : edit.row;
  const remove = edit.kind === "delete";
  const [topic, setTopic] = useState(row?.topic ?? "");
  const [qos, setQos] = useState(row?.qos ?? 1);
  const [format, setFormat] = useState<Format>("UTF-8");
  const [text, setText] = useState("");
  const [ttl, setTtl] = useState("");
  const [invalid, setInvalid] = useState("");
  const body = useQuery({
    queryKey: ["retained-body", row?.topic, row?.version],
    queryFn: ({ signal }) => api.retainedBody(topic, signal),
    enabled: edit.kind === "view",
    gcTime: 0,
  });
  const action = useMutation({
    mutationFn: api.updateRetained, retry: false, networkMode: "always", gcTime: 0,
    onSuccess: response => onClose((results[response.result] ?? "请核对结果") + " · " + topic),
  });
  const blocked = action.isError && !(action.error instanceof api.ApiError && [400, 429].includes(action.error.status));
  useEffect(() => {
    const el = dialog.current;
    el?.showModal();
    return () => el?.close();
  }, []);
  useEffect(() => {
    if (api.unauthorized(body.error) || api.unauthorized(action.error)) onUnauthorized();
  }, [body.error, action.error, onUnauthorized]);

  function submit(event: FormEvent) {
    event.preventDefault();
    if (action.isPending || blocked || edit.kind === "view") return;
    const target = { topic, expectedVersion: row?.version ?? "new" };
    if (remove) return action.mutate(target);
    if (!topic || /[+#\0]/.test(topic) || new TextEncoder().encode(topic).length > 512) {
      return setInvalid("请填写 1 至 512 字节的具体主题，不能包含 +、# 或空字符。");
    }
    if (ttl && (!/^\d+$/.test(ttl) || Number(ttl) < 1 || Number(ttl) > 4294967295)) {
      return setInvalid("有效期应为 1 至 4294967295 的整数，留空表示永不过期。");
    }
    try {
      const payload = encodePayload(text, format);
      action.mutate({ ...target, qos, payload, expirySeconds: ttl ? Number(ttl) : undefined });
    } catch (error) {
      setInvalid(error instanceof Error ? error.message : "请检查正文格式。");
    }
  }

  const summary = row && <div className="subscription-summary">
    <bdi>{row.managed ? "管理端" : row.source}</bdi> · QoS {row.qos} · {row.size} B · {timestamp(row.expiresAtMs, "永不") + "过期"}
    <code><bdi>{row.topic}</bdi></code>
  </div>;
  return <dialog ref={dialog} className="subscription-editor retained-editor" aria-labelledby="editor-title"
    onCancel={event => { event.preventDefault(); if (!action.isPending) onClose(); }}>
    <div className="detail-heading">
      <h2 id="editor-title">{titles[edit.kind]}</h2>
      <button type="button" aria-label="关闭" disabled={action.isPending} onClick={() => onClose()}><X size={18} /></button>
    </div>
    {edit.kind === "view" ? <div className="retained-body">
      {summary}
      {body.isPending ? <p role="status">正在读取正文…</p>
        : body.error ? <p role="alert">{body.error instanceof api.ApiError ? explanation(body.error) : "读取失败，请返回列表重试。"}</p>
        : body.data.message.version !== row?.version ? <p role="alert">消息已变化，请返回列表重新核对。</p>
        : <Payload base64={body.data.payload} />}
    </div> : <form onSubmit={submit} autoComplete="off">
      <fieldset disabled={action.isPending || blocked} onChange={() => { setInvalid(""); if (action.isError) action.reset(); }}>
        {summary ?? <label>主题<input value={topic} onChange={e => setTopic(e.target.value)} placeholder="如 local/weather" /></label>}
        {!remove && <>
          <div className="retained-options">
            <label>正文格式<select aria-label="正文格式" value={format} onChange={e => setFormat(e.target.value as Format)}>
              {formats.map(item => <option key={item}>{item}</option>)}
            </select></label>
            <label>QoS<select aria-label="QoS" value={qos} onChange={e => setQos(Number(e.target.value))}>
              {[0, 1, 2].map(n => <option key={n}>{n}</option>)}
            </select></label>
            <label>有效期（秒）<input inputMode="numeric" value={ttl} placeholder="永不过期" onChange={e => setTtl(e.target.value)} /></label>
          </div>
          <label>消息正文<textarea rows={5} spellCheck={false} value={text} onChange={e => setText(e.target.value)}
            placeholder={format === "HEX" ? "如 00 FF 80" : "填写完整的新正文"} /></label>
        </>}
        <p className="subscription-note">{remove
          ? "删除会向当前匹配的订阅者发送空消息。此后新订阅者将不再收到这条保留消息。"
          : (row ? "将替换原正文和属性，有效期留空会改为永不过期。" : "仅向尚无保留消息的主题发布，首尾空格会保留。")
            + "消息会立即投递给匹配的订阅者。"}</p>
        {invalid && <p role="alert">{invalid}</p>}
        {action.error && <p role="alert">{explanation(action.error)}</p>}
      </fieldset>
      <footer>
        <button type="button" disabled={action.isPending} onClick={() => onClose()}>返回</button>
        <button className={remove ? "sub-danger" : "sub-primary"} disabled={action.isPending || blocked} type="submit">
          {action.isPending ? "正在提交…" : remove ? "确认删除" : row ? "确认覆盖" : "确认发布"}
        </button>
      </footer>
    </form>}
  </dialog>;
}

export function Retained({ interval, setIntervalMs, canRead, canWrite, onUnauthorized }: Options) {
  const cache = useQueryClient();
  const [draft, setDraft] = useState("");
  const [params, setParams] = useState({ query: "", page: 1 });
  const [edit, setEdit] = useState<Edit>();
  const [notice, setNotice] = useState("");
  const query = useQuery({
    queryKey: ["retained", params],
    queryFn: ({ signal }) => api.retained(params, signal),
    refetchInterval: interval || false, gcTime: 0,
  });
  const { data, error } = query;
  useEffect(() => { if (api.unauthorized(error)) onUnauthorized(); }, [error, onUnauthorized]);
  useEffect(() => {
    if (data && params.page !== data.page) setParams(old => ({ ...old, page: data.page }));
  }, [data, params.page]);
  function close(message?: string) {
    setEdit(undefined);
    setNotice(message ?? "");
    void cache.invalidateQueries({ queryKey: ["retained"] });
    if (edit?.kind !== "view") {
      void cache.invalidateQueries({ queryKey: ["monitor", "overview"] });
      void cache.invalidateQueries({ queryKey: ["clients"] });
    }
  }
  function search(value: string) {
    setNotice("");
    setDraft(value);
    setParams({ query: value, page: 1 });
  }
  const controls = canRead || canWrite;
  return <>
    <RefreshBar title="保留消息" query={query} interval={interval} setIntervalMs={setIntervalMs} />
    <div className="client-filters retained-filters">
      <form onSubmit={event => { event.preventDefault(); search(draft); }}>
        <input type="search" aria-label="查询主题" value={draft} placeholder="按主题原文查找" onChange={e => setDraft(e.target.value)} />
        <button aria-label="查询" type="submit"><Search size={17} /></button>
      </form>
      {(params.query || draft) && <button type="button" onClick={() => search("")}>重置</button>}
    </div>
    <div className="subscription-title retained-title">
      <h2>主题列表 {data && !error && <small>· {data.total} 条</small>}</h2>
      {canWrite && <button className="sub-primary" onClick={() => setEdit({ kind: "create" })}><Plus size={16} />发布保留消息</button>}
    </div>
    {notice && <p className="client-notice" role="status">{notice}</p>}
    {error && <p role="alert" className="unavailable">{error instanceof api.ApiError && error.status === 400
      ? "查询条件不能超过 512 字节。" : "无法读取保留消息，请检查 Broker 后刷新。"}</p>}
    {query.isPending && <p role="status">正在读取保留消息…</p>}
    {data && !error && <>
      {!data.messages.length ? <div className="client-empty"><Archive size={28} aria-hidden />
        <h2>{params.query ? "没有符合条件的主题" : "暂无保留消息"}</h2>
        <p className="hint">每个主题只保存最近一条尚未过期的保留消息。</p>
      </div> : <div className={"client-table retained-list" + (controls ? " with-controls" : "")}>
        <div className="retained-row client-head"><span>主题</span><span>来源</span><span>QoS</span><span>大小</span>
          <span>发布时间</span><span>到期时间</span>{controls && <span>操作</span>}</div>
        {data.messages.map(item => <div className="retained-row" key={item.topic}>
          <code><bdi>{item.topic}</bdi></code>
          <span><small>来源</small><bdi>{item.managed ? "管理端" : item.source}</bdi></span>
          <span><small>QoS</small>{item.qos}</span><span><small>大小</small>{item.size} B</span>
          <span><small>发布时间</small>{timestamp(item.publishedAtMs, "未知")}</span>
          <span><small>到期时间</small>{timestamp(item.expiresAtMs, "永不过期")}</span>
          {controls && <div className="retained-ops">
            {canRead && <button onClick={() => setEdit({ kind: "view", row: item })}>查看正文</button>}
            {canWrite && <>
              <button onClick={() => setEdit({ kind: "replace", row: item })}>覆盖</button>
              <button className="delete" onClick={() => setEdit({ kind: "delete", row: item })}>删除</button>
            </>}
          </div>}
        </div>)}
      </div>}
      <div className="client-pages">
        <span>共 {data.total} 条 · 上限 {data.capacity}</span>
        <button aria-label="上一页" disabled={data.page <= 1} onClick={() => setParams({ ...params, page: data.page - 1 })}><ChevronLeft size={16} /></button>
        <span>{data.page} / {Math.max(1, Math.ceil(data.total / data.pageSize))}</span>
        <button aria-label="下一页" disabled={data.page * data.pageSize >= data.total} onClick={() => setParams({ ...params, page: data.page + 1 })}><ChevronRight size={16} /></button>
      </div>
    </>}
    {edit && <Editor edit={edit} onClose={close} onUnauthorized={onUnauthorized} />}
  </>;
}
