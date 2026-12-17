import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ArrowRight, Plus, Workflow, X } from "lucide-react";
import { RefreshBar } from "./Monitor";
import { Webhooks } from "./Webhooks";
import type { ChangeRuleRequest, RuleDefinition, RuleEntry, WebhookTarget } from "./generated/admin";
import * as api from "./api";
import "./rules.css";

const operators: Record<string, string> = {
  "": "不筛选", exists: "存在", eq: "等于", ne: "不等于",
  gt: "大于", gte: "大于等于", lt: "小于", lte: "小于等于",
};
const outcomes: Record<string, string> = {
  matched: "匹配成功", disabled: "规则已停用", topic_miss: "主题未匹配",
  same_topic: "已跳过同一主题", condition_miss: "条件未满足",
  invalid_json: "样例需要有效的 JSON", missing_field: "样例缺少映射字段", too_large: "输出超过报文上限",
};
const empty: RuleDefinition = { enabled: true, webhook: undefined, filter: "", target: "", path: "", op: "", operand: "", fields: {} };
const example: RuleDefinition = {
  enabled: true, webhook: undefined, filter: "local/+/reading", target: "local/hot", path: "sensor.temp", op: "gt", operand: "30",
  fields: { device: "id", temperature: "sensor.temp" },
};

function describe(error: unknown) {
  if (error instanceof api.ApiError) {
    switch (error.status) {
      case 400: return "请检查主题、条件和字段。规则定义上限 4 KiB，试运行样例上限 8 KiB。";
      case 403: return "当前账户没有此操作的权限。";
      case 409: return "名称已存在或规则已变更，请核对最新版本后再提交。";
      case 429: return "本节点最多保存 16 条规则。";
      case 503: return "Broker 不可用，请检查节点状态。";
    }
  }
  return "未能确认操作结果，请刷新列表核对。";
}

type Panel = { row?: RuleEntry; remove?: boolean; destination?: string };
type Options = { canWrite: boolean; onUnauthorized: () => void };
type EditorProps = Options & Panel & {
  targets: WebhookTarget[];
  close: () => void;
  change: (request: ChangeRuleRequest) => void;
  pending: boolean;
  failure: unknown;
};

function Editor({ row, remove, targets, destination, canWrite, close, change, pending, failure, onUnauthorized }: EditorProps) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const node = dialog.current!;
    node.showModal();
    return () => node.close();
  }, []);
  const [name, setName] = useState(row?.name ?? "");
  const [draft, setDraft] = useState(row?.definition ?? { ...empty, webhook: destination });
  const selected = targets.find(t => t.name === draft.webhook);
  const [fields, setFields] = useState(() => Object.entries(draft.fields));
  const [topic, setTopic] = useState("");
  const [payload, setPayload] = useState("");
  const [issue, setIssue] = useState("");
  const trial = useMutation({
    mutationFn: api.testRule, gcTime: 0,
    onError: error => { if (api.unauthorized(error)) onUnauthorized(); },
  });
  const busy = pending || trial.isPending;
  function reset() {
    trial.reset();
    setIssue("");
  }
  function preset() {
    reset();
    setName("温度告警");
    setDraft(draft.webhook ? { ...example, target: "", webhook: draft.webhook } : example);
    setFields(Object.entries(example.fields));
    setTopic("local/a/reading");
    setPayload('{"id":"a","sensor":{"temp":32},"voltage":3.7}');
  }
  function submit(test: boolean) {
    reset();
    if (remove) {
      change({ action: "delete", name, expectedVersion: row!.version, definition: undefined });
      return;
    }
    if (!test && !name.trim()) return setIssue("请填写规则名称。");
    if (draft.webhook && !selected) return setIssue("此目标已移除，请选择新的接收端。");
    if (!draft.filter || (!draft.webhook && (!draft.target || draft.filter === draft.target || /[#+]/.test(draft.target))))
      return setIssue("请填写主题过滤器和不同的目标主题，目标不能含通配符。");
    if (draft.op && !draft.path) return setIssue("请填写条件字段。");
    if (draft.op && draft.op !== "exists") {
      try {
        const value = JSON.parse(draft.operand);
        if ((typeof value === "object" && value !== null) ||
          (!["eq", "ne"].includes(draft.op) && typeof value !== "number")) throw Error();
      } catch { return setIssue("大小比较请填写数字。等值比较支持 JSON 标量，字符串需加双引号。"); }
    }
    const definition = { ...draft, fields: Object.fromEntries(fields) };
    if (fields.some(([k, v]) => !k.trim() || !v.trim()) || Object.keys(definition.fields).length !== fields.length)
      return setIssue("请补全字段映射，输出字段名不能重复。");
    if (!test) change({ action: "save", expectedVersion: row?.version ?? "new", name, definition });
    else if (!topic || /[#+]/.test(topic)) setIssue("请填写不含通配符的样例主题。");
    else trial.mutate({ definition, topic, payload });
  }
  const title = remove ? "删除规则" : !canWrite ? "查看规则" : row ? "编辑规则" : "新建规则";
  const error = failure || trial.error;
  return <dialog ref={dialog} className="client-dialog engine-editor" aria-labelledby="rule-title"
    onCancel={e => { e.preventDefault(); if (!pending) close(); }}>
    <div className="detail-heading">
      <h2 id="rule-title">{title}</h2>
      <button aria-label="关闭" disabled={pending} onClick={close}><X size={18} /></button>
    </div>
    {remove ? <div className="detail-body">
      <p>确认删除「<bdi>{name}</bdi>」？{row?.definition?.webhook ? "删除后将取消尚未发送的任务和重试。已发出的请求无法撤回。" : "删除后将停止转发，已入队的消息仍会投递。"}</p>
    </div> : <div className="detail-body" onChange={reset}>
      <fieldset disabled={!canWrite || busy}>
        <div className="engine-line">
          <label className="engine-grow">规则名称
            <input value={name} disabled={!!row} onChange={e => setName(e.target.value)} placeholder="如 温度告警" />
          </label>
          <label className="engine-enabled"><input type="checkbox" checked={draft.enabled}
            onChange={e => setDraft({ ...draft, enabled: e.target.checked })} />启用</label>
        </div>
        {(targets.length > 0 || draft.webhook) && <label>转发到
          <select value={draft.webhook ?? ""} onChange={e => setDraft({ ...draft, webhook: e.target.value || undefined, target: "" })}>
            <option value="">MQTT 主题</option>
            {draft.webhook && !selected && <option value={draft.webhook}>{draft.webhook}（已移除）</option>}
            {targets.map(t => <option key={t.name} value={t.name}>Webhook · {t.name}</option>)}
          </select>
        </label>}
        <div className="engine-pair">
          <label>主题过滤器<input value={draft.filter} placeholder="local/+/reading"
            onChange={e => setDraft({ ...draft, filter: e.target.value })} /></label>
          {draft.webhook ? <label>允许的主题范围<input readOnly value={selected?.filter ?? "目标不可用"} /></label>
            : <label>目标主题<input value={draft.target} placeholder="local/hot"
              onChange={e => setDraft({ ...draft, target: e.target.value })} /></label>}
        </div>
        {draft.webhook && <small>保存后，符合条件的消息将通过 HTTP POST 发往该接收端。编辑或停用会取消旧版本尚未发送的任务和重试。</small>}
        <div className="engine-pair">
          <label>筛选条件<select value={draft.op} onChange={e => {
            const op = e.target.value;
            setDraft({ ...draft, op, path: op ? draft.path : "", operand: op && op !== "exists" ? draft.operand : "" });
          }}>{Object.entries(operators).map(([op, text]) => <option key={op} value={op}>{text}</option>)}</select></label>
          {draft.op && <label>条件字段<input placeholder="sensor.temp" value={draft.path}
            onChange={e => setDraft({ ...draft, path: e.target.value })} /></label>}
          {draft.op && draft.op !== "exists" && <label>比较值<input placeholder='30 或 "ok"' value={draft.operand}
            onChange={e => setDraft({ ...draft, operand: e.target.value })} /></label>}
        </div>
        <div className="engine-line">
          <h2>字段映射</h2>
          {canWrite && <button disabled={fields.length >= 16} onClick={() => { reset(); setFields([...fields, ["", ""]]); }}>
            <Plus size={15} />添加字段</button>}
        </div>
        <small>{fields.length ? "从 JSON 路径提取字段，仅转发右侧列出的内容。" : "留空将转发完整的原始消息体。"}</small>
        {fields.map(([alias, path], i) => <div className="engine-line" key={i}>
          <label className="engine-grow">来源路径<input value={path} placeholder="sensor.temp"
            onChange={e => setFields(fields.map((pair, j) => i === j ? [alias, e.target.value] : pair))} /></label>
          <ArrowRight size={16} />
          <label className="engine-grow">输出字段<input value={alias} placeholder="temperature"
            onChange={e => setFields(fields.map((pair, j) => i === j ? [e.target.value, path] : pair))} /></label>
          {canWrite && <button aria-label={"移除字段 " + (i + 1)}
            onClick={() => { reset(); setFields(fields.filter((_, j) => i !== j)); }}><X size={16} /></button>}
        </div>)}
      </fieldset>
      <fieldset disabled={busy}>
        <div className="engine-line"><h2>试运行</h2>
          {!row && <button onClick={preset}>填入温度示例</button>}</div>
        <small>{draft.webhook ? "只预览消息内容，不发 HTTP 请求。接收端和主题范围在保存时校验。" : "仅检查匹配与输出，不保存、不发消息。实际转发还会检查发布权限和队列容量。"}</small>
        <label>样例主题<input placeholder="local/a/reading" value={topic} onChange={e => setTopic(e.target.value)} /></label>
        <label>样例消息<textarea rows={3} value={payload} onChange={e => setPayload(e.target.value)} /></label>
      </fieldset>
    </div>}
    <footer>
      {trial.data && <div className="engine-output" role="status">
        <strong>{outcomes[trial.data.result] ?? "无法判断匹配结果"}</strong>
        {trial.data.result === "matched" && <> → <bdi>{draft.webhook ? "Webhook · " + draft.webhook : draft.target}</bdi><pre>{trial.data.payload || "（空消息体）"}</pre></>}
      </div>}
      {(issue || error) && <p role="alert">{issue || describe(error)}</p>}
      <button disabled={pending} onClick={close}>取消</button>
      {!remove && <button onClick={() => submit(true)} disabled={busy}>试运行</button>}
      {canWrite && <button className={remove ? "danger solid" : "engine-primary"} disabled={busy}
        onClick={() => submit(false)}>{remove ? "确认删除" : "保存规则"}</button>}
    </footer>
  </dialog>;
}

export function RuleEngine({ interval, setIntervalMs, canWrite, onUnauthorized, webhooks }: Options & {
  webhooks: boolean;
  interval: number; setIntervalMs: (n: number) => void;
}) {
  const client = useQueryClient();
  const [panel, setPanel] = useState<Panel | null>(null);
  const query = useQuery({
    queryKey: ["rules", webhooks ? "webhooks" : "list"],
    queryFn: async ({ signal }) => {
      const [list, history] = await Promise.all([api.rules(signal), webhooks ? api.deliveries(signal) : undefined]);
      return { ...list, deliveries: history?.deliveries ?? [] };
    },
    gcTime: 0, refetchInterval: interval || false,
  });
  useEffect(() => { if (api.unauthorized(query.error)) onUnauthorized(); }, [query.error, onUnauthorized]);
  const change = useMutation({
    mutationFn: api.changeRule, gcTime: 0,
    onSuccess: async () => {
      await client.invalidateQueries({ queryKey: ["rules"] });
      setPanel(null);
    },
    onError: error => {
      if (api.unauthorized(error)) onUnauthorized();
      else void client.invalidateQueries({ queryKey: ["rules"] });
    },
  });
  const open = (next: Panel | null) => { change.reset(); setPanel(next); };
  const rows = query.data?.rules ?? [];
  const targets = query.data?.targets ?? [];
  const frozen = change.isPending || query.isError;
  return <>
    <RefreshBar title={webhooks ? "Webhooks" : "规则引擎"} query={query} interval={interval} setIntervalMs={setIntervalMs} />
    <section className="engine">
      {query.isError && <p role="alert">{describe(query.error)}{query.data && " 以下为上次采样结果。"}</p>}
      {query.isPending && <p role="status">正在读取规则…</p>}
      {webhooks ? query.data && <Webhooks rows={query.data.deliveries} targets={targets} rules={rows}
        canWrite={canWrite} disabled={frozen || rows.length >= 16} create={destination => open({ destination })} /> : <>
      <div className="client-filters">
        <span>共 {rows.length} 条规则 · {rows.filter(r => r.definition?.enabled && !r.unavailable).length} 条运行中</span>
        {canWrite && <button className="engine-primary" disabled={frozen || rows.length >= 16}
          onClick={() => open({})}><Plus size={16} />新建规则</button>}
      </div>
      {!panel && change.error && <p role="alert">{describe(change.error)}</p>}
      {query.isSuccess && rows.length === 0 && <div className="client-empty">
        <Workflow size={30} /><h2>暂无规则</h2><small>按主题和消息内容筛选，再将选定字段转发到另一个 MQTT 主题。</small>
      </div>}
      {rows.length > 0 && <div className="client-table">
        <div className="engine-row client-head"><span>规则 / 状态</span><span>来源 → 目标</span>
          <span>筛选 / 输出</span><span>执行统计</span><span>操作</span></div>
        {rows.map(row => {
          const d = row.definition!;
          const size = Object.keys(d.fields).length;
          return <div key={row.name} className="engine-row">
            <div><strong><bdi>{row.name}</bdi></strong>
              <span className={d.enabled && !row.unavailable ? "engine-state live" : "engine-state"}>
                {!d.enabled ? "已停用" : row.unavailable ? "目标已变更" : "运行中"}</span></div>
            <div><code>{d.filter}</code><small>→ <code>{d.webhook ? "Webhook · " + d.webhook : d.target}</code></small></div>
            <div>{d.path} {operators[d.op]} {d.operand}<small>{size ? "提取 " + size + " 个字段" : "完整消息体"}</small></div>
            <div className="engine-stats"><span>{d.webhook ? "入队" : "转发"} {row.forwarded}</span><span>拦截 {row.blocked}</span>
              <span>错误 {row.errors}</span><span>拒绝 {row.rejected}</span></div>
            <div className="engine-actions">
              <button disabled={frozen} onClick={() => open({ row })}>{canWrite ? "编辑" : "查看与试运行"}</button>
              {canWrite && <>
                <button disabled={frozen} onClick={() => change.mutate({
                  action: d.enabled ? "disable" : "enable", name: row.name, expectedVersion: row.version, definition: undefined,
                })}>{d.enabled ? "停用" : "启用"}</button>
                <button className="danger" disabled={frozen} onClick={() => open({ row, remove: true })}>删除</button>
              </>}
            </div>
          </div>;
        })}
      </div>}
      {rows.some(r => r.unavailable) && <p role="alert">接收端已移除或变更。请核对 Broker 中的目标地址和主题范围，再重新保存相关规则。</p>}
      <p className="hint">MQTT 转发按原发布账户校验目标权限，Webhook 入队后异步投递。每条消息只执行一轮规则，转发不触发下一轮。</p>
      {rows.length > 0 && <p className="hint">转发按路由成功次数统计。拦截表示无权限，错误表示内容处理失败，拒绝表示路由未能入队。节点重启或重新保存规则后计数清零。</p>}
      </>}
    </section>
    {panel && <Editor {...panel} targets={targets} canWrite={canWrite} pending={change.isPending} failure={change.error}
      close={() => open(null)} change={change.mutate} onUnauthorized={onUnauthorized} />}
  </>;
}
