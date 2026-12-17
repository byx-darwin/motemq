import { useState } from "react";
import { Link } from "react-router-dom";
import { CheckCircle2, Clock3, CircleAlert, Plus, Webhook } from "lucide-react";
import type { WebhookDelivery, WebhookTarget, RuleEntry } from "./generated/admin";

const states: Record<string, string> = {
  queued: "待发送", sending: "发送中", retrying: "等待重试", delivered: "已送达",
  failed: "投递失败", canceled: "已取消", expired: "已过期",
};
const reasons: Record<string, string> = {
  connection: "连接失败", timeout: "请求超时", policy: "发布权限已变更",
  rule: "规则已变更", endpoint: "接收端已变更", interrupted: "上次投递结果未知", expiry: "消息已过期",
};
const pending = (d: WebhookDelivery) => ["queued", "sending", "retrying"].includes(d.status);
const format = new Intl.DateTimeFormat("zh-CN", {
  month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false,
});
const time = (ms: string) => format.format(new Date(Number(ms)));

type Props = {
  rows: WebhookDelivery[];
  targets: WebhookTarget[];
  rules: RuleEntry[];
  disabled: boolean;
  canWrite: boolean;
  create: (destination: string) => void;
};

export function Webhooks({ rows, targets, rules, disabled, canWrite, create }: Props) {
  const [status, setStatus] = useState("");
  const [target, setTarget] = useState("");
  const names = new Set([...targets.map(t => t.name), ...rows.map(d => d.webhook)]);
  const selected = rows.filter(d => !target || d.webhook === target);
  const visible = selected.filter(d => !status || d.status === status);
  const active = rules.filter(r => r.definition?.webhook && r.definition.enabled && !r.unavailable);
  const total = selected.filter(pending).length;
  const delivered = selected.filter(d => d.status === "delivered").length;
  return <div className="hooks">
    <div className="client-filters">
      <span>已配置 {targets.length} 个接收端 · {active.length} 条规则运行中 <Link to="/rules">管理规则</Link></span>
      {canWrite && targets.length > 0 && <button className="engine-primary" disabled={disabled}
        onClick={() => create(targets.find(t => t.name === target)?.name ?? targets[0].name)}>
        <Plus size={16} />新建 Webhook 规则
      </button>}
    </div>
    {!targets.length && <p className="unavailable">当前节点尚未配置接收端。请在 Broker 启动时设置 <code>MOTEMQ_WEBHOOKS</code>，指定接收地址和允许的主题范围。</p>}
    {targets.length > 0 && <div className="hook-targets">
      {targets.map(t => <div key={t.name}><Webhook size={17} /><bdi>{t.name}</bdi><small>允许主题</small><code>{t.filter}</code></div>)}
    </div>}
    <div className="hook-summary">
      <span><Clock3 size={17} />处理中 <b>{total}</b></span>
      <span><CheckCircle2 size={17} />已送达 <b>{delivered}</b></span>
      <span><CircleAlert size={17} />失败或终止 <b>{selected.length - total - delivered}</b></span>
    </div>
    <div className="hook-filters">
      <h2>投递记录</h2>
      <select aria-label="接收端" value={target} onChange={e => setTarget(e.target.value)}>
        <option value="">全部接收端</option>
        {Array.from(names).map(name => <option key={name}>{name}</option>)}
      </select>
      <select aria-label="投递状态" value={status} onChange={e => setStatus(e.target.value)}>
        <option value="">全部状态</option>
        {Object.entries(states).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
      </select>
    </div>
    {visible.length ? <div className="client-table">
      <div className="hook-row client-head">
        <span>更新时间</span><span>接收端 / 规则</span><span>来源主题 / 投递编号</span><span>尝试次数</span><span>投递结果</span>
      </div>
      {visible.map(d => <div key={d.id} className="hook-row">
        <div>{time(d.updatedAtMs)}<small>创建于 {time(d.createdAtMs)}</small></div>
        <div><strong>{d.webhook}</strong><small><bdi>{d.rule}</bdi></small></div>
        <div><code>{d.topic}</code><small className="hook-id">{d.id}</small></div>
        <div>
          <em>已尝试 </em><span>{d.attempts} 次</span>
          {d.attemptResults.length > 1 && <small>{d.attemptResults.map(code => reasons[code] ?? code).join(" → ")}</small>}
        </div>
        <div>
          <span className={"hook-badge " + (pending(d) ? "waiting" : d.status)}>{states[d.status]}</span>
          {d.httpStatus > 0 && <small>HTTP {d.httpStatus}</small>}
          {reasons[d.reason] && <small>{reasons[d.reason]}</small>}
          {d.status === "retrying" && <small>下次 {time(d.nextAtMs)}</small>}
        </div>
      </div>)}
    </div> : <div className="client-empty"><Webhook size={30} />
      <h2>{rows.length ? "没有符合筛选条件的记录" : "暂无投递记录"}</h2>
      <small>当客户端发布的消息匹配规则时，此处显示 HTTP 投递结果。</small>
    </div>}
    <p className="hint">显示待处理任务和最近 100 条结束记录。重试沿用相同的投递编号，接收端可按编号去重。</p>
  </div>;
}
