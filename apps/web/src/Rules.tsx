import { ArrowDown, ArrowUp, Plus, Trash2 } from "lucide-react";
import type { MqttRule } from "./generated/admin";

export function ruleProblem(rules: MqttRule[]) {
  const invalid = rules.findIndex(({ filter }) => !filter || filter.includes("\0") ||
    new TextEncoder().encode(filter).length > 512 || filter.startsWith("$share/") ||
    filter.split("/").some((level, i, all) => level !== "+" && !(level === "#" && i === all.length - 1)
      && /[+#]/.test(level)));
  return invalid < 0 ? "" : "规则 " + (invalid + 1)
    + " 的过滤器无效。请输入 1 至 512 字节，+ 独占一层，# 只能在末级，不含共享组前缀。";
}

export function RuleList({ rules }: { rules: MqttRule[] }) {
  return !rules.length ? <p className="hint">无规则，全部拒绝</p>
    : <ol className="rule-list">{rules.map((rule, i) => <li key={i}>
      <strong className={rule.allow ? "allow" : "deny"}>{rule.allow ? "允许" : "拒绝"}</strong>
      {rule.action === "pub" ? "发布" : "订阅"} <code><bdi>{rule.filter}</bdi></code>
    </li>)}</ol>;
}

export function Rules({ rules, onChange }: { rules: MqttRule[]; onChange: (rules: MqttRule[]) => void }) {
  function move(index: number, to: number) {
    const next = [...rules];
    [next[index], next[to]] = [next[to], next[index]];
    onChange(next);
  }
  function update(index: number, changes: Partial<MqttRule>) {
    onChange(rules.map((rule, i) => i === index ? { ...rule, ...changes } : rule));
  }
  return <>
    <div className="access-rule-heading">
      <strong>按优先顺序匹配 · {rules.length} / 128</strong>
      <button type="button" disabled={rules.length >= 128}
        onClick={() => onChange([...rules, { action: "pub", allow: false, filter: "" }])}><Plus size={15} />添加规则</button>
    </div>
    {rules.length === 0 && <p className="hint">当前没有规则，应用后禁止所有发布和订阅。</p>}
    {rules.map((rule, i) => {
      const label = "规则 " + (i + 1);
      return <div className="rule-edit" key={i}>
        <span>{i + 1}</span>
        <select aria-label={label + " 结果"} value={rule.allow ? "allow" : "deny"}
          onChange={e => update(i, { allow: e.target.value === "allow" })}>
          <option value="allow">允许</option><option value="deny">拒绝</option>
        </select>
        <select aria-label={label + " 操作"} value={rule.action} onChange={e => update(i, { action: e.target.value })}>
          <option value="pub">发布</option><option value="sub">订阅</option>
        </select>
        <input aria-label={label + " 过滤器"} value={rule.filter} placeholder="主题过滤器，如 line/+" spellCheck={false}
          onChange={e => update(i, { filter: e.target.value })} />
        <div>
          <button type="button" disabled={!i} aria-label={"上移" + label} onClick={() => move(i, i - 1)}><ArrowUp size={16} /></button>
          <button type="button" disabled={i === rules.length - 1} aria-label={"下移" + label} onClick={() => move(i, i + 1)}><ArrowDown size={16} /></button>
          <button type="button" aria-label={"移除" + label} onClick={() => onChange(rules.filter((_, n) => n !== i))}><Trash2 size={16} /></button>
        </div>
      </div>;
    })}
    <p className="hint">首条命中生效，未命中默认拒绝。首尾空格有效。共享订阅只填写组名后的过滤器。</p>
  </>;
}
