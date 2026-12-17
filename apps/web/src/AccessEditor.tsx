import { useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation } from "@tanstack/react-query";
import { X } from "lucide-react";
import type { MqttAccount, MqttPolicyChange } from "./generated/admin";
import { Rules, RuleList, ruleProblem } from "./Rules";
import * as api from "./api";

export type Selection = { version: string } & (
  | { kind: "create" | "ban" }
  | { kind: "unban"; id: string }
  | { kind: "view" | "edit" | "enabled" | "reset"; user: MqttAccount }
);

function message(error: unknown) {
  if (error instanceof api.ApiError) {
    switch (error.status) {
      case 400: return "策略未生效，请检查名称是否重复、认证方式、规则和节点容量。";
      case 403: return "当前账户没有修改 MQTT 策略的权限。";
      case 409: return "策略已变化，请返回列表核对最新版本后再操作。";
      case 429: return "口令处理繁忙，请稍后重试。";
    }
  }
  return "操作结果未确认，请返回列表核对最新策略。";
}

function byteLength(value: string) {
  return new TextEncoder().encode(value).length;
}

export function AccessEditor({ selection, onClose, onUnauthorized }: {
  selection: Selection;
  onClose: (change?: MqttPolicyChange) => void;
  onUnauthorized: () => void;
}) {
  const { kind, version: expectedVersion } = selection;
  const user = "user" in selection ? selection.user : undefined;
  const dialog = useRef<HTMLDialogElement>(null);
  const warning = useRef<HTMLParagraphElement>(null);
  const [name, setName] = useState(user?.username ?? ("id" in selection ? selection.id : ""));
  const [scram, setScram] = useState(user?.scram ?? false);
  const [rules, setRules] = useState(user?.rules ?? []);
  const [preview, setPreview] = useState(false);
  const [clear, setClear] = useState(false);
  const [invalid, setInvalid] = useState("");
  const action = useMutation({
    mutationFn: api.changePolicy, gcTime: 0, networkMode: "always", retry: false, onSuccess: result => onClose(result),
  });
  const blocked = action.isError && !(action.error instanceof api.ApiError && [400, 429].includes(action.error.status));
  const title = {
    create: "新建 MQTT 账户", reset: "重置密码", enabled: user?.enabled ? "停用账户" : "启用账户",
    ban: "添加封禁", unban: "解除封禁", edit: preview ? "预览授权变更" : "编辑规则", view: "查看规则",
  }[kind];
  const submitText = {
    create: "确认创建", reset: "确认重置", enabled: user?.enabled ? "确认停用" : "确认启用",
    ban: "确认封禁", unban: "确认解除", edit: preview ? "确认应用" : "预览变更", view: "",
  }[kind];
  const dangerous = kind === "ban" || kind === "reset" || (kind === "enabled" && user?.enabled)
    || (kind === "edit" && preview && !rules.length);
  useEffect(() => {
    const el = dialog.current;
    el?.showModal();
    return () => el?.close();
  }, []);
  useEffect(() => {
    if (api.unauthorized(action.error)) onUnauthorized();
    if (invalid || action.error) warning.current?.scrollIntoView({ block: "nearest" });
  }, [action.error, invalid, onUnauthorized]);
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (kind === "view" || action.isPending || blocked) return;
    if (!name || byteLength(name) > 128 || name.includes("\0") || (kind === "create" && !name.trim())) {
      return setInvalid("请输入完整名称，长度为 1 至 128 字节，不能包含空字符。");
    }
    if (kind === "create" || kind === "reset") {
      if (name === "local") return setInvalid("local 账户的密码由启动配置管理。");
      const form = new FormData(event.currentTarget);
      const password = String(form.get("password") ?? "");
      if (!password.trim() || byteLength(password) < 12 || byteLength(password) > 256) {
        return setInvalid("密码长度为 12 至 256 字节，不能全为空白。");
      }
      if (password !== form.get("confirm")) return setInvalid("两次输入的密码不一致。");
      action.mutate({ op: kind, input: { expectedVersion, username: name, password, scram } });
    } else if (kind === "edit") {
      const problem = ruleProblem(rules);
      if (problem) return setInvalid(problem);
      if (!preview) {
        setPreview(true);
        dialog.current?.scrollTo(0, 0);
        return;
      }
      if (!rules.length && !clear) return setInvalid("请确认清空全部规则。");
      action.mutate({ op: "rules", input: { expectedVersion, username: name, rules, clear: !rules.length } });
    } else if (kind === "enabled") {
      action.mutate({ op: "enabled", input: { expectedVersion, username: name, enabled: !user?.enabled } });
    } else {
      action.mutate({ op: "ban", input: { expectedVersion, clientId: name, banned: kind === "ban" } });
    }
  }
  return <dialog className={"subscription-editor access-editor" + (kind === "edit" ? " editing" : "")}
    ref={dialog} aria-labelledby="access-heading" onCancel={e => { e.preventDefault(); if (!action.isPending) onClose(); }}>
    <form onSubmit={submit} autoComplete="off">
      <div className="detail-heading">
        <h2 id="access-heading">{title}</h2>
        <button type="button" aria-label="关闭" disabled={action.isPending} onClick={() => onClose()}><X size={18} /></button>
      </div>
      <fieldset disabled={action.isPending || blocked} onChange={() => { setInvalid(""); if (action.isError) action.reset(); }}>
        {kind === "create" || kind === "ban"
          ? <label>{kind === "create" ? "用户名" : "Client ID"}
            <input autoComplete="off" spellCheck={false} value={name} onChange={e => setName(e.target.value)} />
          </label>
          : <div className="subscription-summary">{user ? "MQTT 账户" : "Client ID"} · <bdi>{name}</bdi> · 策略 v{expectedVersion}</div>}
        {(kind === "create" || kind === "reset") && <>
          <label>认证方式<select aria-label="认证方式" value={scram ? "scram" : "password"} disabled={user?.scram}
            onChange={e => setScram(e.target.value === "scram")}>
            <option value="password">用户名 / 密码</option><option value="scram">SCRAM-SHA-256</option>
          </select></label>
          <label>新密码<input type="password" name="password" autoComplete="new-password" placeholder="12 至 256 字节" /></label>
          <label>确认密码<input type="password" name="confirm" autoComplete="new-password" /></label>
          <p className="subscription-note">{kind === "create" ? "新账户创建后立即启用，默认禁止收发消息。请在客户端授权中配置主题规则。"
            : "重置会断开该账户的所有现有连接，保留当前启停状态、证书要求和主题规则。"}
            {scram && "仅允许使用 SCRAM-SHA-256，启用后无法改回普通密码。首次启用前请备份数据目录。"}</p>
        </>}
        {kind === "enabled" && <p className="subscription-note">{user?.enabled
          ? "停用会断开该账户的所有现有连接，阻止新连接和新投递。恢复后客户端需要重新认证。"
          : "启用后账户可使用原凭据重新连接，已有主题规则继续生效。"}</p>}
        {kind === "ban" && <p className="subscription-note">封禁会断开这个 ID 的现有连接，阻止重连和新投递。按原文精确匹配，保留首尾空格。</p>}
        {kind === "unban" && <p className="subscription-note">解除后客户端可重新尝试连接，仍需通过账户认证和主题授权。</p>}
        {(kind === "view" || kind === "edit") && user?.local &&
          <p className="hint">local 的主题范围仅限 local/ 下，密码由启动配置管理。</p>}
        {kind === "view" && <RuleList rules={rules} />}
        {kind === "edit" && (!preview ? <Rules rules={rules} onChange={next => { setInvalid(""); setRules(next); }} />
          : <>
            <div className="rule-diff">
              <div><strong>当前规则</strong><RuleList rules={user?.rules ?? []} /></div>
              <div><strong>生效后</strong><RuleList rules={rules} /></div>
            </div>
            <p className="subscription-note">按显示顺序替换全部规则。失去权限的订阅和待发消息会被移除，受影响的连接可能断开。恢复权限后需重新订阅。</p>
            {!rules.length && <label className="confirm-clear"><input type="checkbox" checked={clear}
              onChange={e => setClear(e.target.checked)} />确认清空全部规则并拒绝所有收发</label>}
          </>)}
        {(invalid || action.error) && <p ref={warning} role="alert">{invalid || message(action.error)}</p>}
      </fieldset>
      <footer>
        <button type="button" disabled={action.isPending} onClick={() => onClose()}>返回</button>
        {preview && !blocked && <button type="button" disabled={action.isPending} onClick={() => {
          setPreview(false); setClear(false); setInvalid(""); action.reset();
        }}>继续编辑</button>}
        {kind !== "view" && <button type="submit" className={dangerous ? "sub-danger" : "sub-primary"}
          disabled={action.isPending || blocked || (preview && !rules.length && !clear)}>
          {action.isPending ? "正在提交…" : submitText}
        </button>}
      </footer>
    </form>
  </dialog>;
}
