import { useEffect, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Ban, ChevronLeft, ChevronRight, Plus, Search } from "lucide-react";
import { RefreshBar } from "./Monitor";
import { AccessEditor, type Selection } from "./AccessEditor";
import type { MqttAccount, MqttPolicyChange } from "./generated/admin";
import * as api from "./api";

const titles = { accounts: "客户端认证", rules: "客户端授权", bans: "黑名单" };
type Options = {
  page: keyof typeof titles;
  canWrite: boolean;
  interval: number;
  setIntervalMs: (value: number) => void;
  onUnauthorized: () => void;
};
const pageSize = 20;

function Status({ user }: { user: MqttAccount }) {
  return <span className={"client-state" + (user.enabled ? "" : " offline")}>{user.enabled ? "已启用" : "已停用"}</span>;
}

export function Access({ page, canWrite, interval, setIntervalMs, onUnauthorized }: Options) {
  const cache = useQueryClient();
  const [selection, setSelection] = useState<Selection>();
  const [filter, setFilter] = useState("");
  const [index, setIndex] = useState(1);
  const [notice, setNotice] = useState("");
  const query = useQuery({
    queryKey: ["mqtt-policy"],
    queryFn: ({ signal }) => api.mqttPolicy(signal),
    refetchInterval: interval || false,
    refetchOnMount: "always",
    gcTime: 0,
  });
  useEffect(() => { if (api.unauthorized(query.error)) onUnauthorized(); }, [query.error, onUnauthorized]);
  const data = query.error ? undefined : query.data;
  const bans = page === "bans";
  const accounts = page === "accounts";
  const users = bans ? [] : data?.accounts.filter(user => user.username.includes(filter)) ?? [];
  const blocked = bans ? data?.banned.filter(id => id.includes(filter)) ?? [] : [];
  const count = users.length + blocked.length;
  const pages = Math.max(1, Math.ceil(count / pageSize));
  const current = Math.min(pages, index);
  const start = (current - 1) * pageSize;
  function close(result?: MqttPolicyChange) {
    setSelection(undefined);
    if (result) {
      setNotice("策略 v" + result.version + " 已生效 · 请求断开 " + result.disconnectsRequested
        + " 个连接 · 移除 " + result.removedFilters + " 条订阅、" + result.removedUnsent + " 条待发消息");
      void cache.invalidateQueries({ queryKey: ["clients"] });
      void cache.invalidateQueries({ queryKey: ["subscriptions"] });
      void cache.invalidateQueries({ queryKey: ["monitor", "overview"] });
    }
    void cache.invalidateQueries({ queryKey: ["mqtt-policy"] });
  }
  const name = bans ? "Client ID" : "用户名";
  return <>
    <RefreshBar title={titles[page]} query={query} interval={interval} setIntervalMs={setIntervalMs} />
    <div className="access-toolbar">
      <label><Search size={16} /><input type="search" placeholder={"搜索" + name} aria-label={"搜索" + name}
        value={filter} onChange={event => { setFilter(event.target.value); setIndex(1); }} /></label>
      {data && <small>策略 v{data.version} · {data.updatedMs === "0" ? "初始配置" :
        new Date(Number(data.updatedMs)).toLocaleString("zh-CN", { hour12: false }) + " 更新"}</small>}
    </div>
    <p className="hint">{accounts ? "管理连接 Broker 的 MQTT 账户。新账户默认没有发布或订阅权限。"
      : bans ? "按完整 Client ID 封禁。要阻止账户改用其他 ID 登录，请在客户端认证中停用该账户。"
      : "按顺序匹配同一操作的规则，首条命中生效。未命中时拒绝。共享订阅按组名后的过滤器校验。"}</p>
    {query.isPending && <p role="status">正在读取 MQTT 策略…</p>}
    {query.error && <p className="unavailable" role="alert">无法读取 MQTT 策略，请检查管理权限和 Broker 后刷新。</p>}
    {notice && <p className="client-notice access-notice" role="status">{notice}</p>}
    {data && <>
      <div className="subscription-title access-title">
        <h2>{accounts ? "MQTT 账户" : bans ? "已封禁客户端" : "主题权限"} <small>· {count} 条</small></h2>
        {canWrite && (accounts || bans) && <button className="sub-primary"
          onClick={() => setSelection({ kind: bans ? "ban" : "create", version: data.version })}>
          <Plus size={16} />{bans ? "添加封禁" : "新建账户"}
        </button>}
      </div>
      {!count ? <div className="client-empty">
        {bans && <Ban size={26} aria-hidden />}
        <h2>{filter ? "没有符合条件的记录" : "暂无封禁记录"}</h2>
      </div> : <div className={"client-table access-list " + page}>
        <div className="client-head"><span>{name}</span>
          {!bans && <><span>状态</span><span>{accounts ? "认证方式" : "发布规则"}</span><span>{accounts ? "主题规则" : "订阅规则"}</span></>}
          {(!bans || canWrite) && <span>操作</span>}
        </div>
        {users.slice(start, start + pageSize).map(user => {
          const pub = user.rules.filter(rule => rule.action === "pub").length;
          return <div className="access-row" key={user.username}>
            <div><bdi>{user.username}</bdi>{user.local && <small>启动配置</small>}</div>
            <Status user={user} />
            {accounts ? <>
              <div>{user.scram ? "SCRAM-SHA-256" : "用户名 / 密码"}
                {user.certificateRequired && <small>{user.certificateCount ? "证书 " + user.certificateCount + " 张" : "缺少必需证书"}</small>}
              </div>
              <span>{user.rules.length} 条规则</span>
            </> : <>
              <span><small>发布</small>{pub} 条</span><span><small>订阅</small>{user.rules.length - pub} 条</span>
            </>}
            <div className="access-ops">
              <button onClick={() => setSelection({ kind: canWrite && !accounts ? "edit" : "view", user, version: data.version })}>
                {canWrite && !accounts ? "编辑规则" : "查看规则"}
              </button>
              {accounts && canWrite && <>
                {!user.local && <button onClick={() => setSelection({ kind: "reset", user, version: data.version })}>重置密码</button>}
                <button className={user.enabled ? "danger" : ""} onClick={() =>
                  setSelection({ kind: "enabled", user, version: data.version })}>{user.enabled ? "停用" : "启用"}</button>
              </>}
            </div>
          </div>;
        })}
        {blocked.slice(start, start + pageSize).map(id => <div className="access-row" key={id}>
          <bdi>{id}</bdi>
          {canWrite && <div className="access-ops"><button onClick={() =>
            setSelection({ kind: "unban", id, version: data.version })}>解除封禁</button></div>}
        </div>)}
      </div>}
      <div className="client-pages">
        <span>共 {count} 条</span>
        <button disabled={current === 1} aria-label="上一页" onClick={() => setIndex(current - 1)}><ChevronLeft size={16} /></button>
        <span>{current} / {pages}</span>
        <button disabled={current >= pages} aria-label="下一页" onClick={() => setIndex(current + 1)}><ChevronRight size={16} /></button>
      </div>
    </>}
    {selection && <AccessEditor selection={selection} onClose={close} onUnauthorized={onUnauthorized} />}
  </>;
}
