import type {
  MqttAclRequest, MqttEnabledRequest, MqttBanRequest, MqttCredentialRequest,
  ChangeRuleRequest, TestRuleRequest, AdminRpc, GetOverviewResponse, LoginRequest, ListClientsRequest, KickClientRequest, ListAlarmsRequest,
  ListSubscriptionsRequest, RemoveSubscriptionRequest,
  PublishRetainedRequest, DeleteRetainedRequest, ListRetainedRequest,
} from "./generated/admin";

export class ApiError extends Error {
  constructor(readonly status: number) { super(`HTTP ${status}`); }
}

async function request<K extends keyof AdminRpc>(
  rpc: K,
  body?: AdminRpc[K]["request"],
  signal?: AbortSignal,
): Promise<AdminRpc[K]["response"]> {
  const response = await fetch(`/api/admin/v1/${rpc}`, {
    method: body ? "POST" : "GET",
    headers: body ? { "Content-Type": "application/json", "X-MoteMQ-Console": "1" } : {},
    credentials: "same-origin",
    body: body ? JSON.stringify(body) : undefined,
    cache: "no-store",
    signal: signal ?? AbortSignal.timeout(5000),
  });
  if (!response.ok) throw new ApiError(response.status);
  const envelope = await response.json();
  if (envelope?.code !== 200 || !envelope.data || typeof envelope.data !== "object") {
    throw new Error("管理接口返回格式错误");
  }
  return envelope.data;
}

export function unauthorized(error: unknown) {
  return error instanceof ApiError && error.status === 401;
}

export const login = (body: LoginRequest) => request("AuthService/Login", body);
export const logout = () => request("AuthService/Logout", {});

export async function session() {
  try {
    return await request("AuthService/GetSession");
  } catch (error) {
    if (unauthorized(error)) return null;
    throw error;
  }
}

export async function overview(signal: AbortSignal): Promise<GetOverviewResponse> {
  const data = await request("MonitorService/GetOverview", undefined,
    AbortSignal.any([signal, AbortSignal.timeout(5000)]));
  const limits = data.mqttLimits;
  const storage = data.mqttStorage;
  if (storage != null && (
    !Number.isInteger(storage.pendingDeliveries) || storage.pendingDeliveries < 0
    || ![storage.commits, storage.writeBufferBytes, storage.cacheBytes]
      .every(n => typeof n === "string" && /^\d+$/.test(n))
  )) {
    throw new Error("节点持久化指标格式错误");
  }
  if (limits != null && (
    !Number.isInteger(limits.maxConnections) || limits.maxConnections < 1
    || !Number.isInteger(limits.occupiedConnections) || limits.occupiedConnections < 0
    || limits.occupiedConnections > limits.maxConnections
    || ![limits.publishPerSecond, limits.connectPerSecond, limits.accountPublishPerSecond, limits.authFailuresPerMinute]
      .every(n => Number.isInteger(n) && n >= 0)
    || ![limits.throttledConnects, limits.throttledPublishes, limits.rejectedConnections,
      limits.authFailures, limits.throttledAuth].every(n => typeof n === "string" && /^\d+$/.test(n))
  )) {
    throw new Error("节点限流指标格式错误");
  }
  if (!data.version || !Number.isInteger(data.mqttPort)
      || ![data.connections, data.subscriptions].every(Number.isInteger)
      || ![data.retainedMessages, data.pendingWills, data.sharedSubscriptions, data.sharedConsumers]
        .every(n => n == null || (Number.isInteger(n) && n >= 0))
      || (data.mqttListeners != null && (!Array.isArray(data.mqttListeners)
        || !data.mqttListeners.every(item => item && Number.isInteger(item.port)
          && item.port > 0 && item.port <= 65535 && typeof item.mutualTls === "boolean"
          && ["TCP", "TLS", "mTLS", "WS", "WSS"].includes(item.transport)
          && item.path === (["WS", "WSS"].includes(item.transport) ? "/mqtt" : ""))))
      || ![data.topicAliasMaximum, data.serverKeepAliveSeconds]
        .every(n => n == null || (Number.isInteger(n) && n >= 0 && n <= 65535))
      || (data.subscriptionIdentifiersAvailable != null && typeof data.subscriptionIdentifiersAvailable !== "boolean")
      || (data.maximumQos != null && ![0, 1, 2].includes(data.maximumQos))
      || ![data.published, data.delivered, data.dropped, data.uptimeSeconds]
        .every(n => typeof n === "string" && /^\d+$/.test(n))) {
    throw new Error("节点指标格式错误");
  }
  if (!["TCP", "TLS", "mTLS"].includes(data.mqttTransport)) {
    return { ...data, mqttTransport: "未知" };
  }
  return data;
}

export function rules(signal: AbortSignal) {
  return request("RuleService/ListRules", {}, AbortSignal.any([signal, AbortSignal.timeout(5000)]));
}

export function deliveries(signal: AbortSignal) {
  return request("RuleService/ListDeliveries", {}, AbortSignal.any([signal, AbortSignal.timeout(5000)]));
}

export const changeRule = (body: ChangeRuleRequest) => request("RuleService/ChangeRule", body);
export const testRule = (body: TestRuleRequest) => request("RuleService/TestRule", body);

export async function alarms(filter: ListAlarmsRequest, signal: AbortSignal) {
  const page = await request("MonitorService/ListAlarms", filter, AbortSignal.any([signal, AbortSignal.timeout(5000)]));
  if (!Array.isArray(page.alarms) || !page.page || !page.pageSize) throw new Error("告警列表格式错误");
  return page;
}

export async function clients(filter: ListClientsRequest, signal: AbortSignal) {
  const page = await request("ClientService/ListClients", filter, AbortSignal.any([signal, AbortSignal.timeout(5000)]));
  if (!Array.isArray(page.clients) || !page.page || !page.pageSize) throw new Error("客户端列表格式错误");
  return page;
}

export async function clientDetails(clientId: string, signal: AbortSignal) {
  const result = await request("ClientService/GetClient", { clientId }, AbortSignal.any([signal, AbortSignal.timeout(5000)]));
  if (result.client?.clientId !== clientId || !Array.isArray(result.subscriptions)) throw new Error("会话数据不匹配");
  return { client: result.client, subscriptions: result.subscriptions };
}

export const kickClient = (input: KickClientRequest) => request("ClientService/KickClient", input);

export async function subscriptions(input: ListSubscriptionsRequest, signal: AbortSignal) {
  const data = await request("SubscriptionService/ListSubscriptions", input, AbortSignal.any([signal, AbortSignal.timeout(5000)]));
  if (!Array.isArray(data.subscriptions) || !data.page || !data.pageSize) throw new Error("订阅列表格式错误");
  return data;
}

export function changeSubscription({ target, qos }: { target: RemoveSubscriptionRequest; qos: number | null }) {
  return qos === null
    ? request("SubscriptionService/RemoveSubscription", target)
    : request("SubscriptionService/SetSubscription", { ...target, qos });
}

export function retained(input: ListRetainedRequest, signal: AbortSignal) {
  return request("RetainedService/ListRetained", input, AbortSignal.any([signal, AbortSignal.timeout(5000)]));
}

export async function retainedBody(topic: string, signal: AbortSignal) {
  const data = await request("RetainedService/GetRetained", { topic }, AbortSignal.any([signal, AbortSignal.timeout(5000)]));
  if (data.message?.topic !== topic || !data.payload) throw new Error("保留消息不匹配");
  return { message: data.message, payload: data.payload };
}

export function updateRetained(input: PublishRetainedRequest | DeleteRetainedRequest) {
  return "payload" in input
    ? request("RetainedService/PublishRetained", input)
    : request("RetainedService/DeleteRetained", input);
}

export async function diagnosticContext(signal: AbortSignal) {
  const data = await request("DiagnosticService/GetContext", {}, AbortSignal.any([signal, AbortSignal.timeout(4000)]));
  if (!data.workspaceId || !Array.isArray(data.listeners) || !data.listeners.every(item =>
    ["WS", "WSS"].includes(item.transport) && Number.isInteger(item.port) && item.port > 0 &&
    item.port <= 65535 && item.path === "/mqtt" && typeof item.mutualTls === "boolean")) {
    throw new Error("无效的 WebSocket 监听信息");
  }
  return data;
}

export function mqttPolicy(signal: AbortSignal) {
  return request("MqttAuthService/GetPolicy", {}, AbortSignal.any([signal, AbortSignal.timeout(5000)]));
}

export type PolicyChange =
  | { op: "create" | "reset"; input: MqttCredentialRequest }
  | { op: "enabled"; input: MqttEnabledRequest }
  | { op: "rules"; input: MqttAclRequest }
  | { op: "ban"; input: MqttBanRequest };

export function changePolicy(change: PolicyChange) {
  switch (change.op) {
    case "create": return request("MqttAuthService/CreateAccount", change.input);
    case "reset": return request("MqttAuthService/ResetPassword", change.input);
    case "enabled": return request("MqttAuthService/SetAccountEnabled", change.input);
    case "rules": return request("MqttAuthService/SetAcl", change.input);
    case "ban": return request("MqttAuthService/SetBan", change.input);
  }
}

export const traces = (id: string, signal: AbortSignal) => request("TraceService/ListTraces", { id }, signal);
export const changeTrace = (input: AdminRpc["TraceService/ChangeTrace"]["request"]) =>
  request("TraceService/ChangeTrace", input);
