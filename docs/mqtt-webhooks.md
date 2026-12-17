# Webhook 投递

单机 Broker 可将匹配[规则](mqtt-rules.md)的 MQTT 消息异步发送到预先登记的 HTTP 接收端。每条规则选择一个输出，多个接收端可分别创建规则。默认没有接收端，管理权限默认关闭。

## 在本机复验一次重试

1. 在项目根目录启动[示例接收器](../examples/webhook_receiver.py)。它只监听 `127.0.0.1`，在终端打印收到的测试消息。不要使用真实客户数据。

```sh
python3 examples/webhook_receiver.py --fail-first
```

2. 在另一个终端从同一目录启动 MoteMQ。下面的配置允许把 `local/#` 范围内的消息转发给 `alerts`。

```sh
MOTEMQ_WEBHOOKS='{"alerts":{"url":"http://127.0.0.1:18090/mqtt","filter":"local/#"}}' \
MOTEMQ_ALLOW_RULE_WRITE=1 make dev
```

3. 按[本机启动说明](../README.md#在本机启动)登录控制台，打开[集成 → Webhooks](http://127.0.0.1:18083/webhooks)。选择「新建 Webhook 规则」和「填入温度示例」，确认转发到 `Webhook · alerts`。如果已有同名规则，改用一个新名称。试运行只预览筛选及字段映射，接收器此时应没有请求。点击「保存规则」。
4. 用 MQTTX 或其他 MQTT 5 客户端，以开发账户 `local` 连接 `127.0.0.1:1883`，向 `local/a/reading` 发布以下 QoS 1 消息。

```json
{"id":"a","sensor":{"temp":32},"voltage":3.7}
```

5. 接收器应先返回 `503`，约一秒后返回 `204`。刷新 Webhooks 页面可见同一编号、尝试 2 次、`503 → 204` 和「已送达」。将温度改为 30 再发布，应无新请求。测试结束后在[规则引擎](http://127.0.0.1:18083/rules)停用或删除示例规则，再关闭两个终端中的进程。

## 登记接收端

`MOTEMQ_WEBHOOKS` 是 Broker 启动时读取的 JSON 对象。修改配置后重启 Broker。名称可用英文字母、数字、点、下划线和短横线，长度为 1 至 64 字节。最多配置 16 个接收端，配置总大小不超过 64 KiB。以下示例使用内部 HTTPS 服务。

```json
{
  "alerts": {
    "url": "https://notify.example.invalid/events/mqtt",
    "filter": "line/+/alarm",
    "caFile": "/etc/motemq/notify-ca.pem"
  }
}
```

| 字段 | 约束与用途 |
| --- | --- |
| `url` | 固定的完整地址，上限 2048 字节。使用 HTTPS。本机调试也接受 `http://127.0.0.1` 或 `http://[::1]`。禁止 URL 用户名、密码和片段。不会跟随重定向或使用系统代理 |
| `filter` | 必填的普通 MQTT 主题过滤器。规则的来源范围必须完全包含在此范围内。不可用 `$share/` 前缀 |
| `caFile` | 可选，指定仅对该 HTTPS 接收端生效的 PEM CA 文件，最大 1 MiB。设置后仅信任该文件内的证书。省略时使用平台默认信任配置 |
| `token` | 可选，1 至 2048 字节的可见 ASCII 字符，不含空格。发送时使用 `Authorization: Bearer <token>`。有凭据时通过受保护的服务环境注入，避免将令牌写入命令历史或仓库 |

管理服务沿用 `MOTEMQ_ALLOW_RULE_READ=1` 和 `MOTEMQ_ALLOW_RULE_WRITE=1`。读权限可查看接收端名称、主题范围、投递记录及试运行。写权限同时允许选择已登记的接收端并配置转发。管理接口不提供 URL、令牌、证书内容和消息正文查询。没有配置字段映射时会转发完整消息体，请按业务需要限制主题并选择字段。

规则保存时绑定接收端的地址、可用主题范围与自定义 CA 文件内容摘要。同名接收端发生上述变化时，相关规则显示目标变更，未开始的投递取消。先核对配置，再重新保存规则。只轮换令牌无需重新保存。移除管理权限不会停用保存过的规则。

## 请求与去重

Broker 发送 `POST`，媒体类型为 `application/json`。`Idempotency-Key` 请求头等于正文中的 `id`。同一任务的每次尝试复用相同编号和请求体。以下为示例请求体。

```json
{
  "id": "fde36a0d162e894546c0490084bdd78f",
  "rule": "温度告警",
  "topic": "local/a/reading",
  "qos": 1,
  "createdAtMs": 1797380328000,
  "encoding": "utf8",
  "payload": "{\"device\":\"a\",\"temperature\":32}"
}
```

`topic` 和 `qos` 取自原消息，`createdAtMs` 是本机入队时间。`payload` 始终是字符串。有效 UTF-8 按原文本发送，否则以标准 Base64 编码并标记 `encoding` 为 `base64`。字段映射生成的 JSON 也以文本传输，接收端按需再解析一次。

**接收端应持久化处理过的编号，并对重复请求返回成功。** 连接超时、收到响应前崩溃等情况可能造成重复。单个已接收的 MQTT QoS 2 发布在重传时不会额外创建任务。新的 MQTT 发布，包括可能重复的 QoS 1 发布，会获得新的投递编号。业务层有更强去重要求时，还需使用业务事件 ID。

## 投递及失败处理

- MQTT 原消息、规则转发、Webhook 任务和入站 QoS 2 状态共用一次 Fjall 批量提交。MQTT 成功确认只代表 Broker 已接收消息。HTTP 在后台发送，最多同时处理 4 个请求，完成顺序可能不同。
- 单节点最多保留 64 条未完成任务，含发送中和等待重试的任务。若本次动作无法全部入队，整次 MQTT 发布回滚。QoS 1/2 返回 `0x97`，QoS 0 断开连接。未命中 Webhook 的发布不占此队列。
- 单次连接超时 2 秒，请求超时 3 秒。收到 `2xx` 响应头即成功。连接错误、超时以及 `408`、`429`、`5xx` 约在 1 秒、2 秒后重试，含首次最多 3 次。其他响应直接失败。已耗尽重试的任务不自动重放。
- 每次发送前校验规则版本、目标绑定、发布账户、来源主题发布权限、客户端封禁和 MQTT 消息过期时间。删除、停用或重新保存规则会使旧版本的剩余任务取消，已发出的请求无法撤回。
- 发送前持久化尝试次数。进程重启时，将未获知结果的尝试记为 `interrupted`，若有剩余次数则用原编号重试。已完成任务不再投递。任务结束后清除队列中的消息正文，仅保留最近 100 条结束记录及待处理任务。
- [管理协议](../proto/motemq/admin/v1/monitor.proto)沿用 `RuleService` 的 JSON、Protobuf 和登录校验。`ListRules` 返回 `targets`。使用 `ChangeRule` 时在 `definition` 中设 `"webhook":"alerts"` 和 `"target":""`，其他字段见[规则示例](mqtt-rules.md#权限与接口)。调用 `ListDeliveries` 提交 `{}`，返回按更新时间倒序排列的记录，包括尝试次数、每次结果、下次重试时间与终止原因。

运行 `make test-webhooks` 执行[本机收发与故障测试](../tests/test_webhooks.py)和 Chrome 交互测试。覆盖权限、私有 CA、超时、重定向、过期、撤权、崩溃恢复、队列容量和记录清理。`make test-compat` 验证 MQTTX CLI 和 emqtt 发布的消息可同时触发 MQTT 重新发布和本机 Webhook。跨节点同步与公网服务联调另行验收。
