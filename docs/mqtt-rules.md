# MQTT 规则引擎

规则在单机 Broker 内执行。每条规则可以匹配一个 MQTT 主题过滤器、判断一个 JSON 条件、提取字段后重新发布到一个固定主题，或通过 [Webhook](mqtt-webhooks.md) 投递到指定接收端。配置保存在本机 Fjall，管理服务离线时已启用的规则继续执行。尚未接入 SQL、外部数据库或集群同步。

## 用温度上报验证转发

1. 在项目根目录运行 `MOTEMQ_ALLOW_RULE_WRITE=1 make dev`。按[本机启动说明](../README.md#在本机启动)登录，进入「集成」下的[规则引擎](http://127.0.0.1:18083/rules)。
2. 选择「新建规则」和「填入温度示例」。在试运行中，将比较值设为 `35` 应看到「条件未满足」。改回 `30` 应看到目标主题 `local/hot` 和提取结果。保存规则后生效。
3. 用两个不同的客户端 ID，以 `local` 账户连接 `127.0.0.1:1883`。先订阅 `local/hot`，再从另一个客户端向 `local/a/reading` 发布以下消息。MQTTX 和 emqtt 均可用于测试。

```json
{"id":"a","sensor":{"temp":32},"voltage":3.7}
```

目标订阅者应收到 `{"device":"a","temperature":32}`。改成温度 `30` 后再次发布，目标订阅者不会收到新消息。订阅原主题的客户端仍可收到两条完整消息。若要分摊处理，可让两个消费者都订阅 `$share/workers/local/hot`，每次转发只选中组内一个消费者。

试运行只使用输入的样例和草稿。它不会写库、发送 MQTT 消息、更新计数或模拟具体客户端的权限、队列与报文上限。MQTT 主题转发还需要原发布账户能发布到目标主题，且消费者对目标主题有订阅权限。

## 条件与字段

| 配置 | 行为 |
| --- | --- |
| 来源 | 普通 MQTT 过滤器，支持 `+` 和末级 `#`。不接受 `$share/` 前缀。首级通配符不匹配以 `$` 开头的主题 |
| MQTT 目标 | 不含通配符的具体主题。禁止与来源字面相同。通配符匹配到目标自身时跳过 |
| Webhook 目标 | 从 Broker 预先登记的名称中选择，来源必须位于允许的主题范围。与 MQTT 目标二选一 |
| 条件 | `op` 为空时 `path` 和 `operand` 均留空。`exists` 检查路径存在，包括值为 `null` 的情况，比较值留空 |
| 比较 | `eq` 和 `ne` 的比较值填写 JSON 标量，例如 `"online"`、`true`、`null` 或 `30`。`gt`、`gte`、`lt`、`lte` 仅比较数字。缺失条件字段按不匹配处理 |
| 路径 | 用点分隔对象字段或数组下标，`items.0.temp` 取首个元素的温度。最多 16 段、128 字节，不支持转义点号 |
| 映射 | 每个输出字段对应一个来源路径，最多 16 项。没有映射时保留原始字节。既无条件也无映射时允许任意二进制消息体 |
| 大小 | 单节点最多 16 条规则，包含已停用的规则。名称及输出字段名各 1 至 80 字节，比较值最多 256 字节，来源与目标各最多 512 字节。定义按 Protobuf 编码最多 4096 字节，试运行样例为最多 8192 字节的 UTF-8 文本 |

## 路由与失败处理

- 只处理新接收且未过期的 MQTT 客户端 PUBLISH。遗嘱、管理端写入保留消息、订阅时的保留重放、离线补发和规则输出均不触发下一轮。多条命中规则各产生一次动作，目标相同也分别处理。
- 输出沿用原始消息的发布者、QoS 和到期时间，按目标订阅协商实际 QoS。输出不设置 RETAIN，不复制来源报文的用户属性、内容类型、响应主题或关联数据。普通订阅、共享订阅和 No Local 沿用[现有路由](../crates/mqtt-router/src/messages.rs)。
- 如果某条规则没有目标发布权限、需要的 JSON 无法解析、映射缺字段或输出过大，只跳过该动作。已经入队的 MQTT 消息仍遵循原有会话规则。重新保存、停用或删除规则会取消旧版本尚未发送的 Webhook 任务及重试。
- 原消息与可执行的转发共用一次队列预留。任一目标无法入队时整次发布回滚，QoS 1/2 返回 `0x97`，QoS 0 断开连接。持久会话、原始保留消息和入站 QoS 2 状态在同一批次提交。已接收且等待 PUBREL 的 QoS 2 重传不会再次执行规则，跨进程重启也适用。QoS 1 仍可能重复。
- 列表中的转发计数表示成功提交到路由的动作次数，没有订阅者时也会计数。Webhook 的入队次数与 HTTP 送达次数分开统计。拦截表示目标发布权限不足或接收端配置已变更，错误表示处理消息内容失败，拒绝表示转发预留失败导致整批回滚。计数在重启或重新保存该规则后清零，启停保留计数。

## 权限与接口

规则管理默认关闭。`MOTEMQ_ALLOW_RULE_READ=1` 授予 `rule:read`，允许查看和试运行。`MOTEMQ_ALLOW_RULE_WRITE=1` 同时授予读权限和 `rule:write`，可修改节点上的数据流向，仅应向可信管理人员开放。关闭管理权限不会停用已有规则。管理服务与 Broker 通过本机 Unix 套接字通信。

[协议定义](../proto/motemq/admin/v1/monitor.proto)中的 `RuleService` 使用 POST，请求携带登录 Cookie 和 `X-MoteMQ-Console: 1`。JSON 路径为 `/api/admin/v1/RuleService/`，二进制 Protobuf 路径为 `/pb/admin/v1/RuleService/`，后接以下方法名。

| 方法 | 参数与结果 |
| --- | --- |
| `ListRules` | 提交 `{}`，读取规则、当前版本、计数和可选 Webhook 接收端 |
| `ListDeliveries` | 提交 `{}`，读取待处理任务和最近 100 条结束记录 |
| `TestRule` | 提交 `definition`、`topic`、`payload`。返回 `result`，匹配成功时返回 `payload`。请求体上限 32 KiB |
| `ChangeRule` | 新建时使用下方示例。修改时沿用原名并将 `expectedVersion` 换成读取的版本。`enable`、`disable`、`delete` 只提交动作、名称和版本。请求体上限 16 KiB |

```json
{
  "action": "save",
  "name": "温度告警",
  "expectedVersion": "new",
  "definition": {
    "enabled": true,
    "filter": "local/+/reading",
    "target": "local/hot",
    "path": "sensor.temp",
    "op": "gt",
    "operand": "30",
    "fields": {"device":"id","temperature":"sensor.temp"}
  }
}
```

参数非法返回 400，未登录返回 401，权限不足返回 403。重名或版本过期返回 409，重新读取后确认差异。达到规则数量上限返回 429。控制通道不可用时返回 503，恢复后先核对列表再重试。

## 验收

运行 `make test-rules` 验证[真实 MQTT 报文、管理权限、崩溃恢复和队列回滚](../tests/test_rules.py)，再由 Chrome 创建规则、试运行并通过 TLS 核对转发结果。`make test-compat` 使用 [MQTTX CLI 和 emqtt](mqtt-websocket.md#独立客户端兼容性验收) 各自发布消息，网页经 WSS 核对原消息和规则输出。
