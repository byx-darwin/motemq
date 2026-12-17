# MQTT 5.0 订阅标识符

一个客户端同时订阅房间数据、整层告警和所有设备状态时，可以给每条订阅分配一个数值。客户端收到消息后，按返回的标识符分派给处理函数，无需重新匹配主题。标识符由订阅端选择，只在对应客户端的订阅中有意义。

## 示例

用同一个 MQTT 5 客户端发起下列三次 SUBSCRIBE，再用另一条连接向 `local/room/data` 发布。

| 订阅过滤器 | Subscription Identifier | 收到的结果 |
| --- | --- | --- |
| `local/+/data` | 128 | 与下一条普通订阅合并投递，标识符为 7 和 128 |
| `local/#` | 7 | 同一份普通消息 |
| `$share/workers/local/#` | 30 | 仅当该客户端被选中时额外收到一份，只有标识符 30 |

用 Paho Python 2.1.0 时，`client` 应为已连接且有订阅权限的 MQTT 5 客户端。在发布测试消息前等三次 SUBACK 都成功。

```python
from paho.mqtt import client as mqtt

def on_message(client, userdata, message):
    ids = getattr(message.properties, "SubscriptionIdentifier", [])
    print(message.topic, ids, message.payload)

client.on_message = on_message
for key, number in [("local/+/data", 128), ("local/#", 7), ("$share/workers/local/#", 30)]:
    properties = mqtt.Properties(mqtt.PacketTypes.SUBSCRIBE)
    properties.SubscriptionIdentifier = number
    client.subscribe(key, qos=1, properties=properties)
```

## 收发规则

- CONNACK 声明 `Subscription Identifier Available = 1`。控制台「节点信息」和 `motemqctl status` 的 `subscriptionIdentifiersAvailable` 也显示该能力。
- 每份 SUBSCRIBE 最多带一个 `0x0B` 属性，取值为 1 至 268435455，采用 1 至 4 字节的变长整数编码。一次订阅多个过滤器时，所有获准的过滤器共用该值。需要不同值时分开发送。
- 普通订阅只合并实际命中的过滤器，遵循 No Local 和主题授权。没有标识符的过滤器不增加属性。若多个过滤器用了相同的标识符，结果中会重复出现该值。MoteMQ 按数值升序输出，客户端应允许顺序变化。
- 共享组独立投递。发生任务转交时使用新接收者的标识符，新接收者未设置时省略。回放保留消息时仅使用触发回放的订阅标识符。
- 同一过滤器重新订阅可替换标识符，省略属性则清除标识符。退订和 Clean Start 清除相应订阅。标识符不作为发布权限、消息去重或业务任务编号使用。

规范依据见 [OASIS MQTT 5.0 第 2.2.2、3.2.2.3.12、3.3.4、3.8.2.1.2 及 3.8.3.1 节](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)。零值、重复声明或客户端向 Broker 发布时携带订阅标识符会触发 `0x82`。截断、过长或非最短的变长整数编码触发 `0x81`。SUBSCRIBE 可同时附带[用户属性](mqtt-user-properties.md)，它们只作用于本次订阅请求。

## 恢复与升级

MoteMQ 将订阅标识符保存在会话中，并在消息入队时记录本次投递的标识符。QoS 1/2 的 PUBLISH 重投沿用原标识符，重订阅后的新消息使用新值。QoS 2 到达 PUBREL 阶段后仅恢复握手。与此不同，[主题别名](mqtt-topic-alias.md)在每次连接时重新建立。

共享组选择接收人、绑定主题别名及重连时的报文大小检查都计入标识符。客户端需要给完整主题、标识符和其他属性预留空间。如果在途报文超出新协商的上限，Broker 返回 CONNACK `0x95` 并保留会话。提高 Maximum Packet Size 后可以重试。

**升级前请停机并备份整个数据目录。** 新版能读取原 Fjall 会话，旧订阅默认没有标识符。首次持久化带标识符的订阅或排队消息时，Broker 在同一批次写入兼容性标记。仅使用临时会话不会触发此标记。旧版无法打开已标记的数据库，退订也不会清除标记。需要回退时应先保存当前数据，再在独立目录恢复升级前的备份，核对新增消息和确认记录。

## 验证

运行 `make test-subscription-ids` 可复验[真实连接与重启用例](../tests/test_subscription_ids.py)。`make test-browser` 使用 Chrome 验证 WS、WSS 下的主题别名与订阅标识符。安装 `paho-mqtt==2.1.0` 后，运行 `python3 tests/paho_recovery.py -v` 可复验 TCP、双向 TLS、WS 和双向认证 WSS 的互操作。
