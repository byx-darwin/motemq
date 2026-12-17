# MQTT 5.0 用户属性

设备可以在 PUBLISH 中附带请求编号、业务类型等信息，保留原有载荷格式。每个用户属性由一对 UTF-8 字符串组成。键可以重复，名称和值可以为空。请按有序列表处理，以便保留重复项。详见 [OASIS MQTT 5.0 第 3.1.3.2.8 和 3.3.2.3.7 节](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)。

## Paho Python 示例

使用 `paho-mqtt==2.1.0` 和两个已连接到 MoteMQ 的 MQTT 5 客户端。假设发布端 `publisher` 和订阅端 `subscriber` 已启动网络循环，使用不同 Client ID，且都拥有相应的主题权限。示例使用自动确认。

```python
import queue
from paho.mqtt import client as mqtt

grants = queue.Queue()
inbox = queue.Queue()
subscriber.on_subscribe = lambda c, u, mid, reasons, props: grants.put(reasons[0].value)
subscriber.on_message = lambda c, u, msg: inbox.put(msg)
subscriber.subscribe("local/+/data", qos=1)
granted = grants.get(timeout=5)
if granted != 1:
    raise RuntimeError(f"SUBACK {granted}")

props = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
props.UserProperty = [
    ("device", "room-01"), ("request", "req-42"),
    ("tag", "温度"), ("tag", "℃"),
]
receipt = publisher.publish("local/room-01/data", b"21", qos=1, properties=props)
receipt.wait_for_publish(timeout=5)
message = inbox.get(timeout=5)
print(message.payload, message.properties.UserProperty)
```

订阅端收到载荷 `b'21'` 和原顺序的四对属性。用户属性来自客户端，Broker 仍按连接身份和真实主题校验权限。应用不要把 `device`、`username` 等自报字段当成已认证身份，也不要把密码或访问令牌放入会被转发和存储的属性。

## 转发与恢复

| 来源 | MoteMQ 的处理 |
| --- | --- |
| PUBLISH | 每份下行消息保留全部用户属性及其顺序。可与[响应主题及关联数据](mqtt-request-response.md)、消息期限、主题别名和订阅标识符同时使用 |
| 共享订阅 | 组内选人和任务转交时保留发布方的属性。订阅标识符取自接收者 |
| 遗嘱 | 用户属性只取自 Will Properties。支持延迟触发、进程重启和保留遗嘱 |
| 保留消息 | 回放时使用原消息属性。带属性的零字节载荷仍清除旧保留值 |
| QoS 1/2 | 离线和在途消息保留入队时的属性。QoS 2 重复 PUBLISH 不覆盖首次已接受的消息，进入 PUBREL 后只恢复握手 |
| CONNECT、[AUTH](mqtt-enhanced-auth.md)、SUBSCRIBE、UNSUBSCRIBE、DISCONNECT 和客户端确认报文 | 校验键值对后丢弃，不写入会话，不附到业务消息或回执中 |

入站报文总上限为 64 KiB。报文长度包含全部用户属性与变长长度字段。字段截断、无效 UTF-8、包含空字符 U+0000 或非最短变长编码会触发 `0x81`。

如果添加下行主题别名会超限，Broker 优先使用带完整主题的普通报文，同时保留全部用户属性。整包仍超限时沿用[会话和交付规则](mqtt-sessions.md)，普通订阅的首次发送可能被丢弃，共享组尝试其他可用成员。在途报文或已分配的共享任务无法满足重连时的新上限，Broker 返回 CONNACK `0x95` 并保留会话，客户端可提高 Maximum Packet Size 后重试。

## 存储与回退

**升级前停机并备份整个数据目录。** 新版可读取不含用户属性的旧 Fjall 数据。队列中的属性和载荷共用一份不可变消息正文，头部记录属性长度。重启时校验边界和键值对，防止把损坏的属性作为载荷发送。

首次将带用户属性的排队消息、保留值或遗嘱写入 Fjall 时，同一批次写入兼容性标记。此后旧版 Broker 会拒绝打开该库，删除消息不会清除标记。仅通过临时会话收发普通非保留消息不会触发此标记。需要回退时，先保存当前数据，在独立目录恢复升级前的备份，并核对之后的消息与确认记录。

## 本机验证

运行 `make test-user-properties` 可复验[真实报文和重启测试](../tests/test_user_properties.py)。运行 `make test-browser` 可在 Chrome 通过 WS、WSS 验证用户属性和别名。安装 Paho 后运行 `python3 tests/paho_recovery.py -v`，可验证 TCP、双向 TLS、WS、双向认证 WSS 的互操作。
