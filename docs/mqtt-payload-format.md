# MQTT 5.0 载荷格式与内容类型

同一个 Broker 可以接收 JSON、文本和任意二进制数据。发送方用两个独立的可选属性描述载荷。MoteMQ 在 PUBLISH 和遗嘱中支持这两个属性，转发时保留原值和相对顺序。规则见 [OASIS MQTT 5.0 第 3.1.3.2.3、3.1.3.2.5、3.3.2.3.2 和 3.3.2.3.9 节](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)。

| 发送方设置 | 接收方可见的行为 |
| --- | --- |
| 省略 Payload Format Indicator | 载荷可为任意字节，下行也省略该字段 |
| Payload Format Indicator `0x01` 取值 0 | 载荷可为任意字节，下行保留显式的 0 |
| Payload Format Indicator `0x01` 取值 1 | MoteMQ 先检查载荷是否为有效 UTF-8。空载荷、U+0000 和开头的 BOM 均可保留 |
| Content Type `0x03` | MQTT 的 UTF-8 字符串，允许空串，禁止 U+0000。可以单独提供，常用值有 `application/json` 和 `application/octet-stream` |

发送 `application/json` 不会自动打开 UTF-8 检查。MoteMQ 不解析 JSON、不推断媒体类型，也不转换编码。接收端仍须按业务约定校验内容。

## 本机示例

启动 `make run-broker` 后，在安装了 `paho-mqtt==2.1.0` 的另一个终端运行 `python3 examples/request_response.py`。按提示输入本机开发账户的 MQTT 密码。[完整示例](../examples/request_response.py)用两个客户端发送 `text/plain` 请求和 `application/json` 回复，核对载荷格式、内容类型和关联数据后输出 `temperature = 21`。连接配置见[请求与响应](mqtt-request-response.md)。

下面的片段适用于已连接并已启动网络循环的 MQTT 5 客户端 `publisher`。让另一个客户端先订阅 `local/demo/+`，等待 SUBACK 后再发送。

```python
from paho.mqtt import client as mqtt

text = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
text.PayloadFormatIndicator = 1
text.ContentType = "application/json"
publisher.publish("local/demo/text", '{"value":"21℃"}'.encode("utf-8"),
                  qos=1, properties=text).wait_for_publish(timeout=5)

binary = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
binary.PayloadFormatIndicator = 0
binary.ContentType = "application/octet-stream"
publisher.publish("local/demo/raw", bytes([0, 255, 128]),
                  qos=1, properties=binary).wait_for_publish(timeout=5)
```

在订阅端查看 `message.properties.PayloadFormatIndicator` 和 `message.properties.ContentType`。第二条消息的 `message.payload` 应为三个原始字节 `00 FF 80`。属性可省略，通用客户端应使用 `getattr` 处理缺失值。

## 拒收与恢复

对于已授权的新发布，声明为文本而载荷并非有效 UTF-8 时，MoteMQ 按下表返回 `0x99`。不会投递、入队或覆盖现有保留值。

| 来源 | 处理 |
| --- | --- |
| QoS 0 | 发送 DISCONNECT 后断开连接 |
| QoS 1 | 返回 PUBACK，连接可继续使用 |
| QoS 2 | 返回 PUBREC，释放报文编号，不进入 PUBREL 阶段 |
| 遗嘱 | 返回 CONNACK，拒绝建立该连接，不登记遗嘱 |

每个属性最多出现一次。重复属性或格式指示符超出 0、1 的范围时，MoteMQ 返回 `0x82`。字段截断、内容类型包含空字符或无效 UTF-8、属性位置错误时返回 `0x81`。两项属性和各长度字段均计入 64 KiB 入站报文上限。

- 已接收的 QoS 2 消息再次使用同一报文编号重投时，沿用首次接收结果，不重复投递。下行包超限按[会话规则](mqtt-sessions.md)处理，不删减属性。
- 离线恢复、在途重投、共享订阅转交、保留回放和延迟遗嘱都保留这两个属性。主题别名复用不会继承上一条消息的格式。零字节保留消息仍会清除旧值。
- **升级前停机并备份整个 Fjall 数据目录。** 新版可读原有数据库。首次将带任一新属性的消息正文、保留值或遗嘱写入数据库时，同批次写入 `payload-format` 标记。即使之后清空队列，旧版仍会拒绝打开该库。若需回退，请保留当前数据，在独立目录恢复升级前的备份，并核对之后的收发记录。

使用 `make test-payload-format` 运行[真实报文和重启测试](../tests/test_payload_format.py)。运行 `python3 tests/paho_recovery.py -v` 检查 TCP、双向 TLS、WS 和双向认证 WSS，运行 `make test-browser` 检查浏览器原生 WS、WSS。
