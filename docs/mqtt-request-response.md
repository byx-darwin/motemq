# MQTT 5.0 请求与响应

客户端可以向设备发出多条请求，再按关联数据匹配乱序返回的结果。Broker 转发两次独立的 PUBLISH。请求的 PUBACK 只确认 MQTT 层已接收消息，设备执行结果由设备另行发布。交互方式见 [OASIS MQTT 5.0 第 4.10 节](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)。

## 本机体验

运行 `make run-broker`，在另一个终端进入项目根目录。使用安装了 `paho-mqtt==2.1.0` 的 Python 环境执行以下命令。

```sh
python3 examples/request_response.py
```

按提示输入本机 `.local/dev.json` 中的 `MOTEMQ_MQTT_PASSWORD`。示例也可读取同名环境变量。默认连接 `127.0.0.1:1883`，设置了自定义 TCP 端口时，两个终端使用相同的 `MOTEMQ_MQTT_PORT`。示例仅用于本机明文 TCP，使用随机 Client ID 和临时主题，模拟设备的预期输出为 `temperature = 21`。

[完整 Python 示例](../examples/request_response.py)在同一进程里建立两个 MQTT 5 连接，按以下步骤完成一次读取。

1. 请求方订阅 `local/demo/<本次编号>/result`，设备订阅 `local/demo/<本次编号>/read`，双方等待 SUBACK 成功。
2. 请求方向 `read` 发布 `text/plain` 文本 `temperature`。把完整的结果主题放在 `ResponseTopic` 中，给 `CorrelationData` 赋一个随机的 16 字节值，请求的消息有效期为 5 秒。
3. 设备检查回复地址是否在允许范围内，再向该地址发布 `application/json` 消息 `{"temperature": 21}`。请求和回复都使用[UTF-8 文本标记](mqtt-payload-format.md)。原样带回关联数据，省略响应主题以免形成循环。
4. 请求方核对实际主题和关联数据。示例各等待最多 5 秒。多请求并行时，应用应按关联数据查找未完成的请求，处理超时、重复和迟到的回复。

## 属性与边界

| 字段 | MoteMQ 的处理 |
| --- | --- |
| Response Topic `0x08` | 最多一次。值为非空 UTF-8 主题名，单机版上限 512 字节，不允许通配符 `+`、`#` 或空字符 |
| Correlation Data `0x09` | 最多一次。原样保留二进制数据，包括零字节和非 UTF-8 数据。长度为零与省略该字段有区别 |
| Request Response Information `0x19` | CONNECT 中可省略或出现一次，值为 0 或 1。当前 Broker 不分配回复地址，CONNACK 省略可选的 Response Information，客户端自行选定并订阅回复主题 |

前两项可分别出现在 PUBLISH 和遗嘱属性中，可与重复的[用户属性](mqtt-user-properties.md)共存。Broker 对所有接收者保留其原值与相对顺序。主题别名只指代当前连接上的发布主题，复用别名不会带上上次的请求属性。字段规则见 [MQTT 5.0 第 3.1.3.2、3.3.2.3 节](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)。

整包入站上限为 64 KiB，报文长度包含上述字段。属性截断、无效 UTF-8、空字符或属性位置错误会触发 `0x81`，重复响应主题或关联数据会触发 `0x82`，空主题、通配符或主题超长会触发 `0x90`。下行包超限时按[会话与交付规则](mqtt-sessions.md)处理，Broker 不会截断关联数据。重连时已在途消息超过新的接收上限，返回 CONNACK `0x95`，客户端可调高上限后重试。

## 权限与可靠性

- 请求方需要请求主题的发布权和回复主题的订阅权。设备需要请求主题的订阅权和回复主题的发布权。响应主题由发送方提供，不会授予任何新权限。设备应校验允许的回复地址，给每个请求方限定可收取结果的主题范围。详见 [MQTT 授权](mqtt-auth.md)。
- 关联数据会被转发并可能落盘，请勿放入凭据。对有副作用的操作，应用需保存业务编号、执行结果并做幂等处理。Broker 不会追踪业务超时，也不会代设备答复。
- 普通订阅的多个接收者可能分别回复。同一[共享订阅](mqtt-shared.md)选中一名消费者，任务转交时保留原请求字段，订阅标识符按新接收者生成。共享消费者也需处理重投。
- 设备命令通常应关闭 RETAIN，并设置合理的消息有效期，避免后来订阅的设备处理旧命令。保留消息回放、延迟遗嘱和持久会话的 QoS 1/2 排队与重投都会保留这两个字段。QoS 0 消息不会加入离线队列。

## 升级与验证

**升级前停机并备份整个数据目录。** 新版可读取旧 Fjall 数据。首次持久化包含任一新字段的消息正文、保留值或遗嘱时，同一写入批次会加入 `request-response` 兼容性标记。此后旧版拒绝打开该库，即使相关消息已被确认或删除。仅通过临时会话转发非保留消息不会写入该标记。需要回退时，先保存现有目录，在另一目录恢复升级前备份，核对备份之后的消息和确认记录。

- `make test-request-response` 运行[真实 TCP 与重启专项测试](../tests/test_request_response.py)，涵盖倒序回复、权限收回、别名复用、共享转交、异常报文与重投。
- `python3 tests/paho_recovery.py -v` 使用 Paho 验证 TCP、双向 TLS、WS 和双向认证 WSS。
- `make test-browser` 验证浏览器原生 WebSocket 经 WS、WSS 收发请求属性。
