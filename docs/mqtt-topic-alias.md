# MQTT 5.0 主题别名

温度传感器持续向 `local/sensors/room-01/temperature` 上报时，可以先发送一次完整主题和别名，之后只带别名。订阅规则和权限仍使用完整主题。TCP、TLS、WS 和 WSS 共用这套逻辑。

## 两个方向分别协商

| 消息方向 | 谁声明接收能力 | MoteMQ 的行为 |
| --- | --- | --- |
| 客户端 → Broker | Broker 在 CONNACK 中返回 Topic Alias Maximum | 默认 32。客户端应读取实际返回值，范围为 1 到该值 |
| Broker → 客户端 | 客户端在 CONNECT 中提供 Topic Alias Maximum | 缺省或 0 时始终发送完整主题。正值时使用客户端上限与 32 的较小值 |

两个方向独立，同一编号可以指向不同主题。别名仅属于一条网络连接。即使重连时收到 `Session Present = 1`，双方也要重新建立映射。协议依据见 [OASIS MQTT 5.0 第 3.1.2、3.2.2、3.3.2 和 3.3.4 节](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)。

控制台「节点信息」和 `motemqctl status` 的 `topicAliasMaximum` 显示节点的上行能力。普通密码登录使用显式 Client ID 且未配置服务端心跳时，带上限的成功 CONNACK 为 24 字节。此时若客户端的 Maximum Packet Size 为 21 至 23 字节，Broker 会省略这项属性，该连接禁止使用上行别名。自动分配 ID 额外占 26 字节，配置 Server Keep Alive 额外占 3 字节，[SCRAM 增强认证](mqtt-enhanced-auth.md)额外占 65 字节，详见[报文大小对照表](mqtt-keep-alive.md)。下行仍按 CONNECT 协商。

## 设备上报示例

确认 CONNACK 允许使用别名 7 后，在同一连接发送以下 PUBLISH。空主题字段仍需写入两个值为 0 的长度字节。

| 次序 | Topic Name | Topic Alias | 实际含义 |
| --- | --- | --- | --- |
| 1 | `local/sensors/room-01/temperature` | 7 | 1 号房间温度 |
| 2 | 空 | 7 | 1 号房间温度 |
| 3 | `local/sensors/room-02/temperature` | 7 | 2 号房间温度 |
| 4 | 空 | 7 | 2 号房间温度 |

用相同的 2 字节载荷、QoS 1、无其他属性测得，发送 33 字节主题时普通 PUBLISH 为 42 字节，首次绑定为 45 字节，复用后为 12 字节。这里仅计算 MQTT 报文。载荷长度、剩余长度编码和外层传输会影响实际流量。

## 下行策略和恢复

- Broker 对超过 3 字节的主题按需分配编号。用完后优先替换最久没有使用的编号。首次绑定或替换时发送完整主题，后续复用才省略主题。短主题或只发布一次的主题可能没有收益。
- 建立映射会多出 3 字节属性，并可能改变剩余长度的编码宽度。如果超出接收方报文上限，优先使用不带别名的完整主题。仅在写出成功后更新映射。共享订阅选人和持久会话重连预检都按完整主题计算，避免依赖先前的映射。
- 若一条未确认消息只有省略主题名才能放进原报文上限，重连后可能无法立即重投。Broker 返回 CONNACK `0x95` 并保留原会话。客户端应增大 Maximum Packet Size，使用原 Client ID 和 `Clean Start = 0` 续接。建议在首次连接时为完整主题和最大载荷留出空间。
- 每次上行先解析别名，再按完整主题检查发布权限。有效改绑后即使发布被拒绝，也不能沿用旧主题。路由、共享订阅、保留消息、离线消息和在途重投均使用完整主题。Fjall 无需迁移。
- 非法编号 0 或超过协商上限时断开连接并返回 `0x94`。空主题缺少有效映射或同一包重复别名属性时返回 `0x82`。属性值截断时返回 `0x81`。

## 验证

- `make test-alias` 用真实 TCP 连接检查编解码、双向隔离、改绑、撤权、轮换、报文大小、共享消费、QoS 0/1/2 和进程重启。
- `make test-browser` 在 Chrome 通过 WS 和 WSS 验证上行与下行使用不同编号，检查控制台显示的上限。
- 可选安装 `paho-mqtt==2.1.0` 后运行 `python3 tests/paho_recovery.py -v`，验证 Paho 客户端通过 TCP、双向 TLS、WS 和双向认证 WSS 发布别名消息，未声明别名能力的订阅端收到完整主题。

实现见[协议编解码](../crates/mqtt-protocol/src/lib.rs)、[连接内映射](../apps/broker/src/aliases.rs)和[连接收发](../apps/broker/src/session.rs)。
