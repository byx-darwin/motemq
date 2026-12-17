# 保留消息与遗嘱消息

单节点 Broker 支持在 TCP、TLS、双向 TLS 上使用 MQTT 5.0 的 QoS 0/1/2 保留消息与遗嘱。语义参照 [OASIS MQTT 5.0 规范](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) 的 3.1.2、3.1.3、3.3.1、3.8.3 和 3.14 节。

控制台与 `motemqctl retained` 可按主题核对保留值。管理员也可按版本覆盖或清除，操作会投递给匹配的订阅者。参见[保留消息管理与正文解析](mqtt-retained.md)。

## 用设备状态验证

启动 `make run-broker`。按[本机接入说明](../README.md)准备两个测试客户端，使用不同的 Client ID。下面用 `local/sensor/status` 演示，使用其他账户时请先配置[发布和订阅权限](mqtt-auth.md)。

1. 设备连接前配置遗嘱，主题为 `local/sensor/status`，内容为 `offline`，QoS 1，开启 RETAIN。将会话期限设为 60 秒，遗嘱延迟设为 5 秒。
2. 设备连接成功后，向同一主题发布保留消息 `online`。另一客户端现在订阅 `local/+/status`，应立即收到 `online`，RETAIN 为 1。
3. 直接终止设备连接进程，避免客户端库自动发送正常断开报文。约 5 秒后，已有订阅者收到 `offline`，默认 RETAIN 为 0。此时新订阅者收到保留的 `offline`，RETAIN 为 1。
4. 再次上线并发布 `online`。异常断线后在 5 秒内用相同账户、相同 Client ID 和 `Clean Start = 0` 恢复会话，旧遗嘱应取消。
5. 计划内下线时，由设备主动发布保留的 `offline` 再正常断开。只发送正常 DISCONNECT 会取消遗嘱，之前保留的 `online` 仍然存在。要彻底移除状态，向该主题发布 RETAIN 为 1 的零字节消息。

`make status` 和控制台节点页显示两项实时数据。`retainedMessages` 统计尚未过期的保留主题数。`pendingWills` 统计断开后仍在等待发布或重试的遗嘱，不计仍在线的设备。状态接口不返回主题、正文或证书指纹。

[载荷格式与内容类型](mqtt-payload-format.md)、[用户属性](mqtt-user-properties.md)和[响应主题与关联数据](mqtt-request-response.md)随保留消息和遗嘱一起保存。遗嘱从 Will Properties 读取这些字段，CONNECT 自身的用户属性不会转发。

## 保留消息

- 每个具体主题保存最后一次成功的保留发布。普通发布不会改写保留值。零字节保留发布会清除旧值，并向当前匹配订阅转发空消息。发布被拒绝时原值不变。
- 新建普通订阅按订阅 QoS 和原发布 QoS 中的较低值回放。Retain Handling 为 0 时每次订阅都回放，为 1 时仅新增过滤器回放，为 2 时不回放。Retain As Published 控制实时转发是否沿用原 RETAIN 标志。No Local 按发布方 Client ID 过滤自己的消息。[共享订阅](mqtt-shared.md)不回放历史保留消息，也不允许设置 No Local。
- 回放同时检查订阅过滤器和每个具体主题的 ACL。消息期限包含停机时间。有效期为 0 的新保留消息会移除旧值。QoS 1/2 回放与普通投递遵循相同的接收窗口、确认和[重投规则](mqtt-sessions.md)。

## 遗嘱

| 条件 | 结果 |
| --- | --- |
| CONNECT 携带遗嘱 | 检查账户、证书要求、Client ID 和遗嘱主题发布权限。通过后将遗嘱写入 Fjall，再发成功 CONNACK |
| 正常 DISCONNECT，原因码省略或为 0 | 取消遗嘱，之后重启也不会发布 |
| 连接异常中断、心跳超时、DISCONNECT 0x04 | 延迟从断线时起算，遗嘱延迟和会话剩余期限中较短的一个决定发布时间。会话期限为 0 时立即触发 |
| 到期前续接会话 | 成功续接取消旧遗嘱，新连接按自己的 CONNECT 设置遗嘱。认证失败不会取消旧遗嘱 |
| 新连接使用 Clean Start | 结束旧会话，触发其未发布的遗嘱。正在连接的重复 Client ID 仍按单机策略拒绝 |
| 停用账户、封禁 Client ID、移除所用证书或撤回遗嘱主题发布权 | 取消受影响的遗嘱。重新授权不会恢复已取消的遗嘱。发布前再次核对授权 |
| Broker 异常退出 | 按最近一次落盘时钟估算在线连接断开时间，已断开的遗嘱沿用原期限。重启时先处理已到期遗嘱，再接受连接 |

遗嘱声明为文本时，Broker 在建立会话前校验 UTF-8。校验失败返回 CONNACK `0x99`，不登记遗嘱。除上述消息属性外，还支持 Will Delay Interval 和 Message Expiry Interval，后者从实际发布开始计算。使用其他遗嘱属性时，连接会被拒绝。遗嘱同样可以保留，零字节保留遗嘱可以清除旧值。定时检查间隔为 250 毫秒，调度、磁盘延迟和系统时钟调整会影响触发时间。

## 容量与升级

保留主题最多 1024 个。遗嘱有独立名额，默认最多 1024 份，[并发连接上限](mqtt-capacity.md)高于 1024 时遗嘱名额同步增加。每会话待发送通道容量为 32，未完成 QoS 1/2 队列上限也为 32。单个过滤器的保留回放无法全部入队时返回 SUBACK `0x97`，该过滤器保持原状。可缩小订阅范围，或使用 Retain Handling 2 只接收后续发布。

[路由](../crates/mqtt-router/src/messages.rs)把保留值更新、持久会话入队及已发布遗嘱的删除放入同一个 Fjall 批次。容量不足时，QoS 1 发布收到 PUBACK `0x97`，[QoS 2](mqtt-qos2.md) 发布收到 PUBREC `0x97`。[遗嘱](../crates/mqtt-router/src/wills.rs)在容量不足时保留并定期重试。同一 ID 的新连接若需要先发布旧遗嘱、但仍受容量限制，会收到 CONNACK `0x89`。目标端需先消费队列或等待会话过期。QoS 0 的在线网络投递仍可能丢失。

**升级前先停机备份完整数据目录。** 新版可打开已有 Fjall 会话库。首次持久化保留值、遗嘱或带 Retain As Published 的订阅时会写入功能标记，旧版无法安全解释这些数据，会拒绝打开。清空消息也不会移除标记。回退需在独立目录恢复升级前备份，注意备份后的消息和授权变更不会自动回迁。

运行 `make test-messages` 可复验[真实报文与重启测试](../tests/test_messages.py)。使用装有 `paho-mqtt==2.1.0` 的 Python 执行 `python3 tests/paho_recovery.py -v`，可以在本机 TCP 和双向 TLS 下验证客户端互操作。测试会使用临时数据库和测试凭据。
