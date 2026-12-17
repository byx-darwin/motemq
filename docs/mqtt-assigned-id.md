# MQTT 5.0 自动分配客户端 ID

临时工具、浏览器页面和共享订阅消费者可以在 CONNECT 中发送长度为 0 的 Client ID。MoteMQ 在成功的 CONNACK 中返回一次 `Assigned Client Identifier`（`0x12`）。客户端仍需提供正常的登录凭据。协议规则见 [OASIS MQTT 5.0 第 3.1.3.1 和 3.2.2.3.7 节](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)。

**每次发送空 ID 都会新建会话。** 想接收离线消息，请保存首次返回的 ID，重连时显式发回该值。

| 使用场景 | Client ID | Clean Start | Session Expiry Interval | 成功结果 |
| --- | --- | --- | --- | --- |
| 临时连接 | 空字符串 | 1 | 0 | 分配新 ID，断开后清理 |
| 首次申请持久会话 | 空字符串 | 1 或 0 | 例如 600 秒 | 分配新 ID，Session Present 为 0 |
| 续接原会话 | 上次收到的 ID | 0 | 例如 600 秒 | 原会话有效时 Session Present 为 1，无需重新订阅 |
| 重置本人会话 | 原 ID | 1 | 由客户端指定 | 清除原订阅和离线消息，Session Present 为 0 |

使用显式 ID 连接时，CONNACK 不再附带分配属性。如果续接返回 Session Present 为 0，请重新订阅。客户端应在发起连接前设置消息回调，已排队的数据可能紧跟 CONNACK 到达。需要跨客户端进程重启续接时，应在本地持久保存返回值，按 Broker 和账户区分。

## 在本机运行

1. 在项目根目录运行 `make run-broker`。
2. 在安装了 `paho-mqtt==2.1.0` 的另一个终端运行 `python3 examples/assigned_id.py`。使用本机 `.local/dev.json` 中的 `MOTEMQ_MQTT_PASSWORD`，可按提示输入。示例默认使用回环地址的明文 TCP 端口 1883，也可读取 `MOTEMQ_MQTT_PORT`。
3. [示例程序](../examples/assigned_id.py)先申请 ID，订阅本次测试主题并断开。另一个临时客户端发送 QoS 1 消息。第一个客户端用原 ID 重连，无需再次订阅即可收到消息。

首行显示当次分配的 ID，随后应输出以下两行。

```text
Session Present = 1
Offline message = queued
```

示例首次设置 60 秒的会话期限，只在内存中保存 ID。为避免遗留测试会话，最后一次重连将期限设为 0。业务需要反复续接时，重连也要设置正数期限。

## 权限和持久化

- 当前单机版通过系统随机源生成 23 个 ASCII 字母和数字，使用小写字母和数字 2 至 7。各监听器共用同一套分配逻辑。生成时排除在线连接、离线会话、待发布遗嘱和已封禁的 ID。生成失败或连续 8 次冲突时返回 `0x89`。
- 会话归创建时的 MQTT 账户所有。其他账户不能通过已知 ID 恢复或重置该会话。相同账户仍在线时，重复使用相同 ID 的新连接会收到 `0x85`。显式指定已封禁 ID 时返回 `0x8A`。
- **封禁单个 ID 只限制这个 ID。** 仍然有效的账户可以申请其他 ID。要阻止该账户继续登录，请按[认证与授权说明](mqtt-auth.md)停用账户。请为需要隔离的客户端使用独立身份。
- 生成的 ID 与显式 ID 使用同一套 Fjall 会话格式。离线队列、在途重投、遗嘱、No Local 和共享订阅都使用实际分配的值。每次重连都用空 ID 且设置较长的期限，会积累无主的离线会话，占用[会话配额](mqtt-sessions.md)。

## 报文限制

下表为普通密码登录且未配置服务端心跳时返回完整 ID 的 CONNACK 整包预算。[SCRAM 增强认证](mqtt-enhanced-auth.md)的成功响应额外占 65 字节。配置[服务端心跳间隔](mqtt-keep-alive.md)后，最小成功响应需要 50 字节，同时返回上行别名上限需要 53 字节。客户端未设置 Maximum Packet Size 时使用正常响应。

| Maximum Packet Size | 单机版处理 |
| --- | --- |
| 至少 50 字节 | 返回完整 ID 和 Topic Alias Maximum |
| 47 至 49 字节 | 返回完整 ID，省略 Topic Alias Maximum，本连接不能向 Broker 发送主题别名 |
| 5 至 46 字节 | 返回 CONNACK `0x95`，不创建会话或登记遗嘱 |
| 小于 5 字节的正数 | 无法容纳失败响应，直接关闭连接 |

客户端必须编码 Client ID 的长度字段。空 ID 用两个零字节表示。显式 ID 上限仍为 128 个 UTF-8 字节。字段缺失、无效 UTF-8、空字符或由客户端发送仅限服务端的 `0x12` 属性时，返回 `0x81`。

## 复验

运行 `make test-assigned-id` 复验[真实连接与重启测试](../tests/test_assigned_id.py)，包括 32 个并发连接、WS 到 TCP 的会话恢复和跨账户拒绝。运行 `python3 tests/paho_recovery.py -v` 验证 TCP、双向 TLS、WS 和双向认证 WSS，运行 `make test-browser` 验证浏览器原生 WS 和 WSS。
