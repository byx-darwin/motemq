# MQTT 客户端管理

在仓库根目录运行 `make dev`，登录后打开[客户端](http://127.0.0.1:18083/clients)。在这里可以查找当前 Broker 的在线连接和未过期的离线会话。点击 Client ID 查看连接参数、队列计数、遗嘱状态和订阅。页面默认每 5 秒刷新，也可以改成手动刷新。

客户端详情中点击「订阅管理」可按当前客户端 ID 查找[普通订阅和共享订阅](mqtt-subscriptions.md)。订阅维护和踢除操作分别授权。

## 找到目标会话

- 搜索框按 Client ID、MQTT 账户或在线连接的 IP 做区分大小写的子串匹配。关键词最多 128 字节。空关键词匹配全部。
- 在线和离线计数都按关键词统计。状态筛选只影响列表和分页总数。除慢订阅者外按 Client ID 升序排列，每页 20 条，页码超界时返回最近的有效页。翻页时会话可能已经变化。
- 在线详情显示客户端地址、监听端口、MQTT 协议版本、传输方式、认证方式和生效的心跳间隔。5.0 客户端还显示接收上限。离线会话只保留会话信息。有限期限的会话显示到期时间，永久保留的会话没有到期时间。
- 下行待发只统计未过期的未发送消息。在途包括已经发送的 QoS 1/2 消息和等待 PUBCOMP 的投递。上行另列等待 PUBREL 的数量。详情保留完整的共享订阅过滤器、QoS、订阅标识符及转发选项。接口不返回消息正文、遗嘱内容、口令或证书指纹。

## 慢订阅者

登录[客户端](http://127.0.0.1:18083/clients)，选择「慢订阅者」。具备 `monitor:read` 即可使用。点击 Client ID 查看接收上限和订阅，启用诊断权限后可从详情进入[日志追踪](mqtt-trace.md)核对后续报文。

| 触发原因 | 默认阈值 | 观察范围 |
| --- | --- | --- |
| 待发积压 | 至少 8 条 | 当前在线会话中仍有效、尚未尝试下发的 QoS 1/2 消息 |
| 确认超时 | 至少 5 秒 | 本次连接上，Broker 成功写出 PUBLISH 或 PUBREL 后，等待对应确认的最长时间 |

满足任一条件即列出，同一个客户端只算一次。两个原因的计数可能重叠。先按最长等待降序，再按待发数量降序，最后按 Client ID 升序。搜索和阈值筛选在分页前执行。每次刷新都会重新计算，恢复后从列表移出。离线会话仍可在「离线」中查询。

例如客户端声明的 Receive Maximum 为 1，订阅 QoS 1 后连续收到 10 次发布。若客户端迟迟没有确认第一条，Broker 会有 1 条在途、9 条待发。此时先看「接收上限」和「待发 / 在途」，再看「最长等待」的报文编号。若显示 `PUBACK · #1`，请在该连接上查找编号 1 的下行 PUBLISH 和客户端返回的 PUBACK。等待时间也包含网络传输和 Broker 处理耗时，不能据此直接判定应用的执行耗时。

- QoS 1 等待 PUBACK。QoS 2 先等待 PUBREC，成功写出 PUBREL 后重新计时，等待 PUBCOMP。重复 PUBREC 引起的 PUBREL 重发不会延长原计时。
- 计时使用单调时钟，只属于当前连接。断开时丢弃计时，持久会话的在途报文按原有规则保留。续接时，实际重发后才开始新计时。接收窗口较小时，未重发的历史在途报文可能尚无等待时间。
- 监控不采集正文，不统计 QoS 0 瞬时缓冲、上行握手或应用业务回执。阈值只作用于本页查询，离开页面后恢复默认。修改筛选值不会踢除客户端或触发重投。
- [共享订阅](mqtt-shared.md#慢消费者恢复)独立判断接收窗口和确认时间。如果某个成员窗口已满，或确认已经等了 5 秒，其他有余量的成员优先接收新的 QoS 1/2 任务。原成员完成确认后可恢复轮询。普通订阅仍为每个目标保留一份投递。

## 断开一条连接

本机开发版只有一个控制台账户。默认权限 `monitor:read` 允许查询。确有需要时，用 `MOTEMQ_ALLOW_CLIENT_KICK=1 make dev` 启动，或单独用 `MOTEMQ_ALLOW_CLIENT_KICK=1 make run-server` 启动管理进程。重新登录后才有 `client:kick`。移除该变量或设为 `0` 并重启管理进程即可关闭。当前开关适用于本机管理员，完整角色管理另行接入。

1. 打开目标详情，核对 Client ID、账户、来源地址、会话期限及遗嘱。点击「踢除连接」，阅读影响后再确认。
2. 每次成功接入都会生成随机连接编号。Broker 在同一把锁下比对 Client ID 和连接编号并请求断开。确认期间发生重连、目标已离线或已请求断开时，旧请求失效。重新打开详情可查看最新连接。
3. 界面显示「已请求踢除」表示 Broker 已接受请求。请刷新核对最终状态。设备仍可自动重连。若要持续禁止该 ID 接入，请使用[黑名单](mqtt-auth.md)。超时后先查询当前状态，避免误断新连接。

[MQTT 3.1.1](mqtt-311.md) 连接被踢除时直接关闭。对 MQTT 5.0，连接正常可写且报文上限允许时，Broker 发送 MQTT 5 DISCONNECT，原因码为 `0x98`（Administrative action），然后关闭连接。已登记的遗嘱可能按照原延迟和会话期限发布，详情见 [MQTT 5.0 第 3.14.2.1、3.1.2.5 节](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)和[遗嘱处理](mqtt-messages.md)。

会话期限为零时清除临时会话。持久会话继续遵循[原恢复规则](mqtt-sessions.md)，保留订阅和未完成的投递。例如一个[共享订阅](mqtt-shared.md)消费者收到 QoS 1 任务但还没确认，踢除临时会话后，同组其他合格成员可以接手。踢除持久会话后，任务仍归原会话，续接时按原报文编号重投。

## 本机命令行

在 macOS 或 Linux 上，Broker、管理进程和 CLI 应由同一系统用户运行，使用同一个 `MOTEMQ_DATA_DIR`，默认是仓库下的 `.local/broker`。控制套接字 `auth.sock` 权限为 0600，双方核对系统用户。命令行使用该系统身份，可以独立执行踢除。控制台开关只控制管理服务的授权。只读状态端口不提供这些操作。

```sh
target/debug/motemqctl clients list
target/debug/motemqctl clients list online worker 1
target/debug/motemqctl clients list offline
target/debug/motemqctl clients list slow
target/debug/motemqctl clients get worker-a
```

先核对详情，明确需要断开时，将 `client.connection.connectionId` 的值替换到下面的命令中。编号只对这次连接有效。

```sh
target/debug/motemqctl clients kick worker-a '<连接编号>'
```

## 管理接口

[接口契约](../proto/motemq/admin/v1/monitor.proto)支持 JSON 和 Protobuf。分别向 `/api/admin/v1/ClientService/` 和 `/pb/admin/v1/ClientService/` 追加方法名。均为 POST，请携带有效的控制台会话 Cookie、`X-MoteMQ-Console: 1` 和对应的 `application/json` 或 `application/x-protobuf`。浏览器请求须同源。

| 方法 | JSON 请求示例 | 返回内容 |
| --- | --- | --- |
| `ListClients` | `{"status":"online","query":"worker","page":1}` | 会话列表、在线和离线数量、筛选总数及分页。空对象查询全部首页 |
| `ListClients` | `{"status":"slow","query":"worker","queueThreshold":8,"ackTimeoutMs":5000,"page":1}` | 使用本次查询阈值返回慢订阅者及各类计数 |
| `GetClient` | `{"clientId":"worker-a"}` | 单个会话和订阅列表 |
| `KickClient` | `{"clientId":"worker-a","connectionId":"<当前连接的32位十六进制编号>"}` | `requested` 为真表示已通知连接任务 |

`queueThreshold` 支持 1 至 32 条，`ackTimeoutMs` 支持 100 至 3600000 毫秒。省略时使用默认值。列表返回实际阈值和符合搜索条件的 `slow`、`backlogged`、`overdue` 数量，分别表示慢订阅者、待发积压、确认超时。列表和详情中的可选字段 `oldestAck` 包含 `packetId`、`expected` 及 `elapsedMs`。JSON 将 64 位毫秒数编码为十进制字符串。

无效参数返回 400，未登录返回 401，缺少权限或请求来源不符合要求返回 403。详情不存在返回 404，踢除目标已变化返回 409，控制通道不可用或超时返回 503。Broker 进程日志记录目标 Client ID 和是否受理踢除，当前没有持久化的管理员审计记录。

## 本地验证

`make test-slow-subscribers` 运行[慢订阅者测试](../tests/test_slow_subscribers.py)和 Chrome 控制台联调，覆盖延迟确认、正常消费者并行收发、过期、重启、筛选与恢复。

`make test-clients` 运行[真实连接和管理接口测试](../tests/test_clients.py)，覆盖权限、分页、过期、踢除、遗嘱、共享任务和强制重启恢复。`make test-browser` 验证查询、窄屏详情、只读操作、取消、确认期间重连及实际断开。
