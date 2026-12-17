# MoteMQ

面向内部运维和客户私有化部署的 Rust MQTT 3.1.1 / 5.0 Broker 与管理控制台。当前提供本机单节点开发版。管理端沿用 WearBase 的工程结构，Broker 独立运行。控制台显示真实连接与收发指标。

| 想做什么 | 从这里开始 |
| --- | --- |
| 运行单机 Broker 和控制台 | [在本机启动](#在本机启动)。页面「集群概览」当前显示一个 Broker 的指标，管理服务重启时已有 MQTT 连接可继续收发。 |
| 熟悉工程或选择测试 | [工程架构与配置](docs/architecture.md)说明进程和授权边界，[变更验证清单](docs/agents/verification.md)按修改范围列出测试、依赖和副作用。 |
| 核对产品范围 | [产品说明](PRODUCT.md)区分当前功能和后续目标。[v0.10 原型](#评审入口)使用模拟数据，包含尚未接入服务端的页面。 |

## 在本机启动

使用 Rustup、Node.js 22 或更高版本、npm、Python 3.9+ 和 Make。浏览器测试另需本机 Chrome。Rust 版本由 [rust-toolchain.toml](rust-toolchain.toml) 指定。Broker 内嵌 [Fjall 3.1.13](https://docs.rs/fjall/3.1.13/fjall/)。首次构建需要可用的依赖源或本地缓存。Broker 的 TLS 依赖需要本机 C 编译工具链，TLS 测试用 `openssl` 生成临时证书。旧 RocksDB 导入工具另需 C++20、Clang 和 libclang。运行时无需独立数据库、WearBase 或云服务。

```sh
make dev
```

1. 打开 [MoteMQ 控制台](http://127.0.0.1:18083/)。当前使用本地单管理员账户 `admin`，默认只有监控读取权限。密码见首次启动生成的 `.local/dev.json` 中的 `MOTEMQ_ADMIN_PASSWORD`。文件仅供本机开发，禁止提交或分享。
2. 用两个 MQTT 5 客户端连接 `127.0.0.1:1883`。客户端 ID 可以分别留空让 Broker 分配，也可以填入两个不同的 ID。用户名均为 `local`，密码取自 `MOTEMQ_MQTT_PASSWORD`。打开 Clean Start，会话期限设为 0。一个订阅 `local/demo`，另一个向该主题发布，QoS 可选 0、1 或 2，关闭保留消息。
3. 在概览检查在线连接、当前订阅和累计收发。另开终端运行 `make status` 可独立查看同一份 Broker 指标。在启动终端按 Ctrl+C 停止两个进程。

## MQTT 3.1.1 与设备联调

同一端口可同时接入 MQTT 3.1.1 和 5.0。设备使用固定 ID 且关闭 Clean Session 时，订阅及未完成的 QoS 1/2 投递会保存在 Fjall。控制台「WebSocket 客户端」可切换协议，「客户端」详情显示实际连接版本。

默认只监听本机。可用 `MOTEMQ_DEVICE_BIND` 为指定私网 IPv4 单独增加设备端口，继承主端口的 TCP、TLS 或双向 TLS 配置。参见[设备账户与主题、局域网 TLS 和验收步骤](docs/mqtt-311.md)及[模拟设备示例](examples/device_311.py)。

## MQTT 客户端管理

登录后打开[客户端](http://127.0.0.1:18083/clients)，可按 Client ID、账户和 IP 查询在线连接及离线会话，查看订阅、队列和会话期限。默认只读。需要从控制台踢除连接时，用 `MOTEMQ_ALLOW_CLIENT_KICK=1 make dev` 启动。macOS 和 Linux 上也可运行 `target/debug/motemqctl clients list`。详见[客户端管理、权限与断开影响](docs/mqtt-clients.md)。

在「客户端」选择[慢订阅者](docs/mqtt-clients.md#慢订阅者)，默认列出待发达到 8 条或等待确认达到 5 秒的在线客户端。可调整筛选阈值，查看积压、最长等待时间、报文编号和正在等待的确认类型。也可运行 `target/debug/motemqctl clients list slow` 查询。

## MQTT 规则引擎

运行 `MOTEMQ_ALLOW_RULE_WRITE=1 make dev` 后，打开[规则引擎](http://127.0.0.1:18083/rules)，选择「新建规则」和「填入温度示例」。试运行后保存，可将 `local/+/reading` 中温度高于 30 的记录提取并转发到 `local/hot`。规则保存在 Fjall，默认关闭管理入口。详见[规则配置、权限和验收](docs/mqtt-rules.md)。

## MQTT Webhooks

在 Broker 中用 `MOTEMQ_WEBHOOKS` 登记接收端和允许的主题范围。管理服务启用 `MOTEMQ_ALLOW_RULE_READ=1` 后可在 [Webhooks](http://127.0.0.1:18083/webhooks) 查看投递状态，创建规则需启用 `MOTEMQ_ALLOW_RULE_WRITE=1`。后台通过 HTTP POST 发送消息，待处理任务保存在 Fjall。参见[本机接收器示例、私有 CA 配置、重试和去重](docs/mqtt-webhooks.md)。

## MQTT 告警中心

在[告警中心](http://127.0.0.1:18083/alarms)查看待发积压、确认超时、认证失败、认证限流、接入被拒和异常断开。Broker 独立采集，最近 200 条结束记录保存到本机 Fjall。详见[触发条件、恢复与排查流程](docs/mqtt-alarms.md)。

## MQTT 订阅管理

在[订阅管理](http://127.0.0.1:18083/subscriptions)按客户端 ID、主题过滤器原文、共享组和 QoS 查询。用 `MOTEMQ_ALLOW_SUBSCRIPTION_WRITE=1 make dev` 可为在线客户端添加订阅、修改 QoS，也可取消在线或离线会话的订阅。管理端和目标 MQTT 账户分别鉴权。详见[订阅管理、命令行及变更保护](docs/mqtt-subscriptions.md)。

## MQTT 加密连接

默认只开放本机开发用的明文 MQTT 端口。需要加密时按 [TLS 与双向证书接入指南](docs/mqtt-tls.md) 配置服务端证书和私钥。TLS 主监听器默认使用 8883，可选择单向或双向证书认证。双向 TLS 还会核对客户端证书指纹与 MQTT 账户的绑定，并校验账户密码或 SCRAM 证明。

## MQTT WebSocket 与 WSS

运行 `MOTEMQ_WS_PORT=8083 make dev` 同时启用 TCP 和 WS。浏览器客户端使用 `ws://127.0.0.1:8083/mqtt`，子协议为 `mqtt`。已配置 TLS 的环境可设置 `MOTEMQ_WSS_PORT=8084` 额外启用 WSS。各端口共用 MQTT 会话和路由，控制台「节点信息」列出实际接入地址。详见[四端口并行运行与浏览器接入](docs/mqtt-websocket.md)。

使用内置调试工具时，运行 `MOTEMQ_ALLOW_DIAGNOSTIC=1 MOTEMQ_WS_PORT=8083 make dev`。登录后打开[WebSocket 客户端](http://127.0.0.1:18083/websocket)，用独立的 MQTT 账户凭据订阅 `local/+`。再用 MQTTX 经 TCP 连接 `127.0.0.1:1883`，向 `local/demo` 发布。两端使用不同的客户端 ID，避免清除原有会话。详见[双向收发示例](docs/mqtt-websocket.md#与-mqttx-互发消息)。

## MQTT 日志追踪

启用 `MOTEMQ_ALLOW_DIAGNOSTIC=1` 后，登录控制台打开[日志追踪](http://127.0.0.1:18083/log-trace)。按客户端 ID 查看连接和鉴权，或用 `local/#` 观察共享订阅分发与 QoS 确认。任务仅保存在本机 Broker 内存中，15 分钟后到期，保留最近 100 条事件。详见[追踪示例及权限说明](docs/mqtt-trace.md)。

## MQTT 连接与消息限流

默认四种传输共享 256 个并发名额。可按需限制每秒 CONNECT、节点及账户每秒发布数、账户每分钟认证失败次数。运行 `MOTEMQ_LIMIT_ACCOUNT_PUBLISH_PER_SECOND=60 make dev` 可让同一账户的所有客户端共享发布额度。在「节点信息」或 `make status` 查看占用和拦截次数。详见[配置示例、超限原因码与恢复规则](docs/mqtt-rate-limits.md)。

## MQTT 服务端心跳间隔

默认使用客户端在 CONNECT 中指定的值。启动时运行 `MOTEMQ_SERVER_KEEP_ALIVE=60 make dev`，各端口上的 MQTT 5.0 连接都会协商为 60 秒，连续 90 秒没有收到完整 MQTT 控制报文的连接会被关闭。设置为 0 可关闭 MQTT 5.0 心跳超时检查。MQTT 3.1.1 始终按客户端的值执行。详见[客户端兼容性、运行示例和报文限制](docs/mqtt-keep-alive.md)。

## MQTT 自动分配客户端 ID

MQTT 5.0 客户端发送空 Client ID 后，在 CONNACK 中读取 `Assigned Client Identifier`。需要[恢复会话](docs/mqtt-sessions.md)时，首次连接应设置正数会话期限，重连时带上已保存的 ID 和 `Clean Start = 0`。再次发送空 ID 会创建另一个会话。详见[运行示例、权限和报文上限](docs/mqtt-assigned-id.md)。

## MQTT 认证与授权

控制台的访问控制默认关闭。以 `MOTEMQ_ALLOW_MQTT_AUTH_READ=1 make dev` 启动可查看[客户端认证](http://127.0.0.1:18083/authentication)、[客户端授权](http://127.0.0.1:18083/authorization)和[黑名单](http://127.0.0.1:18083/banned-clients)。用 `MOTEMQ_ALLOW_MQTT_AUTH_WRITE=1 make dev` 开启本节点全部 MQTT 账户、主题规则和 Client ID 黑名单的读写权限。重置密码、停用和封禁会断开受影响的连接。详见[操作步骤及版本冲突处理](docs/mqtt-auth.md#控制台操作)。

启动 Broker 后，可在同一台机器上运行 `target/debug/motemqctl auth list` 查看本机策略。新建身份默认没有主题权限。独立发布、订阅账户及黑名单的用法见 [MQTT 认证与授权说明](docs/mqtt-auth.md)。首次修改策略前请备份旧版 Fjall 数据，修改后旧 Broker 会拒绝打开新格式。

[MQTT 5 增强认证](docs/mqtt-enhanced-auth.md)支持 SCRAM-SHA-256 登录与在线重新认证。通过 `target/debug/motemqctl auth add station --scram` 创建专用账户。首次启用前请停机备份数据目录，策略将升级到格式 3。原有账户继续使用原认证方式。

## MQTT 保留消息与遗嘱

打开[保留消息](http://127.0.0.1:18083/retained)，可按主题查询来源、QoS、大小、发布时间和到期时间。默认只展示元数据。启动管理服务时设置 `MOTEMQ_ALLOW_RETAINED_READ=1` 可在浏览器解析 UTF-8、JSON、HEX、Base64 和 Protobuf。独立的 `MOTEMQ_ALLOW_RETAINED_WRITE=1` 允许对全部主题发布、覆盖和删除，操作会触发实际 MQTT 投递。详见[管理权限、版本保护与命令行示例](docs/mqtt-retained.md)。

设备可以向同一主题发布保留的在线状态，同时设置断线遗嘱。新加入的普通订阅者可以读取最近状态。遗嘱支持延迟发布和重连取消。首次使用前请先备份旧版 Fjall 数据。详见[设备状态示例、容量与升级说明](docs/mqtt-messages.md)。

## MQTT QoS 2

发布和订阅均可选择 QoS 2。接收端按会话和报文编号去重，持久会话可在重启后从上次确认阶段继续。首次持久化 QoS 2 状态前请备份旧版数据库，详见[双向握手、流控与升级说明](docs/mqtt-qos2.md)。

## MQTT 共享订阅

让多个消费者用不同的 Client ID 订阅 `$share/workers/local/jobs/+`，发布端向 `local/jobs/new` 发送消息。Broker 每次选择同组的一个消费者，其他组和普通订阅各自独立接收。控制台的「节点信息」可查看组数和在线消费者数。首次持久化共享订阅前请备份旧版数据库。详见[三消费者示例和断线处理](docs/mqtt-shared.md)。

## MQTT 载荷格式与内容类型

MQTT 5.0 客户端可以用 `Payload Format Indicator` 声明 UTF-8 文本或任意字节，用 `Content Type` 标注 JSON、纯文本或二进制格式。Broker 校验明确声明为文本的载荷，应用负责解码。升级前请备份 Fjall 数据目录，详见[发布示例、失败原因与兼容性](docs/mqtt-payload-format.md)。

## MQTT 请求与响应

请求方先订阅回复主题，再在 PUBLISH 中设置 `Response Topic` 和 `Correlation Data`。设备向指定主题回复并带回原始关联数据，即使乱序返回也能对应到各自的请求。启动本机 Broker 后，可用 `python3 examples/request_response.py` 模拟读温度。升级前请备份数据目录，详见[运行条件、权限与回退说明](docs/mqtt-request-response.md)。

## MQTT 用户属性

发布时可以附带设备编号、请求编号和业务标签等 UTF-8 键值对。Broker 保留顺序与重复键，支持遗嘱、保留消息、共享订阅和离线重投。升级前请备份数据目录，详见[Paho 示例、报文限制及回退说明](docs/mqtt-user-properties.md)。

## MQTT 订阅标识符

在 SUBSCRIBE 中设置 `Subscription Identifier`，客户端可从收到的消息中读取命中的订阅。多条普通订阅合并投递时保留所有匹配的标识符。共享组仅返回实际接收者的标识符。首次持久化前请备份数据目录，详见[订阅示例和回退条件](docs/mqtt-subscription-ids.md)。

## MQTT 主题别名

同一条连接反复发布长主题时，首次发送完整主题和别名，后续可以省略主题名。Broker 默认接受 1 至 32 的上行别名。订阅端在 CONNECT 中声明 `Topic Alias Maximum` 后，Broker 才会使用下行别名。重连后重新建立映射。详见[报文示例与限制](docs/mqtt-topic-alias.md)。

## MQTT 会话恢复

仅启动 Broker 可运行 `make run-broker`。首次以固定客户端 ID 连接，设置 `Clean Start = 1` 和 `Session Expiry Interval = 600`，以 QoS 1 订阅 `local/+/data`。断开订阅端，向 `local/demo/data` 发布 QoS 1 消息。重启 Broker 后，在 600 秒内用原 ID、`Clean Start = 0` 和相同会话期限重连。客户端应读到 `Session Present = 1` 和离线消息，无需重新订阅或发布。

启用持久会话时，订阅和未完成的 QoS 1/2 投递保存在 `.local/broker/sessions.fjall/`。可通过 `MOTEMQ_DATA_DIR` 指定独立目录。MQTT 5.0 默认会话期限为 0，断开后清除。QoS 0 只做在线投递。详见[单机 MQTT 实现与验证](docs/mqtt-sessions.md)。

全新安装可直接启动。验证旧库导入时用 `make test-migration`（SQLite）或 `make test-rocksdb-migration`（RocksDB），两者均使用临时库。

**实际升级**前先停机，备份整个数据目录及配套日志，并核对 `MOTEMQ_DATA_DIR` 和最后写入的数据库。按[离线迁移](docs/mqtt-sessions.md#离线迁移)选择 `make migrate-rocksdb` 或 `make migrate-sqlite`。两个命令均保留旧库并拒绝覆盖已有 Fjall 库。切换后旧库不会再收到新的发布和确认，回退前需要核对这部分变更。

持久会话可内联一条直接投递的短消息。**仍有内联消息时，上一版 Broker 会拒绝打开此库。** 更早版本还可能不支持共享正文。升级前备份完整数据目录，回退前核对[内联正文与回退](docs/mqtt-sessions.md#内联正文与回退)和[共享正文兼容性](docs/mqtt-direct-bodies.md#存储兼容性)。

**运行范围**　默认仅绑定 IPv4 回环地址。只有显式配置的设备监听器可以绑定私网 IPv4。管理 HTTP、状态通道和本机消息文件均未加密，请使用开发凭据和非敏感消息。集群及完整管理功能仍待实施。

## 单机连接容量

默认允许 256 条并发连接。设置 `MOTEMQ_LIMIT_CONNECTIONS=10000` 后重启 Broker 可启用 1 万条连接。在线和离线会话共用会话名额，扩容和回退前请核对[配额与资源要求](docs/mqtt-capacity.md)。

运行 `make bench-mqtt MQTT_LOAD_ARGS="--capacity --clients 10000 --pairs 5000 --messages 4 --hold-seconds 30"`，在独立的本机 Broker 上检查全员收发、两次满额拒绝、重连、名额回收和常驻内存。另可[强制重启两次](docs/mqtt-capacity.md#恢复边界)，验证 5000 条未确认消息的重投和确认后的清理。

使用 `make bench-mqtt MQTT_LOAD_ARGS="--capacity --tls --clients 10000 --pairs 5000 --messages 4"` 验证 TLS 万连接。压测工具自动签发临时服务器证书并验证证书链和地址。加上 `--durable` 可同时验证持久订阅续接。详见[并发接入与 TLS 实测](docs/mqtt-concurrency.md)。

## 持久会话压测

`make bench-mqtt` 和 `make bench-fanout` 均可通过 `MQTT_LOAD_ARGS` 传入 `--report-dir` 保存本轮负载、硬件信息与结果，传入 `--baseline` 对照已完成的同负载报告。详见[压测报告与基线对照](docs/mqtt-benchmark-reports.md)。

逐条发送时，用 `make bench-fanout MQTT_LOAD_ARGS="--subscribers 1 --messages 512 --window 1 --durable --disk-io"` 测量同步提交和进程写入量。单个持久订阅者及时确认，且下一条发布能复用刚释放的发送名额时，平均每条约一次同步提交。参见[单接收端直接投递与广播正文共享](docs/mqtt-direct-bodies.md)和[持续运行方法](docs/mqtt-ack-io.md)。

多个发布端各自逐条发送时，用 `make bench-mqtt MQTT_LOAD_ARGS="--clients 16 --pairs 8 --messages 96 --durable"` 检查 [跨发布端组提交](docs/mqtt-publisher-groups.md)。输出包含同步提交次数、所有订阅者确认后的吞吐和发布端 PUBACK 延迟。

持续发布可在持久成对收发命令中增加 `--seconds 7200 --cooldown 60 --disk-io --report-dir <新目录>`，在同一批连接上按轮验证收发与内存。见[提交排队、PUBACK P99.9 与两小时内存实测](docs/mqtt-scheduling.md)。

用 `make bench-mqtt MQTT_LOAD_ARGS="--clients 1024 --pairs 512 --messages 256 --durable --disk-io"` 复测 [512 发布端慢提交与内存](docs/mqtt-commit-tail.md)。延迟包括 P99、P99.9 和最大值。`--disk-io` 在 Linux 或 macOS 上记录 Broker 进程写入量、采样峰值和轮末常驻内存。另见[上一轮刷表调度](docs/mqtt-puback-512.md)。

[Fjall 日志同步、后台刷写与压缩](docs/mqtt-fjall-io.md)记录了前台同步耗时和后台任务的重叠情况。用 `cargo test --locked -p mqtt-storage --test maintenance -- --include-ignored` 连同 72 MiB 日志轮换测试一起复验。

[满窗口确认调度与 Fjall 同步尾延迟](docs/mqtt-full-ack.md)覆盖 8 个普通订阅者和 128 个共享消费者同时收发。用 `make bench-fanout MQTT_LOAD_ARGS="--workers 128 --subscribers 8 --messages 12288 --payload-bytes 128 --window 32 --durable --disk-io"` 复测，每轮统计 384 个窗口。

[小窗口同步、混合订阅背压与并发尾延迟](docs/mqtt-pressure.md)记录了慢消费者、晚到确认及多个发布端的对照。用 `make bench-mqtt MQTT_LOAD_ARGS="--clients 256 --pairs 128 --messages 96 --durable"` 查看发布端 `publish_ack_ms`、接收端 `delivery_ms` 和收发期间的 `sync_commits`。

[满窗口提交与 PUBACK 延迟](docs/mqtt-full-window.md)记录了 32 条窗口的同步次数、吞吐与延迟。用 `make bench-fanout MQTT_LOAD_ARGS="--workers 128 --messages 4096 --window 32 --durable --disk-io"` 复测。普通订阅者的队列上限仍是 32 条，连续满窗口可能触发配额拒收。压测时可加 `--ack-barrier`，等各订阅连接处理完这一批下行确认后再发下一批。

批量发送时，用 `make bench-fanout MQTT_LOAD_ARGS="--subscribers 1 --messages 2048 --window 8 --durable --disk-io"` 复测单发布端 QoS 1 收发。混合订阅改用 `--workers 128 --subscribers 8 --messages 1024 --window 8 --durable --disk-io`。另可用 `--workers 128 --subscribers 8 --messages 512 --payload-bytes 512 --window 16 --durable --disk-io` 测试大报文。`samples[0].publish_ack_ms.first` 记录第一批收齐 PUBACK 的耗时。详见[共享订阅首次投递与同步提交](docs/mqtt-idle-shared.md)、[首批延迟与批量确认](docs/mqtt-first-burst.md)、[多订阅者合并提交](docs/mqtt-group-ack.md)和[单订阅者批量确认](docs/mqtt-window-ack.md)。

观察慢消费者时改用 `--workers 17 --subscribers 2 --messages 1025 --durable --hold-first --seconds 600 --recycle 60`。详见[共享组调度与持续稳定性](docs/mqtt-flow.md)。

在控制台「节点信息」查看 Fjall 写缓冲、块缓存、同步提交次数和持久会话未完成的下行消息。`make status` 返回同一组 `mqttStorage` 指标。用 `make bench-fanout MQTT_LOAD_ARGS="--workers 1024 --subscribers 8 --messages 1024 --durable --seconds 600 --recycle 60"` 在独立实例复测。详见[小消息共享订阅的路由开销与队列内存](docs/mqtt-small-shared.md)、[发布确认尾延迟与写缓冲](docs/mqtt-sync-tail.md)和[连续确认、内存采样与重启恢复](docs/mqtt-fjall-buffer.md)。

运行 `make bench-mqtt MQTT_LOAD_ARGS="--durable --clients 64 --pairs 32 --messages 12 --reconnect"`，使用临时 Fjall 数据目录验证 QoS 1 投递、确认和会话续接。`confirmed_per_second` 包含最后一批确认处理时间。详见[持久化测试结果和适用范围](docs/mqtt-fjall-throughput.md)。

## 开发与验证

先按[变更验证清单](docs/agents/verification.md)选择相关检查。直接运行 `make` 等同于 `make check`，会构建工程并启动临时测试进程。浏览器、独立客户端互通、旧库迁移和专项性能对照需另行选择。

| 命令 | 用途 |
| --- | --- |
| `make run-server`、`make run-broker` | 分别启动管理端或 Broker，便于独立重启和调试 |
| `make deps` | 按锁文件执行 `npm ci`。Web 构建检测不到可执行的 Vite 时会自动调用 |
| `make build` | 校验前端生成物，执行 TypeScript 检查，构建 Web 和 Rust 工作区 |
| `make gen` | 修改管理端 Protobuf 契约后重新生成 TypeScript 类型 |
| `make check` | 检查格式、全特性 Clippy、构建、Rust 测试和独立进程 TCP/HTTP 联调 |
| `make check-guides` | 离线检查开发指引、README 和验证清单中的本地路径、Make 目标及 Python 入口，详见[检查范围](docs/agents/automation.md) |
| `make bench-mqtt` | 在临时目录启动独立 Broker，测量建连、吞吐与延迟。详见[单机压测和恢复验证](docs/mqtt-performance.md) |
| `make bench-fanout` | 默认用 64 个共享消费者逐条核对轮询。可切换到[大规模广播、混合订阅和持续重连](docs/mqtt-fanout.md) |
| `make test-mqtt-311` | 复验 3.1.1 与 5.0 的双向收发、会话续接、鉴权和设备监听器 |
| `make test-compat-311` | 使用 MQTTX 和 emqtt 以 3.1.1 接入，与 5.0 网页客户端互通 |
| `make test-keep-alive` | 验证心跳协商、超时、遗嘱与重启恢复，以及与分配 ID 和主题别名共用的报文上限 |
| `make test-assigned-id` | 验证空 ID 分配、并发唯一性、跨账户隔离、共享消费、重启与跨端口续接 |
| `make test-rate-limits` | 验证连接上限、跨端口限流、账户隔离、并发争用、额度恢复和 QoS 确认 |
| `make test-enhanced-auth` | 验证 AUTH、SCRAM 双向证明、在线重新认证、证书绑定和重启恢复 |
| `make test-retained` | 验证保留消息查询、二进制正文、独立读写权限、版本冲突、队列压力与重启恢复 |
| `make test-subscriptions` | 验证订阅筛选、代订阅、QoS 修改、取消、共享任务转交和持久会话重启恢复 |
| `make test-webhooks` | 验证 HTTP 与 HTTPS 投递、自动重试、崩溃恢复、撤权、队列上限、历史记录和 Chrome 操作 |
| `make test-rules` | 验证主题过滤、字段提取、权限、共享消费、队列回滚、重启去重与 Chrome 试运行 |
| `make test-alarms` | 验证告警合并、恢复、断开、权限、分页、崩溃重启及 Chrome 操作 |
| `make test-slow-subscribers` | 验证下行积压、QoS 1/2 等待、离线与重启恢复、查询及 Chrome 操作 |
| `make test-clients` | 验证在线及离线查询、订阅、权限、主动踢除、共享任务转交和重启恢复 |
| `make test-console-auth` | 联调 MQTT 账户、重置密码、启停、ACL 顺序、黑名单、并发版本检查及重启恢复 |
| `make test-auth` | 使用真实连接验证 MQTT 身份隔离、ACL、黑名单和撤权 |
| `make test-tls` | 使用临时证书验证 TLS、双向认证、证书轮换和会话恢复 |
| `make test-websocket` | 验证 WS、WSS、多监听器、浏览器来源、证书、跨端口收发与会话恢复 |
| `make test-messages` | 验证保留消息、遗嘱延迟、权限变更、队列上限与重启恢复 |
| `make test-qos2` | 验证双向握手、去重、编号复用、重启恢复和接收窗口 |
| `make test-payload-format` | 验证文本和二进制、内容类型、无效 UTF-8、整包上限、重投与重启恢复 |
| `make test-request-response` | 验证两端请求与回复、关联数据、权限、共享任务转交、遗嘱与重启恢复 |
| `make test-user-properties` | 验证有序键值对、报文大小、权限、共享任务转交、遗嘱与重启恢复 |
| `make test-subscription-ids` | 验证订阅标识符、重叠匹配、共享任务转交、报文大小与持久会话恢复 |
| `make test-alias` | 验证双向主题别名、动态授权、报文大小、共享消费和重启重投 |
| `make test-shared` | 验证组内轮询、跨组投递、权限、队列压力、退订转交与持久会话恢复 |
| `make test-mqtt` | 构建 Broker、CLI 和管理服务，运行与 `make test` 相同的 Python 测试集合，延长离线消息过期测试的等待时间。无需构建 Web |
| `make test-migration` | 测试 SQLite 升级、重投、旧库保护和异常输入 |
| `make test-rocksdb-migration` | 在临时目录验证 RocksDB 升级、订阅、在途重投和缺失正文的处理 |
| `make test-diagnostic` | 验证诊断权限、Chrome 收发、错误码、换号清理，默认无需外部客户端 |
| `make test-trace` | 验证追踪权限、真实 MQTT 报文、管理操作、登录隔离和 Chrome 双标签页联调 |
| `make test-compat` | 用 [MQTTX CLI 和 emqtt](docs/mqtt-websocket.md#独立客户端兼容性验收) 分别按 3.1.1 和 5.0 验证双向收发和共享订阅。需要 Chrome，默认使用本机 Docker 的固定版本镜像 |
| `make test-mqttx`、`make test-emqtt` | 分别单独复验一个客户端，也可指定本机可执行文件 |
| `make test-browser` | 在本机 Chrome 运行 Playwright 联调，每次运行在 `.local/browser/run-<UTC>-<随机串>/` 下独立保存截图，可用 `MOTEMQ_SCREENSHOT_ROOT` 指定父目录 |

## 评审入口

以下 v0.10 材料用于回顾交互设计。企业登录、组织、多角色和申请审批仍属后续管理目标。当前可运行的页面见 [Web 控制台](apps/web/src/App.tsx)。

- [评审索引](产品需求/00-评审索引.md)汇总当前方案、集群设计及历史评审。
- [离线控制台原型](产品需求/前端设计/IoT设备管理平台-交互原型.html)可在本机浏览器直接打开。默认以管理员进入集群概览，刷新后恢复示例数据。
- [页面导览](产品需求/前端设计/00-页面导览与评审.md)列出账户、授权、审批、订阅和诊断的操作路径。
- [WearBase 基础管理接入方案](产品需求/前端设计/07-WearBase基础管理接入.md)说明多角色和企业登录的边界。
- [协议路线图](rust-mqtt/docs/roadmap.md)和[私有化交付验收](产品需求/前端设计/05-单机接入与私有化交付验收.md)记录服务端实施与实测计划。
- [v0.10 修复与复验](产品需求/评审-v0.10/00-修复与复验.md)包含本地浏览器检查和复现方法。

[产品定位](PRODUCT.md) · [界面规范](DESIGN.md)
