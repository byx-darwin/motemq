# MoteMQ 工程架构

## 当前运行边界

本机开发版运行一个 [Broker](../apps/broker/src/main.rs) 和可独立启停的[管理服务](../apps/server/src/main.rs)。[控制台](../apps/web/src/App.tsx)沿用「集群概览」菜单名，[节点指标](../apps/web/src/Monitor.tsx)来自单个 Broker。集群、多节点故障转移和跨节点会话恢复仍处于方案阶段。

| 状态 | 持有方 | 进程重启时的行为 |
| --- | --- | --- |
| MQTT 连接和会话 | Broker 管理连接，[路由模块](../crates/mqtt-router/src/lib.rs)维护会话 | 管理服务重启不影响已有 MQTT 连接。Broker 重启会断开连接，符合[会话续接条件](mqtt-sessions.md#会话与交付)的客户端可重连恢复。 |
| 单机持久数据 | Broker 独占本地 Fjall，保存持久会话、待确认投递、保留消息、MQTT 策略及规则等 | 从同一数据目录恢复。SQLite 和 RocksDB 仅用于[旧库导入](mqtt-sessions.md#离线迁移)。 |
| 控制台登录 | [本地单管理员](../apps/server/src/auth.rs)的会话保存在管理进程内 | 管理服务重启后须重新登录。Broker 不可用时，管理服务可独立响应健康检查，概览 API 返回 503。 |

图中 1883 和 8883 分别为明文和 TLS 主监听器的默认端口。WS、WSS 按需配置，开发环境默认仅开启本机明文 MQTT 主监听器。

```text
MQTT 设备 ────── 1883/TCP、8883/TLS ──┐
浏览器 MQTT ──── 8083/WS、8084/WSS ───┴─► motemq-broker ──► 本地 Fjall
                                             ▲
                              18884/TCP      │ 本机只读快照
motemqctl status ────────────────────────────┤
                                             │
浏览器 ── 18083/HTTP ──► motemq-server ───────┘
                         ├── auth.sock ──► motemq-broker
                         ├── React 静态资源
                         └── Laravel Rust + Volo-HTTP
```

### 状态查询与控制操作

- **只读快照**　管理服务和 `motemqctl status` 使用[状态客户端](../crates/core/src/lib.rs)访问本机状态端口，Broker 校验状态令牌。该通道只返回节点快照。
- **本机控制**　在 Unix 上，管理服务和 [CLI](../apps/cli/src/main.rs) 通过数据目录中的 [`auth.sock`](../crates/mqtt-auth/src/control.rs) 查询或管理客户端、订阅、保留消息和 MQTT 账户策略。Broker 校验操作系统用户身份。控制台请求还须通过管理服务的登录和操作授权。
- **浏览器收发**　管理服务授予诊断权限后，[WebSocket 客户端](../apps/web/src/useDiagnostic.ts)通过 WS 或 WSS 直连 Broker。MQTT 身份认证和主题 ACL 仍由 Broker 执行。

## WearBase 复用清单

以 [WearBase dev 快照 7b0e18d](https://github.com/byx-darwin/wearbase/tree/7b0e18d9bc03d404f3de266a8b5b135ec5588a04) 为对照。工程独立构建，保留[原许可声明](../LICENSE.md)。不依赖邻接仓库路径，不启动 WearBase 服务，也没有导入穿戴业务、业务数据、环境配置、监控代理或发布脚本。

| MoteMQ 位置 | 复用与改动 |
| --- | --- |
| [Cargo 工作区](../Cargo.toml) | 沿用 Rust 2024、工具链、构建配置和工作区组织。新增 Broker、命令行、协议、路由、存储和认证授权包 |
| [管理进程](../apps/server/src/main.rs) | 沿用 Laravel 命令和路由注册方式。[Volo 适配](../apps/server/src/volo_adapter.rs)保留 HTTP 流式转发，去除 WearBase 专用通道 |
| [服务端支持库](../crates/server-support/src/lib.rs) | 沿用 Protobuf 编解码、错误封装与配额接口。当前登录限速在管理进程内执行 |
| [Web 入口](../apps/web/src/main.tsx) | 沿用 React 19、Astryx Design、StyleX、TanStack Query、React Router 和 Vite，监控页面单独实现 |
| [共享契约](../proto/motemq/admin/v1/monitor.proto) | 采用独立命名空间。Rust 用 prost 和 pbjson 生成，Web 沿用精简后的 [WearBase 生成器](../proto/gen-web-types.mjs)，构建会检查类型漂移 |

## 启动与配置

从仓库根目录执行 `make dev`。[启动脚本](../scripts/dev.py)首次创建权限为 0600 的 `.local/dev.json`，分别生成控制台管理员密码、MQTT 密码和状态令牌。重复启动复用同一文件，`make status` 也会读取该文件。启动脚本只向管理进程传递管理员密码，只向 Broker 传递 MQTT 密码，两个进程共用状态令牌。设置 `MOTEMQ_DATA_DIR` 只改变数据和控制套接字目录，开发凭据路径保持不变。

单个进程退出时另一个继续运行。在单独的终端用相同数据目录、端口和相应的监听或授权配置执行 `make run-server` 或 `make run-broker`，即可恢复退出的进程。按 Ctrl+C 只会停止当前终端启动的进程。下表列出绕过启动脚本直接运行时的主要配置。

| 进程 | 直接运行命令 | 环境变量 |
| --- | --- | --- |
| MQTT | `cargo run --locked -p motemq-broker` | `MOTEMQ_MQTT_PASSWORD`、`MOTEMQ_STATUS_TOKEN`、`MOTEMQ_MQTT_PORT`、`MOTEMQ_DEVICE_BIND`、`MOTEMQ_SERVER_KEEP_ALIVE`、[`MOTEMQ_LIMIT_*`](mqtt-rate-limits.md)、`MOTEMQ_STATUS_PORT`、`MOTEMQ_DATA_DIR`、[`MOTEMQ_WEBHOOKS`](mqtt-webhooks.md)、[`MOTEMQ_ALARM_QUIET_SECONDS`](mqtt-alarms.md) |
| 管理端 | `cargo run --locked -p motemq-server -- serve` | `MOTEMQ_ADMIN_PASSWORD`、`MOTEMQ_STATUS_TOKEN`、`MOTEMQ_API_PORT`、`MOTEMQ_STATUS_PORT`、`MOTEMQ_DATA_DIR`、`MOTEMQ_ALLOW_CLIENT_KICK`、`MOTEMQ_ALLOW_SUBSCRIPTION_WRITE`、`MOTEMQ_ALLOW_RETAINED_READ`、`MOTEMQ_ALLOW_RETAINED_WRITE`、`MOTEMQ_ALLOW_MQTT_AUTH_READ`、`MOTEMQ_ALLOW_MQTT_AUTH_WRITE`、`MOTEMQ_ALLOW_RULE_READ`、`MOTEMQ_ALLOW_RULE_WRITE`、`MOTEMQ_ALLOW_DIAGNOSTIC` |
| 保留消息 | `cargo run --locked -p motemqctl -- retained list` | `MOTEMQ_DATA_DIR` |
| 订阅管理 | `cargo run --locked -p motemqctl -- subscriptions list` | `MOTEMQ_DATA_DIR` |
| 客户端管理 | `cargo run --locked -p motemqctl -- clients list` | `MOTEMQ_DATA_DIR` |
| 命令行 | `cargo run --locked -p motemqctl -- status` | `MOTEMQ_STATUS_TOKEN`、`MOTEMQ_STATUS_PORT` |

[MQTT 3.1.1 和 5.0](mqtt-311.md)按连接协商，管理接口以 `connection.protocolVersion` 返回当前版本。默认仅监听本机，`MOTEMQ_DEVICE_BIND` 可添加一个原生 MQTT 设备端口，监听指定的私网 IPv4。每个监听器在 `mqttListeners` 中单独返回 `address` 和 `port`。状态端口和管理服务保持回环地址。

Broker 还接受 [TLS 配置](mqtt-tls.md)。`MOTEMQ_TLS_MODE` 可选 `off`、`server`、`mutual`。单向和双向 TLS 均使用 `MOTEMQ_TLS_CERT` 和 `MOTEMQ_TLS_KEY`，双向 TLS 还要求 `MOTEMQ_TLS_CLIENT_CA`。

[WebSocket 与多监听器](mqtt-websocket.md)按需启用。图中的 8083、8084 是示例端口。设置 `MOTEMQ_WS_PORT` 或 `MOTEMQ_WSS_PORT` 开启对应监听器，加密模式下可设置 `MOTEMQ_TCP_PORT` 额外启用明文 TCP。浏览器来源由 `MOTEMQ_WS_ORIGINS` 配置。

[WebSocket 客户端](mqtt-websocket.md)默认关闭。管理端设置 `MOTEMQ_ALLOW_DIAGNOSTIC=1` 授予 `diagnostic:use`。`DiagnosticService/GetContext` 校验登录和诊断权限，通过 JSON 或 Protobuf 返回当前节点已开启的 WS/WSS 监听器和本次登录的独立标识。该标识不能用于登录。管理接口不接收 MQTT 口令和收发正文。浏览器使用 MQTT.js 直连本机 Broker，按 MQTT 账户及主题规则执行操作。页面定期重新核对登录和监听器，退出、切换会话或离开页面时清理连接、草稿和消息。

[慢订阅者监控](mqtt-clients.md#慢订阅者)沿用客户端只读接口。每条连接的[下行确认状态](../crates/mqtt-router/src/acks.rs)由 MQTT 连接任务写入，监控读取其中等待最久的确认，和有效待发数量一起筛选。报文编号与计时随连接释放。Fjall 仍只保存续接所需的协议状态。

[规则引擎](mqtt-rules.md)在 MQTT 发布通过来源鉴权后检查目标发布权限，原消息和命中的转发动作共用队列预留及 Fjall 批量提交。试运行调用同一个[条件与映射实现](../crates/mqtt-router/src/rules/eval.rs)。[规则及版本](../crates/mqtt-router/src/rules.rs)以 `rules-v1` 键写入本机 Fjall，写入成功后生效。管理端默认关闭规则读写。

[Webhook 投递](mqtt-webhooks.md)由[路由模块](../crates/mqtt-router/src/rules/webhooks.rs)将任务和 MQTT 发布一同写入 Fjall。每条任务使用独立记录，完成后清除正文并保留投递结果。[Broker 后台任务](../apps/broker/src/webhooks.rs)在路由锁外执行 HTTP 请求。接收地址、凭据及自定义 CA 读取自 Broker 的启动配置，管理端使用接收端名称和允许的主题范围。

[告警中心](mqtt-alarms.md)由 [Broker 采集任务](../apps/broker/src/alarms.rs)独立维护。采集任务每 500 毫秒读取在线会话的下行状态和节点事件计数，按连接编号及告警类型合并。历史记录使用现有 Fjall 数据库的独立键空间，不更新会话时钟。管理端通过本机控制通道分页读取，沿用 `monitor:read`。

[日志追踪](mqtt-trace.md)共用 `diagnostic:use` 权限，独立于 WebSocket 监听器。管理服务根据当前登录生成任务归属标识，通过本机控制通道调用 Broker 的[追踪模块](../apps/broker/src/trace.rs)。各监听器共用协议事件采集，管理指令和授权变更单独记录。只保留有限的事件元数据，不写入 Fjall。无活动任务时，报文路径通过原子开关跳过任务匹配。

直接运行二进制需通过进程环境提供凭据，开发凭据长度为 12 至 256 字节。各端口必须互不相同，主监听器默认使用 1883 或 8883。状态端口与令牌在三个进程间保持一致。自定义端口后，另一个终端运行 `make status` 时同样传入 `MOTEMQ_STATUS_PORT`。

管理服务从 `apps/web/dist` 提供静态资源，先运行 `make web` 构建。开发时也可执行 `npm --prefix apps/web run dev` 从 `127.0.0.1:5178` 访问 Vite，默认代理至本机 18083。自定义管理地址时设置 `MOTEMQ_ADMIN_API_TARGET`。仅将代理指向受信任的本机管理进程。

## 管理端

[管理路由](../apps/server/src/routes.rs)在 `/api/admin/v1/` 和 `/pb/admin/v1/` 分别提供 JSON 与二进制 Protobuf，复用同一组业务处理和会话。JSON 成功响应使用 `{code:200,msg:"ok",data}`，64 位计数使用十进制字符串。二进制错误使用 `google.rpc.Status`。只有明确注册的控制台页面返回 Web 入口。

| 方法 | RPC | 行为 |
| --- | --- | --- |
| POST | `AuthService/Login` | 校验本机开发账户，签发 HttpOnly、SameSite=Strict 的会话 Cookie |
| GET | `AuthService/GetSession` | 返回当前账户及有效权限 |
| GET | `MonitorService/GetOverview` | 读取受令牌保护的单机快照，未登录返回 401，Broker 无响应返回 503 |
| POST | `RuleService/ListRules` | 读取规则定义、版本和当前进程的执行统计 |
| POST | `RuleService/ListDeliveries` | 查询 Webhook 投递状态、尝试记录和终止原因 |
| POST | `RuleService/TestRule` | 用样例检查匹配与输出，不执行投递 |
| POST | `RuleService/ChangeRule` | 按版本保存、启停或删除规则 |
| POST | `MqttAuthService/GetPolicy` | 查询版本、账户认证方式、证书要求、主题规则及黑名单 |
| POST | `MqttAuthService/CreateAccount` | 创建普通密码或 SCRAM 账户，初始规则为空 |
| POST | `MqttAuthService/ResetPassword` | 更换托管账户口令并断开旧连接 |
| POST | `MqttAuthService/SetAccountEnabled` | 启用或停用指定 MQTT 账户 |
| POST | `MqttAuthService/SetAcl` | 按顺序替换指定账户全部主题规则，清空需显式确认 |
| POST | `MqttAuthService/SetBan` | 按完整 Client ID 封禁或解除 |
| POST | `ClientService/ListClients` | 按关键词、在线状态及页码查询未过期会话 |
| POST | `ClientService/GetClient` | 查询连接详情、队列计数及订阅 |
| POST | `ClientService/KickClient` | 校验操作权限和连接编号，向对应连接请求断开 |
| POST | `RetainedService/ListRetained` | 按主题原文分页查询未过期保留消息的元数据 |
| POST | `RetainedService/GetRetained` | 按主题读取元数据和原始正文 |
| POST | `RetainedService/PublishRetained` | 新建或按版本覆盖保留值并路由 |
| POST | `RetainedService/DeleteRetained` | 核对版本后按原 QoS 发布空正文并清除保留值 |
| POST | `SubscriptionService/ListSubscriptions` | 查询未过期会话的普通和共享订阅 |
| POST | `SubscriptionService/SetSubscription` | 在线添加订阅或修改 QoS，核对目标权限和订阅版本 |
| POST | `SubscriptionService/RemoveSubscription` | 按会话订阅版本和完整过滤器取消订阅 |
| POST | `AuthService/Logout` | 在服务端撤销当前会话并清除 Cookie |

POST 要求匹配的 Content-Type 和 `X-MoteMQ-Console: 1`。请求包含 Origin 时校验同源。本地账户默认只有 `monitor:read`。在管理进程设置 `MOTEMQ_ALLOW_CLIENT_KICK=1` 可增加 `client:kick`，设置 `MOTEMQ_ALLOW_SUBSCRIPTION_WRITE=1` 可独立增加 `subscription:write`。[保留消息管理](mqtt-retained.md)通过 `MOTEMQ_ALLOW_RETAINED_READ=1` 和 `MOTEMQ_ALLOW_RETAINED_WRITE=1` 分别增加 `retained:read` 与 `retained:write`。正文读取和写入权限独立，范围覆盖本节点全部主题。以上操作与[客户端管理](mqtt-clients.md)均要求管理进程与 Broker 使用相同的系统用户和数据目录。会话有效期 30 分钟，管理进程重启后失效。60 秒内累计失败 8 次后暂时拒绝登录。独立的 `GET /health` 仅用于检查管理进程存活。

[MQTT 访问控制](mqtt-auth.md#控制台操作)默认隐藏并拒绝策略请求。管理服务设置 `MOTEMQ_ALLOW_MQTT_AUTH_READ=1` 可查看策略，设置 `MOTEMQ_ALLOW_MQTT_AUTH_WRITE=1` 同时授予读写权限。[管理服务](../apps/server/src/routes/access.rs)在阻塞线程计算新凭据，同时最多处理两个口令。Broker 在持有策略写锁时校验操作员看到的版本并提交 Fjall 事务，命令行与浏览器共享同一策略版本。

[快照读取](../crates/core/src/lib.rs)限制在 1 秒、4096 字节以内。状态通道仅适用于受信任的本机开发环境。[控制台](../apps/web/src/Monitor.tsx)使用两次采样间的增量计算速率。读取失败时保留上次值及时间，状态切换为未知。首次读取失败不展示虚构指标。退出时清除本次页面的采样历史。

## MQTT 数据路径

- [协议模块](../crates/mqtt-protocol/src/lib.rs)按协议版本解析和编码 MQTT 3.1.1 及 5.0 报文。两者共用 QoS 0/1/2 状态机和持久化。3.1.1 用 Clean Session 控制会话恢复，5.0 另可指定会话与消息期限、Receive Maximum 和 Maximum Packet Size。
- [传输层](../apps/broker/src/transport.rs)使用同一连接配额和关闭信号管理并行监听器。TCP 与 TLS 可以直接承载 MQTT，也可以先通过 [WebSocket 适配层](../apps/broker/src/websocket.rs)完成 HTTP 升级和二进制帧处理，再进入相同的会话处理流程。双向认证在握手后将客户端叶证书的 SHA-256 指纹交给认证模块。
- [服务端心跳间隔](mqtt-keep-alive.md)在启动时读取，全体监听器共用。连接计时器只在收到完整 MQTT 控制报文后刷新。状态接口的 `serverKeepAliveSeconds` 省略时由客户端决定，0 表示关闭。
- [客户端 ID 分配](mqtt-assigned-id.md)在身份认证后与会话注册共用路由锁，检查当前节点的会话、遗嘱和封禁列表。写入 Fjall 时沿用显式 ID 的格式。连接处理在注册前检查 CONNACK 能否容纳完整 ID。
- [连接处理](../apps/broker/src/session.rs)按 MQTT 身份认证并检查 Client ID 黑名单。支持精确订阅、`+`、`#` 和 No Local。重复在线客户端 ID 拒绝新连接。
- [单机限流](mqtt-rate-limits.md)在所有监听器之间共享连接名额和速率额度。认证校验临时预留失败额度，发布在去重、鉴权后一次扣减节点和账户额度。额度及计数只保存在 Broker 内存中，控制台通过 `mqttLimits` 读取。
- [增强认证](mqtt-enhanced-auth.md)使用 [SCRAM-SHA-256](../crates/mqtt-auth/src/scram.rs) 校验客户端证明。注册时在策略读锁下复核凭据。[重新认证](../apps/broker/src/session/authentication.rs)和超时只绑定当前连接，原会话继续处理消息与确认。
- [认证与授权](mqtt-auth.md)独立管理 MQTT 用户、证书指纹、口令摘要、主题规则与黑名单。控制台和 `motemqctl auth` 均使用本机 Unix 套接字，证书绑定与解绑由 CLI 完成，状态端口只读。会话与创建者绑定，规则变更会复核订阅、待发与在途消息。
- [路由模块](../crates/mqtt-router/src/lib.rs)管理连接、离线会话、过滤器和未确认消息。先为在线目标预留容量，再将本次发布涉及的持久会话放入同一个事务，提交成功后才交给在线连接并允许发布确认。
- [QoS 1 满窗口提交](mqtt-full-window.md)最多合并 32 条已到达的非保留发布，预读和下行批量写入的字节上限为 18 KiB。发布端无需等满窗口。Fjall 同步成功后，TCP 和 TLS 可在一次写入中返回多条独立的成功 PUBACK。部分拒收仍逐条处理。
- [跨发布端组提交](mqtt-publisher-groups.md)用最近两批的单条发布请求数估计并发度。小批次可共用首个请求起算的 1 毫秒等待预算，达到目标或读取已提交状态时提前唤醒。最近两批中任一批超过 32 个单条发布请求，后续批次按就绪情况提交。批内持久写入共享同一次 Fjall 同步结果。
- [Fjall 后台刷写与日志同步](mqtt-fjall-io.md)使用一个后台线程依次执行刷写和压缩。每次检查点最多主动轮换一张内存表，通常优先释放最大的表。检测到封存日志时，按键空间编号轮流刷出非空表，避免低频告警或会话数据长期占用旧日志。写入成功仍要求 `SyncAll`。
- [满窗口确认调度](mqtt-full-ack.md)在容量预检无法通过时保留正在收集的下行确认。单次提交中，至少两份持久投递引用同一段不短于 128 字节的不可变正文时，使用既有共享正文格式。单份和更短的正文仍独立保存。
- [小窗口同步与混合订阅背压](mqtt-pressure.md)将空闲持久订阅者的单条首次发送记录与入队合并提交。普通订阅者可能通过确认腾出整批所需空间时，发布端订阅该连接的队列变化，释放锁后等待。32 条发布共用 4 毫秒预算，较小批次共用 1 毫秒。每次唤醒重新检查，预检不提前占用名额或扣减额度。拒收后的已解析尾部逐条处理。
- [小消息共享订阅对照测试](mqtt-small-shared.md)覆盖单组和混合订阅。默认实现保留逐条预留，全部目标接受后才并入待提交批次。持久化成功后才更新轮转位置并分发。
- [持久会话确认和写缓冲](mqtt-fjall-buffer.md)在单条连接内合并连续短 PUBACK，确认清理仍通过路由事务同步提交。当一组确认清空队列并发起新批次时，单条确认计时 1 毫秒，2 至 31 条计时 2 毫秒。遇到一次清空 32 条的确认时，合批截止时间可延至首条确认起 4 毫秒。多条发布写入或读取已提交状态会提前唤醒，单条发布可与同一批中的其他发布共用剩余等待时间。检查点按 250 毫秒的计划间隔采样 Fjall 写缓冲。写缓冲净增至少 256 KiB 或刚完成轮换、需要复查时，按忙时处理。最大单表达到 8 MiB 或总量达到 12 MiB 时轮换最大表。其余时段全库达到 4 MiB 即可轮换。释放路由和权限锁后再请求后台刷写。节点状态通过 `mqttStorage` 返回计数。详见[发布确认尾延迟与写缓冲](mqtt-sync-tail.md)。
- [订阅索引](../crates/mqtt-router/src/routes.rs)按主题前八层分别筛选普通订阅会话和共享组。普通订阅在多个过滤器命中时按会话去重，共享组按完整过滤器区分。路由仍核对完整主题、授权、订阅选项和 QoS。索引由已提交的订阅生成，重启时从 Fjall 恢复。连接准入仅在会话或保留消息可能到期时扫描清理。详见[单机压测](mqtt-performance.md)。
- [连接配额](mqtt-rate-limits.md)默认 256，最多 10,000。传输层只在对应监听器上分配 TLS 和 WebSocket 协议状态。每条会话的下行通道仍有 32 个位置，消息对象在投递时分配。会话准入上限取 1024 与连接配额的较大值，Fjall 恢复按 10,000 的硬上限校验。详见[万连接实测与降配行为](mqtt-capacity.md)。
- [载荷格式与内容类型](mqtt-payload-format.md)与用户属性共用消息正文。发布时在获取路由锁之前校验文本，已接收的 QoS 2 报文重投时仍按原编号确认。恢复时按属性长度分隔正文，再核对文本编码。
- [请求与响应](mqtt-request-response.md)由请求方和应答方分别发布。Broker 对实际收发主题独立鉴权，原样转发响应主题和关联数据。客户端负责匹配、超时和业务去重。
- [用户属性](mqtt-user-properties.md)按原顺序转发。响应主题、关联数据和用户属性与载荷合并一次，多个接收方共享不可变字节。路由模块使用协议模块校验从 Fjall 恢复的属性。
- [订阅管理](mqtt-subscriptions.md)复用设备订阅及退订的 ACL 校验、保留消息重放、共享任务转交和 Fjall 事务。会话的订阅版本只保存在内存中，重连与恢复时重新生成。
- [订阅标识符](mqtt-subscription-ids.md)由普通订阅匹配和共享组选择分别生成下行属性。持久会话将订阅和排队消息各自的标识符存入 Fjall，重投沿用入队值。
- [主题别名](mqtt-topic-alias.md)由[每条连接](../apps/broker/src/aliases.rs)独立维护。上行先解析再授权，下行在写入成功后更新映射。路由与 Fjall 始终使用完整主题。
- [共享订阅](mqtt-shared.md)按完整的 `$share/组名/过滤器` 维护有序成员集合，ACL 与主题匹配使用内部过滤器。发布时从上次成功分配的 Client ID 之后查找，整批提交后推进轮询位置。同一会话命中的多组投递、普通订阅与入站 QoS 2 收据合并提交。节点快照包含独立组数和去重后的在线消费者数。详见[共享与广播实测](mqtt-fanout.md)。
- [QoS 2](mqtt-qos2.md)按会话保存待 PUBREL 的入站编号、下行消息队列与待 PUBCOMP 的出站编号。两方向可同时使用相同编号。
- [保留消息管理](mqtt-retained.md)在路由锁内核对主题版本，复用普通发布的订阅者授权、共享组选择、容量预留和 Fjall 事务。管理发布使用独立身份并计入发布限额。正文按需读取，协议定义仅在浏览器本地解析。
- [保留消息与遗嘱](mqtt-messages.md)按主题维护保留值，按 Client ID 记录遗嘱和待发布时刻。状态快照提供未过期保留主题数和待发布遗嘱数。
- [会话批量提交](../crates/mqtt-router/src/writes.rs)在同一把路由锁内合并排队的会话变更。每条发布独立预留，失败时撤销本条预留，成功的变更在 Fjall 同步提交后统一生效。新建持久会话和没有保留回放的首次订阅也可以合并写入。批次最多包含 512 个操作，涉及 512 个会话或累计新增持久载荷达到 4 MiB 时，在当前操作完成后提交。详见[提交条件与恢复测试](mqtt-concurrency.md)。
- [本机存储](../crates/mqtt-storage/src/lib.rs)内嵌 Fjall 3.1.13，单个 Broker 独占 `sessions.fjall/`。会话元数据和消息正文分两个键空间存储，与时钟一起按批次原子提交，使用 `SyncAll`。同步写操作在 Tokio 的阻塞线程池执行，路由等待写入成功才放行。详见[恢复顺序、限制和实测](mqtt-sessions.md)。
- 流入按接受的发布次数统计，流出按成功写入订阅端连接的消息次数统计，包括重投。订阅数包含未过期离线会话。丢弃计数只涵盖部分拒绝及写失败，不能据此计算端到端丢包率。发布端收到 PUBACK 或 PUBCOMP 均不证明订阅端已确认或执行操作。

## 后续实施顺序

1. 优先完善 MQTT。按[变更验证清单](agents/verification.md)选择协议互通、进程恢复、存储兼容和性能对照。按[单机验收](../产品需求/前端设计/05-单机接入与私有化交付验收.md)补齐证书管理和授权操作，另验现场设备、磁盘故障、集中重连和长期容量。
2. [v0.10 离线原型](../产品需求/00-评审索引.md)演示的企业登录、组织、多角色和审批按[基础管理接入方案](../产品需求/前端设计/07-WearBase基础管理接入.md)分批实施。[管理端的 `management-store` 特性](../apps/server/Cargo.toml)仅启用 PostgreSQL、Redis 驱动，尚未接通业务数据。当前单机启动无需这两项服务。
3. 集群阶段仍需解决[集群评审](../产品需求/评审-v0.4/镜像评审/00-多角色镜像评审.md)中的撤权重投、接收限制变化、多目标入队和旧节点隔离。单机恢复与入队测试无法证明跨节点行为。
