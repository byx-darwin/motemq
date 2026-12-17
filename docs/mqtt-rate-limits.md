# 单机 MQTT 连接与消息限流

所有 TCP、TLS、WS 和 WSS 监听器共用一套限流配置，包括可选的设备端口。下文原因码按 MQTT 5.0 说明。[MQTT 3.1.1](mqtt-311.md) 在连接受限时返回 CONNACK 3，发布受限时关闭连接。默认允许 256 条并发连接，其余速率限制默认关闭。设置环境变量后重启 Broker 生效。管理服务、状态查询和本机账户管理使用独立通道。

## 本机试用

在项目根目录执行以下命令。示例值用于观察限流行为，部署前需要根据设备重连和上报频率调整。

```sh
MOTEMQ_LIMIT_CONNECTIONS=128 \
MOTEMQ_LIMIT_CONNECT_PER_SECOND=30 \
MOTEMQ_LIMIT_PUBLISH_PER_SECOND=500 \
MOTEMQ_LIMIT_ACCOUNT_PUBLISH_PER_SECOND=60 \
MOTEMQ_LIMIT_AUTH_FAILURES_PER_MINUTE=5 \
make dev
```

打开控制台的「节点信息」查看「连接与消息限流」，或在同一目录运行 `make status` 查看 `mqttLimits`。只运行 Broker 时，将上面的 `make dev` 换成 `make run-broker`。

| 变量 | 默认值 | 计数范围 |
| --- | ---: | --- |
| `MOTEMQ_LIMIT_CONNECTIONS` | 256 | 同时占用的 MQTT 连接名额，包括 TLS 握手、WS 升级、等待 CONNECT 和认证中的连接。可设 1 至 10,000 |
| `MOTEMQ_LIMIT_CONNECT_PER_SECOND` | 0 | 整个节点每秒允许进入认证流程的有效 CONNECT 数，含随后认证失败的连接 |
| `MOTEMQ_LIMIT_PUBLISH_PER_SECOND` | 0 | 整个节点每秒可进入路由的新发布数 |
| `MOTEMQ_LIMIT_ACCOUNT_PUBLISH_PER_SECOND` | 0 | 同一 MQTT 账户的所有连接每秒合计可进入路由的新发布数 |
| `MOTEMQ_LIMIT_AUTH_FAILURES_PER_MINUTE` | 0 | 每个账户每分钟的认证失败额度，首次认证和在线重新认证共用 |

四个速率参数接受 0 至 1,000,000 的十进制整数。0 表示关闭该项。空值、负数、小数、超出范围或无法识别的 `MOTEMQ_LIMIT` 前缀配置会导致 Broker 启动失败。

[会话容量](mqtt-capacity.md)与传输连接分开计数。新建会话的上限取 1024 和 `MOTEMQ_LIMIT_CONNECTIONS` 中的较大值，在线会话和未到期的离线会话合计占用名额。断开连接可以立即释放传输名额，持久会话仍占一个会话名额。会话已满时，新 ID 的 CONNECT 会收到 MQTT 5.0 原因码 `0x97`。

## 配额恢复

速率采用令牌桶。初始额度等于一个计量周期的上限，之后按单调时钟连续补充，最多积累一个周期。设置每秒 10 条可立即处理 10 条突发发布，用完后每 100 毫秒恢复 1 条。设置每分钟 5 次认证失败，用完后每 12 秒恢复 1 次校验机会。

- 达到并发上限时直接关闭新传输连接。此时尚未完成 MQTT 握手。释放名额后可重新接入。在线连接数只统计已注册会话，因此可能小于已占用名额。
- 新接入速率在解析 CONNECT 后检查，不限制 TCP 建连或 TLS 握手的速率。纯端口探测只短暂占用连接名额。
- 同一账户更换 Client ID、换端口或断线重连都不会重置账户额度。凭据校验期间临时预留一次失败额度，成功后归还，失败则扣除。并发校验因此也会受剩余额度限制。等待 SCRAM 客户端返回证明期间不占用校验名额。
- 未知用户名、无法建立 SCRAM 挑战的请求共用一个失败额度，避免任意客户端输入创建无限多个计数器。凭据通过后的 Client ID 冲突、主题权限拒绝、单纯的网络超时不消耗失败额度。额度耗尽时，正确凭据也要等到额度恢复。已登录连接继续工作，主动重新认证被限流时会断开。
- 额度和计数只在本节点内存中维护。重启 Broker 后重新开始，原有 Fjall 会话和已接受的消息仍按[会话规则](mqtt-sessions.md)恢复。仅重启管理服务不会重置额度。

## 发布与客户端处理

每条新 PUBLISH 通过权限和载荷检查后、进入路由前，同时检查节点及账户额度。任意一项不足，两项均不扣减。已获准进入路由的请求即使后续遇到队列满也已消耗额度。一条消息投递给多个订阅者只计一次。遗嘱、下行重投和保留消息回放不消耗上行发布额度。

| 超限场景 | Broker 行为 |
| --- | --- |
| 新接入速率 | 返回 CONNACK `0x9F` 后关闭连接 |
| 认证失败额度耗尽 | 首次认证返回 CONNACK `0x97`，在线重新认证返回 DISCONNECT `0x97` |
| QoS 0 发布 | 返回 DISCONNECT `0x96` 并断开，可能触发已登记的遗嘱 |
| QoS 1 发布 | 返回 PUBACK `0x97`，连接仍可使用 |
| QoS 2 新发布 | 返回 PUBREC `0x97`，不登记待 PUBREL 的编号，连接仍可使用 |

被限流的发布不会更新保留消息、进入离线队列或触发共享组分配。已接受且仍待 PUBREL 的 QoS 2 重复 PUBLISH 沿用原握手，不重复扣减或投递。限流不阻塞确认报文和心跳。原因码取自 [OASIS MQTT 5.0 第 2.4 节及各确认报文定义](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)。收到拒绝后应降低发送频率，为重连设置退避与随机延迟。

## 诊断与验证

`mqttLimits.occupiedConnections` 表示当前占用的名额。下列累计计数在 ProtoJSON 中为十进制字符串，从本次 Broker 启动时开始计算。

| 字段 | 含义 |
| --- | --- |
| `rejectedConnections` | 并发名额耗尽，直接关闭的新传输连接数 |
| `throttledConnects` | 超过接入速率的 CONNECT 数 |
| `throttledPublishes` | 触及节点或账户限额的发布数，也计入总丢弃数 `dropped` |
| `authFailures` | 实际认证失败次数 |
| `throttledAuth` | 认证额度不足而被拦截的请求次数，未重复计入认证失败 |

运行 `make test-rate-limits` 验证[真实报文、并发竞争、身份隔离、恢复和重启](../tests/test_rate_limits.py)。运行 `make test-browser` 验证节点详情中的配置与计数。实现见[限流模块](../apps/broker/src/limits.rs)与[消息路由](../crates/mqtt-router/src/lib.rs)。
