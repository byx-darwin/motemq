# MQTT 5.0 服务端心跳间隔

设置 `MOTEMQ_SERVER_KEEP_ALIVE` 只影响 MQTT 5.0。[MQTT 3.1.1](mqtt-311.md) 连接始终使用客户端指定的间隔。对 5.0 来说，该配置可让同一单机 Broker 的 TCP、TLS、WS、WSS 客户端使用统一的心跳间隔。单位为秒。默认不设置，保留客户端在 CONNECT 中声明的间隔。启动时读取一次，修改后需重启 Broker。每次连接都会重新协商，Fjall 会话不保存这个值。

| 环境变量 | 成功 CONNACK | Broker 超时检查 |
| --- | --- | --- |
| 未设置 | 省略 Server Keep Alive | 使用客户端的值，客户端填 0 时关闭 |
| `0` | 返回 0 | 关闭 MQTT 心跳超时检查 |
| `1` 至 `65535` | 返回指定秒数 | 按该值的 1.5 倍判断是否超时，即使客户端填了 0 或更短的间隔 |

填写不带单位的十进制整数。空串、负数、小数、超出范围或带空格的值会阻止 Broker 启动。要恢复默认行为，移除该环境变量。启动后运行 `make status` 查看 `serverKeepAliveSeconds`，未设置时省略该字段。控制台「节点信息 → 本地接入限制 → 心跳间隔」分别显示「按客户端设置」「已关闭超时检查」或具体秒数。

## 本机验证

在项目根目录启动本地开发 Broker，使用 2 秒间隔缩短测试时间。实际部署请结合设备休眠、网络延迟和客户端调度能力选值。

```sh
MOTEMQ_SERVER_KEEP_ALIVE=2 make run-broker
```

在安装了 `paho-mqtt==2.1.0` 的另一个终端运行 [Python 示例](../examples/keep_alive.py)。默认连接 `127.0.0.1:1883` 的明文 TCP 端口。按提示输入 `.local/dev.json` 中的 `MOTEMQ_MQTT_PASSWORD`。使用自定义端口时，两个终端使用相同的 `MOTEMQ_MQTT_PORT`。

```sh
python3 examples/keep_alive.py
```

示例关闭自动重连，检查 CONNACK 中的间隔。保持网络循环运行，4 秒内不发业务消息，再发布一条 QoS 1 消息。预期输出如下。

```text
Server Keep Alive = 2
QoS 1 acknowledged after 4 idle seconds
```

**Paho Python 2.1.0 接入注意事项**　请在 `connect(..., keepalive=2)` 中显式使用与 Broker 相同的值。本地实测，客户端请求 60 秒、服务端返回 1 秒时，回调收到了 `ServerKeepAlive = 1`，但客户端的 `keepalive` 仍为 60，空闲约 1.5 秒后连接断开。该次 Paho 断开回调显示 `0x00`。独立 TCP 报文测试验证了 Broker 超时发送的 DISCONNECT 原因码为 `0x8D`。

## 计时与恢复

- 该属性编号为 `0x13`，值占两个字节，只允许服务端在 CONNACK 中发送一次。客户端收到时应使用服务端的值。协议依据见 [OASIS MQTT 5.0 第 3.1.2.10 和 3.2.2.3.14 节](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)。
- 收到客户端的完整 MQTT 控制报文后重新计时，包括 PINGREQ、PUBLISH 和确认报文。只有下行消息、未收齐的 MQTT 报文或 WebSocket Ping/Pong 都不会延长该期限。客户端没有业务流量时应主动发送 MQTT PINGREQ。
- 超时后 Broker 尝试发送 DISCONNECT `0x8D` 并关闭连接，按异常断开处理[遗嘱](mqtt-messages.md)。是否保留订阅和未确认消息，仍由[会话期限](mqtt-sessions.md)决定。关闭心跳超时检查不会关闭握手、写入和其他独立超时。

## 按客户端接收上限协商

启用服务端心跳间隔后，CONNACK 增加 3 字节，显式设为 0 也占用这 3 字节。下表列出普通密码登录的整包字节数。[SCRAM 增强认证](mqtt-enhanced-auth.md)的成功 CONNACK 在表中数值上再增加 65 字节，还需单独预留 AUTH 挑战的空间。

| Client ID | 服务端心跳 | 最小成功响应 | 含 Topic Alias Maximum |
| --- | --- | ---: | ---: |
| 客户端指定 | 未配置 | 21 | 24 |
| 客户端指定 | 已配置 | 24 | 27 |
| Broker 分配 | 未配置 | 47 | 50 |
| Broker 分配 | 已配置 | 50 | 53 |

如果客户端的 Maximum Packet Size 只够最小响应，Broker 省略[上行主题别名上限](mqtt-topic-alias.md)。若无法同时容纳已配置的间隔和必要的[分配 ID](mqtt-assigned-id.md)，在注册会话和登记遗嘱前拒绝连接，原有会话保持不变。能容纳 5 字节失败响应时返回 CONNACK `0x95`，否则直接关闭连接。

## 自动复验

- `make test-keep-alive` 运行[真实报文和重启测试](../tests/test_keep_alive.py)，覆盖心跳续期、异常断开、遗嘱、离线消息和接收上限。
- `python3 tests/paho_recovery.py -v` 验证 TCP、双向 TLS、WS 和双向认证 WSS。
- `make test-browser` 验证三种配置的节点展示和 Chrome 原生 WS、WSS 连接。
