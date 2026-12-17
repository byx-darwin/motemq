# MQTT 5.0 WebSocket 与 WSS 接入

同一个 MoteMQ Broker 可同时接收 TCP、TLS、WS 和 WSS 连接。各端口共用 MQTT 账户、主题授权、Client ID、订阅、路由和 Fjall 会话库。WS 和 WSS 只绑定 `127.0.0.1`。原生 MQTT 可单独启用[私网设备监听器](mqtt-311.md)。

## 先用浏览器收发消息

在项目根目录执行以下命令。示例使用默认开发设置，未启用 TLS。

```sh
MOTEMQ_ALLOW_DIAGNOSTIC=1 MOTEMQ_WS_PORT=8083 make dev
```

1. 用本地管理账户登录 [MoteMQ 控制台](http://127.0.0.1:18083/)，在「节点信息」核对 TCP 1883 和 `ws://127.0.0.1:8083/mqtt`。打开「诊断工具」下的 [WebSocket 客户端](http://127.0.0.1:18083/websocket)。
2. 保留自动生成的调试 ID，填写 MQTT 用户名 `local` 和本机 `.local/dev.json` 中的 `MOTEMQ_MQTT_PASSWORD`。不要填管理密码。断开时可切换 MQTT 5.0 与 3.1.1，连接后版本固定。页面只列出当前节点的本机 WebSocket 监听器，优先选 WSS。双向 TLS 还需浏览器提供绑定的客户端证书。此页面使用密码认证，未提供 SCRAM 协商。
3. 点击「连接」，看到 CONNACK 成功后，订阅 `local/+`，QoS 选 2。收到 SUBACK 后再发消息。可选 UTF-8、JSON、HEX 或 Base64 输入，普通消息允许空正文。发送保留消息会覆盖原值，删除请到保留消息页核对。

**调试连接使用临时会话。5.0 启用 Clean Start，会话期限为 0。3.1.1 启用 Clean Session。请使用专用 ID，避免清除同 ID 的离线会话。** 断线后需手动重新连接和订阅。离开页面或退出登录将清理连接和记录。页面每 5 秒请求一次诊断配置，发现登录标识变更时也会清理。最多显示最近 100 条记录，Base64 正文合计上限为 1 MiB。

在另一个标签页打开[日志追踪](mqtt-trace.md)，先创建 `local/#` 主题任务，再进行发布和订阅。若要核对连接和认证原因码，请在连接前按客户端 ID 建立追踪任务。

## 与 MQTTX 互发消息

在上述环境中，用 [MQTTX](https://mqttx.app/) 桌面版另建一条 MQTT 5.0 连接。选择 TCP、`127.0.0.1`、端口 `1883`，填写同一 MQTT 账户及密码。使用与网页不同的 ID，例如 `mqttx-local-test`。保持 Clean Start 开启、会话期限 0、保留消息关闭。只使用本机测试凭据，TCP 和 WS 会明文传输。

| 发布端 | 操作 | 订阅端核对 |
| --- | --- | --- |
| MQTTX | 对 `local/sensor` 发布 `{"temp":24}`，QoS 1 | 网页在「收到」一行查看正文，选 JSON，核对 `temp` 为 24 |
| 网页 | 先在 MQTTX 订阅 `local/room`，QoS 2。然后从网页向该主题发 HEX `00 FF 80`，QoS 2 | 网页查看 PUBCOMP，MQTTX 以 HEX 显示正文，核对 3 字节 |

PUBACK 或 PUBCOMP 说明 Broker 已处理发布，实际送达要在另一端核实。验证[共享订阅](mqtt-shared.md)时，先取消覆盖同一主题的普通订阅，再让两端订阅 `$share/workers/local/+`。从第三条连接连续发布带序号的消息，每条消息应只由组内一端收到。

## 加密连接与多端口

先准备[服务端证书和私钥](mqtt-tls.md)。以下配置同时启用 TLS 和 WSS，假设没有设置额外的明文端口。

```sh
export MOTEMQ_ALLOW_DIAGNOSTIC=1
export MOTEMQ_TLS_MODE=server
export MOTEMQ_TLS_CERT="$HOME/motemq-pki/broker-chain.pem"
export MOTEMQ_TLS_KEY="$HOME/motemq-pki/broker.key"
export MOTEMQ_WSS_PORT=8084
make dev
```

客户端使用 `wss://127.0.0.1:8084/mqtt`。内置调试页面固定连接 `127.0.0.1`，服务端证书需包含该 IP 地址。浏览器需信任签发 CA。双向认证时将模式改为 `mutual`，再配置 `MOTEMQ_TLS_CLIENT_CA` 并为 MQTT 账户绑定客户端证书。TLS 和 WSS 使用相同的证书策略。绑定了证书的账户无法改走明文端口绕过验证。

如需四种方式一起联调，先停掉上面的进程，保留相同的 TLS 环境变量，再运行以下命令。**TCP 和 WS 明文传输密码与消息，仅使用本机测试凭据。**

```sh
MOTEMQ_TCP_PORT=1883 MOTEMQ_WS_PORT=8083 make dev
```

| 设置 | 含义 |
| --- | --- |
| `MOTEMQ_MQTT_PORT` | 主监听器。TLS 模式为 `off` 时默认 TCP 1883，`server` 或 `mutual` 时默认加密端口 8883 |
| `MOTEMQ_TCP_PORT` | 主监听器加密时，可额外指定明文 TCP 端口 |
| `MOTEMQ_WS_PORT` | 显式开启明文 WS，示例端口 8083 |
| `MOTEMQ_WSS_PORT` | 显式开启 WSS，示例端口 8084，要求 TLS 模式为 `server` 或 `mutual` |
| `MOTEMQ_ALLOW_DIAGNOSTIC` | 管理服务启动时设为 `1` 授予诊断权限，默认关闭。启用后仍需独立配置 WS 或 WSS，并通过 MQTT 登录和主题授权 |
| `MOTEMQ_WS_ORIGINS` | 可选，替换 WS 和 WSS 的默认来源列表。用逗号分隔精确的 HTTP 或 HTTPS 来源，例如 `http://127.0.0.1:18083,http://localhost:5173` |

额外端口默认关闭。本机回环地址上的各监听器必须使用不同的非零端口，且不能与管理服务或状态通道冲突。配置错误时先修正再启动。变更监听器需要重启 Broker。状态中的 `mqttPort` 和 `mqttTransport` 保留主监听器信息，`mqttListeners` 按主监听器在前的顺序返回协议、绑定地址、端口、路径和是否需要客户端证书。

## 浏览器来源与握手

- 默认允许 `http://127.0.0.1:18083` 和 `http://localhost:18083`。管理端口随 `MOTEMQ_API_PORT` 调整。还允许与对应监听器相同的本机来源，例如 WS 的 `http://127.0.0.1:8083` 或 WSS 的 `https://localhost:8084`，以兼容 Paho 等客户端生成的 Origin。
- 自定义来源只写协议、主机及需要的端口，不加路径、尾斜杠或通配符。来源不匹配时返回 HTTP 403。未发送 Origin 的原生客户端可以握手。所有客户端都需要通过 [MQTT 鉴权与授权](mqtt-auth.md)。
- 固定路径为 `/mqtt`，其他路径返回 HTTP 404。客户端必须提供小写 `mqtt` 子协议，缺失时返回 HTTP 400。服务端选择并返回 `mqtt`。按照 [MQTT 5.0 第 6 章](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) 和 [RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html) 处理二进制数据、分片、合包和控制帧。文本消息将导致连接关闭。
- TLS 握手、WebSocket 升级和首个 MQTT CONNECT 各有 5 秒时限。单个 WebSocket 消息及单帧上限为 256 KiB，单个入站 MQTT 报文上限仍为 64 KiB。全部监听器共享[连接名额和速率额度](mqtt-rate-limits.md)，并发名额默认为 256。
- 跨端口续接仍需原账户和相同 Client ID，按[持久会话规则](mqtt-sessions.md)使用 Clean Start 为 0 重连。重复在线 ID 会被拒绝。

## 回归测试

`make test-diagnostic` 在独立测试环境中验证诊断权限、真实 Chrome 收发、拒绝原因、退订、断开和跨标签页的会话清理。`make test-browser` 另覆盖未授权访问、未启用监听器和其他管理页面。

`make test-websocket` 使用本机临时端口、临时证书和独立数据目录验证四端口收发、握手、来源、证书绑定、撤权及跨端口重启恢复。安装 paho-mqtt 2.1.0 后可执行 `python3 tests/paho_recovery.py -v` 验证 TCP、双向 TLS、WS 和双向 WSS 的客户端互通。

## 独立客户端兼容性验收

在项目根目录运行 `make test-compat`。安装项目构建依赖和本机 Chrome，并启动本机 Docker。此命令只构建一次项目，随后按两种客户端和两个协议版本依次启动四个独立的临时环境。每次使用单独的 Broker、管理服务、数据目录、随机端口、凭据和测试证书。测试核对双方实际协商的协议版本。四组均通过时命令返回成功。使用 `make test-compat-311` 可单独验证两种外部客户端以 3.1.1 接入、网页以 5.0 接入的场景。

| 单独复验 | 默认客户端 | 验收内容 |
| --- | --- | --- |
| `make test-mqttx` | [MQTTX CLI 1.13.3](https://hub.docker.com/r/emqx/mqttx-cli/tags) | TCP 与网页双向收发、共享订阅 |
| `make test-emqtt` | [emqtt 1.15.1](https://github.com/emqx/emqtt) | TCP 与网页双向收发、共享订阅 |

[测试入口](../tests/compat.py)按 SHA-256 摘要固定 Docker 镜像，首次使用缺失的镜像时会从 Docker Hub 拉取。emqtt 使用 `emqx/emqtt-bench:0.6.4` 附带的 Erlang 运行时和客户端库执行[验收脚本](../tests/diagnostic_emqtt.escript)，不会启动压测或 EMQX Broker。macOS 上通过 Docker Desktop 的 `host.docker.internal` 连接本机，原生 Linux 上使用宿主机网络。Broker 仍只监听 `127.0.0.1`。测试结束后移除临时容器，保留镜像供下次使用。

[浏览器联调](../tests/browser_diagnostic.py)对两端执行相同的检查。

1. 外部客户端用 QoS 1 向 `local/sensor` 发布 `{"temp":24}`，网页通过 WSS 接收并解析 JSON。测试在临时节点创建[转发规则](mqtt-rules.md)，当 `temp` 大于 20 时，网页还应从 `local/warm` 收到 QoS 1 消息 `{"temperature":24}`。同一条上报还会触发[Webhook](mqtt-webhooks.md)，本机接收器核对投递编号、来源主题及提取结果。
2. 网页用 QoS 2 向 `local/room` 发布 `00 FF 80`。外部客户端检查主题、QoS 和原始字节。独立 TLS 客户端另行核对正文。
3. 网页改用 WS，与外部客户端加入 `$share/console/local/#`。第三个客户端通过 TLS 发布 `local/jobs/0` 至 `local/jobs/3`。双方应各收到两条，编号交替、互补且无重复。终端显示双方实际收到的编号。

截图默认按运行分目录保存。内置诊断使用 `.local/browser/run-<UTC>-<随机串>/diagnostic/`。外部客户端使用该次运行目录中 `compat/` 下的 `mqttx/`、`emqtt/`、`mqttx-311/` 和 `emqtt-311/`，包含桌面、窄屏和共享订阅状态。`make check` 不会自动运行这两套外部客户端测试。

### 使用本机客户端

可通过环境变量分别指定本机程序，值为命令名或可执行文件路径。`MOTEMQ_TEST_EMQTT` 指向 Erlang 的 `escript`。`ERL_LIBS` 指向包含 `emqtt/ebin`、`gun/ebin`、`cowlib/ebin` 等已编译目录的父目录，目录名可以带版本号。

```sh
MOTEMQ_TEST_MQTTX=mqttx make test-mqttx
ERL_LIBS=/path/to/compiled/lib MOTEMQ_TEST_EMQTT=escript make test-emqtt
MOTEMQ_TEST_MQTTX=mqttx MOTEMQ_TEST_EMQTT=escript ERL_LIBS=/path/to/compiled/lib make test-compat
```

单独指定一个程序时，另一个客户端仍按默认方式运行。两者都指定时无需 Docker。显式指定的程序不可用会导致对应测试失败。原有 `make test-diagnostic` 仍支持一次指定一个客户端。
