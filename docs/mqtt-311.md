# MQTT 3.1.1 与局域网设备接入

MoteMQ 单机 Broker 按每次 CONNECT 的协议级别选择 [MQTT 3.1.1](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html) 或 [MQTT 5.0](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)。同一监听端口可以同时接收两种客户端，使用同一套路由、授权和 Fjall 会话库。MQTT 3.1 暂未接入。

## 先在本机互发消息

1. 在仓库根目录运行 `MOTEMQ_ALLOW_DIAGNOSTIC=1 MOTEMQ_WS_PORT=8083 make dev`。从本机 `.local/dev.json` 读取管理口令与独立的 MQTT 口令，使用测试数据。
2. 在 [WebSocket 客户端](http://127.0.0.1:18083/websocket)选择 MQTT 5.0，使用 `local` 及 MQTT 口令连接，订阅 `local/meter01/up`，QoS 1。
3. 在另一个终端创建演示设备账户，按提示输入独立的测试口令。若账户已存在，请先核对其用途。`auth acl` 会替换该账户的全部规则。

```sh
target/debug/motemqctl auth add meter01
target/debug/motemqctl auth acl meter01 'allow:pub:local/meter01/up' 'allow:sub:local/meter01/down'
```

4. 在本机用 MQTTX 或下方示例模拟设备。实体设备使用下一节的私网地址。设备与网页使用不同的 Client ID。在[客户端详情](http://127.0.0.1:18083/clients)核对实际协议、连接端口、账户和心跳。
5. 网页应收到 `{"temperature":24}`。在 60 秒内向 `local/meter01/down` 发布 UTF-8 文本 `ping`，QoS 1，关闭保留。示例收到后向上行主题回复 `pong` 并退出。手动使用 MQTTX 时需要自己发送回复。

| 设备参数 | 本机演示值 |
| --- | --- |
| MQTT 版本 | 3.1.1，协议级别 4 |
| 传输与地址 | TCP，`127.0.0.1:1883` |
| 用户名 | `meter01` |
| Client ID | 使用独立的测试 ID，如 `meter01-lab` |
| Clean Session | 开启，临时会话。测试离线恢复时关闭并固定 Client ID |
| Keep Alive | 30 秒 |
| 订阅 | `local/meter01/down`，QoS 1 |
| 发布 | `local/meter01/up`，QoS 1 |

可选的 [Python 示例](../examples/device_311.py)使用 Paho 2.1.0，自动生成临时 ID。它会先等待订阅成功，再上报温度。它只响应本次连接收到的非保留 `ping`，不执行任意指令。

```sh
python3 -m venv .local/device-venv
.local/device-venv/bin/python -m pip install paho-mqtt==2.1.0
.local/device-venv/bin/python examples/device_311.py
```

也可以先断开网页连接，将协议切换为 MQTT 3.1.1，再用另一个客户端调试。网页始终使用临时会话，复用已有设备的 ID 可能清除该设备的离线会话。

## 单独开启设备监听端口

默认所有监听器只绑定 `127.0.0.1`。`MOTEMQ_DEVICE_BIND` 为 Broker 增加一个原生 MQTT 监听器，沿用主监听器的 TCP、TLS 或双向 TLS 模式。管理 HTTP、状态端口、WS、WSS 和额外的明文 TCP 监听器仍留在本机。账户、连接额度、限流和 Client ID 在各监听器间共享。

推荐在隔离的测试网使用 TLS。先按 [TLS 指南](mqtt-tls.md)准备证书，证书必须包含设备实际验证的主机名或 IP。保留上面创建设备账户时使用的数据目录。停止前一个开发实例，将下例地址改成本机网卡已配置的私网 IPv4，将证书路径换成真实文件。

```sh
MOTEMQ_DEVICE_BIND=192.168.10.20:8883 \
MOTEMQ_TLS_MODE=server \
MOTEMQ_TLS_CERT="$HOME/motemq-pki/server-chain.pem" \
MOTEMQ_TLS_KEY="$HOME/motemq-pki/server-key.pem" \
MOTEMQ_ALLOW_DIAGNOSTIC=1 MOTEMQ_WS_PORT=8083 make dev
```

在另一终端运行 `make status`，核对 `mqttListeners` 中的 `address`、`port`、`transport` 和 `mutualTls`。节点信息页面也列出实际地址。若地址不可绑定，Broker 启动失败。开发脚本允许管理服务独立运行，因此应确认 Broker 在线。

- 允许 `127.0.0.1` 或私网 IPv4（`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`）和非零端口。拒绝通配地址、域名、IPv6、重复的监听地址与端口组合以及管理和状态端口号。不同 IP 可以复用 8883。
- 绑定地址只选择本地网络接口。请用防火墙限制来源，只向测试设备开放该端口。没有启用 TLS 时，设备端口随主监听器使用明文 TCP，口令和消息均可被读取。请仅在隔离测试网使用一次性凭据。
- 在设备侧配置 TLS 信任链，保留服务器身份校验。双向 TLS 还要配置客户端证书、私钥，并预先为 MQTT 账户[绑定证书](mqtt-tls.md#为账户绑定和轮换证书)。不要把 `.local/dev.json` 或 Broker 私钥复制到设备。
- 在第二台电脑上也可用 `python3 examples/device_311.py --host 192.168.10.20 --port 8883 --ca /path/to/ca.pem` 做连通性检查。双向 TLS 增加 `--cert` 和 `--key`。示例仅允许本机回环地址使用明文。
- 结束联调后移除 `MOTEMQ_DEVICE_BIND`，重启 Broker，确认设备地址已从列表中消失。不要用 `0.0.0.0` 表示关闭。

## 会话与协议差异

| 场景 | 本版行为 |
| --- | --- |
| Clean Session 为 1 | 丢弃原会话，断开后清除临时会话。空 ID 只在此模式下接受，服务端分配的 ID 不随 3.1.1 CONNACK 返回 |
| Clean Session 为 0 | 必须提供固定非空 ID。会话不自动到期，按[单机容量](mqtt-sessions.md#存储与容量)限制。用同一账户、同一 ID 且开启清理会话再连接，可清除旧会话 |
| 跨版本续接 | 同一账户可使用仍有效的离线会话。MQTT 5.0 要设置 `Clean Start = 0`，并明确指定后续会话期限。在线 ID 冲突时拒绝新连接 |
| 消息交付 | 支持 QoS 0/1/2、保留消息、遗嘱和通配符。`$share/组名/过滤器` 是 MoteMQ 在 3.1.1 上提供的[扩展](mqtt-shared.md) |
| 5.0 发往 3.1.1 | 保留主题与消息原始字节，出站不编码属性和属性长度。Broker 仍按期限淘汰未发送的过期消息。需要响应主题、关联数据等属性时请使用 5.0 |
| 心跳与认证 | 3.1.1 使用客户端 Keep Alive，支持用户名密码和证书绑定。服务端心跳覆盖、主题别名、订阅标识符及 SCRAM 仅适用于 MQTT 5.0 |
| 拒绝与关闭 | 3.1.1 的 CONNACK 用 1 至 5 表示不支持协议级别、ID 不可用、服务不可用、凭据错误、未获授权。SUBACK 用 `0x80` 表示失败，UNSUBACK 仅含报文编号。拒绝发布、踢除和撤权需要关闭连接时，不向 3.1.1 客户端发送 MQTT 5 错误确认或 DISCONNECT |

## 验收

- `make test-mqtt-311` 使用独立报文、真实套接字、临时证书和进程重启，验证版本互通、权限、双向 QoS、持久会话和可选设备端口。
- `make test-compat-311` 使用 MQTTX 和 emqtt 连接 3.1.1，与网页 5.0 客户端收发并分担任务。`make test-compat` 同时覆盖外部客户端使用 5.0 的情况。[运行要求](mqtt-websocket.md#独立客户端兼容性验收)包含 Chrome 和 Docker 或本机客户端。
- `make build` 后运行 `.local/device-venv/bin/python tests/paho_311.py -v` 可验证上方示例。测试使用临时 TLS 证书、设备专用账户及独立的 5.0 对端。
- 自动化验收使用回环地址。实体设备验收还需核对固件、证书链、网络可达性、断网重连、Broker 重启后的补发和设备端回执。
