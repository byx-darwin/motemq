# MQTT TLS 与双向证书认证

主监听器只绑定 `127.0.0.1`。可按需启用同一证书策略的[私网设备监听器](mqtt-311.md)。下表说明主监听器的工作模式。可按需并行启用 [WS、WSS 和额外的明文 TCP 端口](mqtt-websocket.md)。管理服务和状态端口独立运行。`make status` 中的 `mqttTransport` 显示主监听器模式，`mqttListeners` 和控制台节点信息显示全部 MQTT 监听器。

| `MOTEMQ_TLS_MODE` | 默认端口 | 客户端需要提供 |
| --- | --- | --- |
| `off`（默认） | 1883 | 测试用账户密码或 SCRAM 证明，明文传输 |
| `server` | 8883 | MQTT 账户密码或 SCRAM 证明，客户端还需验证服务端证书 |
| `mutual` | 8883 | 已绑定的客户端证书、对应私钥及 MQTT 账户凭据，双方验证证书 |

MQTT 3.1.1 使用账户密码。[SCRAM 增强认证](mqtt-enhanced-auth.md)适用于 MQTT 5.0，也要遵循证书绑定。启用 SCRAM 后认证策略使用格式 3，后续绑定证书仍保留格式 3。

**已有数据库请先停机备份整个 `MOTEMQ_DATA_DIR`。** 默认目录为 `.local/broker`。原策略为格式 1 时，首次绑定会将它升级至格式 2，之前仅支持密码的 Broker 会拒绝读取。解绑不会降低格式版本。需要回退时请停机，保留当前目录，在独立目录恢复升级前的备份，并指向该目录运行旧版。备份后的权限变更和消息不会自动合并。

## 启动加密监听

在项目根目录运行。下例的文件名需要替换为实际路径。请将密钥放在仓库之外，限制为服务账户可读。服务端证书的 SAN 需包含客户端连接时校验的主机名或 IP 地址。

```sh
export MOTEMQ_TLS_MODE=server
export MOTEMQ_TLS_CERT="$HOME/motemq-pki/broker-chain.pem"
export MOTEMQ_TLS_KEY="$HOME/motemq-pki/broker.key"
make run-broker
```

- `MOTEMQ_TLS_CERT` 为 PEM 证书链，首先是服务端证书，再按顺序附上中间证书。`MOTEMQ_TLS_KEY` 为单个匹配的未加密 PEM 私钥。客户端单独配置可信服务端 CA，启用证书链与主机名验证。
- 如需双向认证，停止上述进程，在相同环境中执行下面的命令。`MOTEMQ_TLS_CLIENT_CA` 为签发客户端证书的受信任 CA 根证书 PEM 集合。仅在 `mutual` 下配置。
- 可将 `make run-broker` 换成 `make dev` 同时启动控制台。设置 `MOTEMQ_MQTT_PORT` 可覆盖默认端口。模式、服务端密钥、证书链或客户端信任根变更后需重启 Broker。启动脚本不会把这些设置写入开发凭据文件，重启时需保留环境变量。

```sh
export MOTEMQ_TLS_MODE=mutual
export MOTEMQ_TLS_CLIENT_CA="$HOME/motemq-pki/client-root.pem"
make run-broker
```

## 为账户绑定和轮换证书

在另一终端进入同一项目目录，使用运行 Broker 的系统用户和相同的 `MOTEMQ_DATA_DIR`。如已有 `reader` 账户，跳过创建和授权步骤。以下 ACL 命令会替换该账户原有规则。

```sh
target/debug/motemqctl auth add reader
target/debug/motemqctl auth acl reader 'allow:sub:test/+'
target/debug/motemqctl auth bind-cert reader "$HOME/motemq-pki/reader.pem"
target/debug/motemqctl auth list
```

`bind-cert` 只接收单张 PEM 客户端叶证书。CLI 在本机解析证书并对 DER 内容计算 SHA-256，Broker 仅保存指纹。客户端私钥始终留在客户端。每张证书最多绑定一个账户，每个账户最多绑定 32 张证书。管理命令与[其他授权命令](mqtt-auth.md)共用本机 Unix 套接字。

用 MQTT 5.0 客户端连接配置的端口，校验服务端身份，提交客户端证书链，再使用 `reader` 的用户名和密码订阅 `test/+`。首次绑定会断开该账户原有的纯密码连接。开启双向认证后，包括 `local` 在内的每个账户都需要绑定证书才能登录。

轮换时，先从 `auth list` 中的 `users.reader.certificates` 记录旧证书指纹，再绑定新证书。用另一个 Client ID 验证新证书可以登录后，移除旧指纹。

```sh
target/debug/motemqctl auth bind-cert reader "$HOME/motemq-pki/reader-new.pem"
target/debug/motemqctl auth list
# 确认新证书能连接后，将 OLD_SHA256 替换成旧证书的 64 位十六进制指纹
target/debug/motemqctl auth unbind-cert reader OLD_SHA256
```

解绑会断开使用该指纹的连接，保留同账户其他有效证书的连接。更换证书后可以用同一账户、原 Client ID 和 `Clean Start = 0` 恢复仍在有效期内的会话。[会话过期和 QoS 1 重投规则](mqtt-sessions.md)保持不变。**移除最后一个指纹后，账户仍要求证书，即使切回 TCP 或单向 TLS 也不能只凭密码登录。** 重新绑定有效证书后可通过双向 TLS 恢复接入。

## 错误定位与验收

| 现象 | 检查项 |
| --- | --- |
| Broker 启动失败 | 核对模式、PEM 路径、私钥匹配和客户端 CA。关闭 TLS 时应清除其他 `MOTEMQ_TLS*` 选项。配置错误不会回退至明文 |
| TLS 握手失败 | 核对证书有效期、用途、签发链和服务端名称。双向认证要求客户端出示可信证书。此时尚未进入 MQTT，不会返回 CONNACK |
| CONNACK 返回 `0x87` | 检查证书是否绑定到目标账户、会话归属和待重投消息的主题授权。绑定成功只表示已登记指纹，证书有效性在握手时检查 |
| CONNACK 返回 `0x86` 或 `0x8A` | 分别核对账户凭据与启用状态、Client ID 黑名单 |

[传输实现](../apps/broker/src/transport.rs)使用 Tokio 和 rustls，启用 TLS 1.2 与 1.3。双向模式使用 [WebPkiClientVerifier](https://docs.rs/rustls/latest/rustls/server/struct.WebPkiClientVerifier.html) 验证客户端证书，并关闭 TLS 会话恢复以便每次连接重新验签。握手超时为 5 秒，与普通连接共用[并发连接名额](mqtt-rate-limits.md)，默认共 256 个。证书有效期按握手时刻检查，当前没有 CRL、OCSP 或按到期时间主动断开连接的功能。需要立即撤销接入时使用解绑或停用账户。

在已安装 `openssl` 的环境中运行 `make test-tls`，会在临时目录创建短期测试证书，验证真实 MQTT 握手、凭据、ACL、轮换、异常退出后的重投以及错误配置。TLS 1.3 用例要求 Python 的 `ssl.HAS_TLSv1_3` 为真。`make test-browser` 检查 TCP、mTLS 和四端口并行时的节点显示，使用 Chrome 进行 WS 和 WSS 收发。使用安装了 `paho-mqtt==2.1.0` 的 Python 运行 `python3 tests/paho_recovery.py -v` 可复验 TCP、双向 TLS、WS 和双向 WSS 客户端互操作。

使用 `make bench-mqtt MQTT_LOAD_ARGS="--tls --capacity --clients 10000 --pairs 5000 --messages 4"` 测试临时服务器证书、满额拒绝和全员重连。加上 `--durable` 可以同时验证持久会话。测试只使用本机回环端口，证书由临时 CA 签发。测量条件、资源要求与版本见[并发接入与 TLS 实测](mqtt-concurrency.md)。

TLS 仅覆盖 MQTT 连接。本机管理 HTTP、状态通道以及 Fjall 中的消息正文仍未加密。
