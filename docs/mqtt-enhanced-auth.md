# MQTT 5 增强认证与在线重新认证

单机 Broker 的托管账户可以选择 `SCRAM-SHA-256`。客户端通过 CONNECT 和 AUTH 交换挑战与证明，用 CONNACK 中的签名核验服务端。连接建立后可以原地重新认证，保留 Client ID、订阅、主题别名和在途消息。TCP、TLS、WS、WSS 共用这一流程。

**升级前先停机备份整个 `MOTEMQ_DATA_DIR`**，默认目录为 `.local/broker`。首次成功创建或切换 SCRAM 账户会将 Fjall 中的 MQTT 认证策略升级到格式 3。旧 Broker 无法打开这个策略。回退时请停机保留新目录，在独立目录恢复升级前的备份，再让旧版指向恢复目录。备份后的消息和策略变更不会自动合并。

## 在本机验证

在项目根目录执行 `make run-broker`。另开终端，用同一系统用户和同一数据目录创建独立测试账户。以下示例仅连接本机默认 TCP 端口，口令在终端输入。请使用随机测试口令。SCRAM 不加密业务消息，正式接入请配置 [TLS 或双向 TLS](mqtt-tls.md)。

```sh
target/debug/motemqctl auth add station --scram
target/debug/motemqctl auth list
python3 -m venv .local/scram-venv
.local/scram-venv/bin/python -m pip install scramp==1.4.6
.local/scram-venv/bin/python examples/enhanced_auth.py station
```

[示例程序](../examples/enhanced_auth.py)使用 [Scramp](https://pypi.org/project/scramp/1.4.6/) 生成客户端证明并校验服务端签名，成功后依次输出 `CONNACK verified` 和 `Re-authentication verified`。端口可用 `MOTEMQ_MQTT_PORT` 指定。示例不需要主题权限。新建账户默认禁止发布和订阅，需要时另行[配置 ACL](mqtt-auth.md)。

## 账户与换密

| 场景 | 操作和影响 |
| --- | --- |
| 新建专用账户 | `motemqctl auth add NAME --scram`。列表中该账户显示 `authentication_method` 为 `SCRAM-SHA-256` |
| 将已有托管账户切换到 SCRAM | `motemqctl auth passwd NAME --scram`。重新输入口令，会断开已有连接，保留原 ACL、证书绑定、启停状态和未过期的会话。先确认设备 SDK 能处理 AUTH |
| SCRAM 换密 | 仍使用 `passwd NAME --scram`。省略选项会被拒绝，普通 CONNECT 密码登录也会被拒绝 |
| 其他账户 | 未切换的账户沿用原有认证方式。开发账户 `local` 继续使用环境变量口令。控制台账户与 MQTT 账户分开管理 |

用户名沿用 128 字节上限，口令长度为 12 至 256 字节。两者均要求 UTF-8 且已经符合 SASLprep 规范化形式。CLI 或[控制台管理服务](mqtt-auth.md#控制台操作)为每次设置生成 16 字节随机盐，以 PBKDF2-HMAC-SHA-256 计算 600,000 轮，只把盐、StoredKey 和 ServerKey 交给 Broker。旧 Argon2id 摘要无法转换成这些密钥。备份和数据目录中含有敏感验证材料，请限制访问权限。

## 客户端交换顺序

本实现采用 [MQTT 5.0 第 3.15 和 4.12 节](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) 的客户端先发流程。每一步都携带相同的 Authentication Method（`0x15`）。Authentication Data（`0x16`）直接承载相应的 SCRAM 消息字节，编码按 [RFC 5802](https://www.rfc-editor.org/rfc/rfc5802.html) 和 [RFC 7677](https://www.rfc-editor.org/rfc/rfc7677.html) 执行。

| 方向 | 首次登录 | 在线重新认证 | Authentication Data |
| --- | --- | --- | --- |
| 客户端发起 | CONNECT | AUTH `0x19` | client-first，含账户名和新的随机值 |
| 服务端挑战 | AUTH `0x18` | AUTH `0x18` | server-first，含组合随机值、盐和迭代次数 |
| 客户端证明 | AUTH `0x18` | AUTH `0x18` | client-final，含通道绑定字段、组合随机值和证明 |
| 服务端接受 | CONNACK `0x00` | AUTH `0x00` | server-final，客户端须校验签名 |

- 使用非 PLUS 机制，GS2 头支持 `n,,` 或 `y,,`，不支持另行指定授权身份。用户名里的逗号编码为 `=2C`，等号编码为 `=3D`。可省略 MQTT User Name，若提供则须与解码后的账户名相同。不要设置 Password 标志。
- 每段入站 SCRAM 数据最多 4096 字节，客户端随机值为 1 至 512 个不含逗号的可打印非空格 ASCII 字符。服务端另加 24 个随机字节的 Base64 编码。每次交换使用新的随机值。挑战能反映账户是否可用，请限制监听器的访问范围。
- 首次认证成功前只接受下一步 AUTH 或客户端 DISCONNECT。Broker 在注册时复核凭据、账户、证书、封禁与会话归属。失败不会重置旧会话、投递离线消息或登记新遗嘱。
- 只有已协商此机制的连接才可发起在线重新认证。必须使用原账户，不允许并发启动第二轮。等待证明期间按原有权限收发消息，改密、停用、封禁和证书撤销继续生效。
- 挑战等待时间为 5 秒，独立于[心跳](mqtt-keep-alive.md)。PINGREQ、业务流量和分段报文不会延长这一期限。初次超时关闭连接，在线超时按认证失败断开。
- 成功 CONNACK 的方法和签名共占 65 个额外字节，优先保留必要字段，再考虑可选的 Topic Alias Maximum。AUTH 挑战的长度还取决于客户端随机值，设置 Maximum Packet Size 时须同时容纳两种响应。

## 排错与复验

首次认证失败通常收到 CONNACK，在线失败收到 DISCONNECT，随后连接关闭。若连失败响应也超过允许的整包大小，服务端直接关闭连接。

| 原因码 | 检查项 |
| --- | --- |
| `0x8C` | CONNECT 指定了不支持的认证方法 |
| `0x81` / `0x82` | 报文格式、重复属性、缺少方法、阶段错误或中途改变方法 |
| `0x86` / `0x87` | 账户启停、认证模式、证明、证书绑定、会话归属或重新认证时限 |
| `0x8A` | Client ID 被封禁 |
| `0x95` | 调大客户端 Maximum Packet Size，使用原来的 Client ID 重新连接 |
| `0x97` / `0x9F` | 检查[认证失败额度、接入速率](mqtt-rate-limits.md)和节点容量，等待恢复后再试 |

运行 `make test-enhanced-auth` 使用[独立 Python 报文测试](../tests/test_enhanced_auth.py)验证真实连接、双向签名、证书绑定、权限、重放拒绝和 Fjall 重启恢复。这组测试只用标准库及项目原有的 OpenSSL 测试工具，不依赖示例的 Scramp 包。
