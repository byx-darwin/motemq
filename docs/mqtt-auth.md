# MoteMQ 单机 MQTT 认证与授权

本机 Broker 支持用户名和密码登录，也可按账户启用 [SCRAM-SHA-256 增强认证](mqtt-enhanced-auth.md)。Broker 用有序 ACL 分别限制发布与订阅，按完整 Client ID 检查黑名单。MQTT 身份与控制台账户相互独立。MQTT 身份可通过本机命令行或具备访问控制权限的管理服务维护。控制台可查询指标和[客户端会话](mqtt-clients.md)，踢除连接与[订阅维护](mqtt-subscriptions.md)需分别启用权限。

## 控制台操作

本机管理服务与 Broker 需使用相同的系统用户和 `MOTEMQ_DATA_DIR`。按[本机登录说明](../README.md)进入控制台。未开启访问控制时，普通监控账户看不到三个入口，直接访问页面会提示无权访问，策略接口返回 403。

| 启动方式 | 本地管理员权限 | 范围 |
| --- | --- | --- |
| `make dev` | 默认只有 `monitor:read` | 不接触 MQTT 策略 |
| `MOTEMQ_ALLOW_MQTT_AUTH_READ=1 make dev` | 增加 `mqtt-auth:read` | 查询账户、认证方式、证书要求和数量、主题规则、黑名单 |
| `MOTEMQ_ALLOW_MQTT_AUTH_WRITE=1 make dev` | 增加 `mqtt-auth:read` 和 `mqtt-auth:write` | 可修改本节点所有 MQTT 账户的策略，证书绑定与解绑仍由 CLI 管理 |

三个步骤可以用独立的测试账户验证。

1. [客户端认证](http://127.0.0.1:18083/authentication)中新建 `line-reader`，设置 12 至 256 字节的密码。新账户立即启用，但默认拒绝所有发布和订阅。可选择普通密码或 [SCRAM-SHA-256](mqtt-enhanced-auth.md)。换密时允许从普通密码切换到 SCRAM，不能反向切换。重置密码会断开该账户的已有连接，保留启停状态、规则和证书要求。`local` 的口令只能通过启动配置变更。
2. 在[客户端授权](http://127.0.0.1:18083/authorization)中编辑该账户。先添加拒绝订阅 `line/private`，再添加允许订阅 `line/+`。可用上下箭头调整先后顺序。点击「预览变更」逐条核对原规则和生效后的顺序，点击「继续编辑」可保留草稿。提交后，客户端能订阅 `line/+`，但不会收到 `line/private` 的消息。移除所有规则时，需在预览页明确勾选清空确认。
3. 在[黑名单](http://127.0.0.1:18083/banned-clients)中填写完整 Client ID，确认封禁后相应连接会断开。解除后需重新认证。封禁不影响该账户使用其他 ID 登录。停用账户会阻止整个账户登录。

每个页面从 Broker 读取同一份策略快照，在浏览器按原文筛选并按每页 20 条展示。提交时校验打开弹窗时的节点策略版本。命令行或其他管理会话在此期间修改任一策略，旧提交都会返回 409。返回列表核对最新状态后再编辑。成功提示包含新版本号、请求断开的连接数、移除的订阅和待发消息数。网络异常时不要盲目重试。

这两个开关独立于踢除、代订阅和保留消息管理。也可以只重启管理服务并在 `make run-server` 前设置开关，重新登录后生效。移除开关或设为 `0` 可关闭。管理服务仅监听本机 HTTP，修改密码时浏览器会将新口令发送至本机服务。请使用隔离开发环境，不要把该接口直接暴露到公网。首次修改旧库或启用 SCRAM 前请先停机备份。

## 管理接口

[接口定义](../proto/motemq/admin/v1/monitor.proto)使用 `/api/admin/v1/MqttAuthService/` 或 `/pb/admin/v1/MqttAuthService/` 作为前缀，后接下表方法名。均为 POST，遵循[管理服务会话和同源要求](architecture.md#管理端)。写入时 `expectedVersion` 必填，取自最近读取的 `version`，JSON 用十进制字符串，初始为 `"0"`。

| 方法 | 其余参数 | 说明 |
| --- | --- | --- |
| `GetPolicy` | 空对象，无需版本 | 获取版本、更新时间、账户列表及封禁 ID。不返回口令、摘要、盐、验证密钥或证书指纹 |
| `CreateAccount` | `username`、`password`、`scram` | 不允许覆盖同名账户 |
| `ResetPassword` | `username`、`password`、`scram` | 认证方式必须显式传入 |
| `SetAccountEnabled` | `username`、`enabled` | 启停状态必须显式传入 |
| `SetAcl` | `username`、`rules`、`clear` | 按顺序替换所有规则。单条如 `{"allow":true,"action":"sub","filter":"line/+"}`。操作为 `pub` 或 `sub`。仅在清空时传 `clear=true` 并提供空列表 |
| `SetBan` | `clientId`、`banned` | 布尔值为真时封禁，为假时解除 |

400 表示参数或策略不合法，401 表示未登录，403 表示无权操作或来源受限，409 表示策略已变化，429 表示管理服务的口令计算并发已达上限，503 表示控制通道不可用或结果无法确认。命令行保留原有语法，由 Broker 串行提交，命令行本身不需要传版本。

## 用两个独立身份收发消息

在项目根目录运行 `make run-broker`。另开终端进入同一目录，用启动 Broker 的系统用户执行以下命令。如果指定过 `MOTEMQ_DATA_DIR`，两个终端都要使用同一目录。以下名称用于新建测试账户。

```sh
target/debug/motemqctl auth add writer
target/debug/motemqctl auth add reader
target/debug/motemqctl auth acl writer 'allow:pub:test/#'
target/debug/motemqctl auth acl reader 'deny:sub:test/private' 'allow:sub:test/+'
target/debug/motemqctl auth list
```

创建时分别输入两个不同的测试口令。终端不回显，也可通过标准输入读取一行。口令为 12 至 256 字节，不能全为空白。命令行参数不接受口令。测试使用 `127.0.0.1:1883` 的 MQTT 5.0 TCP 连接，该示例使用默认明文模式，请勿使用客户凭据。加密接入见 [TLS 配置与证书轮换](mqtt-tls.md)。

1. 让 `reader` 以 Client ID `reader-01` 订阅 `test/+`，QoS 为 1。
2. 让 `writer` 以另一个 Client ID 分别向 `test/hello`、`test/private` 发布。两次发布均可获得确认，`reader` 只能收到第一条。
3. 使用 `reader` 发布 QoS 1 消息，或使用 `writer` 订阅。期望拒绝原因码为 `0x87`。新账户默认无发布和订阅权限。

## 认证失败限流

设置 `MOTEMQ_LIMIT_AUTH_FAILURES_PER_MINUTE` 可限制单个账户的失败频率。普通密码登录与 SCRAM 校验共用账户额度。额度不足时返回 `0x97`，可从节点详情区分凭据错误和限流拦截。详见[计数范围和恢复规则](mqtt-rate-limits.md)。

## 管理命令

以下命令均接在 `target/debug/motemqctl auth` 后。使用 Release 构建时将路径改为 `target/release/motemqctl`。

| 命令 | 行为 |
| --- | --- |
| `list` | 显示策略版本、生效时间、用户启停状态、按顺序排列的规则及黑名单。输出不含盐值或口令摘要 |
| `add NAME` | 创建已启用的独立身份，重复名称会被拒绝 |
| `add NAME --scram` | 创建仅使用 SCRAM 的身份。首次启用前停机备份，认证策略将升级至格式 3 |
| `passwd NAME --scram` | 将原有托管账户切换为 SCRAM 或更换 SCRAM 口令，断开已有连接。切换后禁止普通密码登录及无选项换密 |
| `bind-cert NAME CERT.pem` | 绑定单张客户端证书，之后该账户必须同时通过双向 TLS 和账户认证 |
| `unbind-cert NAME SHA256` | 删除指定指纹，断开使用该证书的连接。移除最后一张证书后需要重新绑定才能登录 |
| `passwd NAME` | 更换口令，断开该身份的已有连接。已停用的账户仍然停用 |
| `disable NAME`、`enable NAME` | 停用会断开现有连接，阻止新连接和新投递。恢复后需重新连接并认证 |
| `acl NAME 'allow:pub:site/#' 'allow:sub:site/+'` | 一次替换该账户全部发布和订阅规则。按顺序列出希望保留的所有规则，过滤器建议使用单引号 |
| `acl NAME --clear` | 清空该账户的规则并复核旧订阅与队列 |
| `ban CLIENT_ID`、`unban CLIENT_ID` | 按完整 Client ID 封禁或解除封禁。封禁会断开该 ID 的在线连接，拒绝后续连接并阻止新增投递 |

客户端发送空 ID 时，Broker 会为已认证的连接[分配新 ID](mqtt-assigned-id.md)。封禁 ID 仅阻止继续使用该 ID。要阻止同一账户改用其他 ID 登录，可停用该账户。

开发账户 `local` 沿用启动环境中的 `MOTEMQ_MQTT_PASSWORD`。其主题范围限定在 `local/` 下，可进一步收窄。开发账户可停用和恢复，改密需更新原开发配置后重启。即使停用，启动时仍需提供开发配置。

成功的写命令返回递增的 `version`、Unix 毫秒时间 `updated_ms`、移除的订阅数 `removed_filters`、移除的待发消息数 `removed_unsent` 和请求断开的连接数 `disconnects_requested`。命令返回时策略已生效，网络连接关闭可能稍后完成。命令超时后先用 `list` 查看实际版本。规则格式错误或校验失败不改变原策略。

## 投递与撤权

规则格式为 `allow|deny:pub|sub:过滤器`。每个操作由首条适用规则决定，未命中默认拒绝。订阅准入要求规则能覆盖整个请求过滤器，每次投递再按接收方和具体主题检查。根级通配符不能匹配以 `$` 开头的主题。支持 `+` 和末级 `#`。[共享订阅](mqtt-shared.md)按内部过滤器校验。例如订阅 `$share/workers/local/jobs/+` 需要对 `local/jobs/+` 的订阅权限。ACL 中不加 `$share/组名/`，组名不提供授权隔离。

| 场景 | Broker 行为 |
| --- | --- |
| 仅部分主题被拒 | 保留仍获准的通配符订阅，拦截拒绝范围内的消息。恢复授权后只接收新消息 |
| 整个过滤器被拒 | 移除该过滤器。重新放行后客户端需要重新订阅 |
| 已排队、尚未发送 | 复查最新规则和剩余订阅，删除失去授权的待发消息。接收窗口恢复后也不能发出已删除的内容 |
| 已发出、尚未收到 PUBACK 或 PUBREC | 不替客户端确认。撤权后断开受影响的在线连接，并保留在途记录。仍无权重投时拒绝续接。恢复授权后可在会话有效期内按原编号、DUP 为 1 重投 |
| 下行 QoS 2 已获成功 PUBREC | 只剩 PUBREL 与 PUBCOMP。即使主题授权被收回，已通过连接认证的原账户仍可结束该握手，不重发正文 |
| 停用账户或封禁 Client ID | 不再接收入队消息。原有会话和未完成投递继续按原期限处理，重新允许后仍需通过身份与 ACL 检查 |
| Client ID 已有有效持久会话 | 会话归创建它的身份所有。其他身份不能续接或通过 Clean Start 清空它。原身份可主动重置，过期后该 ID 可重新使用 |

普通密码 CONNECT 失败时，凭据无效或账户停用返回 `0x86`，已封禁的 Client ID 返回 `0x8A`，证书未绑定或不匹配、归属冲突或无法获准重投返回 `0x87`。发布 QoS 0 违反权限会断开连接。发布 QoS 1/2、订阅和取消订阅则通过相应确认报文返回拒绝原因。

## 存储、升级与边界

- [mqtt-auth](../crates/mqtt-auth/src/lib.rs) 维护账户、规则和黑名单。普通账户的新口令在命令行或管理进程中以独立随机盐和 Argon2id 计算摘要，使用 19 MiB 内存、2 次迭代、1 路并行，参数参考 [OWASP 密码存储建议](https://cheatsheetseries.owasp.org/cheatsheets/Password_Storage_Cheat_Sheet.html)。Broker 最多同时进行 4 次这类口令校验，繁忙时返回 `0x89`。
- [控制通道](../crates/mqtt-auth/src/control.rs) 使用数据目录下的 `auth.sock`，权限为 0600，双方核对系统用户。该入口面向 macOS、Linux 等 Unix 系统。控制台会话和状态令牌均不能代替此身份。管理命令需要运行中的 Broker。备份数据请先停机，套接字不属于持久化文件。
- [路由模块](../crates/mqtt-router/src/access.rs) 将策略、受影响的会话、消息删除操作与时钟一次提交到 Fjall。写入成功后才切换内存策略。已经交给网络的消息无法撤回。慢连接正在写入时可能延迟策略变更。
- 旧版 Fjall 的既有会话归 `local`。首次成功修改策略会将 MoteMQ 存储格式从 1 升至 2。旧 Broker 将拒绝打开该库。MQTT 认证策略有单独的版本号。证书绑定要求格式 2 或以上，首次启用 SCRAM 会升级至格式 3。旧版程序会拒绝打开不支持的格式。升级前先停机备份整个数据目录。已有 RocksDB 或 SQLite 数据请先阅读[离线迁移说明](mqtt-sessions.md#离线迁移)。
- 当前开发限额为 1024 个身份（含 `local`）、每身份 128 条规则、4096 个封禁 ID，序列化后的策略总量上限 512 KiB。用户名和 Client ID 各不超过 128 字节，主题与过滤器各不超过 512 字节。
- 运行 `make test-auth` 复验[认证专项用例](../tests/test_auth.py)。运行 `make test-mqtt` 还会验证会话、存储、强制退出和消息过期。`make test-console-auth` 验证[双协议管理接口与真实连接](../tests/test_console_auth.py)。`make test-browser` 使用本机 Chrome 验证页面与 Broker 联动。当前未提供跨节点策略同步、按角色委派或持久化操作审计。
