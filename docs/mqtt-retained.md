# MQTT 保留消息管理

[保留消息](http://127.0.0.1:18083/retained)展示当前单机 Broker 中每个主题最后一条未过期的保留值。设备、[遗嘱](mqtt-messages.md)和管理端发布到同一主题时，最后一次成功的保留发布生效。普通发布不改变保留值。

## 打开页面

运行 `make dev`，按[本机登录说明](../README.md)进入控制台。默认只能查询元数据。下表中的开关只对管理进程生效，设为 `0` 或移除后重启管理服务即可关闭。变更后需要重新登录。

| 操作 | 管理权限 | 开启方式 |
| --- | --- | --- |
| 查看列表和主题版本 | `monitor:read` | 本地管理员默认具备 |
| 读取正文 | `retained:read` | `MOTEMQ_ALLOW_RETAINED_READ=1` |
| 发布、覆盖和删除 | `retained:write` | `MOTEMQ_ALLOW_RETAINED_WRITE=1` |

仅需查看正文时，执行 `MOTEMQ_ALLOW_RETAINED_READ=1 make dev`。在隔离的开发环境中同时验证读写可执行以下命令。

```sh
MOTEMQ_ALLOW_RETAINED_READ=1 MOTEMQ_ALLOW_RETAINED_WRITE=1 make dev
```

两个授权彼此独立。**写权限允许向本节点所有合法主题发布和清除保留消息**，包括有在线消费者的主题。管理端使用独立发布身份，不借用设备凭据和发布 ACL。Broker 仍按订阅者的 MQTT 身份、黑名单和主题权限决定投递，检查节点和管理发布身份的速率限额。当前适用于本机管理员。按主题委派管理权限和持久化审计尚未接入。

## 查询与解析

- 按主题原文区分大小写查找，首尾空格有效。`+` 和 `#` 不作通配符展开。结果按主题排序，每页 20 条，单节点最多保留 1,024 个主题。
- 列表只返回主题、来源、QoS、正文字节数、发布时间、到期时间和版本。大小不含 MQTT 属性。时间按浏览器本地时区显示，旧数据缺失的发布时间显示为「未知」。
- 「查看正文」按需读取一个版本的原始字节。UTF-8 无法解码或包含不可见控制字符时，默认显示 HEX。可切换 UTF-8、HEX、Base64 或 JSON。JSON 支持折叠、展开和语法着色，大整数保留原始文本，过长或嵌套过深时显示原文。
- Protobuf 需要提供消息类型全名和一个完整的 `.proto` 文件。可以粘贴定义或选择本机文件。浏览器在独立线程中使用 `protobufjs` 解码，不上传定义，也不加载外部 `import`。文件上限 64 KiB，解析超时 4 秒。未声明的字段可能被忽略，解码成功仍需核对类型和字段含义。

例如，原始字节为 `08 2A`，输入类型 `sensor.Reading` 和以下定义后，「解析」应显示字段 `value` 的值为 42。

```proto
syntax = "proto3";
package sensor;
message Reading { int32 value = 1; }
```

## 发布和删除会影响订阅者

1. 先用测试客户端订阅 `local/demo/status`。在页面选择「发布保留消息」，填写该主题、QoS 1、有效期 600 秒和正文 `online`。当前订阅者会收到一次投递。在有效期内用另一个客户端新建普通订阅，也能收到保留值。共享订阅按[组内分配规则](mqtt-shared.md)处理实时投递。
2. 「覆盖」需要填写完整的新正文。可选 UTF-8、JSON、HEX 或 Base64。JSON 通过校验后按输入文本发送，HEX 和 Base64 先解码成原始字节。覆盖会替换旧正文、QoS 和属性，有效期留空表示永不过期。可选有效期为 1 至 4,294,967,295 秒。完整 MQTT 报文上限为 65,536 字节，包含主题、属性和协议头。
3. 「删除」按原 QoS 发布零字节的保留消息。现有匹配订阅者可能收到空正文，后来新增的订阅不再重放旧值。已发送或已入队的旧投递不会因此撤回。发布表单拒绝空正文和零秒有效期，以免误删。
4. 若其他发布者先更新了主题，旧确认框会提示消息已变化。即使两次正文完全相同也须重新查询。队列或存储容量不足导致发布被拒时，原保留值保持不变。超时后先查询当前状态，避免盲目补发。

版本是 32 个十六进制字符。比较版本和路由写入在同一把锁内完成。新写入的发布时间和版本随保留值保存在 Fjall，强制重启后仍可读取。旧记录首次载入时使用本次进程生成的临时版本，每次重启需重新查询。升级前请备份数据目录。

## 本机命令行

在 macOS 或 Linux 使用与 Broker 相同的系统用户和 `MOTEMQ_DATA_DIR`。CLI 通过 `auth.sock` 操作，独立于控制台开关。发布从标准输入读取原始字节，读取正文时 JSON 的 `payload` 使用 Base64。以下命令用于专用测试主题，每次变更前重新查询并替换版本占位符。

```sh
target/debug/motemqctl retained list local/demo 1
printf '%s' online | target/debug/motemqctl retained publish local/demo/status new 1 600
target/debug/motemqctl retained get local/demo/status
printf '%s' offline | target/debug/motemqctl retained publish local/demo/status '<当前版本>' 1 600
target/debug/motemqctl retained list local/demo/status
target/debug/motemqctl retained delete local/demo/status '<更新后的版本>'
```

## 管理接口

[接口契约](../proto/motemq/admin/v1/monitor.proto)使用 `/api/admin/v1/RetainedService/` 或 `/pb/admin/v1/RetainedService/` 作为前缀，后接下表方法名。均为 POST，遵循[管理端会话、同源和编码要求](architecture.md#管理端)。JSON 正文使用 Base64，二进制 Protobuf 使用 bytes。

| 方法 | JSON 请求示例 | 返回内容 |
| --- | --- | --- |
| `ListRetained` | `{"query":"local/demo","page":1}` | 元数据、命中总数、页码、每页条数、节点上限 |
| `GetRetained` | `{"topic":"local/demo/status"}` | `message` 元数据和 `payload` 正文 |
| `PublishRetained` | `{"topic":"local/demo/status","expectedVersion":"new","qos":1,"expirySeconds":600,"payload":"b25saW5l"}` | `new` 仅允许新建，覆盖需传当前版本。返回 `created` 或 `replaced` |
| `DeleteRetained` | `{"topic":"local/demo/status","expectedVersion":"<当前版本>"}` | `deleted` |

发布请求体上限 96 KiB。主题为 1 至 512 个 UTF-8 字节，不能含有 `+`、`#` 或空字符。QoS 必填，可选 0、1、2。400 表示参数无效，401 表示会话失效，403 表示来源或权限校验失败，404 表示查询的正文已不存在，409 表示新建或版本条件不满足，429 表示限流或容量不足，503 表示管理通道不可用或结果未确认。

运行 `make test-retained` 验证[真实 MQTT 投递与 Fjall 重启](../tests/test_retained.py)和[双协议接口权限](../tests/test_console_retained.py)。`make test-browser` 联调本机 Chrome 与真实 Broker，截图保存在 `.local/browser/run-<UTC>-<随机串>/multi/`。
