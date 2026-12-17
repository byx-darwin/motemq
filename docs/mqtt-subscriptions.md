# MQTT 订阅管理

运行 `make dev` 并登录后，打开[订阅管理](http://127.0.0.1:18083/subscriptions)。也可在[客户端详情](mqtt-clients.md)点「订阅管理」，自动带入当前 Client ID。

## 查询和修改

- 列表来自运行中的单机 Broker，包含在线和未过期的离线会话。每条记录对应一个客户端和完整的主题过滤器。按 Client ID、过滤器排序，每页 20 条。
- Client ID 和主题过滤器均按区分大小写的子串查询。输入 `local/+` 会找到 `$share/workers/local/+`，不会按通配符展开为 `local/room1`。组名按完整名称匹配。点击组名可筛选同组消费者。QoS 可选 0、1、2。
- 具备 `subscription:write` 权限时，点击「添加订阅」，查询并选择在线客户端，填写完整过滤器和 QoS。过滤器最多 512 个 UTF-8 字节，首尾空格有效。每个会话最多 128 条订阅。相同过滤器会更新 QoS，保留设备指定的 No Local、Retain As Published 和订阅标识符。重复提交相同配置不会改动版本。
- 新增普通订阅可能立即收到匹配的保留消息。修改 QoS 和新增共享订阅不重放保留消息。队列空间不足时，本次新增及保留消息重放一起失败。
- 可取消在线或离线会话的已有订阅。取消后不再按这条订阅匹配新消息，已在途的消息继续完成。普通订阅此前排队的消息仍按会话规则处理。尚未发出的共享任务按[共享订阅规则](mqtt-shared.md)尝试转交，缺少合格接收方时可能丢弃。其他匹配的订阅仍然有效。
- 设备可继续通过 MQTT 改变自己的订阅。设备断开、重连、Broker 重启、订阅被修改或被授权规则清理后，请重新读取列表。持久会话的变更写入 Fjall，临时会话随连接结束清除。

## 开启控制台维护权限

管理服务默认只读。用 `MOTEMQ_ALLOW_SUBSCRIPTION_WRITE=1 make dev` 启动，或单独用 `MOTEMQ_ALLOW_SUBSCRIPTION_WRITE=1 make run-server` 启动管理进程，重新登录后即可维护订阅。移除开关或设为 `0` 再重启管理进程可关闭。与 `MOTEMQ_ALLOW_CLIENT_KICK` 相互独立。

当前开关只适用于本机开发管理员。Broker 还会校验目标 MQTT 账户状态、黑名单和主题授权。共享订阅按去掉 `$share/组名/` 后的过滤器鉴权。管理操作不能给客户端扩大主题权限。变更结果可在 Broker 进程日志中查看，完整角色授权与持久化审计待接入。

## 本机命令行

在 macOS 或 Linux 使用 Broker 的系统用户和相同的 `MOTEMQ_DATA_DIR`。CLI 通过受系统身份保护的 Unix 套接字执行操作，独立于控制台开关。先查询目标会话，核对账户和状态。

```sh
target/debug/motemqctl subscriptions list --client worker --filter 'local/+' --group workers --qos 1 --page 1
target/debug/motemqctl clients get worker-a
```

使用刚读取的 `client.subscriptionVersion`。列表中每一行也有 `subscriptionVersion`。每次修改后重新读取，避免使用过期的版本号。以下命令以订阅与取消共享任务为例。

```sh
target/debug/motemqctl subscriptions set worker-a '<当前版本>' '$share/workers/local/+' 1
target/debug/motemqctl subscriptions list --client worker-a
target/debug/motemqctl subscriptions remove worker-a '<更新后的版本>' '$share/workers/local/+'
```

## 管理接口

[接口契约](../proto/motemq/admin/v1/monitor.proto)使用 `/api/admin/v1/SubscriptionService/` 或 `/pb/admin/v1/SubscriptionService/` 作为前缀，后接下表方法名。均为 POST，遵循[管理端登录会话、同源和编码要求](architecture.md#管理端)。

| 方法 | JSON 请求示例 | 结果 |
| --- | --- | --- |
| `ListSubscriptions` | `{"clientId":"worker","filter":"local/+","group":"workers","qos":0,"page":1}` | 返回列表、总数和分页。省略 QoS 查询所有级别 |
| `SetSubscription` | `{"clientId":"worker-a","subscriptionVersion":"<当前版本>","filter":"local/+","qos":1}` | `added`、`updated` 或 `unchanged`。必须显式提供 QoS |
| `RemoveSubscription` | `{"clientId":"worker-a","subscriptionVersion":"<当前版本>","filter":"local/+"}` | `removed`。过滤器必须完整匹配 |

单个会话共享一个 32 位十六进制订阅版本号。版本比对、主题授权和写入在同一次加锁期间完成。400 表示参数或过滤器无效，401 表示未登录，403 表示来源或权限检查未通过，404 表示目标已不存在，409 表示状态已变化或客户端离线，429 表示订阅或重放容量不足。503 或超时后应先查询当前状态，避免重复操作。

`make test-subscriptions` 验证[真实连接与持久化](../tests/test_subscriptions.py)和[双协议管理接口](../tests/test_console_subscriptions.py)。`make test-browser` 使用本机 Chrome 联调并在 `.local/browser/run-<UTC>-<随机串>/multi/` 保存截图。
