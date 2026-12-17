# MoteMQ 变更验证清单

从项目根目录执行。表中为专项路径。若需要完整回归，`make check` 已包含常规 Rust 和 Python 测试，不再列出或重复运行被覆盖的专项命令。只读评审查源码、命令依赖和已有证据，不启动服务或运行会写入工作区的命令。仅修改说明或指令时核对路径、链接、命令和适用边界即可。

## 选择验证

| 受影响行为 | 优先入口 | 重点核对 |
| --- | --- | --- |
| 报文解析、连接、协议版本 | `cargo test --locked -p mqtt-protocol`、`make test-mqtt-311`、下方基础进程测试 | 分片、异常长度、拒绝响应、3.1.1 与 5.0 双向收发；[3.1.1 差异](../mqtt-311.md)含项目扩展 |
| 设备身份与主题授权 | `make test-auth`，核对管理授权加 `make test-console-auth`，仅在改动增强认证时加 `make test-enhanced-auth` | 分别验证设备发布、订阅 ACL 和管理读写授权，覆盖拒绝、撤权、重认证及重投 |
| 连接配额、心跳、分配 ID | `make test-rate-limits`、`make test-keep-alive`、`make test-assigned-id` | 超限拒绝、释放、超时、重连 |
| 会话、路由、持久投递 | `cargo test --locked -p mqtt-router`、`PYTHONPATH=tests python3 -m unittest -v test_sessions test_route_recovery` | 在线与离线、过期、在途重投、已确认消息不回放、提交失败回滚 |
| QoS 2 | [`make test-qos2`](../../tests/test_qos2.py) | 入站 PUBREL、出站 PUBCOMP 前后分别核对去重和编号复用，验证重启后只恢复未完成阶段 |
| 共享订阅 | [`make test-shared`](../../tests/test_shared.py)，涉及提交失败加 `cargo test --locked -p mqtt-router` | 同组每条只选一人，跨组和普通订阅独立。检查断线转交、拒收或提交失败后的游标和投递 |
| 保留消息、遗嘱、订阅管理 | `make test-messages`、`make test-retained`、`make test-subscriptions` | 到期、重连取消遗嘱、版本冲突、正文读取与写入授权 |
| MQTT 5 属性 | `make test-alias`、`make test-subscription-ids`、`make test-user-properties`、`make test-request-response`、`make test-payload-format` | 按属性选择，覆盖授权、转发、重投和降级到 3.1.1 的行为 |
| TLS、mTLS、WS、WSS | `make test-tls`、`make test-websocket` | 临时证书、失败握手、Origin、跨监听器续接；浏览器行为另验 |
| 管理端登录、状态与 CLI | 下方基础进程测试、`make test-clients`、`make test-console-auth` | 登录与退出、未授权拒绝、控制通道权限、账户策略变更、管理服务重启时 MQTT 连接不断 |
| 管理契约与 Web | `make web`、基础进程测试、`make test-browser` | JSON 与 Protobuf 的成功和错误响应、页面操作、授权、窄屏与失败反馈 |
| 诊断、追踪、规则、回调和告警 | `make test-diagnostic`、`make test-trace`、`make test-rules`、`make test-webhooks`、`make test-alarms`、`make test-slow-subscribers` | 仅选受影响目标。这些目标依赖构建和 Chrome，核对会话隔离、失败恢复及真实操作权限 |
| Fjall、旧库兼容 | `cargo test --locked -p mqtt-storage`、`PYTHONPATH=tests python3 -m unittest -v test_storage` | 另按下文选择运行恢复、跨版本或导入测试 |
| 同步写、背压及吞吐 | `make bench-mqtt`、`make bench-fanout` | 按下文设计对照，补验故障恢复和慢消费者 |

## 构建与覆盖范围

- 修改项目指引、README 或测试入口后，可用 [`make check-guides`](automation.md) 离线检查引用。它不会执行文档中的命令。
- [Makefile](../../Makefile) 默认执行 `make check`，会触发构建和进程测试。`make lint` 包含 `make fmt`（仅检查格式）和全特性 Clippy。`make test` 包含 `make build`（Web 和 Rust）、工作区 Rust 测试及 Python 默认发现的 `test*.py`。浏览器、外部客户端、迁移脚本、忽略的 Rust 测试及专项压测需按影响另选。
- 直接运行 Python 进程测试前，确认 [测试工具](../../tests/test_broker.py) 使用的 `CARGO_TARGET_DIR/debug`（默认 `target/debug`）下的程序与本次源码一致。基础进程测试包含管理服务，可用以下命令独立验证。

```sh
cargo build --locked -p motemq-broker -p motemqctl -p motemq-server
PYTHONPATH=tests python3 -m unittest -v test_broker
```

- `make test-mqtt` 构建 Broker、CLI 和管理服务，开启 `MOTEMQ_LONG_TESTS=1`，延长离线消息过期测试的等待时间。Python 用例与 `make test` 相同，无 Web 构建和 Rust 测试。已有默认回归结果时，若只需延长等待，补跑 `MOTEMQ_LONG_TESTS=1 PYTHONPATH=tests python3 -m unittest -v test_sessions.Sessions.test_offline_message_lifetime_counts_downtime`。
- 改动 [管理契约](../../proto/motemq/admin/v1/monitor.proto) 后用 `make gen` 更新 [Web 类型](../../apps/web/src/generated/admin.ts)，由 [Rust 构建脚本](../../crates/core/build.rs) 生成服务端类型。只检查 Web 类型漂移用 `npm --prefix apps/web run check:gen`。`make web` 还会类型检查并写入 `dist`，缺少 Vite 时会调用 `make deps` 执行 `npm ci`。构建和安装可能访问依赖源。

## 进程、互通与资源隔离

- 以[测试夹具](../../tests/test_broker.py)为例，使用随机独立的 MQTT、管理及状态凭据，分配不同的回环端口、独立的 `MOTEMQ_DATA_DIR`、控制套接字和临时证书。回调使用本机测试接收器。不得把真实凭据、私钥或客户数据放入参数、日志、截图或报告。
- [开发启动器](../../scripts/dev.py) 的 `make dev`、`make run-server`、`make run-broker` 可创建或复用 `.local/dev.json`，默认数据目录为 `.local/broker`。`make status` 也会读取开发凭据并连接实际端口。改数据目录不会隔离开发凭据。默认测试使用独立夹具。
- 浏览器测试需要本机 Chrome，每个 Python 测试进程在 `.local/browser/` 或 `MOTEMQ_SCREENSHOT_ROOT` 下创建独立的 `run-<UTC>-<随机串>/`。从日志的 `Browser screenshots` 核对本轮目录。通过真实页面核对操作结果和权限，构建成功只证明构建环节通过。
- [独立客户端互通](../../tests/compat.py) 可选 `make test-mqttx`、`make test-emqtt`、`make test-compat-311` 或两版本全组 `make test-compat`。均涉及 Chrome。默认 Docker 缺镜像时会拉取，使用本机客户端见 [WS 互通说明](../mqtt-websocket.md)。在已安装 `paho-mqtt 2.1.0` 的环境中可运行 `python3 -m unittest discover -v -s tests -p 'paho_*.py'`。
- 回环互通、模拟设备和物理设备分别报告。实机验收记录设备型号、固件、网络、证书链、断网续接、Broker 重启补发及设备业务回执。单机实验不证明跨节点恢复或整机断电安全。
- 成功、失败或中断后，按本轮 PID、端口、临时目录和容器标识检查残留，收回测试账户、证书、套接字和浏览器资源。只处理确认归属本轮的资源，保留必要证据。不要按进程名批量停止服务或删除既有长测目录。

## 存储、恢复与回退

1. 用真实连接制造离线、在途及部分确认状态，关闭业务补发。分别验证正常重启和强制终止后原身份续接、Session Present、编号、顺序、剩余期限和确认阶段。按需运行 [窗口恢复](../../tests/mqtt_window_recovery.py)、[编号回绕](../../tests/mqtt_packet_wrap.py) 和 [混合背压](../../tests/mqtt_pressure.py)。
2. 涉及日志回收时，`cargo test --locked -p mqtt-storage --test maintenance -- --include-ignored` 包含写入 72 MiB 的测试。涉及格式变化时，用已核对的旧版可执行文件设置 `MOTEMQ_PREVIOUS_BROKER`，运行 `python3 tests/upgrade_fjall.py -v`。未指定旧版会跳过，核对[共享正文兼容性](../mqtt-direct-bodies.md)。
3. [SQLite 导入测试](../../tests/upgrade_sqlite.py)用 `make test-migration`，[RocksDB 导入测试](../../tests/upgrade_rocksdb.py)用 `make test-rocksdb-migration`。后者另构建[独立工具](../../tools/import-rocksdb)，需要 C++20、Clang 和 libclang。使用临时库验证恢复、损坏输入、目标已存在、源库不变及适用的锁冲突。
4. **实际迁移**才使用 `make migrate-sqlite` 或 `make migrate-rocksdb`。按[离线迁移说明](../mqtt-sessions.md)确认授权、停机、显式目标目录、可恢复的完整备份及配套日志。两种旧库并存时先确认最后写入的版本，禁止猜测来源或覆盖已有 Fjall。切换后旧库不再更新，回退前另存新库并核对新增发布及确认，防止丢失或重复。

## 性能对照与交付

- 记录基线和候选的源码范围、未提交输入、Release 二进制校验值、Rust 与 Fjall 版本、CPU、内存、磁盘及接口、文件系统、操作系统和并行负载。工作区含未跟踪源码时，仅提交号不足以识别候选。
- 两版使用相同的协议版本、传输、QoS、会话期限、持久化等级、载荷、主题、发布与订阅并发、共享组和窗口。通过 `MQTT_LOAD_ARGS` 传入参数，按[压测报告与基线对照](../mqtt-benchmark-reports.md)保存每轮报告并核实硬件缺项。交替顺序、多轮配对，保留每轮样本、失败和中断原因。参考[跨发布端组提交](../mqtt-publisher-groups.md)。
- 区分发送、Broker 确认、订阅端收齐和业务回执。核对内容、投递数量、拒绝、重投、待确认数和恢复结果。报告吞吐、P50/P95/P99、内存和磁盘写入，说明采样口径及退化场景。提交计数与实际同步调用分开记录，端到端延迟不能直接归因于磁盘。
- 交付时列明实际执行范围、跳过或受阻的检查和影响。仅在候选、产物、依赖、环境、参数、覆盖和时效匹配时复用证据。
