# MoteMQ 本机存储选型复验

2026-12-15 · macOS arm64 · Rust 1.100.1 · Release · 仅在独立临时目录运行

## 结论

对照试验时主工程使用 RocksDB。复验后确定采用 Fjall，现已接入[主工程存储层](../crates/mqtt-storage/src/lib.rs)，详见[当前验证与迁移说明](mqtt-sessions.md)。以下保留切换前的测量条件和结果。

若现场有用 SQL 检查离线库、复用 SQLite 工具链的需求，再考虑 Turso。自研优先做 MQTT 会话和队列的提交逻辑。通用数据库内核会增加版本升级、损坏检测和长期运维的工作量，本次实测没有体现出相应收益。

## Rust 版 SQLite

[Turso Database](https://github.com/tursodatabase/turso) 是用 Rust 开发、可嵌入进程的 SQLite 兼容引擎，早期名为 [Limbo](https://turso.tech/blog/upcoming-changes-to-the-turso-platform-and-roadmap)。[本地 Rust 接口](https://docs.turso.tech/sdk/rust/quickstart)可直接打开文件。云同步可选。官方仍在跟踪 [SQLite 兼容性差异](https://github.com/tursodatabase/turso/blob/main/COMPAT.md)。[rusqlite](https://github.com/rusqlite/rusqlite) 提供 SQLite C 库的 Rust 绑定。

用旧版 Broker 临时生成 v2 SQLite 库。其 STRICT 表内有一条 75 字节的 Protobuf 会话，含一条在途消息与一条离线消息。仅在副本上运行 Turso 0.8.4，读取 user_version、会话和时钟，向新表写入测试数据并执行检查点。SQLite 3.54.0 能读回原始会话、时钟和新表内容，原始会话字节一致，integrity_check 通过。此用例覆盖这一份样本。切换存储模型仍要转换键值和会话结构。

## 对照与方法

四组使用同一 MQTT 协议、路由和连接代码，启动横幅仅区分引擎。每组独立运行，均通过了 9 项会话测试、2 项存储行为测试和 1 项数据目录独占测试。没有将试验适配器编入主工程。

| 试验组 | 记录组织 | 提交设置 |
| --- | --- | --- |
| RocksDB 11.8.1，Rust 库 0.25.0 | 同库不同前缀的会话与正文 | WriteBatch、WAL、sync，单独编译的试验版本启用 HAVE_FULLFSYNC |
| [Fjall 3.1.13](https://docs.rs/fjall/latest/fjall/struct.Database.html) | 会话和正文分两个键空间 | 同一原子批次，SyncAll |
| Turso 0.8.4 | BLOB 主键与值，预编译更新及删除语句 | 本地事务，校验 WAL、synchronous=FULL 和 fullfsync=ON |
| 自研追加日志原型 | 每批一帧，包含时间、操作与内容 | 独占文件锁，序号、长度及反码、SHA-256，写完调用 sync_all |

**刷盘方式影响结果。** 预跑时，原工程的 RocksDB 构建和只开启 synchronous=FULL 的 Turso 与另外两组存在明显延迟差异。Apple 平台上的 [fsync 和 F_FULLFSYNC](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/fsync.2.html) 对驱动器缓存的要求不同。参考 [RocksDB 的同步实现](https://github.com/facebook/rocksdb/blob/main/env/io_posix.cc)、[Rust 标准库](https://github.com/rust-lang/rust/blob/master/library/std/src/sys/fs/unix.rs) 和 [fullfsync 选项](https://www.sqlite.org/pragma.html#pragma_fullfsync)，正式对照在 macOS 上尽量对齐完整刷新请求。未追踪每次系统调用，未做断电实验。主工程原编译选项保持不变。

- 在线测试用 8 对本机 TCP 客户端、8 个独立主题，订阅端为持久会话。每对先预热 8 条，再发送 32 条 1 KiB 伪随机正文。每次发布等待 PUBACK，校验下行内容，订阅端确认后用 PINGRESP 验证 Broker 已处理确认，随后发下一条。
- 离线测试用 32 个持久会话订阅同一主题。订阅端全部离线后向该主题发布 8 条消息，得到 256 条待投递记录。收到最后的发布确认后立即强杀进程。依次重连，逐条校验次序和内容并确认。再次强杀和重启，检查已确认消息有没有回放。
- 4 轮轮换引擎先后顺序，每组累计 1,024 条计时在线消息和 1,024 条离线投递。表中为各轮指标的中位数，P99 先按单轮 256 个样本计算。启动计时从创建进程至第一个持久会话收取 CONNACK，清空积压耗时包含启动和依次恢复所有会话。

| 引擎 | 完整收发（条/秒） | 发布 PUBACK P99（毫秒） | 离线重启至首次续接（毫秒） | 恢复并确认 256 条（秒） |
| --- | ---: | ---: | ---: | ---: |
| RocksDB 对照版 | 69.9 | 40.2 | 60.5 | 2.67 |
| Fjall | 70.5 | 40.8 | 27.3 | 2.61 |
| Turso 对照版 | 66.8 | 47.6 | 27.5 | 2.74 |
| 自研日志原型 | 71.9 | 40.1 | 20.1 | 2.60 |

短时测试中各组均恢复了全部积压，未观察到确认后回放。结果包含 Python 客户端、回环网络、调度和磁盘同步开销。样本小且采用每对一次一条的负载，无法推算真实部署上限。自研原型日志很短，重启耗时没有包含长期积累的历史。

## 故障注入

每个引擎做 6 次独立试验。4 个离线订阅者先各有一条发布端已获确认的消息，再发第二条，在发送后请求等待 0、0.5、2、4、6、12 毫秒。若此时已可读取发布确认，先读取确认，随后强杀 Broker。进程调度会影响实际中止时点。

24 次试验中，首条消息的 96 份投递全部找回。第二条在观察到确认的 10 次里全部恢复。其余 14 次里有 13 次恢复至全部 4 个订阅者，有 1 次全部未恢复。未发现部分入队。客户端未读到确认时，Broker 仍可能已经提交数据，重发要考虑重复投递。

自研原型另做两项离线破坏试验。向临时测试日志追加残缺帧头，重启后截去不完整尾部并恢复已确认消息。对完整帧翻转一个字节，打开时因校验不符而拒绝启动。当前原型没有分段、快照和回收，运行越久需要扫描的历史越长。真实磁盘故障、整机掉电和多节点接管仍未验证。

## 自研边界和后续验证

[路由代码](../crates/mqtt-router/src/lib.rs)在同一把锁内等待落盘。持久 QoS 1 单目标收发通常经历入队、标记已发、收到订阅端确认后删除三个提交点。直接替换引擎仍然保留这些等待。

独立 Fjall 实验把每次逻辑更新拆成 64 字节元数据和 1 KiB 正文，跨两个键空间提交，固定使用 SyncAll。每组预热 32 次，再计时 512 次，三轮轮换顺序。每轮最后强杀写进程并重新逐条校验，9 次重开各找回 544 对数据。

| 每次提交的逻辑更新数 | 更新/秒，三轮中位数 |
| ---: | ---: |
| 1 | 219 |
| 8 | 1,615 |
| 32 | 5,961 |

实验直接调用存储 API，事先备好数据，没有网络、路由或等待凑批的时间。下一步可在隔离版本中让独立会话合并提交，同时限制等待时间和批次字节数。保留每个会话的顺序及多目标原子入队，落盘成功后才发对应确认。测试队列满、同步失败、写入中断、重复确认、超时和长时间积压，并在目标 Linux 机器上复测 P99、磁盘占用和重启时间。

若继续自研日志，需先定义分段与快照的原子切换、损坏与截断的区分、清理旧段的安全条件、版本迁移、磁盘写满的处理、备份校验与回退。现阶段没有足够依据用日志原型替换主工程存储。
