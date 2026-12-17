# MQTT 压测报告与基线对照

[成对收发](../tests/mqtt_load.py)和[共享及普通订阅](../tests/mqtt_fanout.py)各自启动独立的本机 Broker，使用临时凭据和数据目录。两者都向标准输出写入 JSON。需要保留证据时，用 `--report-dir` 指定尚不存在的目录。重复使用已有目录会失败，原报告保持不变。

## 复验报告生成

下面的示例用同一构建连续运行两次，只验证报告和计算方式。每个命令都应成功后再执行下一步。

```sh
mkdir -p .local
run=$(mktemp -d .local/mqtt-compare.XXXXXXXX)
pairs="--durable --clients 16 --pairs 8 --messages 24"
make bench-mqtt MQTT_LOAD_ARGS="$pairs --report-dir $run/pairs-a"
make bench-mqtt MQTT_LOAD_ARGS="$pairs --report-dir $run/pairs-b --baseline $run/pairs-a"

fanout="--workers 8 --subscribers 2 --durable --messages 65 --window 8 --disk-io"
make bench-fanout MQTT_LOAD_ARGS="$fanout --report-dir $run/shared-a"
make bench-fanout MQTT_LOAD_ARGS="$fanout --report-dir $run/shared-b --baseline $run/shared-a"
```

实际比较两个版本时，分别准备包含 `motemq-broker` 和 `motemqctl` 的独立 Release 目录，使用同一份脚本加 `--bin-dir` 指向各自目录。保留对应源码及未提交改动、构建命令和依赖版本。先确认基线通过，再以相同参数运行候选。多轮交替安排两个版本，记录后台负载、失败和退化。不要在运行中替换二进制。

## 持续发布与空闲内存

在同一个 Broker、同一批 TCP 连接和同一个 Fjall 临时库上循环收发。下例持续至少 2 小时，完成最后一整轮，保留连接空闲 60 秒，然后断开并核对占用名额。先确认主机适合持续压测，留意 CPU、临时卷空间和写入量。

```sh
mkdir -p .local
run=$(mktemp -d .local/mqtt-endurance.XXXXXXXX)
make bench-mqtt MQTT_LOAD_ARGS="--durable --disk-io --clients 1024 --pairs 512 --messages 512 --seconds 7200 --cooldown 60 --report-dir $run/continuous"
```

- `--seconds` 表示最低收发时长，最多 86,400 秒。需要 `--durable --disk-io --report-dir`，不与 `--capacity` 或 `--reconnect` 混用。`--cooldown` 为最后一轮后空闲时间，最多 600 秒。只有 Linux 和 macOS 提供所需进程采样。
- `--messages` 是每个发布端每轮的条数，序号跨轮递增，报文标识符在 1～65,535 内循环。每轮逐条核对上下行，再用 PING 核对累计收发数、丢弃和未确认数。收到最后一轮 PINGRESP 为计时终点。总时长包含轮间采样和统计开销，排除最后的空闲和断开。
- 每轮保留独立的 P50、P95、P99、P99.9 和最大值。长测汇总用 10 微秒分桶累计所有报文，按报文数取最近秩，单独保留实测最大值。短测和每轮分位数沿用原始逐条样本。压测端每轮释放上一轮时延列表中的样本。
- `ready_rss_kib` 是发送前的常驻内存。`sampled_peak_rss_kib` 汇总发送前、轮末以及每轮每 1,024 份下行的采样，可能遗漏瞬时峰值。`finished_rss_kib`、`idle_rss_kib`、`disconnected_rss_kib` 分别对应结束收发、空闲后和连接全部释放后。持久会话仍保留，RSS 不一定回到初值。结合固定时段的中位数、峰值和 Fjall 缓冲变化判断趋势。
- 运行中可读取 `status.json` 及 `samples.jsonl`。只有状态为 `complete`、持续时间达到目标、所有消息核验通过且 `occupied_after` 为零，才视为完成。本机回环无法替代真实设备和生产持续负载。

## 核对证据

| 文件 | 应核对的内容 |
| --- | --- |
| `metadata.json` | 运行编号、UTC 开始时间、工具和脚本摘要、实际 Broker 与 CLI 的 SHA-256、协议、传输、QoS、载荷、并发与窗口。硬件探测针对临时数据目录所在卷。无法取得的字段为 `null` |
| `status.json` | 当前状态、更新时间与进程号。正常完成时核对 `state=complete`、运行编号和验证数量 |
| `samples.jsonl` | 成对持续收发保留每轮样本。共享及普通订阅工具保留首轮、此后间隔至少 30 秒的完整轮次和末轮样本。含 RSS、存储及可选的进程写入量 |
| `result.json` | 成功结果，含元数据和可选的 `comparison`。核对发布数、验证数、丢弃数、重连与适用的连接释放检查 |

`workspace` 中的 Git HEAD、Rust 版本和锁文件中的 Fjall 版本描述运行脚本时的工作区。外部构建、未跟踪源码和本地修改需另行核实。磁盘接口可能通过虚拟设备暴露，进程写入量不能推算 SSD 的物理写入量。

运行中收到 SIGTERM 或 Ctrl+C 时工具尝试释放临时资源并写入 `interrupted`，执行异常可留下 `failed`。强制终止、掉电或写盘失败可能留下不完整文件。保留失败记录，按进程号和目录核对残留，换新目录复测。完整长测还需核对[持续时间和恢复条件](mqtt-ack-io.md)。

## 解读对照

`--baseline` 读取已完成的报告目录。工具在启动 Broker 前检查报告版本、运行类型、脚本摘要、负载、运行编号、验证数量和指标。缺少元数据的旧报告、混用不同轮次的文件、有丢弃或未完成的报告均不可作为自动对照基线。

| 负载 | 吞吐指标 | PUBACK P99 |
| --- | --- | --- |
| 持久成对收发 | `confirmed_per_second`，包含订阅端最后一批确认处理 | 所有发布的逐条确认延迟，持续收发时跨轮统计 |
| 非持久成对收发 | `messages_per_second`，按收发计时 | QoS 1 逐条统计，QoS 0 无此项 |
| 共享及普通订阅 | `publishes_per_second`，按发布数和活跃时间计算，包含主动限速等待 | 最后一个采样轮次中每个窗口从发出到收齐全部 PUBACK 的耗时分位数 |

`change_percent` 为候选值相对基线的百分比变化，基线为零时留空。吞吐增加和延迟降低分别判断。共享订阅的窗口 P99 不能解释为整场长测逐条延迟。发布确认也不能证明设备业务已执行。

`hardware_matches` 为 `true` 仅说明已记录的硬件和系统字段一致，字段不同为 `false`，字段相同但关键探测缺失为 `null`。工具允许生成跨环境差值。环境有差异或信息缺失时先人工核实，单次差值不足以归因于代码改动。
