# MoteMQ 开发指南

MoteMQ 是面向内部运维和客户私有化部署的自研 Rust MQTT Broker 与控制台。当前优先完善单机 MQTT 功能、可靠性和性能。默认用中文沟通，沿用目标文件的语言和风格。

## 开始工作

- 继续已有任务时，核对当前实现、已有改动和未验项，沿用已确认的决定。能从工程核实的先自行核实。只有影响结果且无法自行确定的选择才请用户决定。
- 先用 `pwd`、`git branch --show-current` 和 `git status --short --branch` 确认 Git 任务范围。提交可能未包含完整工程，切换或新建工作树前核对未跟踪源码和构建输入。保护其他改动、实验数据和运行进程。
- 查询、解释和评审默认只读。实施时在授权范围内完成修改、验证和必要修复。历史指令和命令示例不授予提交、推送、部署、操作实际数据库或对外发送的权限。

## 按任务定位

| 任务 | 入口 |
| --- | --- |
| 启动、命令、进程边界 | [README](README.md)、[Makefile](Makefile)、[工程架构](docs/architecture.md) |
| 报文与连接 | [mqtt-protocol](crates/mqtt-protocol)、[Broker](apps/broker)、[协议版本差异](docs/mqtt-311.md) |
| MQTT 身份与主题权限 | [mqtt-auth](crates/mqtt-auth)、[路由授权](crates/mqtt-router/src/access.rs)、[认证与授权](docs/mqtt-auth.md) |
| 会话、路由、投递与恢复 | [mqtt-router](crates/mqtt-router)、[mqtt-storage](crates/mqtt-storage)、[会话与迁移](docs/mqtt-sessions.md) |
| 管理服务与命令行 | [server](apps/server)、[cli](apps/cli)、[core](crates/core)、[server-support](crates/server-support) |
| 控制台与契约 | [正式 Web 工程](apps/web)、[管理契约](proto/motemq/admin/v1/monitor.proto)、[界面规范](DESIGN.md) |
| 产品目标与历史原型 | [产品说明](PRODUCT.md)、[评审索引](产品需求/00-评审索引.md) |

只查阅与任务有关的资料。产品规划和离线 HTML 原型用于理解设计目标，当前能力以实际代码、配置和对应的验证证据为准。正式页面改在 `apps/web`，保留中文运维界面、真实状态、错误反馈和窄屏可用性。

## 工程约束

- Broker 独立持有 MQTT 连接和会话，管理服务重启不得中断已有连接。保持 MoteMQ 独立构建和运行，不引入相邻 WearBase 工程或未确认的外部运行依赖。
- 控制台登录、管理操作授权、MQTT 身份、主题 ACL 和本机控制通道分别校验。服务端执行授权，页面按权限展示。修改管理契约时保持 JSON 与 Protobuf 行为一致，从源契约生成 Web 类型。
- 分别处理 MQTT 3.1.1 和 5.0 的报文、属性、错误响应与会话语义。区分在线连接和持久会话。保留 QoS 0 在线投递、QoS 1 确认与重投、QoS 2 双向握手与编号复用语义。
- 普通订阅、共享订阅、保留消息和遗嘱分别验证。授权变化时按协议阶段核对已有订阅与具体投递。发布确认不能证明订阅端已确认或设备已执行业务操作。
- 单机持久化使用 Fjall。保持原子提交和 `SyncAll` 成功确认边界。提交失败不得暴露未提交的投递。性能优化不得静默降低持久性、授权或队列保护。格式变更须考虑旧库识别、升级和回退。

## 验证和交付

按[变更验证清单](docs/agents/verification.md)选择覆盖改动的最小检查集合。修复前复现问题，修复后验证。已有同一候选的有效结果就补缺项，保留必需门禁。

使用隔离的测试资源，保护 `.local`、凭据、原库和既有长测。结束或中断时核实本轮资源残留。交付说明实际结果、退化、未验项及风险，区分模拟、本机进程、外部客户端、实机、集群和生产环境。
