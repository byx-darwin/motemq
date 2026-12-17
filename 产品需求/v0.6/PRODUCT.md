# MQTT 控制台

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

当前评审原型为单文件 HTML。正式前端规划沿用 WearBase 的 React 19、TypeScript、Vite、Astryx Design、StyleX、React Router 和 TanStack Query，不引入 WearBase 的权限模块。目标后端是自研 Rust MQTT Broker。

## Users

内部研发人员验证接入、订阅路由和消息收发。客户运维人员检查客户端连接、会话、访问控制和节点健康，维护实例配置、控制台账户及 API 密钥。

## Product Purpose

为 MQTT Broker 提供统一控制台。运维人员从实例指标进入客户端会话，检查订阅和授权，结合日志定位连接与消息问题。

## Positioning

内部使用与客户私有化部署共用一版，按现场依赖分批替换 EMQX。当前版本不含 SaaS 运营与计费。

## Operating Context

默认进入集群概览。通过监控、访问控制、集成、管理、诊断工具、系统设置六组菜单完成 MQTT 运维。先验单机，再验集群和迁移。

## Capabilities and Constraints

[当前评审入口](../00-评审索引.md)列出一期范围。原型仅使用内存模拟数据，未连接真实服务。首批协议目标是 MQTT 5.0、TCP 和 QoS 0/1。容量、故障恢复时间与现场部署条件另验。

## Brand Commitments

中文工作界面。第一期布局和功能参考 EMQX v5.8.9 开源版 Dashboard v1.10.5，详见[功能对照及验收](前端设计/04-一期MQTT控制台.md)。

## Product Principles

- 区分当前在线连接与持久会话。
- 控制台采用固定菜单和路由，不按登录用户的角色分配页面或按钮。
- 区分管理员、客户端和 API 访问身份。
- 通过日志核对协议确认与实际投递。
- 将运行数据、模拟操作和未开放能力分别标明。
