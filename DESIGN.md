---
name: "MQTT 控制台"
description: "一期中文运维界面，参照 EMQX v5.8.9 开源版 Dashboard v1.10.5。"
colors:
  primary: "#225bd3"
  primary-hover: "#1947ab"
  p: "#174fbf"
  accent: "#2a63db"
  pale: "#eaf1ff"
  current: "#ffffff"
  current-bg: "#275fd6"
  rate-in: "#316ee0"
  rate-out: "#c56714"
  focus: "#1f57cc"
  online: "#087253"
  offline: "#5f6d81"
  danger: "#b72a3b"
  confirm-danger: "#bc2c3d"
  night: "#17253d"
  ink: "#16253d"
  sub: "#50617b"
  field: "#8592a8"
  edge: "#dce3ef"
  cool: "#f3f6fc"
  surface: "#ffffff"
  nav-focus: "#aacbff"
  nav-text: "#c8d3e6"
  nav-hover: "#273954"
  nav-tool: "#384e6d"
  nav-brand: "#86b6ff"
  nav-key: "#485d7b"
  simulation: "#f7b95d"
  positive: "#0a8a62"
  quiet: "#7c879a"
  disabled: "#eef2f7"
  disabled-text: "#586982"
  disabled-edge: "#d1dae8"
  danger-tint: "#fff1ef"
  danger-hover: "#992433"
  warning: "#86470c"
  warning-tint: "#fff6e8"
  hint-ink: "#324d78"
  hint-bg: "#eef4fd"
  head-bg: "#eff3fa"
  head-text: "#394a66"
  row-hover: "#f4f8ff"
  drop: "#c33748"
  connections: "#5561c6"
  topics: "#19758f"
  subscriptions: "#3c62b0"
  node-hover: "#d7e4fd"
  node-badge: "#244e9a"
  node-bg: "#e2ebfc"
  scrim: "#081e3666"
typography:
  metric: {fontFamily: '"Helvetica Neue","PingFang SC","Microsoft Yahei",sans-serif', fontSize: "25px", fontWeight: 700, lineHeight: 1.25}
  headline: {fontFamily: '"Helvetica Neue","PingFang SC","Microsoft Yahei",sans-serif', fontSize: "21px", fontWeight: 700}
  title: {fontFamily: '"Helvetica Neue","PingFang SC","Microsoft Yahei",sans-serif', fontSize: "18px", fontWeight: 700}
  section: {fontFamily: '"Helvetica Neue","PingFang SC","Microsoft Yahei",sans-serif', fontSize: "15px", fontWeight: 600}
  body: {fontFamily: '"Helvetica Neue","PingFang SC","Microsoft Yahei",sans-serif', fontSize: "14px", fontWeight: 400, lineHeight: 1.55}
  label: {fontFamily: '"Helvetica Neue","PingFang SC","Microsoft Yahei",sans-serif', fontSize: "13px", fontWeight: 400}
rounded:
  meter: "2px"
  key: "4px"
  count: "5px"
  notice: "8px"
  control: "6px"
  workspace: "9px"
  dialog: "12px"
  panel: "14px"
spacing:
  field: "6px"
  inline: "12px"
  compact: "16px"
  section: "20px"
  panel: "22px"
components:
  button-primary: {backgroundColor: "{colors.primary}", textColor: "{colors.surface}", rounded: "{rounded.control}", padding: "6px 13px"}
  button-primary-hover: {backgroundColor: "{colors.primary-hover}"}
  button-secondary: {backgroundColor: "{colors.surface}", textColor: "{colors.ink}", rounded: "{rounded.control}", padding: "6px 13px"}
  button-secondary-hover: {backgroundColor: "{colors.pale}", textColor: "{colors.p}"}
  button-action: {textColor: "{colors.p}", rounded: "{rounded.control}", padding: "3px"}
  button-danger: {textColor: "{colors.danger}", rounded: "{rounded.control}", padding: "3px"}
  button-confirm-danger: {backgroundColor: "{colors.confirm-danger}", textColor: "{colors.surface}", rounded: "{rounded.control}", padding: "6px 13px"}
  input: {backgroundColor: "{colors.surface}", textColor: "{colors.ink}", rounded: "{rounded.control}", padding: "6px 13px"}
  nav-current: {backgroundColor: "{colors.current-bg}", textColor: "{colors.current}", rounded: "{rounded.control}", padding: "9px 14px 9px 44px"}
  tab-current: {textColor: "{colors.p}", padding: "8px 15px"}
  status-online: {textColor: "{colors.online}"}
  status-offline: {textColor: "{colors.offline}"}
  panel: {backgroundColor: "{colors.surface}", rounded: "{rounded.panel}", padding: "{spacing.panel}"}
---

# Design System: MQTT 控制台

## Overview

**Creative North Star: "EMQX 开源版运维控制台"**

藏蓝侧栏和顶栏围出白色工作区。当前菜单用钴蓝底和白字标明位置，表格、趋势和表单通过对齐与细线分组，方便逐项核对数据。

这套规则用于一期 MQTT 控制台的监控、配置和诊断页面。

**Key Characteristics:**
- 深色导航、白色工作区、浅灰蓝分隔线。
- 数值使用等宽数字，状态同时显示圆点和文字。
- 普通面板保持平面，浮层用阴影标出边缘。

## Colors

### Primary
钴蓝用于主操作和当前菜单，配白字。文字操作和选中页签用深蓝，悬停时主按钮加深，次按钮使用浅蓝底。键盘焦点在浅底用蓝色，在藏蓝顶栏和侧栏用亮蓝。

### Secondary
速率柱和趋势图共用方向色，流入用蓝，流出用橙，丢弃消息用红。图表标题标明指标，折线下方铺同色淡填充（10%）。

**状态文字。** 模拟环境用琥珀点，在线用绿点，离线用灰点，圆点旁写明状态。危险操作用红字，确认按钮用红底白字。

### Neutral
藏蓝用于导航底色，墨蓝用于正文，灰蓝用于辅助说明。输入框的边线比面板的分隔线更深。

## Typography

正文与控件共用中西文字体栈。页面标题、对话框标题、分区标题逐级缩小。指标数值加粗，未启用的指标改用较小的灰蓝文字。

**数字对齐。** 使用等宽数字（`tabular-nums`），便于比较相邻计数与持续变化的读数。

## Layout

桌面顶栏固定（68px），侧栏可收起（200px 至 80px）。工具栏允许换行，表单标签放在字段上方。窄屏先压缩间距和辅助文字，再将侧栏改为弹出菜单、双列表单改为单列（≤900px）。更窄时趋势图单列显示（≤740px）。

## Elevation & Depth

普通面板以白底、细边框或浅灰蓝底分区。侧栏临时展开、对话框和底部消息使用阴影。对话框另加半透明深蓝遮罩。

## Shapes

进度条、快捷键和节点标签使用 2–5px 小圆角。控件、底部消息、工作区、对话框和内容面板依次增大。状态点为圆形，页签底线与表格行线保持平直。

## Components

- **控件**　常规按钮和输入框最小高度相同（36px）。行内操作去掉边框。键盘焦点使用 2px 轮廓，页签内收以免被滚动容器裁切。
- **导航**　子项缩进，用 `aria-current` 标记当前菜单与页签。按钮背景和菜单箭头短暂过渡，系统要求减少动态效果时关闭过渡。
- **表格**　浅色表头，行间用细线分隔。主题过滤器等长文本可换行。基础管理在窄屏按记录纵向展示字段与操作。其余宽表在可聚焦的容器内横向滚动。窄屏诊断记录按事件纵向排列，直接显示主题与内容。

- **长表单**　授权按业务分组。操作名与勾选项共同构成可访问名称。标题、主操作保持可见，内容独立滚动，错误聚焦到对应字段。预览可返回编辑，验证超时保留草稿。
- **窄屏操作**　手机端菜单分组折叠，账户的停用和删除归入「更多」。角色预览列出变动、保留项及其授权来源。

## Do's and Don'ts

### Do
- **Do** 在图形旁保留指标名称、读数或状态文字。
- **Do** 让筛选区随宽度换行，保留表格自己的滚动区域。

### Don't
- **Don't** 用零代替“未启用”。
- **Don't** 给常驻数据面板添加浮层阴影。
