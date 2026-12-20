# KafkaDuo

![version](https://img.shields.io/badge/version-0.1.3-blue)
![Go](https://img.shields.io/badge/Go-1.27.3-00ADD8)
![platforms](https://img.shields.io/badge/platforms-Windows%20%7C%20macOS%20%7C%20Linux-lightgrey)
![UI](https://img.shields.io/badge/UI-MyGo%20Native-6E56CF)
![languages](https://img.shields.io/badge/languages-%E4%B8%AD%E6%96%87%20%7C%20English-green)
![license](https://img.shields.io/badge/license-Apache--2.0-blue)

[功能特性](#features) · [界面预览](#界面预览) · [安装与运行](#install) · [从源码构建](#build-from-source) · [使用指南](docs/guide.md) · [更新日志](CHANGELOG.md) · [许可证](LICENSE)

**KafkaDuo 是一个基于 Go + MyGo Native UI 的跨平台 Kafka 桌面客户端** —— 原生 GPU 渲染、零 WebView、纯 Go 无 cgo，覆盖 macOS / Windows / Linux。

---

## 界面预览

| 连接配置与连通性测试 | 集群概览与健康监控 |
| --- | --- |
| ![连接配置与连通性测试](docs/screenshots/connection-modal.png) | ![集群概览与健康监控](docs/screenshots/cluster-overview.png) |
| **Topic 分区水位** | **消息浏览与详情解码** |
| ![Topic 分区水位](docs/screenshots/topic-partitions.png) | ![消息浏览与详情解码](docs/screenshots/message-browser.png) |
| **消费组积压与 Offset** | **设置与在线更新** |
| ![消费组积压与 Offset](docs/screenshots/consumer-group.png) | ![设置与在线更新](docs/screenshots/settings.png) |

> 截图取自 v0.1.2 连接本地 Kafka 集群的示例数据（macOS 浅色主题）；v0.1.3 重构了标题栏、侧边栏与设置中心，部分布局与截图略有差异。每个界面的详细操作说明见 [使用指南](docs/guide.md)。

---

## 什么是 KafkaDuo

排查一个 Kafka 问题，通常要在命令行、多个管理脚本、ZooKeeper 客户端与网页监控之间来回切换。KafkaDuo 把这些日常运维动作收进一个原生桌面窗口：连接与鉴权、Broker / Topic / 分区水位、消息浏览与发送、消费组积压与 Offset 修改、ksqlDB 查询，以及备份、调试与在线更新。

它不依赖浏览器内核或 Electron：界面由 Go 直接驱动 MyGo Native UI 渲染；协议层使用纯 Go 的 franz-go 与 go-zookeeper；所有配置、凭据与备份都在本机按最小权限隔离保存。打开即可用，连接由你手动触发，默认不自动连接任何集群。

---

## 为什么选择 KafkaDuo

- **原生渲染，零 WebView**：Go + MyGo Native UI（`github.com/egoist/mygo` v1.0.0-beta.14），无 Electron、无浏览器内核，纯 Go 无 cgo。
- **连接配置足够安全**：SASL 密码、`sasl.jaas.config`、ksqlDB 密码、更新 Token 与备份密钥只写入 `0600` 的 `credentials.json`，不会以明文出现在 `connections.json`、导出或备份中；备份可选后量子加密（ML-KEM-768 + AES-256-GCM）。
- **面向真实集群的发现与拨号**：Broker 直连与 ZooKeeper 发现可共存，支持 chroot 规范化、命名监听器匹配、Kafka 0.10.0–3.7 协议版本上限，以及 Kubernetes / NAT 场景下的回环地址改写。
- **多连接同时在线**：每个连接拥有独立的 Brokers / Topics / 健康快照 / 消费组 / ksqlDB 运行时数据与后台上下文，切换与断开互不影响；新建 / 复制 / 导入连接自动生成互不相同的随机 `client.id`。
- **完整运维闭环**：集群健康与磁盘目录、Topic 配置编辑、消息过滤与实时消费、消费组积压导出与逐分区 Offset 修改、ksqlDB SQL 控制台都在同一个应用内完成。
- **可诊断、可国际化**：内置调试模式输出详细协议与拨号日志；界面支持中文 / English 全量切换，启动时恢复上次语言与主题；内置 One Dark Pro Flat、One Dark Pro Night Flat、One Light Flat、GitHub Light、GitHub Light Flat 等多套扁平风格主题。

---

## 功能特性

### 连接管理与接入发现

- **紧凑单行连接项**：每个连接是一行简洁的树形节点——展开箭头、状态点、连接名称，右侧按状态显示行内小按钮（未连接为「连接」，连接中为加载指示，已连接为「重连 / 断开」）与 `⋯` 菜单（编辑 / 复制 / 删除）；发现方式、安全协议、client.id 收进悬浮提示，不再占用第二行。支持右键菜单与整行点击展开 / 收起。
- **多连接同时在线**：所有已连接连接展开后各自显示集群概览、Topics 与消费组；点击非当前连接的条目会切换连接并打开对应标签页。
- **连接状态保护**：仅在断开状态下允许编辑、复制、删除；连接中或已连接时菜单项禁用并提示先断开，状态层同步拦截。断开会自动关闭该连接的全部标签页、清理运行时数据与健康快照并收起侧栏树。
- **弹窗防误关闭**：新建 / 编辑连接弹窗点击遮罩或按 Esc 不再关闭，保留已填写内容与焦点；只有「取消」「保存」「保存并重连」会显式关闭。
- **接入发现方式**：

| 发现方式 | 参数 | 说明 |
| --- | --- | --- |
| Broker 直连 | `bootstrap.servers` | 逗号分隔的 `host:port`，支持 IPv6 `[::1]:9092` 与 `PLAINTEXT://` 前缀 |
| ZooKeeper 发现 | `zk_hosts` + `zk_chroot` + `zk_timeout_ms` | 读取 `<chroot>/brokers/ids/*` 的 `endpoints` / `host:port`，按安全协议匹配 listener 拼出 bootstrap 列表；`chroot` 自动规范化并实时预览 |

- **两种发现方式可同时启用**：ZooKeeper 发现为可勾选开关。配置了 `bootstrap.servers` 时客户端建连种子只使用配置地址，其余 Broker 由 Kafka Metadata 返回；ZooKeeper 结果用于发现信息、离线 Broker 检测、测试连接提示与连通性测试。仅启用 ZooKeeper 时，按 `listener_security_protocol_map` 识别命名监听器（优先 `EXTERNAL`，其次其他非 `INTERNAL`，最后 `INTERNAL`）。
- **回环地址改写**：当 Broker 元数据或 ZooKeeper 注册信息返回 `127.0.0.1` / `localhost` / `::1` / `0.0.0.0`，或主机名在当前机器解析为回环 / 解析失败时，按「同端口远程种子主机 → 直连 / 远程字面 IP → 其余主机名」顺序尝试候选地址（保留 Broker 原端口，兼容纯文本与 SASL_SSL/TLS），全部失败后回退原始地址。
- **Kafka 集群版本**：支持 `0.10.0`–`0.10.2`、`0.11`、`1.0`、`1.1`、`2.0`–`2.8`、`3.0`–`3.7`（默认 `3.7`），通过 `kgo.MaxVersions` 约束客户端协议版本上限；对旧版 Broker 的 `ListOffsets` v0 水位、`DescribeLogDirs` 不支持与「broker is too old」等响应做兼容处理与友好提示。
- **安全协议与认证**：

| 安全协议 | 认证机制 | 额外配置 |
| --- | --- | --- |
| `PLAINTEXT` | 无 | — |
| `SASL_PLAINTEXT` | `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` | 用户名密码或 `sasl.jaas.config` |
| `SASL_SSL` | `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` | 用户名密码或 JAAS + `tls_insecure_skip_verify` |

- **JAAS 配置解析**：支持粘贴或导入 `jaas.conf` / 裸 `sasl.jaas.config`，自动识别 `PlainLoginModule`、`ScramLoginModule` 与 `username` / `password`（兼容 `user_<name>="<pass>"`）；`OAuthBearer` 与 Kerberos（GSSAPI）会给出明确不支持提示。
- **测试连接**：分步展示「配置校验 → 地址解析 / ZooKeeper 连通与节点发现 → Kafka 握手与元数据」，每步包含耗时与友好错误（超时、连接拒绝、DNS、TLS、SASL、权限等）。
- **连通性测试**：并发探测当前发现方式下每个地址的 TCP 端口连通性，展示逐地址结果、耗时、失败原因与可达汇总（不校验 SASL / TLS / 协议握手）。
- **`client.id` 与扩展属性**：`client.id` 为一级显式字段；`ExtraProperties` 支持有序键值对、启用 / 禁用、排序、预设模板、JSON 批量编辑与生效配置预览（密码自动脱敏，未映射键明确标注）。

### 工作区与侧边栏

- **可拖拽侧边栏**：宽度可调整并持久化，支持整体收起 / 展开（状态持久化），并可在设置中切换停靠左侧或右侧；标题栏去除品牌文字，最左侧只保留设置与收起 / 展开侧边栏两个图标按钮（设置位于收起按钮左侧，与系统最小化 / 最大化 / 关闭按钮同一行），顶部为连接搜索框与「＋」新建连接图标按钮；版本号与备份 / 恢复入口移至设置弹窗。
- **树形分组**：每个连接下展示集群概览、ksqlDB（仅配置 URL 后显示）、Topics 与消费组；Topics 与消费组分组支持独立折叠箭头（`▾` / `▸`），连接行展开 / 收起控制整棵树，已展开时子项用左侧竖线串联并隐藏无用的说明文字。
- **侧边栏搜索**：支持按连接名称 / 地址 / client.id 搜索连接，并提供「全部展开 / 全部收起」；Topics 与消费组分别提供「搜索 Topic 主题…」「搜索消费组 ID…」，按连接独立保存关键字，无匹配时给出提示。
- **标签页与状态栏**：右侧标签栏展示集群概览、Topic、消费组与 ksqlDB 标签，重复打开同类对象替换当前标签；状态栏显示连接状态、Toast 与调试标记。

### 集群概览与健康监控

- **集群健康**：健康状态徽标（健康 / 警告 / 严重）、0–100 评分、Broker 在线 / 期望数、Controller、Topic 数、分区数与有 Leader 分区、副本不足（ISR < Replicas）、离线分区、离线副本、离线 Broker，以及按严重程度排列的问题明细（无 Leader 分区、ISR 不足、Broker 离线、Controller 不可用、磁盘 / CPU / 内存 / IO 压力等）。
- **资源监控**：CPU 使用率与 Load、内存、磁盘 IO、磁盘容量与网络速率；指标来自可选的 Prometheus 文本格式指标源（JMX Exporter / node_exporter 等），URL 支持 `{host}` / `{broker}` 占位符按 Broker 抓取并展示逐 Broker 资源表；未配置时给出引导与「配置指标源」入口。
- **磁盘与日志目录**：通过 `DescribeLogDirs` 展示每个 Broker 的日志目录、日志大小、分区数、卷容量 / 可用空间 / 使用率（Kafka 3.3+ 返回容量），每 Broker 一条使用率进度条与明细表，支持 cordoned 目录标记。
- **Broker 列表与连接信息**：Node ID、Host、Port、Rack、Controller、来源（Bootstrap / ZooKeeper）、chroot / Listener，以及生效配置预览（脱敏）。

### Topic 与配置管理

- **Topic 概览**：分区页展示 Partition、Leader、Replicas、ISR、ISR 健康状态、Start / End Offset 与精确消息数；头部展示分区总数与精确消息总数（千分位格式）。
- **创建 / 删除 Topic**：创建时校验名称、分区数与副本因子；删除提供二次确认。
- **Topic 配置页**：查询 Topic 配置项（当前值、来源 `Topic` / `Default` / `Static Broker`、类型、只读 / 敏感标记、默认值），支持搜索、行内编辑与「恢复默认」；保存前弹出变更对比，确认后通过增量 `AlterConfigs` 提交并自动刷新。

### 消息浏览、实时消费与检索

- **只读预览**：直接分区分配，不加入消费组、不提交 Offset。
- **灵活拉取**：选择全部分区或指定分区，起始位置支持 `Latest`、`Earliest`、指定 `Offset`、指定 `Timestamp`（毫秒时间戳或 `2026-01-02 15:04:05` / RFC3339），单次最多 100000 条；同时受 48 MiB 原始载荷字节预算限制，超出时 `Latest` 保留最新记录、其他起始位置保留最早记录并停止继续拉取，避免超大消息占满内存。
- **实时消费**：从各分区当前 Log End Offset 开始持续接收新消息，不回退历史、不提交 Offset；启动时清空旧快照，按左侧「条数」（默认 100，可随时停止）与 48 MiB 字节预算保留最新消息；后台拉取按固定节奏合并刷新到界面，窗口就地追加/裁剪并释放已丢弃载荷，列表自动跟随最新消息，向上滚动可暂停跟随、滚回底部恢复跟随；状态栏分别展示累计接收数与当前保留条数，过滤条件持续生效。
- **内存与空闲回收**：抓取客户端限制为单 Broker 每次最多 8 MiB、最多 2 个并发抓取、单批解压上限 64 MiB（扩展属性中的 `fetch.*` 仍可覆盖）；关闭标签、停止实时消费、断开连接或完成大导出后，空闲 3 秒自动触发 GC 并将空闲堆归还系统；启动时默认 `GOGC=50`、软内存上限 512 MiB（设置 `GOGC` / `GOMEMLIMIT` 环境变量时以环境变量为准）。
- **过滤模式**：`关键字`（大小写不敏感子串）与 `正则`（Go 正则）两种，按 Key / Value / Headers 实时过滤并显示匹配数 / 总数；正则语法错误给出友好提示。
- **消息详情检查器**：可整体显示 / 隐藏；内部按 `Key / Headers / Message` 分栏切换，仅 Message 栏提供 `Text / JSON / Hex / Base64 / XML` 解码；非 UTF-8 二进制自动回退十六进制预览；支持复制当前栏内容。
- **详情内搜索定位**：按当前详情标签可见内容实时高亮全部匹配字符，当前匹配使用醒目高亮并自动滚动定位；支持「上一个 / 下一个」、Enter 跳到下一处及 `N / M 个匹配` / `无匹配` 提示。
- **导出**：JSON（含 Base64 原始值与解码值）或 CSV；存在过滤条件时仅导出当前匹配结果（文件名带 `filtered-messages`）。选择保存路径后才在后台线程编码并写出，不再在保存对话框打开期间占用整份导出缓冲。

### 消息发送

- **目标与内容**：自动或指定分区；Key 支持 `Text / Hex / Base64` 编码；Value 支持 `Text / JSON / Hex / Base64` 编码与多组 Headers。
- **JSON Value 模式**：实时校验 JSON 格式、支持一键按 2 空格缩进格式化，发送前由协议层再次校验非法 JSON 并拦截；Header 值保持文本写入。
- **单条与批量**：批量支持 1–1000 条，`{i}` 占位符替换为序号；返回实际写入的 Partition 与 Offset。

### 消费组与 Offset 管理

- **详情页自适应布局**：铺满右侧工作区；名称后提供「刷新当前消费组」图标按钮（`↻`）与 Offset 修改图标（`✎`）；成员表按成员数自适应高度，分区积压表自动拉伸填满剩余窗口，最大化 / 还原均随高度伸缩。
- **消费组详情**：概览统计（成员数、分区数、总积压、已提交 Offset 合计、Log End 合计）、成员（Client ID、Host、分配分区）与分区积压表（Topic、Partition、Current Offset、Log End Offset、Lag、消费成员）。
- **分区积压模糊筛选**：标题右侧搜索框不区分大小写匹配 Topic、分区号、 Current / Log End Offset、Lag、消费成员与错误信息，支持空格分隔多关键字 AND；无匹配时提示，切换消费组自动清空。表头列宽完整显示，长文本悬停显示完整值。
- **积压导出**：导出 JSON / CSV，包含消费组、State、导出时间（`exported_at` / `exported_at_ms`）、合计与逐分区数据，便于外部脚本按导出时间估算消费完成时间。
- **修改消费组 Offset**：默认收起，点击 `✎` 展开；按 Topic（可选分区列表）修改为 Earliest / Latest / 指定 Offset / 指定 Timestamp，或「逐分区指定 Offset」为每个分区填写不同目标值（支持「全部设为 Log End」「全部设为 Current」快捷填充）；提交前弹出高风险确认，展示修改方式、受影响分区与每个分区目标位点（超过 Log End 会标注）；执行后展示成功 / 失败统计与逐分区 `旧值 → 新值`。

### ksqlDB 集成

- **连接配置**：连接弹窗或 ksqlDB 标签页可配置 ksqlDB REST 地址、用户名、密码与跳过 TLS 证书校验；密码隔离保存在 `credentials.json`。
- **对象浏览**：按 `Streams / Tables / Queries / Topics` 浏览并显示数量；Stream / Table 执行 `DESCRIBE` 展示字段表、读写查询与统计；Query 展示状态、类型、Sinks、Schema 与 SQL；Topic 可一键跳转到对应 Kafka Topic 标签页。
- **SQL 控制台**：`SELECT / WITH` 走流式 `/query` 实时追加结果（最多展示 500 行并提示截断，显示 `queryId` 与已接收行数，可停止）；`SHOW / DESCRIBE / CREATE / INSERT / DROP / TERMINATE` 等走 `/ksql` 展示表格或命令消息；底部查询日志实时记录开始 / 结束、行数与错误。
- **历史与日志**：SQL、状态、耗时、行数、错误与最近日志写入 `ksqldb_history.json`（最多 100 条），支持载入控制台重跑与清空；支持 `/info` 与 `/healthcheck`。

### 备份、恢复与安全存储

- **备份 / 恢复**：将全部连接配置、SASL 密码、`sasl.jaas.config`、ksqlDB 凭据、偏好设置与更新 Token 保存为单个 JSON 备份；入口位于 设置 → 备份与恢复，支持「立即备份」到配置目录 `backups/`、「备份…」查看最近备份与「另存为 JSON…」，以及「恢复…」从备份文件覆盖恢复。
- **后量子加密**：配置备份密钥后，备份使用 **ML-KEM-768 + AES-256-GCM**（`SHAKE256` 派生种子 → 封装共享密钥 → HKDF-SHA3-256 派生 AES-256 密钥 → AES-256-GCM 加密）；密钥仅保存在 `0600` 的 `credentials.json`，不写入备份文件；不配置密钥时为明文 JSON。
- **自动备份**：默认开启、默认每 24 小时一次、保留 7 份；间隔（1–720 小时）与保留份数（1–100）可配置，超出自动轮转清理。
- **恢复行为**：恢复前先断开全部连接、关闭标签页并清空运行时数据，再替换配置 / 凭据 / 偏好；支持加密备份与旧版明文导出包，恢复后不会自动连接。

### 设置、主题与国际化

- **设置弹窗**：左侧分类导航（外观 / 消息浏览 / 侧边栏与操作 / 集群监控 / 备份与恢复 / 在线更新 / 调试与日志），右侧内容区按卡片分组、所有设置子项从上到下纵向排列。可配置主题（跟随系统 / 浅色 / 深色 / One Dark Pro Flat / One Dark Pro Night Flat / One Light Flat / GitHub Light / GitHub Light Flat）、界面语言（中文 / English）、显示与布局（字体大小、界面缩放、窗口透明度、侧边栏位置：左侧 / 右侧）、消息浏览默认值（拉取条数、起始位置、过滤模式、解码方式、消息时间显示、默认显示详情）、侧边栏隐藏内部 Topic、创建 Topic 默认分区数与副本因子、启动行为、集群监控指标源、Lag 高亮阈值、备份与恢复（立即备份 / 备份 / 恢复 / 打开备份目录 / 自动备份设置）、在线更新（含当前版本号）、调试模式与配置目录。
- **多套主题**：除跟随系统与内置浅色 / 深色外，提供 5 套扁平风格配色——深色系的 One Dark Pro Flat（`#282c34` 画布）、One Dark Pro Night Flat（`#16191d` 深夜画布），浅色系的 One Light Flat（`#fafafa` 画布）、GitHub Light（白色画布 + `#f6f8fa` 侧栏）、GitHub Light Flat（纯白画布 + 细线边框）；切换后标题栏与原生窗口外观同步明暗，选择结果持久化到 `preferences.json` 并在启动时恢复。
- **消息浏览默认值**：仅影响之后新打开的 Topic 标签页；主题、语言与更新通道在启动时恢复。
- **界面语言**：内置轻量 `i18n` 翻译目录（以中文源串为键，缺失时回退中文）；切换语言后通过 `ui.DynamicOn` 重建整个视图，侧栏、工作区、弹窗、Toast 与状态文案同步切换，语言持久化到 `preferences.json`。
- **启动行为**：默认不自动连接任何集群；可在设置中显式开启「启动时自动连接上次活跃连接」。
- **首次启动**：自动打开空工作区，等待手动创建或选择连接。

### 调试模式与在线更新

- **调试模式**：开启后采集连接、刷新、拉取、实时消费、发送、Topic 配置、消费组、Offset 修改、连通性测试与错误等日志（不包含密码与访问 Token），追加写入 `debug.log` 并保留最近 1000 行内存缓冲；设置中提供路径、最近 200 行预览、「复制日志」「导出日志…」「清空日志」「打开日志目录」。
- **协议层调试埋点**：记录 `bootstrap.servers` 解析、ZooKeeper 开关 / chroot / 节点注册与解析地址、最终种子列表、Metadata 原始 Broker 列表、每次拨号的原始地址 / DNS 结果 / 改写候选与耗时、各操作原始错误。
- **在线更新**：默认读取 GitHub Releases（`ahxwd/kafkaduo`），也支持自定义 JSON 更新源与访问 Token；按语义化版本比较，支持稳定 / 预发布通道，自动识别当前平台安装包（`.dmg` / `.exe` / `.msi` / `.deb` / `.AppImage` / `.tar.gz`），提供打开发布页与下载安装包；启用 MyGo 签名自更新时优先应用内下载并重启生效。
- **默认关闭更新检查**：`auto_check_updates` 默认关闭，可在设置 → 在线更新中手动开启；发现新版本时顶栏显示提示入口。

---

## 安装与运行

### 平台产物

| 平台 | 产物 | 说明 |
| --- | --- | --- |
| Windows | `build/windows-amd64/KafkaDuo.exe` | 免安装单体可执行文件，可连同 `icon.png` 一起分发 |
| macOS | `build/darwin-universal/KafkaDuo.app`、`.dmg` | `go tool mygo build` 生成 `.app` 与 dmg |
| Linux | `build/linux-amd64/kafkaduo`、`.deb`、`.rpm`、`.tar.gz` | 交叉打包产出 |

已发布的版本可从仓库 Releases 页面下载对应平台产物；当前工作区也可直接使用上述本地构建产物。

### 首次启动步骤

1. 点击左上角「新建连接」，填写 `bootstrap.servers`，或勾选「ZooKeeper 发现」并填写 `zk_hosts` / `chroot`。
2. 选择安全协议与认证方式（`PLAINTEXT` / `SASL_PLAINTEXT` / `SASL_SSL`），必要时选择 Kafka 集群版本。
3. 点击「测试连通性」确认网络端口可达，再点击「测试连接」查看分步握手结果。
4. 点击「保存连接」，然后在左侧连接项点击「连接」。
5. 连接成功后自动加载 Brokers / Topics 并打开集群概览；展开侧栏即可浏览 Topic、消息、消费组与 ksqlDB。

---

## 从源码构建

环境要求：Go ≥ 1.27.3（`go.mod` 声明），并使用项目固定的 MyGo CLI 工具链。

```bash
# 环境自检
go tool mygo doctor

# 直接运行
go run .

# 开发模式（文件变化自动重建重启）
go tool mygo dev

# 运行全部测试（单元测试 + kfake 协议集成测试 + 无窗口 UI 测试）
go test ./...

# UI 静态检查（信号读取、元素生命周期等）
go tool mygo vet .

# 构建当前平台（macOS 产出 .app / dmg）
go tool mygo build

# 交叉构建 Windows / Linux 产物
go tool mygo build -platform windows/amd64,linux/amd64 -skip-installer -skip-dmg

# 或一次性构建三端
scripts/build-all.sh
```

### 整体如何协作

KafkaDuo 分为协议与领域层、存储层、状态层与原生 UI 层，依赖方向单向向下：

```text
main.go                 应用入口与窗口初始化（StateKey 记忆窗口位置）
  └── ui/               原生 MyGo 视图与弹窗（theme / sidebar / workspace / *_view）
        └── state/      MyGo Signals 应用模型、后台任务、多连接运行时、备份与更新调度
              ├── kafka/     纯 Go Kafka 协议与领域逻辑（不依赖 ui）
              ├── storage/   配置 / 凭据 / 备份 / 查询历史持久化
              ├── update/    GitHub Release 与自定义更新源解析、版本比较
              └── i18n/      中文 ↔ 英文翻译目录与语言切换
```

- **信号驱动**：界面通过 MyGo `Signal`、`Memo`、`Watch`、`Dynamic`、`DynamicOn` 绑定状态；后台 Goroutine 通过 `Post` 回写界面线程，避免跨线程直接改 UI 状态。
- **多连接隔离**：每个连接拥有独立运行时数据（Brokers / Topics / 健康快照 / 消费组 / ksqlDB），切换连接只切换活跃 ID，断开只清理该连接数据与标签页。
- **协议层可测试**：`kafka/` 不依赖 UI，使用 `kfake` 内存 Broker 与 `httptest` Mock ksqlDB 完成协议集成测试；`ui/` 使用无窗口 `ui.NewTester` 做交互与端到端测试。

### 目录结构

```text
mygo-kafkatool/
├── main.go                     # 应用入口、窗口初始化
├── mygo.json                   # 应用名称 / 标识 / 版本 / 输出目录
├── update/                     # 在线更新检查：语义化版本比较、GitHub / 自定义源解析、平台安装包匹配
├── kafka/                      # 纯 Go 协议与领域层（不依赖 ui）
│   ├── config.go               # ClusterProfile、chroot 规范化、扩展属性合并与校验、预设、JSON 批量解析
│   ├── zk_resolver.go          # ZooKeeper 发现、chroot 规范化、命名监听器匹配
│   ├── jaas.go                 # JAAS 配置解析、SASL 机制常量与凭据解析
│   ├── client.go               # franz-go 客户端构建、版本上限、回环地址改写与调试埋点
│   ├── admin.go                # 分步连接测试、Broker / Topic / 分区水位、错误友好化
│   ├── connectivity.go         # 发现地址 TCP 端口连通性探测与延迟统计
│   ├── consumer.go             # 消息预览、实时消费与解码 / 十六进制预览
│   ├── producer.go             # 单条 / 批量发送、Text / JSON / Hex / Base64 编码与 {i} 占位符
│   ├── groups.go               # 消费组列表、成员与 Lag、逐分区 Offset 修改
│   ├── offsets.go              # 旧版 Kafka ListOffsets 兼容解析与消费组 Lag 重算
│   ├── health.go               # 集群健康采集（Metadata + DescribeLogDirs）、评分与问题诊断
│   ├── metrics.go              # Prometheus 文本格式指标解析与逐 Broker 抓取
│   ├── topic_configs.go        # Topic 配置查询、增量修改与恢复默认
│   ├── export.go               # 消息与消费组积压 JSON / CSV 导出
│   ├── ksqldb.go               # ksqlDB REST 客户端（/info、/healthcheck、/ksql、/query 流式）
│   └── *_test.go               # 单元测试、kfake 协议集成测试、ksqlDB Mock 测试
├── storage/
│   ├── store.go                # 配置目录、原子 JSON 读写、凭据隔离、偏好设置
│   ├── backup.go               # 备份格式、ML-KEM-768 + AES-256-GCM 加密 / 解密、轮转清理
│   └── ksql_history.go         # ksqlDB 查询历史持久化（最多 100 条）
├── state/
│   ├── app_state.go            # 应用模型、按连接隔离的运行时、后台任务、重连 / 断开、过滤优化
│   ├── backup.go               # 备份快照、自动备份与恢复
│   ├── ksqldb.go               # ksqlDB 每连接运行时与查询执行
│   ├── debuglog.go             # 调试模式日志（环形缓冲 + debug.log）
│   ├── memory.go               # 运行时内存调优（GOGC / GOMEMLIMIT）与空闲内存归还
│   ├── tail_window.go          # 实时消费有界消息窗口（计数 + 字节预算，就地追加 / 裁剪）
│   ├── update.go               # 更新状态、检查 / 安装与 Token 保存
│   └── *_test.go               # 配置、断开清理、多连接隔离、备份恢复、过滤基准测试
├── ui/                         # 原生 UI 视图（package uiapp）
│   ├── theme.go                # 样式 tokens 与通用小组件
│   ├── themes.go               # 内置主题配色（One Dark Pro Flat / Night Flat、One Light Flat、GitHub Light / Flat）
│   ├── sidebar.go              # 紧凑连接树、创建 / 删除弹窗
│   ├── conn_modal.go           # 连接配置弹窗（发现方式、版本、认证、JAAS、扩展属性、测试连接）
│   ├── brokers_view.go         # 集群概览（健康、资源监控、磁盘目录、Brokers、生效配置）
│   ├── topic_view.go           # 分区 / 配置 / 浏览消息 / 发送消息四子标签
│   ├── groups_view.go          # 消费组详情、成员、积压筛选导出与按需展开的 Offset 修改
│   ├── ksqldb_view.go          # ksqlDB 对象浏览、SQL 控制台、日志与历史
│   ├── settings_modal.go       # 设置弹窗（外观 / 语言 / 默认值 / 监控 / 更新 / 调试 / 启动 / 备份）
│   ├── backup_dialogs.go       # 备份与恢复弹窗
│   ├── workspace.go            # 整体布局、标签栏、状态栏、新版本提示
│   └── *_test.go               # 无窗口交互测试、黑盒测试与端到端测试
├── i18n/                       # 翻译目录与语言切换
├── resources/icon.png
├── scripts/build-all.sh
├── CHANGELOG.md
└── LICENSE
```

---

## 数据与安全

- **配置目录**：`os.UserConfigDir()/KafkaDuo`（Windows `%AppData%\KafkaDuo`、macOS `~/Library/Application Support/KafkaDuo`、Linux `~/.config/KafkaDuo`），可用环境变量 `KAFKADUO_HOME` 覆盖。
- **文件与权限**：

| 文件 | 内容 | 权限 / 保护 |
| --- | --- | --- |
| `connections.json` | 连接配置（`bootstrap.servers`、ZK 参数、安全协议、`client.id`、Kafka 版本、扩展属性、ksqlDB URL 等），不含密码 | 常规配置 |
| `credentials.json` | 按连接 ID 隔离的 SASL 密码、`sasl.jaas.config`、ksqlDB 密码，以及更新 Token（`update_token`）与备份密钥（`backup_key`） | `0600` |
| `preferences.json` | 活跃连接、侧栏宽度与位置、主题、语言、字体大小、界面缩放、窗口透明度、消息浏览默认值、指标源、调试模式、启动自动连接、自动备份、更新设置等 | 常规配置 |
| `backups/*.json` | 备份文件，文件名 `kafkaduo-backup-YYYYMMDD-HHMMSS.json` | `0600`，可选后量子加密 |
| `ksqldb_history.json` | ksqlDB 查询历史（最多 100 条） | `0600` |
| `debug.log` | 仅调试模式写入的运行日志（不含密码与 Token） | `0600` |

- **原子写入**：所有配置与备份写入均采用临时文件 + `Sync` + 原子重命名 + 目录 `Sync`。
- **脱敏**：生效配置预览、复制 JSON、导出与默认备份均不会泄露明文密码；配置备份密钥后，备份文件不包含密码、Token 与密钥本身。
- **密钥责任**：备份密钥与恢复口令只保存在本机；密钥丢失将无法恢复加密备份。

---

## 测试与验证

- `go test ./...` 覆盖单元测试、基于 `kfake` 的协议集成测试与基于 `ui.NewTester` 的无窗口 UI 测试；`go tool mygo vet .` 检查 UI 信号与元素生命周期。
- **协议层**：PLAINTEXT / SASL_PLAINTEXT / SASL_SSL（PLAIN、SCRAM-SHA-256、SCRAM-SHA-512、自签名 TLS 跳过校验）、JAAS 解析、双发现与命名监听器选择、回环地址改写、Kafka 版本映射、Topic 创建 / 删除 / 配置修改、单条 / 批量 / 指定分区发送、多起始位置拉取、JSON / CSV 导出、消费组查询与逐分区 Offset 修改、积压导出、连通性探测、健康采集与 Prometheus 指标解析。
- **状态与存储层**：多连接运行时隔离、断开清理、备份密钥与自动备份轮转、恢复覆盖与凭据隔离、后量子加密往返与篡改检测、调试日志落盘、过滤性能基准。
- **UI 层**：连接弹窗防误关闭、双发现与 Kafka 版本保存、语言切换、消息详情搜索高亮、JSON Value 发送与校验、消费组积压模糊筛选与列宽、自适应布局、侧栏折叠、ksqlDB 浏览 / 控制台 / 历史、备份 / 恢复、更新检查与多个连接的端到端流程。
- **已在本机验证**：Windows amd64 构建产物完成编译与 zip 打包；macOS 15.3 已完成 `.app` 启动截图验证。Linux 产物由 `scripts/build-all.sh` 交叉打包产出，尚未在真实桌面上实机运行验证。

---

## 已知限制

- **ZooKeeper 发现**：命名监听器、chroot、错误路径均有测试覆盖，但尚未在真实 ZooKeeper 集群上联调。
- **扩展属性映射**：仅部分键直接映射到 franz-go 选项（`request.timeout.ms`、`metadata.max.age.ms`、`fetch.*`、`socket.timeout.ms`、`retry.backoff.ms` / `reconnect.backoff.ms`、`message.max.bytes` / `batch.size` / `max.request.size`、`compression.type`、`acks`、`linger.ms`、`delivery.timeout.ms`）；其余键保留在配置与预览中并标注「未映射」。
- **集群资源指标**：CPU / 内存 / 磁盘 IO / 网络指标依赖外部 Prometheus 文本格式指标源，未配置时仅展示 Kafka 协议可获取的健康与磁盘指标。
- **ksqlDB**：REST 客户端与界面通过 `httptest` Mock 完整验证，尚未连接真实 ksqlDB 集群联调；流式查询结果最多展示前 500 行（后台继续计数并提示截断）。
- **在线更新**：默认从 GitHub Releases 读取版本信息；私有仓库需填写访问 Token 或自定义更新源。应用内自动替换需要构建启用 MyGo `updates` 签名配置，否则以打开发布页 / 下载安装包方式更新。
- **后续可扩展**：`mTLS`、SSH 隧道、`OAuthBearer` / Kerberos JAAS、消费组实时刷新、更多扩展属性映射、ksqlDB 持久查询管理。

---

## 贡献

欢迎提交问题复现、文档修正、翻译补充与代码改进：

1. 较大改动先提 Issue 说明场景与方案。
2. 保持协议层不依赖 UI、存储层不泄露凭据的既有边界。
3. 提交前运行 `gofmt`、`go vet ./...`、`go tool mygo vet .` 与 `go test ./...`。
4. 面向用户的改动同步更新 `i18n/` 文案、`CHANGELOG.md` 与相关测试。

---

## 致谢

- [franz-go](https://github.com/twmb/franz-go)：纯 Go Kafka 协议客户端与 `kfake` 内存测试 Broker。
- [MyGo](https://github.com/egoist/mygo)：Go 原生声明式 UI 与窗口运行时。
- [go-zookeeper](https://github.com/go-zookeeper/zk)：ZooKeeper 客户端。
- [Go crypto/mlkem](https://pkg.go.dev/crypto/mlkem)：ML-KEM-768 后量子密钥封装。

## 许可证

[Apache License 2.0](LICENSE)
