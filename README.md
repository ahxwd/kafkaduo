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

> 截图取自早期版本连接本地 Kafka 集群的示例数据（macOS 浅色主题）；v0.1.3 合并更新：重构标题栏、侧边栏与设置中心，新增连接环境标识与只读模式、消息克隆重发、消费组删除与 Lag 快照对比、应用锁与自动锁定、低内存流式扫描（最高 1000 万条）、Auto 智能解码（JSON / Protobuf / Avro / MsgPack / Base64 / Gzip）、时区选择、零配置 Lag 心跳图与分区倾斜诊断、ACL 权限矩阵、顶部环境警戒边框、Topic 分区分布可视化（KPI 摘要与诊断、Broker × Partition 矩阵、分区消息量条形图与吞吐曲线）与消费组可视化（状态 / 进度 / 覆盖率总览、Lag 排行定位与成员分配泳道）、侧边栏自定义文件夹分组（支持空白区域右键新建连接 / 新建文件夹与拖拽连接移入 / 移出文件夹）、集群 / ksqlDB / ACL 独立分组、Lag 快照持久化保留份数与写入 / 消费速率和追平时间估算、设置分类重排，连接行精简（连接 / 重连 / 断开收进 `⋯` 与右键菜单，断开时双击连接行即可连接）、新建 / 编辑连接弹窗可选择或输入分组、侧边栏搜索框带放大镜与清除按钮并自动展开含匹配连接的折叠文件夹，并修复底部状态栏固定在窗口底部且弹窗下仍可一键锁定、设置内容从顶部开始可滚动、KPI 换行、心跳空态、标签重复打开与表格 / 工具栏对齐问题，部分布局与截图略有差异。每个界面的详细操作说明见 [使用指南](docs/guide.md)。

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
- **环境标识、只读保护与视觉隔离**：连接可标记 `dev` / `test` / `staging` / `prod` 环境并开启只读模式，还可为每个连接选择醒目的「顶部警戒边框」颜色（生产默认红色、预发橙色、测试绿色，可手动覆盖为橙 / 黄 / 蓝 / 紫 / 灰或跟随环境默认）；工作区顶部显示 4px 警戒边框，侧栏连接节点显示对应色点，在多窗口间切换时从视觉上避免误操作生产数据。只读连接在界面与状态层同时拦截全部写操作，`prod` 连接的高危操作（含修改 ACL）需输入资源名二次确认。
- **完整运维闭环**：集群健康与磁盘目录、Topic 配置编辑 / 增加分区 / 删除记录 / 分区倾斜诊断、消息过滤与实时消费、消息克隆重发、消费组积压导出 / Lag 快照对比 / 心跳趋势图 / 删除空组与逐分区 Offset 修改、ksqlDB SQL 控制台、ACL 权限矩阵与一键读写授权都在同一个应用内完成。
- **可诊断、可国际化**：内置调试模式输出详细协议与拨号日志；界面支持中文 / English 全量切换，启动时恢复上次语言与主题；内置 One Dark Pro Flat、One Dark Pro Night Flat、One Light Flat、GitHub Light、GitHub Light Flat 等多套扁平风格主题。

---

## 功能特性

### 连接管理与接入发现

- **紧凑单行连接项**：每个连接是一行简洁的树形节点——展开箭头、状态点、连接名称，以及环境色点 / 环境徽标与只读徽标；连接 / 重连 / 断开统一收进右侧 `⋯` 菜单与右键菜单（连接中显示加载指示），断开状态下双击连接行即可直接连接，`⋯` 菜单还包含编辑 / 复制 / 移动到文件夹 / 删除；发现方式、安全协议、client.id 收进悬浮提示，不再占用第二行。左键点击展开 / 收起，右键菜单提供展开 / 收起与生命周期操作。
- **连接分组选择**：新建 / 编辑连接弹窗的「基础信息」新增「分组（可选）」，默认留空（显示在顶层）；可直接输入新分组名，或点击「已有分组」中的按钮选择已有分组，保存时自动创建不存在的分组并归类到侧边栏文件夹。
- **多连接同时在线**：所有已连接连接展开后各自显示集群概览、Topics 与消费组；点击非当前连接的条目会切换连接并打开对应标签页。
- **连接状态保护**：仅在断开状态下允许编辑、复制、删除；连接中或已连接时菜单项禁用并提示先断开，状态层同步拦截。断开会自动关闭该连接的全部标签页、清理运行时数据与健康快照并收起侧栏树。
- **环境标识、只读模式与顶部警戒边框**：连接弹窗可选择环境标识（`dev` / `test` / `staging` / `prod`）、「只读模式」与「顶部警戒边框颜色」（跟随环境默认 / 红 / 橙 / 黄 / 绿 / 蓝 / 紫 / 灰）；侧栏连接节点展示环境徽标与色点，工作区顶部显示 4px 警戒边框（生产默认红色、预发橙色、测试绿色、开发无边框，可手动覆盖）。只读连接会禁用删除 Topic、修改配置、增加分区、删除记录、发送消息、修改消费组 Offset、删除消费组与修改 ACL，状态层与 Kafka 协议层同步兜底；`prod` 连接的高危操作需输入资源名（Topic 名或消费组 ID）二次确认。旧配置与导入文件缺少这些字段时自动按 `dev` / 可写 / 跟随环境默认处理。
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

- **可拖拽侧边栏**：宽度可调整并持久化，支持整体收起 / 展开（状态持久化），并可在设置中切换停靠左侧或右侧；标题栏去除品牌文字，最左侧只保留设置与收起 / 展开侧边栏两个图标按钮（设置位于收起按钮左侧，与系统最小化 / 最大化 / 关闭按钮同一行），顶部为连接搜索框、「＋」新建连接与「新建文件夹」按钮；版本号与备份 / 恢复入口移至设置弹窗。
- **连接文件夹**：支持创建 / 重命名 / 删除侧边栏文件夹，并通过连接右键菜单、`⋯` 菜单「移动到文件夹 / 移出文件夹」、新建连接弹窗的「分组（可选）」或直接拖拽把连接归入对应分组——按住连接行拖到文件夹行（悬停高亮描边）即可移入，拖到侧边栏空白区域即可移出到顶层；在连接树空白区域右键点击（macOS 触控板双指按压）会在点击位置弹出「新建连接 / 新建文件夹」菜单；文件夹可折叠并显示连接数量，搜索时隐藏无匹配的文件夹并自动展开包含匹配连接的折叠文件夹，删除文件夹只把连接移回顶层、不删除连接配置；文件夹与归属持久化到 `preferences.json` 与 `connections.json`。
- **树形分组**：每个连接下展示「集群（集群概览）」「ksqlDB（对象浏览，仅配置 URL 后显示）」「ACL（ACL 权限）」三个独立可折叠分组，以及 Topics 与消费组；展开 / 收起统一使用 SVG 箭头图标（收起 `›`、展开 `⌄`）并固定尺寸对齐，已展开时子项用左侧竖线串联并统一缩进；Topics 与消费组搜索框与列表名称对齐，Topic 行不再内联分区数（移入悬浮提示），消费组 Lag 数字徽标增加内边距与右留白；未加载完成时不再显示占位文字，连接名称后附带环境色点，消费组行内展示最近采样趋势的迷你折线图。
- **侧边栏搜索**：连接搜索框带放大镜图标与一键清除按钮，支持按连接名称 / 地址 / client.id 搜索连接；搜索时自动展开含匹配连接的折叠文件夹并隐藏无匹配的文件夹，并提供「全部展开 / 全部收起」；Topics 与消费组搜索框同样带放大镜与清除按钮，分别提供「搜索 Topic 主题…」「搜索消费组 ID…」，按连接独立保存关键字，过滤关键字生效时保持对应分组展开，无匹配时给出提示。
- **标签页与状态栏**：右侧标签栏展示集群概览、Topic、消费组、ksqlDB 与 ACL 标签；集群概览 / 消费组 / ksqlDB / ACL 标签按「连接 ID + 标签类型」单例去重，重复打开只聚焦已有标签（并折叠历史遗留的重复标签），Topic 标签按主题替换；底部状态栏固定在窗口最底部（切换任意标签或页面位置不变，打开任何弹窗时也保留在遮罩之上、不被遮挡），左侧展示连接名与状态，右侧展示当前标签上下文（Topic 分区数 / 消费组 / 集群概览 / ksqlDB / ACL 权限）、Topics 数量、自动锁定状态、调试标记，以及最右下角带锁图标的「锁定」按钮（设置应用锁后显示，一键锁定并断开全部连接）。

### 集群概览与健康监控

- **集群健康**：健康状态徽标（健康 / 警告 / 严重）、0–100 评分、Broker 在线 / 期望数、Controller、Topic 数、分区数与有 Leader 分区、副本不足（ISR < Replicas）、离线分区、离线副本、离线 Broker，以及按严重程度排列的问题明细（无 Leader 分区、ISR 不足、Broker 离线、Controller 不可用、磁盘 / CPU / 内存 / IO 压力等）。
- **资源监控**：CPU 使用率与 Load、内存、磁盘 IO、磁盘容量与网络速率；指标来自可选的 Prometheus 文本格式指标源（JMX Exporter / node_exporter 等），URL 支持 `{host}` / `{broker}` 占位符按 Broker 抓取并展示逐 Broker 资源表；未配置指标源时隐藏资源监控卡片以节省空间，仅在集群健康卡片头部保留「配置指标源」入口。
- **磁盘与日志目录**：通过 `DescribeLogDirs` 展示每个 Broker 的日志目录、日志大小、分区数、卷容量 / 可用空间 / 使用率（Kafka 3.3+ 返回容量），每 Broker 一条使用率进度条与明细表，支持 cordoned 目录标记。
- **Broker 列表与连接信息**：Node ID、Host、Port、Rack、Controller、来源（Bootstrap / ZooKeeper）、chroot / Listener，以及生效配置预览（脱敏）。

### Topic 与配置管理

- **Topic 概览**：分区页展示 Partition、Leader、Replicas、ISR、ISR 健康状态、Start / End Offset 与精确消息数；头部展示分区总数与精确消息总数（千分位格式）。
- **分区分布可视化**：分区页顶部以只读卡片撑满工作区宽度：KPI 顶栏均分整行（估算总量及较上次刷新增量、0–100 均衡度、ISR 健康分区数、水位跨度），下方 2 列等高网格左侧为 Broker × Partition 矩阵（色块区分 Leader / ISR 副本 / 落后副本 / 缺失并支持悬停详情），右侧为倾斜摘要（一句话诊断、最高分区 / 平均占比 / 倾斜分区与吞吐迷你曲线）；底部满幅分区消息量水平条形图（轨道随宽度伸缩、高亮明显高于平均线的分区），诊断明细表首列保留最小宽度不截断表头且末行不被裁剪。吞吐迷你曲线只在刷新 / 实时消费采样达到 2 个后绘制，否则显示单行采样提示。点击矩阵色块或条形图可直接跳转到「浏览消息」并预选对应分区。
- **创建 / 删除 Topic**：创建时校验名称、分区数与副本因子；删除提供二次确认（所有环境均需手动输入「确认」后才能执行；`prod` 的其它高危操作仍需输入 Topic 名）。
- **增加分区与删除记录**：分区视图提供「增加分区」（填写大于当前值的新分区总数）与「删除记录…」（按分区或全部分区删除指定 Offset 之前的记录，推进 Log Start Offset）；两项操作均受只读模式拦截，`prod` 连接需输入 Topic 名确认。
- **分区倾斜一键诊断**：分区视图提供「倾斜诊断」，统计每个分区的消息条数占比与磁盘大小占比（结合 `DescribeLogDirs`），当某分区超过平均占比 2 倍时标记为倾斜：条数偏多提示可能的 Key 分布问题，大小偏大提示大消息 / 压缩差异，二者兼有提示混合原因；诊断卡片按健康 / 预警 / 严重着色，列出逐分区条数、大小、占比与状态。
- **Topic 配置页**：查询 Topic 配置项（当前值、来源 `Topic` / `Default` / `Static Broker`、类型、只读 / 敏感标记、默认值），支持搜索、行内编辑与「恢复默认」；保存前弹出变更对比，确认后通过增量 `AlterConfigs` 提交并自动刷新。

### 消息浏览、实时消费与检索

- **只读预览**：直接分区分配，不加入消费组、不提交 Offset。
- **灵活拉取**：选择全部分区或指定分区，起始位置支持 `Latest`、`Earliest`、指定 `Offset`、指定 `Timestamp`（毫秒时间戳或 `2026-01-02 15:04:05` / RFC3339）；单次最多 100000 条，同时受 48 MiB 原始载荷字节预算限制，超出时 `Latest` 保留最新记录、其他起始位置保留最早记录并停止继续拉取，避免超大消息占满内存。
- **低内存流式扫描（百万 / 千万条）**：条数填写超过 100000 时自动切换为流式扫描，支持最高 10,000,000 条；扫描过程不保留全量消息，仅保留匹配结果（默认最多 2000 条 / 32 MiB）并实时刷新已扫描、匹配、保留与读取字节数，可随时「停止扫描」；每 8192 条检查一次 Go 堆占用，超过 200 MiB 预算自动提前停止，结果摘要用标签标出是否达到扫描上限、保留截断、内存预算或手动停止。过滤条件（关键字 / 正则）在扫描中持续生效，并支持匹配智能解码后的文本。
- **智能消息解码（Auto）**：无需 Schema Registry，自动识别并格式化 JSON、XML、Protobuf 线格式、MsgPack、Avro 容器文件（OCF），以及 Base64、Gzip、Zlib、Bzip2 等压缩 / 编码字节流（支持多层嵌套，如 Base64(Gzip(JSON))）；无法识别时回退十六进制预览。可在连接设置中设为默认解码方式，或在消息详情解码栏选择 `Auto`；过滤与流式扫描同样按解码后的文本匹配。
- **实时消费**：从各分区当前 Log End Offset 开始持续接收新消息，不回退历史、不提交 Offset；启动时清空旧快照，按左侧「条数」（默认 100，可随时停止）与 48 MiB 字节预算保留最新消息；后台拉取按固定节奏合并刷新到界面，窗口就地追加/裁剪并释放已丢弃载荷，列表自动跟随最新消息，向上滚动可暂停跟随、滚回底部恢复跟随；状态栏分别展示累计接收数与当前保留条数，过滤条件持续生效。
- **内存与空闲回收**：抓取客户端限制为单 Broker 每次最多 8 MiB、最多 2 个并发抓取、单批解压上限 64 MiB（扩展属性中的 `fetch.*` 仍可覆盖）；关闭标签、停止实时消费、断开连接或完成大导出后，空闲 3 秒自动触发 GC 并将空闲堆归还系统；启动时默认 `GOGC=50`、软内存上限 512 MiB（设置 `GOGC` / `GOMEMLIMIT` 环境变量时以环境变量为准）。
- **过滤模式**：`关键字`（大小写不敏感子串）与 `正则`（Go 正则）两种，按 Key / Value / Headers 实时过滤并显示匹配数 / 总数；正则语法错误给出友好提示；Value 还会按智能解码结果（JSON / Protobuf / Avro / MsgPack / Base64 / Gzip 等）尝试匹配。
- **消息详情检查器**：可整体显示 / 隐藏；内部按 `Key / Headers / Message` 分栏切换，Message 栏提供 `Text / JSON / Hex / Base64 / XML / Auto` 解码（`Auto` 为智能识别）；非 UTF-8 二进制自动回退十六进制预览；支持复制当前栏内容。
- **克隆 / 重发**：详情右上角「克隆到发送区」与「重发到原分区」会带入 Key、Headers、Value、对应编码方式与目标分区（自动或固定原分区），自动切换到「发送消息」并给出 Toast 反馈；克隆不访问集群，只读模式下仍可使用。
- **超大详情**：单条详情正文超过 64 KiB 时默认折叠为 16 KiB 预览，支持「展开全文 / 折叠全文」与「另存为…」保存完整内容到文件。
- **详情内搜索定位**：按当前详情标签可见内容实时高亮全部匹配字符，当前匹配使用醒目高亮并自动滚动定位；支持「上一个 / 下一个」、Enter 跳到下一处及 `N / M 个匹配` / `无匹配` 提示。
- **导出**：JSON（含 Base64 原始值与解码值）或 CSV；存在过滤条件时仅导出当前匹配结果（文件名带 `filtered-messages`）。选择保存路径后才在后台线程编码并写出，不再在保存对话框打开期间占用整份导出缓冲。

### 消息发送

- **目标与内容**：自动或指定分区；Key 支持 `Text / Hex / Base64` 编码；Value 支持 `Text / JSON / Hex / Base64` 编码与多组 Headers。
- **JSON Value 模式**：实时校验 JSON 格式、支持一键按 2 空格缩进格式化，发送前由协议层再次校验非法 JSON 并拦截；Header 值保持文本写入。
- **单条与批量**：批量支持 1–1000 条，`{i}` 占位符替换为序号；返回实际写入的 Partition 与 Offset。

### 消费组与 Offset 管理

- **详情页自适应布局**：铺满右侧工作区；名称后提供「刷新当前消费组」图标按钮（`↻`）与 Offset 修改图标（`✎`）；成员表按成员数自适应高度（无活跃成员时折叠为单行提示，把高度还给分区积压表），分区积压表自动拉伸填满剩余窗口，最大化 / 还原均随高度伸缩。
- **消费组可视化**：详情页顶部可折叠卡片撑满工作区宽度，展示状态胶囊（Stable / Rebalancing / Empty）、总积压 Lag（超阈值高亮）、已提交 / Log End 进度条、成员覆盖率与 `Lag Δ`（无基线快照时显示 `—`）及一句话诊断；下方「分区 Lag 排行」与「成员分配泳道」组成等高 2 列网格占满整行，排行按积压降序展示 Top 3 并可展开其余、标注 Client ID 或「未分配」、点击排行条定位并高亮下方积压表对应分区，泳道以紧凑分区胶囊展示每个成员的分配，一眼识别分配不均与空转成员。
- **概览与趋势卡**：把消费组摘要（名称、State、Coordinator、成员 / 分区 / 总积压 / 已提交 / Log End 统计，KPI 数字设置最小列宽与 `nowrap`，避免标签折行压住数值）与 Lag / TPS 心跳合并为一张紧凑卡片；心跳标题区左右分栏（左侧标题 / 趋势胶囊 / 窗口说明，右侧 TPS / Lag Δ / 当前 Lag 指标），采样少于 2 个时整块为单行居中空态且不叠字，样本充足后两张趋势图自适应等宽撑满卡片；侧栏消费组行 sparkline 与 Lag 数字保持明确间距。
- **分区积压表**：Topic、Partition、Current Offset、Log End Offset、Lag、`Lag Δ`、消费成员；数值列统一等宽字体、右对齐并禁止折行，「未提交」用弱化斜体灰字；工具栏「保存 Lag 快照 / 查看快照… / 清除快照 / 导出 JSON / 导出 CSV」统一高度与间距。
- **零配置 Lag / TPS 心跳图**：无需 Prometheus / Grafana，客户端在本地内存缓存最近 5 / 10 / 30 分钟（设置中可切换）的消费组 Lag 与已提交位点采样（每次刷新消费组列表或详情记录一次），样本达到 2 个后在概览与趋势卡内绘制「积压趋势（Lag）」与「消费速率（TPS）」两张迷你折线图，并给出趋势判断——正在追赶（Lag 下降）、正在变慢（Lag 上升）、疑似卡死（Lag 不降且无提交进展）、稳定或采样中；侧边栏消费组行也展示最近采样趋势的迷你折线。断开连接会清空采样缓存。
- **Lag 快照持久化、速率与追平估算**：点击「保存 Lag 快照」按消费组追加一条历史快照并持久化到 `lag_snapshots.json`（关闭应用后不清空，重连 / 重新加载消费组后自动恢复）；每个消费组保留份数可在 设置 → 消费者 →「Lag 快照保留份数」配置（默认 5，可选 1 / 3 / 5 / 10 / 20，最大 50），超出时自动丢弃最旧快照。表格展示每个分区与最新基线的差值（积压增长 / 下降使用语义色，新分区标记「新增」），并显示基线保存时间、基线总 Lag、当前总 Lag 与总 Lag Δ；「查看快照…」对话框基于保存的多份快照计算写入速率（Log End 增长）、消费速率（已提交位点增长）、净追赶速率、统计区间与预计追平时间（无法追平时明确提示），并列出最近快照历史；仍支持「导出快照 JSON」与「清除快照」。删除消费组或删除连接会同步清理对应快照。
- **删除消费组**：名称后的 `🗑` 仅对非活跃的空消费组可用（存在活跃成员时禁用并提示），二次确认（所有环境均需手动输入「确认」）后删除并刷新列表；`prod` 的其它高危操作仍需输入消费组 ID，删除成功会同步清理该组的 Lag 基线。
- **分区积压模糊筛选**：标题右侧搜索框不区分大小写匹配 Topic、分区号、 Current / Log End Offset、Lag、消费成员与错误信息，支持空格分隔多关键字 AND；无匹配时提示，切换消费组自动清空。表头列宽完整显示，长文本悬停显示完整值。
- **积压导出**：导出 JSON / CSV，包含消费组、State、导出时间（`exported_at` / `exported_at_ms`）、合计与逐分区数据，便于外部脚本按导出时间估算消费完成时间。
- **修改消费组 Offset**：默认收起，点击 `✎` 展开；按 Topic（可选分区列表）修改为 Earliest / Latest / 指定 Offset / 指定 Timestamp，或「逐分区指定 Offset」为每个分区填写不同目标值（支持「全部设为 Log End」「全部设为 Current」快捷填充）；提交前弹出高风险确认，展示修改方式、受影响分区与每个分区目标位点（超过 Log End 会标注）；执行后展示成功 / 失败统计与逐分区 `旧值 → 新值`。

### ksqlDB 集成

- **连接配置**：连接弹窗或 ksqlDB 标签页可配置 ksqlDB REST 地址、用户名、密码与跳过 TLS 证书校验；密码隔离保存在 `credentials.json`。
- **对象浏览**：按 `Streams / Tables / Queries / Topics` 浏览并显示数量；Stream / Table 执行 `DESCRIBE` 展示字段表、读写查询与统计；Query 展示状态、类型、Sinks、Schema 与 SQL；Topic 可一键跳转到对应 Kafka Topic 标签页。
- **SQL 控制台**：`SELECT / WITH` 走流式 `/query` 实时追加结果（最多展示 500 行并提示截断，显示 `queryId` 与已接收行数，可停止）；`SHOW / DESCRIBE / CREATE / INSERT / DROP / TERMINATE` 等走 `/ksql` 展示表格或命令消息；底部查询日志实时记录开始 / 结束、行数与错误。
- **历史与日志**：SQL、状态、耗时、行数、错误与最近日志写入 `ksqldb_history.json`（最多 100 条），支持载入控制台重跑与清空；支持 `/info` 与 `/healthcheck`。

### ACL 权限可视化管理

- **权限矩阵**：侧边栏新增「ACL 权限」入口（权限矩阵与一键读写授权），通过 `DescribeACLs` 拉取集群 ACL 规则并按 `Principal / Host / 资源类型 / 资源名称 / 匹配模式` 聚合为矩阵：行代表一条授权组合，列对应 `read / write / describe / create / delete / alter / describe_configs / alter_configs / all` 9 个 Kafka Operation，分别以 ✓（允许）/ ✗（拒绝）/ ·（未设置）展示；支持按 Principal、Host、资源类型、资源名称与模式模糊过滤。
- **一键读写授权 / 撤销**：表单填写 Principal（未带前缀自动补全 `User:`）、Host（留空按 `*`）、资源类型（Topic / Group / Cluster）、资源名称与匹配模式（Literal / Prefixed），点击「授予读写权限」批量添加 `read / write / describe` Allow 规则；矩阵行末「撤销读写」仅删除该组合的 Allow 读 / 写 / 描述规则，不影响 Deny 或其他操作。
- **安全守卫**：ACL 写操作统一接入只读模式拦截（新增 `modify_acl` 写操作）与 `prod` 连接二次确认（需输入资源名），提交后自动刷新矩阵并给出 Toast 反馈。

### 备份、恢复与安全存储

- **备份 / 恢复**：将全部连接配置、SASL 密码、`sasl.jaas.config`、ksqlDB 凭据、偏好设置与更新 Token 保存为单个 JSON 备份；入口位于 设置 → 备份与恢复，支持「立即备份」到配置目录 `backups/`、「备份…」查看最近备份与「另存为 JSON…」，以及「恢复…」从备份文件覆盖恢复。
- **后量子加密**：配置备份密钥后，备份使用 **ML-KEM-768 + AES-256-GCM**（`SHAKE256` 派生种子 → 封装共享密钥 → HKDF-SHA3-256 派生 AES-256 密钥 → AES-256-GCM 加密）；密钥仅保存在 `0600` 的 `credentials.json`，不写入备份文件；不配置密钥时为明文 JSON。
- **自动备份**：默认开启、默认每 24 小时一次、保留 7 份；间隔（1–720 小时）与保留份数（1–100）可配置，超出自动轮转清理。
- **恢复行为**：恢复前先断开全部连接、关闭标签页并清空运行时数据，再替换配置 / 凭据 / 偏好；支持加密备份与旧版明文导出包，恢复后不会自动连接。

### 应用锁与自动锁定

- **应用锁密码**：设置 → 应用锁可设置 / 修改 / 清除密码（至少 4 个字符）；修改密码时在设置表单填写当前密码与新密码并保存，清除密码则点击「清除应用锁密码」在弹出的确认对话框中输入当前密码（留空或错误会内联提示，取消不会清除），成功后自动关闭无操作自动锁定；仅保存随机盐 + PBKDF2-HMAC-SHA256 哈希到 `0600` 的 `credentials.json`。
- **手动锁定**：状态栏最右下角带锁图标的「锁定」按钮与设置中的「立即锁定」可随时锁定（标题栏不再放置锁定入口）；锁定后关闭设置弹窗、断开全部连接、清空标签页 / 运行时数据 / Lag 快照，只显示锁屏界面（不渲染侧栏与工作区）。
- **无操作自动锁定**：可配置 1 / 5 / 15 / 30 / 60 分钟或关闭（默认关闭，需先设置密码）；指针移动或按键会重置计时，超时自动锁定并断开所有连接。
- **解锁**：输入正确密码或按 Enter 解锁；密码错误保持锁定并提示重试；未设置密码时不展示锁定入口。

### 设置、主题与国际化

- **设置弹窗**：左侧分类导航重排为「通用 / 消息浏览 / 消费者 / Topics / 可视化 / 应用锁 / 日志 / 备份与恢复 / 关于」，右侧内容区从顶部开始按卡片分组、所有设置子项从上到下纵向排列并可滚动到底部（底部「恢复默认 / 取消 / 保存设置」按钮与状态栏不遮挡设置项）。**通用**：主题（跟随系统 / 浅色 / 深色 / One Dark Pro Flat / One Dark Pro Night Flat / One Light Flat / GitHub Light / GitHub Light Flat）、界面语言（中文 / English）、显示与布局（字体大小、界面缩放、窗口透明度、侧边栏位置：左侧 / 右侧）、侧边栏隐藏内部 Topic、启动行为；**消息浏览**：默认拉取条数、起始位置、过滤模式、解码方式含 `Auto（智能识别）`、消息时间显示、时区（跟随系统 / UTC 及 30 余个国家与地区时区）、默认显示详情；**消费者**：Lag 高亮阈值、Lag 心跳窗口（最近 5 / 10 / 30 分钟）、Lag 快照保留份数；**Topics**：创建 Topic 默认分区数与副本因子；**可视化**：集群监控指标源；**应用锁**：密码、无操作自动锁定、立即锁定；**日志**：调试模式、日志文件、复制 / 导出 / 清空 / 打开日志目录；**备份与恢复**：立即备份 / 备份 / 恢复 / 打开备份目录 / 自动备份设置；**关于**：当前版本、配置目录、在线更新（更新通道、自定义更新源、访问 Token、自动检查更新、检查更新）。
- **多套主题**：除跟随系统与内置浅色 / 深色外，提供 5 套扁平风格配色——深色系的 One Dark Pro Flat（`#282c34` 画布）、One Dark Pro Night Flat（`#16191d` 深夜画布），浅色系的 One Light Flat（`#fafafa` 画布）、GitHub Light（白色画布 + `#f6f8fa` 侧栏）、GitHub Light Flat（纯白画布 + 细线边框）；切换后标题栏与原生窗口外观同步明暗，选择结果持久化到 `preferences.json` 并在启动时恢复。
- **消息浏览默认值**：仅影响之后新打开的 Topic 标签页；主题、语言、时区与更新通道在启动时恢复。消息时间显示选择「本地时间」时按设置中所选国家 / 地区时区格式化，`UTC` 固定 UTC，原始时间戳不受影响。
- **界面语言**：内置轻量 `i18n` 翻译目录（以中文源串为键，缺失时回退中文）；切换语言后通过 `ui.DynamicOn` 重建整个视图，侧栏、工作区、弹窗、Toast 与状态文案同步切换，语言持久化到 `preferences.json`。
- **启动行为**：默认不自动连接任何集群；可在设置中显式开启「启动时自动连接上次活跃连接」。
- **首次启动**：自动打开空工作区，等待手动创建或选择连接。

### 调试模式与在线更新

- **调试模式**：开启后采集连接、刷新、拉取、实时消费、发送、Topic 配置、消费组、Offset 修改、连通性测试与错误等日志（不包含密码与访问 Token），追加写入 `debug.log` 并保留最近 1000 行内存缓冲；设置中提供路径、最近 200 行预览、「复制日志」「导出日志…」「清空日志」「打开日志目录」。
- **协议层调试埋点**：记录 `bootstrap.servers` 解析、ZooKeeper 开关 / chroot / 节点注册与解析地址、最终种子列表、Metadata 原始 Broker 列表、每次拨号的原始地址 / DNS 结果 / 改写候选与耗时、各操作原始错误。
- **在线更新**：默认读取 GitHub Releases（`ahxwd/kafkaduo`），也支持自定义 JSON 更新源与访问 Token；按语义化版本比较，支持稳定 / 预发布通道，自动识别当前平台安装包（`.dmg` / `.exe` / `.msi` / `.deb` / `.AppImage` / `.tar.gz`），提供打开发布页与下载安装包；启用 MyGo 签名自更新时优先应用内下载并重启生效。
- **默认关闭更新检查**：`auto_check_updates` 默认关闭，可在设置 → 关于 → 在线更新中手动开启；发现新版本时顶栏显示提示入口。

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
4. 点击「保存连接」，然后在左侧双击连接行（或通过 `⋯` / 右键菜单选择「连接」）。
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
│   ├── decode_auto.go          # 无 Schema 智能解码（JSON / XML / Protobuf / MsgPack / Avro / Base64 / Gzip / Zlib / Bzip2）
│   ├── stream_scan.go          # 低内存流式扫描（200 MiB 堆预算、千万条上限、进度与取消）
│   ├── skew.go                 # 分区倾斜诊断（条数 / 磁盘大小占比与原因提示）
│   ├── viz_metrics.go          # Topic / 消费组可视化纯计算（倾斜评分、Broker 矩阵、Lag 排行、诊断）
│   ├── acl.go                  # ACL 查询、权限矩阵构建、创建与删除
│   ├── group_heartbeat.go      # 消费组 Lag / TPS 心跳采样与趋势判断
│   ├── producer.go             # 单条 / 批量发送、Text / JSON / Hex / Base64 编码与 {i} 占位符
│   ├── groups.go               # 消费组列表、成员与 Lag、逐分区 Offset 修改、Lag 快照与写入 / 消费速率 / 追平估算
│   ├── offsets.go              # 旧版 Kafka ListOffsets 兼容解析与消费组 Lag 重算
│   ├── health.go               # 集群健康采集（Metadata + DescribeLogDirs）、评分与问题诊断
│   ├── metrics.go              # Prometheus 文本格式指标解析与逐 Broker 抓取
│   ├── topic_configs.go        # Topic 配置查询、增量修改与恢复默认
│   ├── export.go               # 消息与消费组积压 JSON / CSV 导出
│   ├── ksqldb.go               # ksqlDB REST 客户端（/info、/healthcheck、/ksql、/query 流式）
│   └── *_test.go               # 单元测试、kfake 协议集成测试、ksqlDB Mock 测试
├── storage/
│   ├── store.go                # 配置目录、原子 JSON 读写、凭据隔离、偏好设置（含快照保留份数 / 连接文件夹）
│   ├── snapshots.go            # 消费组 Lag 快照历史持久化（lag_snapshots.json，0600）
│   ├── backup.go               # 备份格式、ML-KEM-768 + AES-256-GCM 加密 / 解密、轮转清理
│   └── ksql_history.go         # ksqlDB 查询历史持久化（最多 100 条）
├── state/
│   ├── app_state.go            # 应用模型、按连接隔离的运行时、后台任务、重连 / 断开、过滤优化
│   ├── backup.go               # 备份快照、自动备份与恢复
│   ├── v015.go                 # 流式扫描请求构建 / 执行 / 停止与分区倾斜诊断调度
│   ├── snapshots.go            # Lag 快照持久化 / 裁剪 / 恢复与删除清理
│   ├── folders.go              # 侧边栏文件夹 CRUD 与连接归组
│   ├── viz_state.go            # 可视化有界环形采样缓冲（按连接 + 作用域隔离，断开 / 切走清理）
│   ├── acl.go                  # ACL 权限矩阵运行时、授权 / 撤销与只读 / 生产确认守卫
│   ├── ksqldb.go               # ksqlDB 每连接运行时与查询执行
│   ├── debuglog.go             # 调试模式日志（环形缓冲 + debug.log）
│   ├── memory.go               # 运行时内存调优（GOGC / GOMEMLIMIT）与空闲内存归还
│   ├── tail_window.go          # 实时消费有界消息窗口（计数 + 字节预算，就地追加 / 裁剪）
│   ├── update.go               # 更新状态、检查 / 安装与 Token 保存
│   └── *_test.go               # 配置、断开清理、多连接隔离、备份恢复、过滤基准测试
├── ui/                         # 原生 UI 视图（package uiapp）
│   ├── theme.go                # 样式 tokens 与通用小组件
│   ├── themes.go               # 内置主题配色（One Dark Pro Flat / Night Flat、One Light Flat、GitHub Light / Flat）
│   ├── sidebar.go              # 紧凑连接树、文件夹分组与创建 / 重命名 / 删除弹窗、独立分组（集群 / ksqlDB / ACL）
│   ├── conn_modal.go           # 连接配置弹窗（发现方式、版本、认证、JAAS、扩展属性、测试连接）
│   ├── brokers_view.go         # 集群概览（健康、资源监控、磁盘目录、Brokers、生效配置）
│   ├── topic_view.go           # 分区 / 配置 / 浏览消息 / 发送消息四子标签
│   ├── groups_view.go          # 消费组概览与趋势卡、成员 / 积压筛选导出、快照速率对话框与按需展开的 Offset 修改
│   ├── heartbeat.go            # Lag / TPS 迷你折线图、内联心跳区（空态单行）与侧栏 sparkline 绘制
│   ├── topic_viz.go            # Topic 分区分布可视化（KPI、诊断、Broker 矩阵、条形图与吞吐曲线）
│   ├── groups_viz.go           # 消费组可视化（概览进度、Lag 排行定位与成员分配泳道）
│   ├── acl_view.go             # ACL 权限矩阵、一键读写授权表单与生产二次确认
│   ├── ksqldb_view.go          # ksqlDB 对象浏览、SQL 控制台、日志与历史
│   ├── settings_modal.go       # 设置弹窗（通用 / 消息浏览 / 消费者 / Topics / 可视化 / 应用锁 / 日志 / 备份与恢复 / 关于）
│   ├── backup_dialogs.go       # 备份与恢复弹窗
│   ├── workspace.go            # 整体布局、标签栏、固定底部状态栏、新版本提示
│   ├── app_dialog.go           # 保留底部状态栏（锁定入口）的模态弹窗封装（appDialog / appDialogFor）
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
| `lag_snapshots.json` | 各连接 / 消费组的 Lag 快照历史（按「Lag 快照保留份数」裁剪，关闭应用后保留） | `0600` |
| `debug.log` | 仅调试模式写入的运行日志（不含密码与 Token） | `0600` |

- **原子写入**：所有配置与备份写入均采用临时文件 + `Sync` + 原子重命名 + 目录 `Sync`。
- **脱敏**：生效配置预览、复制 JSON、导出与默认备份均不会泄露明文密码；配置备份密钥后，备份文件不包含密码、Token 与密钥本身。
- **密钥责任**：备份密钥与恢复口令只保存在本机；密钥丢失将无法恢复加密备份。

---

## 测试与验证

- `go test ./...` 覆盖单元测试、基于 `kfake` 的协议集成测试与基于 `ui.NewTester` 的无窗口 UI 测试；`go tool mygo vet .` 检查 UI 信号与元素生命周期。
- **协议层**：PLAINTEXT / SASL_PLAINTEXT / SASL_SSL（PLAIN、SCRAM-SHA-256、SCRAM-SHA-512、自签名 TLS 跳过校验）、JAAS 解析、双发现与命名监听器选择、回环地址改写、Kafka 版本映射、Topic 创建 / 删除 / 配置修改、单条 / 批量 / 指定分区发送、多起始位置拉取、JSON / CSV 导出、消费组查询与逐分区 Offset 修改、积压导出、连通性探测、健康采集与 Prometheus 指标解析。
- **状态与存储层**：多连接运行时隔离、断开清理、备份密钥与自动备份轮转、恢复覆盖与凭据隔离、后量子加密往返与篡改检测、调试日志落盘、过滤性能基准；v0.1.3 新增 Lag 快照持久化 / 保留份数裁剪 / 重载恢复 / 删除连接清理、写入 / 消费速率与追平估算、侧边栏文件夹 CRUD 与连接归组、标签按「连接 + 类型」单例去重，以及可视化环形缓冲定长覆盖 / 多连接隔离 / 断开与切走清理。
- **UI 层**：连接弹窗防误关闭、双发现与 Kafka 版本保存、语言切换、消息详情搜索高亮、JSON Value 发送与校验、消费组积压模糊筛选与列宽、自适应布局、侧栏折叠、ksqlDB 浏览 / 控制台 / 历史、备份 / 恢复、更新检查与多个连接的端到端流程；v0.1.3 新增设置新分类与快照保留份数保存、侧边栏文件夹与独立分组、快照速率估算对话框、连接弹窗分组输入 / 选择与保存时自动创建文件夹、侧边栏搜索自动展开折叠文件夹与清除按钮，以及同名同集群标签不重复、心跳空采样不渲染空白双框的回归断言；并覆盖底部状态栏「锁定」在标签切换 / 设置弹窗 / 文件夹弹窗下位置固定且可点击进入锁屏、设置弹窗从顶部开始可滚动到底部项、侧边栏空白左键不弹菜单而右键弹出新建菜单与拖拽移入 / 移出文件夹、双击断开连接行直接连接与行内连接 / 重连 / 断开按钮移除；Topic / 消费组可视化覆盖空采样单行空态不预留图框、KPI 不重叠、分区联动预选「浏览消息」、Lag 排行定位与成员泳道、浅色 / 深色主题渲染。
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
