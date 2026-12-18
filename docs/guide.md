# KafkaDuo 使用指南

本指南配合界面截图，按日常使用顺序介绍 KafkaDuo 的主要功能：从创建第一个连接，到查看集群健康、浏览与发送消息、管理消费组积压，再到 ksqlDB、设置与备份恢复。功能清单与实现细节见 [README](../README.md) 与 [CHANGELOG](../CHANGELOG.md)。

> 截图取自 v0.1.2 连接本地 Kafka 集群的示例数据（macOS 浅色主题）。

## 目录

- [界面总览](#界面总览)
- [1. 连接 Kafka 集群](#1-连接-kafka-集群)
- [2. 集群概览与健康监控](#2-集群概览与健康监控)
- [3. Topic 与分区水位](#3-topic-与分区水位)
- [4. 消息浏览、检索与发送](#4-消息浏览检索与发送)
- [5. 消费组与 Offset 管理](#5-消费组与-offset-管理)
- [6. ksqlDB 集成](#6-ksqldb-集成)
- [7. 设置、语言与在线更新](#7-设置语言与在线更新)
- [8. 备份、恢复与凭据安全](#8-备份恢复与凭据安全)
- [9. 调试与故障排查](#9-调试与故障排查)

## 界面总览

KafkaDuo 的主窗口由三部分组成：

- **左侧边栏**：顶部是「收起侧边栏」与「新建连接」，下方是连接搜索框、连接数量 / 在线数与「全部展开 / 全部收起」，再按连接列出「集群概览 / ksqlDB / Topics / 消费组」树形节点；底部提供版本号与「设置 / 备份 / 恢复」入口。侧栏宽度可拖拽调整并持久化，收起后在右侧顶栏出现「»」展开按钮。
- **右侧工作区**：顶部是标签栏（集群概览、Topic、消费组、ksqlDB），重复打开同类对象会替换当前标签；中间是当前标签的内容。
- **底部状态栏**：展示连接状态、Topic 数量、Toast 提示与调试标记。

侧边栏中的 Topics 与消费组分别带有折叠箭头（`▾` / `▸`）与独立搜索框（「搜索 Topic 主题…」「搜索消费组 ID…」），搜索关键字按连接保存；点击非当前连接的条目会自动切换连接并打开对应标签页。连接很多时，可在顶部搜索框按名称 / 地址 / client.id 过滤，并用「全部收起 / 全部展开」快速整理；默认只展开当前活动连接。

## 1. 连接 Kafka 集群

![连接配置与连通性测试](screenshots/connection-modal.png)

点击左上角「新建连接」打开连接配置弹窗。弹窗分为「基础信息」「接入发现方式」「传输与认证」「ksqlDB 集成（可选）」「扩展属性（ExtraProperties）」几个区域；点击遮罩或按 Esc 不会关闭弹窗，已填写的内容会保留。

### 基础信息

| 字段 | 说明 |
| --- | --- |
| 连接名称 | 必填，用于侧边栏与标签页展示，例如「订单业务集群」 |
| `client.id` | 显式客户端标识，默认自动生成 `kafkaduo-xxxxxxxx`，会强制写入客户端初始化参数 |
| Kafka 集群版本 | 支持 `0.11`、`1.0`、`1.1`、`2.0`–`2.8`、`3.0`–`3.7`（默认 `3.7`），通过 `kgo.MaxVersions` 约束协议版本上限 |

「允许 ExtraProperties 中的 client.id 覆盖显式 ClientID」默认关闭；开启后已启用的扩展属性 `client.id` 优先。

### 接入发现方式

| 方式 | 参数 | 适用场景 |
| --- | --- | --- |
| Broker 直连 | `bootstrap.servers` | 已知 Broker 地址，逗号分隔，支持 IPv6 与 `PLAINTEXT://` 前缀 |
| ZooKeeper 发现 | `zk_hosts`、`zk_chroot`、`zk_timeout_ms` | 通过 `<chroot>/brokers/ids/*` 发现 Broker，支持 chroot 规范化与命名监听器匹配 |

两种方式可以同时启用：配置了 `bootstrap.servers` 时，客户端建连种子只使用配置地址，其余 Broker 由 Kafka Metadata 返回；ZooKeeper 结果用于发现信息、离线 Broker 检测与测试连接提示。仅启用 ZooKeeper 时，会按 `listener_security_protocol_map` 解析命名监听器（优先 `EXTERNAL`，其次其他非 `INTERNAL`，最后 `INTERNAL`）。

当 Broker 元数据或 ZooKeeper 注册信息返回回环地址（`127.0.0.1` / `localhost` / `::1` / `0.0.0.0`），或主机名在本机解析为回环 / 解析失败时，KafkaDuo 会自动按「同端口远程种子主机 → 直连 / 远程字面 IP → 其余主机名」的顺序尝试改写拨号地址，以适配 Kubernetes 端口映射、NAT 等场景；全部失败时回退原始地址。

### 传输与认证

| 安全协议 | 认证机制 | 说明 |
| --- | --- | --- |
| `PLAINTEXT` | 无 | 明文传输，仅建议本地或内网测试使用 |
| `SASL_PLAINTEXT` | `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` | 用户名密码，或粘贴 / 导入 JAAS 配置 |
| `SASL_SSL` | `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` | 在 SASL 基础上启用 TLS，可选跳过证书校验（仅用于自签名 / 测试环境） |

JAAS 配置支持粘贴或导入 `jaas.conf` / `sasl.jaas.config`，自动识别 `PlainLoginModule` / `ScramLoginModule` 与 `username` / `password`（兼容 `user_<name>="<pass>"`）；`OAuthBearer` 与 Kerberos（GSSAPI）会给出明确的不支持提示。SASL 密码与 `sasl.jaas.config` 隔离保存在 `0600` 权限的 `credentials.json`，不写入 `connections.json`。

### 测试与保存

- **测试连通性**：并发探测当前发现方式下每个地址的 TCP 端口，展示逐地址结果、耗时与可达汇总（只校验网络 / 端口 / 防火墙，不校验 SASL、TLS 或 Kafka 协议握手）。截图中的绿色结果即表示 `127.0.0.1:9092` 可达。
- **测试连接**：分步展示「配置校验 → 地址解析 / ZooKeeper 连通与节点发现 → Kafka 握手与元数据」，每步包含耗时与友好错误提示（超时、连接拒绝、DNS、TLS、SASL、权限等）。
- **保存连接**：保存后连接出现在侧边栏，点击「连接」即可建立连接。保存弹窗中的「保存并重连」可在编辑已有连接后立即重连；校验失败或连接仍在线的拦截信息会同时显示在底部按钮旁和 Toast 中。
- **ZooKeeper chroot**：新建或编辑连接时 `chroot` 默认显示 `/`（根路径），保存时规范化为根并始终以 `/` 呈现；可改为 `/kafka` 等路径并实时预览规范化结果。

### 扩展属性

「扩展属性（ExtraProperties）」支持有序键值对、逐行启用 / 禁用、预设模板、JSON 批量编辑与「生效配置预览」；预览会按「默认基线 → 扩展属性 → 表单字段 → 显式 client.id」的优先级合并，密码等敏感值自动脱敏，未映射键会明确标注。

## 2. 集群概览与健康监控

![集群概览与健康监控](screenshots/cluster-overview.png)

连接成功后自动加载 Brokers / Topics / 消费组，并打开「集群概览」标签页。页面自上而下分为四块：

- **集群健康**：健康状态徽标（健康 / 警告 / 严重）、0–100 健康评分、Brokers 在线 / 期望数、Topic 数、分区数与有 Leader 分区、副本不足（ISR < Replicas）、离线分区、离线副本、磁盘使用率，以及按严重程度排列的问题明细（无 Leader 分区、ISR 不足、Broker 离线、Controller 不可用、磁盘 / CPU / 内存 / IO 压力等）。
- **资源监控**：CPU 使用率与 Load、内存、磁盘 IO、磁盘容量与网络速率。指标来自可选的 Prometheus 文本格式指标源（JMX Exporter / node_exporter 等），URL 支持 `{host}` / `{broker}` 占位符按 Broker 抓取；未配置时展示引导与「配置指标源」入口。
- **磁盘与日志目录**：通过 `DescribeLogDirs` 展示每个 Broker 的日志目录、日志大小、分区数、卷容量 / 可用空间 / 使用率与 cordoned 标记（Kafka 3.3+ 返回容量）。
- **Brokers**：Node ID、Host、Port、Rack、Controller、来源（Bootstrap / ZooKeeper）、chroot / Listener 与生效配置预览。

右上角提供「刷新健康」「刷新 Brokers」「刷新 Topics」「重新连接」等操作。一个连接断开或刷新失败不会影响其他在线连接的数据。

## 3. Topic 与分区水位

![Topic 分区水位](screenshots/topic-partitions.png)

在侧边栏展开连接并点击某个 Topic，即可打开 Topic 标签页。顶部显示 Topic 名称、分区数与消息总数，右侧提供「刷新水位」与「删除 Topic」（二次确认）。

Topic 标签页包含四个视图：

- **分区**：分区表展示 Partition、Leader、Replicas、ISR、ISR 健康状态、Start Offset、End Offset 与精确消息数；表头显示分区总数与消息总数。
- **配置**：查询 Topic 配置项（当前值、来源 `Topic` / `Default` / `Static Broker`、类型、只读 / 敏感标记、默认值），支持搜索、行内编辑与「恢复默认」；保存前弹出变更对比，确认后通过增量 `AlterConfigs` 提交并自动刷新。
- **浏览消息**：见下一节。
- **发送消息**：见下一节。

侧边栏「Topics」分组右侧的 `+` 可创建 Topic，创建时会校验名称、分区数与副本因子。

## 4. 消息浏览、检索与发送

![消息浏览与详情解码](screenshots/message-browser.png)

### 拉取控制

「浏览消息」为只读预览：使用直接分区分配，不加入消费组，也不提交任何 Offset。

- **分区**：全部分区或指定分区。
- **起始位置**：`Latest`（最新 N 条）、`Earliest`、指定 `Offset`、指定 `Timestamp`（毫秒时间戳或 `2026-01-02 15:04:05` / RFC3339）。
- **条数**：单次最多 100000 条。
- **实时消费**：从各分区当前 Log End Offset 开始持续接收新消息，不回退历史、不提交 Offset；再次点击停止，过滤条件持续生效。

### 过滤与导出

「过滤模式」支持 `关键字`（大小写不敏感子串）与 `正则`（Go 正则），按 Key / Value / Headers 实时过滤，并显示匹配数 / 总数；正则语法错误会给出友好提示。存在过滤条件时，导出按钮切换为「导出 JSON / 导出 CSV」，仅导出当前匹配结果。JSON 导出包含 Base64 原始值与解码值。

### 消息详情与检索

列表下方是消息详情检查器，可通过「隐藏详情 / 显示详情」整体收起或展开：

- 按 `Key / Headers / Message` 分栏切换；Message 栏支持 `Text / JSON / Hex / Base64 / XML` 解码，非 UTF-8 二进制自动回退十六进制预览。
- 右上角「复制」复制当前栏内容。
- 「搜索消息详情」按当前标签的可见内容实时高亮全部匹配字符，当前匹配醒目高亮并自动滚动定位；支持「上一个匹配 / 下一个匹配」、Enter 跳到下一处，以及 `N / M 个匹配` / `无匹配` 提示。

截图中的 `orders` Topic 即处于 Message 栏的 JSON 解码模式，可以看到格式化后的订单消息。

### 发送消息

切换到「发送消息」视图：

- **目标**：自动分配或指定分区。
- **Key**：`Text / Hex / Base64` 编码。
- **Value**：`Text / JSON / Hex / Base64` 编码；选择 `JSON` 时实时校验格式、支持一键按 2 空格缩进格式化，发送前协议层会再次校验并拦截非法 JSON。
- **Headers**：多组键值对，值按文本写入。
- **单条与批量**：批量支持 1–1000 条，`{i}` 占位符替换为序号；发送后返回实际写入的 Partition 与 Offset。

## 5. 消费组与 Offset 管理

![消费组积压与 Offset](screenshots/consumer-group.png)

在侧边栏「消费组」分组中点击某个消费组，打开「消费组详情」标签页：

- **概览**：成员数、分区数、总积压 Lag、已提交 Offset 合计、Log End 合计，以及 Coordinator 地址与 State。
- **成员**：Client ID、Host 与分配的分区；消费组处于 `Empty` 状态时提示「当前没有活跃成员」。
- **分区积压**：逐分区展示 Topic、Partition、Current Offset、Log End Offset、Lag 与消费成员。标题右侧的模糊搜索框不区分大小写匹配 Topic、分区号、Current / Log End Offset、Lag、消费成员与错误信息，支持空格分隔多关键字 AND；无匹配时给出提示，切换消费组自动清空。
- **导出**：支持 JSON / CSV，包含消费组、State、导出时间（`exported_at` / `exported_at_ms`）、合计与逐分区数据，便于外部脚本估算消费完成时间。
- **刷新当前消费组**：点击消费组名称后的 `↻` 重新加载详情。
- **修改 Offset**：点击名称后的 `✎` 展开修改面板（默认收起，切换消费组自动收起）。可按 Topic（可选分区列表）修改为 `Earliest` / `Latest` / 指定 `Offset` / 指定 `Timestamp`，或使用「逐分区指定 Offset」为每个分区填写不同目标值，并支持「全部设为 Log End」「全部设为 Current」快捷填充。提交前弹出高风险确认，逐分区展示 Current / Log End / Lag / 目标位点（超过 Log End 会标注）；执行后展示成功 / 失败统计与逐分区 `旧值 → 新值`。

截图中的 `order-processor` 消费组在 `orders` 的 6 个分区上合计积压 11 条消息，其中分区 2 积压 4 条、分区 4 积压 3 条。

## 6. ksqlDB 集成

在连接弹窗的「ksqlDB 集成（可选）」中填写 ksqlDB URL、用户名、密码与是否跳过 TLS 证书校验，也可以在连接后于侧边栏的 ksqlDB 节点中随时配置。密码与 Kafka SASL 密码一样单独保存在 `credentials.json`。

- **对象浏览**：按 `Streams / Tables / Queries / Topics` 浏览并显示数量；Stream / Table 执行 `DESCRIBE` 展示字段表、读写查询与统计；Query 展示状态、类型、Sinks、Schema 与 SQL；Topic 可一键跳转到对应的 Kafka Topic 标签页。
- **SQL 控制台**：`SELECT / WITH` 通过流式 `/query` 实时追加结果（最多展示 500 行并提示截断，显示 `queryId` 与已接收行数，可停止）；`SHOW / DESCRIBE / CREATE / INSERT / DROP / TERMINATE` 等通过 `/ksql` 展示表格或命令消息；底部查询日志实时记录开始 / 结束、行数与错误。
- **历史与日志**：SQL、状态、耗时、行数、错误与最近日志写入 `ksqldb_history.json`（最多 100 条），支持载入控制台重跑与清空；同时支持 `/info` 与 `/healthcheck`。

未配置 ksqlDB 时，侧边栏节点显示「未配置」，不会影响其他功能。

## 7. 设置、语言与在线更新

![设置与在线更新](screenshots/settings.png)

点击侧边栏底部的「设置」打开设置弹窗，底部提供「恢复默认」「取消」「保存设置」：

- **外观**：主题与界面语言（中文 / English）。主题可选跟随系统、浅色、深色，以及 5 套扁平风格配色：深色系的 **One Dark Pro Flat**（`#282c34` 画布）、**One Dark Pro Night Flat**（`#16191d` 深夜画布），浅色系的 **One Light Flat**（`#fafafa` 画布）、**GitHub Light**（白色画布 + `#f6f8fa` 侧栏）、**GitHub Light Flat**（纯白画布 + 细线边框）。切换后标题栏与原生窗口外观同步明暗，选择结果持久化到 `preferences.json`。切换语言后整个界面（侧栏、工作区、弹窗、Toast 与状态文案）同步切换并持久化。
- **消息浏览默认值**：默认拉取条数、默认起始位置、默认过滤模式、默认解码方式、拉取消息后默认显示详情面板；仅影响之后新打开的 Topic 标签页。
- **集群监控**：监控指标源 URL（可选），支持 `{host}` / `{broker}` 占位符按 Broker 抓取，例如 `http://{host}:7071/metrics` 或 `http://127.0.0.1:9100/metrics`。
- **在线更新**：显示当前版本；更新通道支持「稳定版 / 预发布版」，自定义更新源留空时默认读取 GitHub Releases（`ahxwd/kafkaduo`）。默认不自动检查更新，可在此手动开启；发现新版本时顶栏显示提示入口，并自动识别当前平台的安装包。
- **启动行为**：默认不自动连接任何集群；可显式开启「启动时自动连接上次活跃连接」。
- **备份与恢复**：自动备份间隔（1–720 小时）、保留份数（1–100）、备份加密密钥、备份目录、立即备份与打开备份目录。
- **调试模式与配置目录**：开启调试模式后可预览最近日志、复制、导出、清空日志与打开日志目录。

## 8. 备份、恢复与凭据安全

- **备份**：将全部连接配置、SASL 密码、`sasl.jaas.config`、ksqlDB 凭据、偏好设置与更新 Token 保存为单个 JSON 备份；支持「立即备份」到配置目录 `backups/` 与「另存为 JSON…」。
- **后量子加密**：在设置中配置备份密钥后，备份使用 **ML-KEM-768 + AES-256-GCM** 加密（`SHAKE256` 派生种子 → 封装共享密钥 → HKDF-SHA3-256 派生 AES-256 密钥 → AES-256-GCM 加密）；密钥仅保存在 `0600` 的 `credentials.json`，不写入备份文件；未配置密钥时备份为明文 JSON。
- **自动备份**：默认开启、每 24 小时一次、保留 7 份，超出份数的旧备份自动轮转清理。
- **恢复**：粘贴备份 JSON 或选择文件，支持加密备份与旧版明文导出包；恢复前先断开全部连接、关闭标签页并清空运行时数据，再替换配置 / 凭据 / 偏好，恢复后不会自动连接集群。
- **凭据隔离**：SASL 密码、`sasl.jaas.config`、ksqlDB 密码、更新 Token 与备份密钥只写入 `0600` 权限的 `credentials.json`；`connections.json`、导出与默认备份均不包含明文密码。

## 9. 调试与故障排查

在设置中开启「调试模式」后，KafkaDuo 会采集连接、刷新、拉取、实时消费、发送、Topic 配置、消费组、Offset 修改、连通性测试与错误日志（不包含密码与 Token），追加写入 `debug.log` 并保留最近 1000 行内存缓冲。协议层调试埋点还会记录：

- `bootstrap.servers` 解析与最终种子列表；
- ZooKeeper 开关、chroot、节点注册与解析地址；
- Metadata 原始 Broker 列表；
- 每次拨号的原始地址、DNS 结果、改写候选与耗时；
- 各操作的原始错误。

常见问题速查：

| 现象 | 排查方向 |
| --- | --- |
| 提示 `127.0.0.1:9092` 连接被拒绝 / 超时 | Broker 元数据或 ZooKeeper 返回了回环地址。确认 `bootstrap.servers` 或 `zk_hosts` 配置了可达的远程地址，或查看调试日志中的「改写候选」；Kubernetes 场景优先确认命名监听器（`EXTERNAL`）与端口映射 |
| 连接测试失败但端口可达 | 「测试连通性」只探测 TCP；请用「测试连接」查看握手阶段的具体错误（SASL 机制、用户名密码、TLS、权限等） |
| SASL 认证失败 | 检查安全协议与认证机制是否匹配；使用 JAAS 时确认 `PlainLoginModule` / `ScramLoginModule` 与集群配置一致 |
| 消费组一直显示 `Empty` | 表示当前没有活跃成员；已提交的 Offset 与积压数据仍然可以查看和修改 |
| 在线更新没有提示 | 默认关闭自动检查更新，可在「设置 → 在线更新」中手动检查；自定义更新源需返回约定的 JSON 格式 |
| 消息详情显示乱码 | 在 Message 栏切换 `JSON / Hex / Base64 / XML` 解码方式；非 UTF-8 数据会自动回退十六进制预览 |

更多构建、架构与目录结构说明见 [README](../README.md)；各版本变更见 [CHANGELOG](../CHANGELOG.md)。
