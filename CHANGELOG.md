# KafkaDuo 更新日志

## v0.1.1

### 连接与认证
- 新增 `SCRAM-SHA-256`、`SCRAM-SHA-512` 认证机制，连接弹窗提供「SASL 机制」选择。
- 支持 `jaas.conf` 形式的认证配置：可粘贴或从文件导入 `KafkaClient { ... };` 或裸 `sasl.jaas.config` 片段，自动识别 `PlainLoginModule` / `ScramLoginModule`、机制与 `username` / `password`（兼容 `user_<name>="<pass>"`），解析后填充表单并写入启用的 `sasl.jaas.config` 扩展属性。
- 新增「JAAS 配置（sasl.jaas.config）」扩展属性预设；`sasl.jaas.config` 的值与 SASL 密码一同隔离保存到 `0600` 权限的 `credentials.json`，`connections.json` 不落明文，脱敏导出同步清空。
- 对 `OAuthBearer` / Kerberos(GSSAPI) JAAS 模块给出明确的不支持提示。

### 设置与在线更新
- 新增「设置」弹窗（侧栏底部入口），可配置：主题（跟随系统 / 浅色 / 深色）、默认拉取条数、默认起始位置、默认过滤模式、默认解码方式、拉取后默认显示详情面板、更新通道（稳定版 / 预发布版）、启动时自动检查更新、自定义更新源与访问 Token。
- 新增在线更新：检查 GitHub Releases（`ahxwd/kafkaduo`）或自定义 JSON 更新源，按语义化版本比较并展示新版本号、发布日期与更新说明；支持预发布通道；自动识别当前平台安装包（`.dmg` / `.exe` / `.deb` / `.AppImage` / `.tar.gz`），可打开发布页面或直接下载安装包；当构建启用 MyGo 签名自更新时优先应用内下载、显示进度并重启生效。
- 私有仓库 / 自定义更新源可填写访问 Token，单独保存在 `0600` 权限的 `credentials.json`（`update_token`），不写入 `connections.json`；侧栏底部显示当前版本号，顶栏在发现新版本时给出提示入口。
- 消息浏览默认值会在新打开的 Topic 标签页生效；主题与更新通道在启动时恢复。

### 集群概览与健康监控
- 集群概览新增「集群健康」卡片：健康状态（健康 / 警告 / 严重）与 0–100 健康评分，Broker / Topic / 分区 / 副本不足 / 离线分区 / 离线 Broker / 磁盘使用率指标块，并列出问题明细（无 Leader 分区、ISR 不足样本、Broker 离线、Controller 不可用、磁盘使用率偏高、CPU/内存/IO 压力等）。
- 新增「资源监控」卡片：CPU（集群平均、核数、Load1）、内存（已用/总量/使用率）、磁盘 IO（读/写速率、利用率）、磁盘容量与网络速率；支持 Prometheus 文本格式指标源（JMX Exporter / node_exporter 等），URL 可含 `{host}` / `{broker}` 占位符按 Broker 逐个抓取并展示逐 Broker 资源表；未配置时提供引导与「配置指标源」入口，抓取失败或部分 Broker 失败时优雅降级提示。
- 新增「磁盘与日志目录」卡片：通过 `DescribeLogDirs` 展示每个 Broker 的日志目录、日志大小、分区数、卷容量 / 可用空间 / 使用率（Kafka 3.3+ 返回容量，旧版本显示容量未知），每 Broker 使用率进度条与目录明细表，支持 cordoned 目录提示。
- 设置弹窗新增「集群监控」分区，可配置监控指标源 URL（保存在 `preferences.json` 的 `metrics_url`）；连接成功、刷新 Brokers/Topics 与保存设置后自动重新采集健康数据，断开/删除连接时清理健康快照。

### 消费组
- 「重置消费组 Offset」更名为「修改消费组 Offset」，相关按钮、确认弹窗与结果文案统一为「修改」。
- 新增「逐分区指定 Offset」模式：可为同一 Topic 的每个分区填写不同的目标 Offset，支持「全部设为 Log End」「全部设为 Current」快捷填充，留空或保持当前值表示不修改该分区；确认弹窗逐个分区展示 Current / Log End / Lag / 目标位点（超过 Log End 会标注），后端支持 `ResetPerPartition` 与 `Targets` 映射并校验分区存在性与非负值。
- 分区积压表支持导出 JSON / CSV（`kafka.ExportGroupLag`），包含消费组、State、导出时间（`exported_at` / `exported_at_ms`）、总积压 / 已提交 / Log End 合计与逐分区 Current / Log Start / Log End / Lag / 消费成员，便于外部脚本估算消费完成时间。

### 界面
- 侧边栏重新设计：连接项收敛为紧凑两行（第一行：展开箭头、状态点、名称、主操作/`⋯` 菜单；第二行：单行状态或接入摘要，活跃连接内联「重连 / 断开」）；`client.id` 与接入类型移入 Tooltip；移除冗余的连接分组标题与多行说明；展开后的集群概览 / Topics / 消费组统一为轻量行，刷新与新建改为图标按钮，Topic 行仅保留名称与分区数（消息数在 Tooltip），消费组行使用状态点 + 积压数。
- 更换应用图标（1024×1024 透明底 PNG，三端产物同步更新）。
- 系统性 UI 美化：统一间距 / 圆角 / 边框与语义色 tokens；侧栏连接项收拢为紧凑操作区与 `⋯` 更多菜单；精简顶部上下文条与标签栏；浏览消息工具栏拆分为「拉取控制」与「过滤与导出」两组；表格数字列统一右对齐；详情检查器明确区分 Key / Headers / Message、解码格式与元信息。
- 侧栏当前连接的选中底色改为与整体主题一致的中性按压色（`SurfacePressed` + 细边框），不再使用突兀的蓝色高亮块。
- Topic 视图头部消息总数改为精确值（千分位格式，不再显示“约”）；浏览消息工具栏「拉取控制」与「过滤与导出」两组固定标签宽度对齐，起始位置下拉框与过滤输入框加长。
- 过滤后导出按钮切换为「导出过滤 JSON / 导出过滤 CSV」，仅导出当前匹配结果（文件名带 `filtered-messages`，Toast 提示过滤结果条数）。

## v0.1.0

首个可用版本，基于 Go + MyGo Native UI v1.0.0-beta.13，原生 GPU 渲染、零 WebView，支持 macOS / Windows / Linux。

### 连接与接入
- Broker 直连与 ZooKeeper `host:port + chroot` 发现，chroot 自动规范化并按安全协议匹配 listener。
- `PLAINTEXT`、`SASL_PLAINTEXT (PLAIN)`、`SASL_SSL (PLAIN)` 三种安全模式。
- 显式 `client.id` 与有序 `ExtraProperties`：启用/禁用、排序、预设、JSON 批量编辑、生效配置预览。
- 分步连接测试、重连、断开连接、保存并重连、删除连接时清理配置与隔离密码。

### Broker / Topic
- 左侧按连接树形展开：集群概览、Topics、消费组。
- Topic 分区表：Leader、Replicas、ISR、ISR 健康状态、Start/End Offset、估算消息数。
- Topic 配置：查询、搜索、行内编辑、恢复默认、变更对比确认与增量修改。
- 创建/删除 Topic。

### 消息
- 只读拉取，不加入消费组、不提交 Offset；Latest / Earliest / 指定 Offset / 指定 Timestamp。
- 实时消费：从当前位点开始持续跟新数据，不回退拉取历史；消费中可实时过滤。
- 单次最多预览 100000 条；支持分区选择，以及关键字 / 正则两种过滤模式（Key / Value / Headers），支持一键导出过滤结果。
- 消息详情面板可整体显示/隐藏以释放列表空间；Key / Headers / Message 分栏切换，仅 Message 栏提供 Text / JSON / Hex / Base64 / XML 解码。
- 单条/批量消息发送，支持 Text / Hex / Base64 编码、Headers 与 `{i}` 占位符。
- JSON / CSV 导出，包含解码值与原始字节。

### 消费组
- 消费组列表，支持 Group ID 与 State 过滤。
- 成员 Client ID、Host、分配分区，以及每分区 Current Offset / Log End Offset / Lag。
- Offset 修改：Earliest / Latest / 指定 Offset / 指定 Timestamp / 逐分区指定 Offset；确认弹窗展示受影响分区与目标位点，支持导出分区积压 JSON / CSV。

### 质量与打包
- Go 单元测试、kfake 协议集成测试、MyGo 无窗口 UI 测试与端到端测试；`-race` 通过。
- GitHub Actions 在 tag 推送时构建 macOS / Windows / Linux 安装包，并自动创建 Release 与上传产物。
