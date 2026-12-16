# KafkaDuo 更新日志

## v0.1.1

### 首次启动与备份恢复
- **首次打开默认不再自动连接 Kafka 集群**：`auto_connect` 偏好默认关闭，需要时在左侧手动点击「连接」；设置新增「启动行为」开关，可显式开启「启动时自动连接上次活跃连接」。
- 侧边栏「导入 / 导出」改为「**备份 / 恢复**」：
  - **备份**：将全部连接配置、SASL 密码、`sasl.jaas.config`、ksqlDB 凭据、偏好设置与更新 Token 保存为一个 JSON 文件（`kafkaduo-backup.json`），支持「立即备份」写入配置目录 `backups/` 与「另存为 JSON…」自选路径；弹窗展示最近备份列表、加密状态（后量子加密 / 明文）、大小与时间。
  - **后量子加密**：在设置中配置备份密钥后，备份使用 **ML-KEM-768 + AES-256-GCM**（`crypto/mlkem`）加密：`SHAKE256` 迭代派生 ML-KEM 种子 → 封装得到共享密钥 → HKDF-SHA3-256 派生 AES-256 密钥 → AES-256-GCM 加密整个备份数据；密钥本身只保存在 `0600` 权限的 `credentials.json`（`backup_key`），不写入备份文件。**不配置密钥时备份为明文 JSON**。
  - **恢复**：粘贴备份 JSON 或从文件选择，支持加密备份（填写解密密钥或使用已配置的备份密钥）与旧版明文导出包；恢复前先断开所有在线连接、关闭标签页并清空运行时数据，再用备份内容替换连接、凭据与偏好，且**恢复后不会自动连接集群**。
  - **自动备份**：默认开启、默认按天（24 小时）备份、默认保留 7 份；设置中可自定义间隔（1–720 小时）与保留份数（1–100），超出份数的旧备份自动轮转清理，备份文件权限 `0600`。
  - 设置新增「备份与恢复」卡片：自动备份间隔、保留份数、启用自动备份开关、备份加密密钥（密码输入）、备份目录、立即备份与打开备份目录；弹窗与设置中均显示加密状态提示。

### ksqlDB 集成
- 连接配置新增「ksqlDB 集成（可选）」：`ksqlDB URL`、用户名、密码、跳过 TLS 证书校验；密码隔离保存到 `credentials.json`，不写入 `connections.json`，脱敏导出与备份均按凭据处理。也可在 ksqlDB 标签页的「配置 ksqlDB」中随时修改（连接在线时保存后自动刷新）。
- 侧栏已连接连接树新增 **ksqlDB** 入口：显示未配置 / 已配置 / 加载中与 `N Streams · N Tables · N Queries` 摘要，点击打开 ksqlDB 标签页。
- ksqlDB 标签页支持三种视图：
  - **对象浏览**：`Streams / Tables / Queries / Topics` 四类对象列表；选择 Stream / Table 执行 `DESCRIBE` 展示字段（名称 / 类型 / Schema）、Topic、Key / Value 格式、读写查询与统计信息；选择 Query 展示 Query ID、状态、类型、Sinks、Schema 与 SQL；选择 Topic 展示分区数、副本数、描述，并可一键打开对应 Kafka Topic 标签页。
  - **SQL 控制台**：输入 ksqlDB SQL 并运行；`SELECT / WITH` 语句走流式 `/query` 实时追加结果行（最多显示 500 行并提示截断，显示 `queryId` 与已接收行数），`SHOW / DESCRIBE / CREATE / INSERT / DROP / TERMINATE` 等语句走 `/ksql` 展示表格结果或命令消息；支持「停止」取消流式查询；底部「查询日志」面板实时显示流式开始 / 结束、行数统计与错误信息。
  - **历史与日志**：记录每次执行的 SQL、状态（运行中 / 成功 / 失败 / 已停止）、耗时、行数、错误与最近日志，最多保留 100 条并持久化到配置目录 `ksqldb_history.json`；支持「载入到控制台」重新运行与「清空历史」。
- ksqlDB REST 客户端（`kafka/ksqldb.go`）：`GET /info`、`GET /healthcheck`、`POST /ksql`、`POST /query`（NDJSON 流式解析），支持 Basic Auth、自签名 TLS 跳过校验、超时控制与中文友好错误（401/403 认证失败、SQL 语法 / 执行错误、连接失败等）。

### 侧边栏与多连接
- 连接项支持**右键菜单**：可右击展开 / 收起、连接、重新连接、断开连接，以及编辑 / 复制 / 删除（连接中或已连接时仍禁用配置操作并提示先断开）。
- 修复**多个连接同时在线时，部分已连接连接展开后看不到 Topic 与消费组**的问题：每个连接拥有独立运行时数据（Brokers / Topics / 健康快照 / 消费组 / ksqlDB），所有已连接的连接展开后都显示各自的集群概览、Topics 与消费组；点击非当前连接的 Topic / 消费组 / 集群概览会自动切换到该连接并打开对应标签页，断开某个连接不再影响其它在线连接及其标签页。
- 修复**侧栏第二个连接重连时焦点回到第一个连接**的问题：重连期间保持该连接的展开树与「重连 / 断开」按钮挂载（按钮置灰），不再因按钮卸载导致焦点跳回第一个可聚焦元素。
- 断开连接改为原地重置该连接的运行时数据，重连后侧栏计数、Topic 列表与消费组状态保持实时刷新。
- 侧栏顶部「＋」图标按钮改为文字按钮「新建连接」；空工作区引导同步更新。
- 连接的「编辑连接 / 复制连接 / 删除连接」仅在未连接（断开）时可用：已连接或连接中时菜单项禁用并提示“请先断开连接后再编辑或删除”，状态层同样拦截并给出 Toast，删除确认弹窗在连接中也会阻止确认。
- 修复断开连接后该连接的集群概览、Topic、消费组标签页与侧栏子树未自动关闭的问题：断开会关闭该连接的全部标签页、清理 Topic/消费组/健康快照并自动收起侧栏树；已断开状态下无法再打开任何标签页，工作区给出“连接后加载 Topics 与消费组 / 请先连接”的明确提示。
- 修复“已连接却看不到 Topic 与消费组”的问题：连接中/连接成功会自动展开对应连接的侧栏树，断开自动收起，重连后无需手动寻找展开箭头；连接行名称区域整行可点击展开或收起。
- 断开后侧栏、集群概览、工作区空态的刷新/打开按钮在未连接状态下禁用或隐藏，避免对已断开的连接发起无效请求。

### 连接配置与认证
- 移除连接弹窗中的「分组（可选）」输入与集群概览「连接信息」中的分组展示（旧配置中的分组字段保留但不再展示，避免保存时丢失）。
- 「接入发现方式」新增**连通性测试**：点击「测试连通性」逐个探测当前发现方式的地址（Broker 直连的 `bootstrap.servers` 或 ZooKeeper 的 `zk_hosts`）的 TCP 端口连通性，并发拨号并展示每个地址的连通结果、耗时或失败原因（连接被拒绝、超时、域名解析失败等），同时区分全部可达 / 部分可达 / 全部不可达；仅测试网络与端口连通性，不校验 SASL、TLS 或协议握手。
- 新增 `SCRAM-SHA-256`、`SCRAM-SHA-512` 认证机制，连接弹窗提供「SASL 机制」选择。
- 支持 `jaas.conf` 形式的认证配置：可粘贴或从文件导入 `KafkaClient { ... };` 或裸 `sasl.jaas.config` 片段，自动识别 `PlainLoginModule` / `ScramLoginModule`、机制与 `username` / `password`（兼容 `user_<name>="<pass>"`），解析后填充表单并写入启用的 `sasl.jaas.config` 扩展属性。
- 新增「JAAS 配置（sasl.jaas.config）」扩展属性预设；`sasl.jaas.config` 的值与 SASL 密码一同隔离保存到 `0600` 权限的 `credentials.json`，`connections.json` 不落明文，脱敏导出同步清空。
- 对 `OAuthBearer` / Kerberos(GSSAPI) JAAS 模块给出明确的不支持提示。

### 设置、调试模式与在线更新
- 新增「设置」弹窗（侧栏底部入口），可配置：主题（跟随系统 / 浅色 / 深色）、默认拉取条数、默认起始位置、默认过滤模式、默认解码方式、拉取后默认显示详情面板、更新通道（稳定版 / 预发布版）、启动时自动检查更新、自定义更新源与访问 Token、集群监控指标源、启动行为、备份与恢复、调试模式。
- 设置新增「调试模式」分区：开启后采集连接、刷新、拉取、实时消费、发送、Topic 配置、消费组、Offset 修改、设置保存等操作与错误日志（不包含密码与访问 Token），追加写入配置目录下的 `debug.log`，并保存到 `preferences.json` 的 `debug_mode`。
- 调试分区提供日志文件路径、最近 200 行实时预览，以及「复制日志」「导出日志…」「清空日志」「打开日志目录」按钮，方便把复现日志直接交给 AI / 开发者定位。
- 启动时恢复调试模式并写入环境信息（版本、平台、Go 版本、配置目录）；日志同时保留最近 1000 行内存环形缓冲供复制/导出；调试模式开启时在侧栏底部与状态栏显示“调试中 / 调试日志”标记。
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

### 界面与性能
- 侧边栏重新设计：连接项收敛为紧凑两行（第一行：展开箭头、状态点、名称、主操作/`⋯` 菜单；第二行：单行状态或接入摘要，活跃连接内联「重连 / 断开」）；`client.id` 与接入类型移入 Tooltip；移除冗余的连接分组标题与多行说明；展开后的集群概览 / ksqlDB / Topics / 消费组统一为轻量行，刷新与新建改为图标按钮，Topic 行仅保留名称与分区数（消息数在 Tooltip），消费组行使用状态点 + 积压数。
- 侧边栏图标重设计：展开箭头升级为 16px 粗体并扩大整行点击热区（28px 高），刷新、创建 Topic、`⋯` 更多操作与新建连接统一为 28×28 的可点击图标按钮与 16px 字形，悬停反馈更明显。
- 更换应用图标（1024×1024 透明底 PNG，三端产物同步更新）。
- 系统性 UI 美化：统一间距 / 圆角 / 边框与语义色 tokens；侧栏连接项收拢为紧凑操作区与 `⋯` 更多菜单；精简顶部上下文条与标签栏；浏览消息工具栏拆分为「拉取控制」与「过滤与导出」两组；表格数字列统一右对齐；详情检查器明确区分 Key / Headers / Message、解码格式与元信息。
- 侧栏当前连接的选中底色改为与整体主题一致的中性按压色（`SurfacePressed` + 细边框），不再使用突兀的蓝色高亮块。
- Topic 视图头部消息总数改为精确值（千分位格式，不再显示“约”）；浏览消息工具栏「拉取控制」与「过滤与导出」两组固定标签宽度对齐，起始位置下拉框与过滤输入框加长。
- 过滤后导出按钮切换为「导出过滤 JSON / 导出过滤 CSV」，仅导出当前匹配结果（文件名带 `filtered-messages`，Toast 提示过滤结果条数）。
- 消息过滤优化：关键字过滤改为字段级零分配 ASCII 大小写不敏感匹配（`ContainsFold`），不再为每条消息拼接并 `ToLower` 整段搜索文本；正则过滤复用单个字节缓冲区并直接匹配字节，避免每条消息分配字符串；基准测试（5000 条消息）关键字过滤约 **8.7×** 提速、内存分配由 15001 次降至 1 次（约 9.5 MB → 0.9 MB）。
- 侧栏 Topic 过滤改为 Memo 缓存（`filteredTopics`），避免每次渲染重复过滤与分配；过滤匹配同样使用零分配 `ContainsFold`。
- 刷新 Broker 不再重复触发集群健康采集（DescribeLogDirs + 指标抓取），工作区「刷新」只触发一次健康刷新，减少重复网络请求与指标抓取。

### 测试
- 新增 `storage/backup_test.go`：明文 / 后量子加密备份往返、密文不含明文密钥、错误密钥与篡改检测、salt/nonce 不复用、备份轮转保留、凭据隔离与旧版导出包兼容。
- 新增 `kafka/ksqldb_test.go`：ksqlDB URL 校验、`/info` / `/healthcheck` / Basic Auth、Streams / Tables / Queries / Topics 列表与 `DESCRIBE`、`/ksql` 表格与命令结果、SQL 错误、`/query` NDJSON 流式结果与取消、Schema 解析与标识符引用。
- 新增 `kafka/connectivity_test.go`：地址解析（Bootstrap / ZooKeeper）、可达与不可达端口、全部可达、ZooKeeper 探测与非法地址错误。
- 新增 `state/backup_test.go`：备份密钥持久化、自动备份到期判断与轮转、恢复覆盖与凭据隔离、旧版明文备份恢复、ksqlDB 配置校验持久化、查询历史持久化。
- 新增 `state/multi_conn_test.go`：多连接运行时数据隔离、切换活跃连接时的视图同步、标签切换联动与断开单连接不影响其它连接。
- 新增 UI 黑盒测试：备份 / 恢复弹窗（明文与后量子加密备份、恢复覆盖且不自动连接）、设置「启动行为 / 备份与恢复」、ksqlDB 标签页对象浏览 / 详情 / SQL 控制台 / 流式结果 / 历史与日志、右键菜单连接 / 展开 / 收起 / 断开、双 kfake 集群同时在线的侧栏 Topic 展示与切换、第二个连接重连焦点保持、连接弹窗连通性测试（可达 / 不可达 / ZooKeeper）与分组字段移除校验；全量 `go test ./...`、`go tool mygo vet .`、`go test -race` 通过。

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
