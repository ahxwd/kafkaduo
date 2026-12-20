# KafkaDuo 更新日志

本文件记录 KafkaDuo 各版本的新增功能、变更、修复与安全改进。版本号遵循语义化版本。

## v0.1.3（2026-12-20）

### 新增与改进
- **标题栏重构**：隐藏原生标题栏，改为自绘标题栏；去除品牌文字，最左侧保留设置与侧边栏收起 / 展开图标按钮（侧边栏停靠右侧时图标自动翻转）。
- **侧边栏紧凑树与折叠搜索**：连接行压缩为单行树节点，行内显示连接 / 重连 / 断开与 `⋯` 菜单，摘要信息收进悬浮提示；支持整体收起 / 展开、按连接名称 / 地址 / `client.id` 搜索以及「全部展开 / 全部收起」；移除底部版本号与备份 / 恢复入口，统一迁入设置。
- **设置中心**：分类卡片式纵向排列；新增「显示与布局」设置（字体大小、界面缩放、窗口透明度、侧边栏左侧 / 右侧）；补充消息时间显示、隐藏内部 Topic、默认分区 / 副本、Lag 高亮阈值、启动自动连接、自动备份等配置项；设置顶部与在线更新卡片显示当前版本，备份与恢复分类提供备份 / 恢复入口。
- **文本选中复制**：消息详情、Topic / 消费组名称、连接名称、配置值、提示文本与主要表格行支持鼠标拖选复制。
- **多连接运行时隔离**：每个连接拥有独立的后台上下文与取消机制、指标抓取 HTTP 传输与运行时数据，切换 / 断开一个连接不影响其他在线连接；新建 / 复制 / 导入连接自动生成互不相同的随机 `client.id`。

### 兼容性与稳定性
- **Kafka 0.10.x 兼容**：新增 `0.10.0`、`0.10.1`、`0.10.2` 集群版本选项；对旧版 Broker 的 `ListOffsets` v0 水位做兼容解析与 Lag 重算；对「broker is too old」返回友好提示。
- **旧版集群能力探测**：集群概览识别 `DescribeLogDirs` 版本不支持，仅作信息提示，不再显示原始 shard 错误。
- **连接配置默认值**：新建连接 chroot 默认 `/`；修复编辑连接的保存反馈与持久化问题。

### 修复
- **实时消费卡死与不刷新**：后台拉取与 UI 刷新解耦并按固定节奏合并刷新；实时消费复用「条数」作为保留窗口并自动跟随最新消息；拆分累计接收数与保留条数，修复高吞吐下界面卡顿与列表不更新。
- **消费组 Lag**：修复 Kafka 0.10.x 上 `ListOffsets` v0 导致 Log End Offset 为 0 / Lag 为 0 的问题，按兼容位点重算每分区与总 Lag。
- **启动弹终端与首帧警告**：升级 `mygo` 到 `v1.0.0-beta.14` 修复 GDI 首帧绘制失败日志；改用 `go tool mygo build` 输出 GUI 子系统程序，打开应用不再弹出终端窗口。

### 性能与内存优化
- **消息预览字节预算**：单次预览在 100000 条计数上限之外增加 48 MiB 原始载荷字节预算；`Latest` 保留最新记录，其他起始位置保留最早记录并停止拉取，至少保留一条；历史记录中无用的候选不再无限占用内存。
- **实时消费窗口就地更新**：实时消费使用有界消息窗口（计数 + 48 MiB 字节预算），追加复用容量、裁剪只移动起点并清空被丢弃槽位，刷新不再整窗复制；待刷新批次也使用有界窗口，避免大条数下每批复制整个窗口。
- **抓取客户端内存上限**：franz-go 默认单 Broker 50 MiB、并发抓取不限、单批解压上限 1 GiB；现默认每次抓取 8 MiB、最多 2 个并发、解压上限 64 MiB（`fetch.*` 扩展属性可覆盖）。
- **空闲内存归还**：关闭标签、停止实时消费、断开连接、完成导出后防抖 3 秒执行 `debug.FreeOSMemory`；启动默认 `GOGC=50`（未设置 `GOGC` 时）并设置 512 MiB 软内存上限（未设置 `GOMEMLIMIT` 时）。
- **导出与过滤分配**：导出改为选择保存路径后在后台编码写出，不再阻塞 UI 或长时间持有整份导出数据；关键字 / 正则过滤不再按全部消息数预分配结果切片。

## v0.1.2

### 新增功能

#### 连接配置与认证
- **接入发现方式可组合**：Broker 直连（`bootstrap.servers`）与 ZooKeeper 发现（勾选开关）可同时启用；配置了直连地址时客户端建连种子只使用已配置地址，其余 Broker 由 Kafka Metadata 返回，ZooKeeper 结果用于发现信息、离线 Broker 检测与测试连接提示；仅启用 ZooKeeper 时按 `listener_security_protocol_map` 匹配命名监听器（优先 `EXTERNAL`，其次其他非 `INTERNAL`，最后 `INTERNAL`）。
- **Kafka 集群版本选择**：支持 `0.11`、`1.0`、`1.1`、`2.0`–`2.8`、`3.0`–`3.7`（默认 `3.7`），通过 `kgo.MaxVersions` 约束协议版本上限，连接信息与测试连接步骤同步展示。
- **连通性测试**：逐个并发探测 `bootstrap.servers` 或 `zk_hosts` 的 TCP 端口连通性，展示每个地址的结果、耗时与失败原因及可达汇总。
- **SCRAM 认证**：新增 `SCRAM-SHA-256`、`SCRAM-SHA-512` 机制选择。
- **JAAS 配置**：支持粘贴或导入 `jaas.conf` / `sasl.jaas.config`，自动识别 `PlainLoginModule` / `ScramLoginModule`、机制与用户名密码（兼容 `user_<name>="<pass>"`）；`OAuthBearer` 与 Kerberos（GSSAPI）给出明确不支持提示；`sasl.jaas.config` 隔离保存在 `credentials.json`。
- **扩展属性预设**：新增「JAAS 配置（sasl.jaas.config）」预设模板。

#### 多连接与侧边栏
- **多连接同时在线**：每个连接拥有独立运行时数据（Brokers / Topics / 健康快照 / 消费组 / ksqlDB），所有已连接连接展开后展示各自数据；点击非当前连接的 Topic、消费组或集群概览自动切换连接并打开标签页，断开单个连接不影响其他在线连接。
- **连接项右键菜单**：支持展开 / 收起、连接、重新连接、断开连接，以及编辑 / 复制 / 删除。
- **侧边栏折叠与搜索**：Topics 与消费组分组支持独立折叠 / 展开（`▾` / `▸`）；Topics 提供「搜索 Topic 主题…」，消费组提供「搜索消费组 ID…」，按连接独立保存关键字；无匹配时显示提示。
- **紧凑两行连接项**：展示展开箭头、状态点、名称与主操作（连接 / `⋯` 菜单），第二行展示状态或接入摘要；`client.id` 与接入类型收进 Tooltip。

#### 集群概览与健康监控
- **集群健康卡片**：健康状态（健康 / 警告 / 严重）、0–100 评分、Broker 在线与期望数、Topic 数、分区与有 Leader 分区、副本不足（ISR < Replicas）、离线分区、离线副本、离线 Broker，以及问题明细（无 Leader 分区、ISR 不足、Broker 离线、Controller 不可用、磁盘 / CPU / 内存 / IO 压力等）。
- **资源监控卡片**：CPU（平均、核数、Load1）、内存、磁盘 IO、磁盘容量与网络速率；支持 Prometheus 文本格式指标源与 `{host}` / `{broker}` 占位符逐 Broker 抓取，未配置时引导配置指标源，部分失败优雅降级。
- **磁盘与日志目录卡片**：通过 `DescribeLogDirs` 展示每 Broker 的日志目录、日志大小、分区数、卷容量 / 可用空间 / 使用率与 cordoned 标记。
- **Broker 列表**：展示 Node ID、Host、Port、Rack、Controller、来源（Bootstrap / ZooKeeper）、chroot / Listener 与生效配置预览。

#### 消息浏览、发送与详情检索
- **实时消费**：从各分区当前 Log End Offset 开始持续接收新消息，不回退历史、不提交 Offset，可随时停止，过滤条件持续生效。
- **详情内搜索定位**：详情检查器新增搜索框，按当前详情标签（Key / Headers / Message）实时高亮全部匹配字符，当前匹配醒目高亮并自动滚动定位；支持「上一个 / 下一个」、Enter 跳到下一处及 `N / M 个匹配` / `无匹配` 提示。
- **发送消息 JSON Value**：Value 编码新增 `JSON` 模式，实时校验格式、支持一键按 2 空格缩进格式化；发送前协议层再次校验非法 JSON 并拦截，Header 值保持文本写入。
- **消息与过滤导出**：支持 JSON / CSV 导出；存在过滤条件时按钮切换为「导出过滤 JSON / 导出过滤 CSV」，仅导出当前匹配结果。

#### 消费组与 Offset
- **分区积压模糊筛选**：积压表标题右侧搜索框不区分大小写匹配 Topic、分区号、Current / Log End Offset、Lag、消费成员与错误信息，支持空格分隔多关键字 AND；无匹配时提示，切换消费组自动清空。
- **按需展开的 Offset 修改**：修改入口移至消费组名称同一行的编辑图标（`✎`），默认收起修改面板与最近结果；新增「刷新当前消费组」图标按钮（`↻`）；切换消费组自动收起。
- **逐分区指定 Offset**：可为同一 Topic 的每个分区填写不同目标 Offset，支持「全部设为 Log End」「全部设为 Current」快捷填充；确认弹窗逐分区展示 Current / Log End / Lag / 目标位点（超过 Log End 会标注）。
- **积压导出**：支持 JSON / CSV，包含消费组、State、导出时间（`exported_at` / `exported_at_ms`）、合计与逐分区 Current / Log Start / Log End / Lag / 消费成员。

#### ksqlDB 集成
- **连接配置**：连接弹窗或 ksqlDB 标签页可配置 ksqlDB URL、用户名、密码与跳过 TLS 证书校验；密码隔离保存在 `credentials.json`。
- **对象浏览**：按 `Streams / Tables / Queries / Topics` 浏览；Stream / Table 执行 `DESCRIBE` 展示字段、读写查询与统计；Query 展示状态、类型、Sinks、Schema 与 SQL；Topic 可一键打开对应 Kafka Topic 标签页。
- **SQL 控制台**：`SELECT / WITH` 通过流式 `/query` 实时追加结果（最多展示 500 行并提示截断，显示 `queryId` 与已接收行数，可停止）；`SHOW / DESCRIBE / CREATE / INSERT / DROP / TERMINATE` 通过 `/ksql` 展示表格或命令消息；底部查询日志实时记录状态与错误。
- **历史与日志**：SQL、状态、耗时、行数、错误与日志持久化到 `ksqldb_history.json`（最多 100 条），支持载入控制台重跑与清空。

#### 备份、恢复与安全
- **备份 / 恢复**：将全部连接配置、SASL 密码、`sasl.jaas.config`、ksqlDB 凭据、偏好设置与更新 Token 保存为 JSON；支持「立即备份」到配置目录 `backups/` 与「另存为 JSON…」。
- **后量子加密备份**：配置备份密钥后使用 **ML-KEM-768 + AES-256-GCM**（`SHAKE256` 派生种子 → 封装共享密钥 → HKDF-SHA3-256 派生 AES-256 密钥 → AES-256-GCM 加密）；密钥仅保存在 `0600` 的 `credentials.json`；不配置密钥时为明文 JSON。
- **自动备份**：默认开启、默认每 24 小时一次、保留 7 份；间隔（1–720 小时）与保留份数（1–100）可配置，超出自动轮转清理。
- **恢复行为**：恢复前先断开全部连接、关闭标签页并清空运行时数据，再替换配置 / 凭据 / 偏好；支持加密备份与旧版明文导出包，恢复后不会自动连接。
- **凭据隔离**：SASL 密码、`sasl.jaas.config`、ksqlDB 密码、更新 Token 与备份密钥仅保存在 `0600` 的 `credentials.json`；`connections.json`、导出与默认备份均不包含明文密码。

#### 主题
- **多套扁平风格主题**：设置 → 外观 → 主题新增 5 套内置配色——深色系 **One Dark Pro Flat**（`#282c34` 画布、`#2c313a` 卡片、`#61afef` 强调色）与 **One Dark Pro Night Flat**（`#16191d` 深夜画布、`#1e2227` 卡片）；浅色系 **One Light Flat**（`#fafafa` 画布、`#383a42` 文字、`#4078f2` 强调色）、**GitHub Light**（白色画布 + `#f6f8fa` 侧栏、`#0969da` 强调色）与 **GitHub Light Flat**（纯白画布 + `#d0d7de` 细线边框）。
- **原生外观联动**：选择主题后标题栏、窗口按钮与原生菜单同步切换为对应的浅色 / 深色外观；主题键持久化到 `preferences.json`（`one-dark-pro-flat` / `one-dark-pro-night-flat` / `one-light-flat` / `github-light` / `github-light-flat`），启动时自动恢复，未知值回退为跟随系统。

#### 设置、调试与在线更新
- **设置弹窗**：主题（跟随系统 / 浅色 / 深色 / One Dark Pro Flat / One Dark Pro Night Flat / One Light Flat / GitHub Light / GitHub Light Flat）、界面语言（中文 / English）、消息浏览默认值（拉取条数、起始位置、过滤模式、解码方式、默认显示详情）、集群监控指标源、启动行为、备份与恢复、在线更新、调试模式与配置目录。
- **界面语言全量切换**：新增轻量 `i18n` 翻译目录（中文源串为键，缺失回退中文）；切换语言后重建整个视图，侧栏、工作区、弹窗、Toast 与状态文案同步切换并持久化。
- **调试模式**：采集连接、刷新、拉取、实时消费、发送、Topic 配置、消费组、Offset 修改、连通性测试与错误日志（不含密码与 Token），追加写入 `debug.log` 并保留最近 1000 行内存缓冲；提供日志预览、复制、导出、清空与打开目录。
- **协议层调试埋点**：记录地址解析、ZooKeeper 节点注册与解析地址、最终种子列表、Metadata 原始 Broker 列表、每次拨号的原地址 / DNS 结果 / 改写候选与耗时、各操作原始错误。
- **在线更新**：检查 GitHub Releases（`ahxwd/kafkaduo`）或自定义 JSON 更新源，语义化版本比较，支持稳定 / 预发布通道，自动识别各平台安装包；支持访问 Token 隔离保存；启用 MyGo 签名自更新时优先应用内下载并重启生效。

### 变更与优化
- **启动时自动检查更新默认关闭**（`auto_check_updates`），可在设置 → 在线更新中手动开启；`auto_connect` 默认关闭，首次启动不自动连接任何集群。
- **首次启动空工作区**：启动后打开空工作区并引导创建连接。
- **连接弹窗防误关闭**：点击遮罩或按 Esc 保留弹窗、已填写内容与焦点，只有「取消」「保存」「保存并重连」会关闭弹窗。
- **自适应布局**：消费组详情页铺满右侧工作区，成员表按成员数自适应高度，分区积压表自动拉伸填满剩余窗口（最大化 / 还原均随高度变化），展开 Offset 修改面板时切换为可滚动布局；Topic 发送消息卡片铺满工作区，Value 编辑区随窗口伸展。
- **表格显示完整**：分区积压表列宽加宽（Partition / Current Offset / Log End Offset / Lag / 消费成员），Topic 与成员长文本悬停显示完整值；成员表与积压表列宽统一。
- **移除重复入口**：消费组详情页左侧消费组过滤与列表移除，搜索统一放在侧边栏；移除连接弹窗与集群概览中的「分组」展示（旧配置保留但不可见）。
- **文案统一**：「重置消费组 Offset」更名为「修改消费组 Offset」，按钮、确认弹窗与结果文案统一；Topic 消息总数改为精确千分位格式。
- **界面与图标**：统一间距、圆角、边框与语义色 tokens；侧栏图标统一 28×28 热区与 16px 字形；刷新 Broker 不再重复触发健康采集；过滤关键字使用零分配 `ContainsFold`、正则复用缓冲区（基准 5000 条消息关键字过滤约 8.7× 提速）；侧栏 Topic 过滤使用 Memo 缓存。
- **过滤后导出**：存在过滤条件时导出按钮切换为过滤版本，文件名带 `filtered-messages`。

### 修复
- **多连接隔离**：修复多个连接同时在线时，部分已连接连接展开后看不到 Topic 与消费组的问题；断开连接改为原地重置该连接运行时数据，不再影响其他在线连接。
- **重连焦点**：修复侧栏第二个连接重连时焦点跳回第一个连接的问题；重连期间保持展开树与操作按钮挂载（按钮置灰）。
- **断开状态**：断开连接后自动关闭该连接的全部标签页、清理 Topic / 消费组 / 健康快照并收起侧栏树；已断开状态下阻止打开标签页或刷新，重连后自动展开。
- **连接操作限制**：编辑 / 复制 / 删除仅在断开状态可用，连接中或已连接时菜单项禁用、状态层拦截，删除确认弹窗同样阻止确认。
- **ZooKeeper 命名监听器**：修复遇到 `EXTERNAL://...:9093` / `INTERNAL://...:9092` 等命名监听器时错误回退到内部 `host:port`（被客户端解析为 `127.0.0.1` 导致偶发连接本地 9092、消费组 / 消息拉取超时）的问题。
- **回环地址与超时**：修复 Kubernetes 端口映射 / Docker / NAT 集群中，Broker 元数据或主机名解析返回回环地址导致测试连接、浏览消息、消费组详情与健康采集连接到 `127.0.0.1:9092` 的问题；按「同端口远程种子主机 → 直连 / 远程字面 IP → 其余主机名」逐个尝试候选并保留 Broker 原端口，全部失败回退原始地址；从种子列表剔除回环地址，纯文本与 SASL_SSL/TLS 均生效。
- **错误提示嵌套**：修复友好错误被重复包裹导致提示文本嵌套（如“连接被拒绝：…（连接被拒绝：…）”）的问题。
- **分区积压过滤无效果**：修复原过滤只匹配 Topic 且未将关键字转小写导致大写输入无法命中的问题，改为全字段不区分大小写模糊匹配与多关键字 AND。
- **详情搜索与 JSON 校验**：修复非法 JSON 发送前未被拦截、详情搜索未随标签 / 解码变化重新计算匹配数的问题。

### 测试
- 新增 `storage/backup_test.go`：明文 / 后量子加密备份往返、密文不含明文密钥、错误密钥与篡改检测、salt / nonce 不复用、备份轮转保留、凭据隔离与旧版导出包兼容。
- 新增 `kafka/ksqldb_test.go`：URL 校验、`/info` / `/healthcheck` / Basic Auth、对象列表与 `DESCRIBE`、`/ksql` 表格与命令、SQL 错误、`/query` NDJSON 流式结果与取消、Schema 解析与标识符引用。
- 新增 `kafka/connectivity_test.go`、`kafka/loopback_test.go`、`kafka/groups_export_test.go`、`kafka/topic_configs_integration_test.go`：连通性探测、回环改写与候选顺序、积压导出、Topic 配置修改。
- 新增 `state/backup_test.go`、`state/multi_conn_test.go`、`state/filter_bench_test.go`：备份与恢复、多连接运行时隔离、过滤性能基准。
- 新增 `ui/themes_test.go`：主题键 / 标签 / 原生明暗映射、5 套调色板 token 完整性，并通过像素采样验证设置弹窗切换主题、保存生效与重启恢复。
- 新增 UI 黑盒与端到端测试：备份 / 恢复弹窗、设置语言切换、连接弹窗防误关闭、双发现与 Kafka 版本保存、消费组积压模糊筛选与列宽、自适应布局、侧栏折叠、刷新按钮、详情搜索高亮、JSON Value 发送与格式化、ksqlDB 浏览 / 控制台 / 历史、多连接侧栏切换与重连焦点保持、连接弹窗连通性测试。
- 全量 `go test ./...`、`go test -race`、`go vet ./...` 与 `go tool mygo vet .` 通过；Windows amd64 产物可编译并打包，macOS 15.3 完成 `.app` 启动验证。

## v0.1.0

首个可用版本，基于 Go + MyGo Native UI v1.0.0-beta.13，原生 GPU 渲染、零 WebView，支持 macOS / Windows / Linux。

### 连接与接入
- Broker 直连与 ZooKeeper `host:port + chroot` 发现，chroot 自动规范化并按安全协议匹配 listener。
- `PLAINTEXT`、`SASL_PLAINTEXT (PLAIN)`、`SASL_SSL (PLAIN)` 三种安全模式。
- 显式 `client.id` 与有序 `ExtraProperties`：启用 / 禁用、排序、预设、JSON 批量编辑、生效配置预览。
- 分步连接测试、重连、断开连接、保存并重连、删除连接时清理配置与隔离密码。

### Broker / Topic
- 左侧按连接树形展开：集群概览、Topics、消费组。
- Topic 分区表：Leader、Replicas、ISR、ISR 健康状态、Start / End Offset、消息数。
- Topic 配置：查询、搜索、行内编辑、恢复默认、变更对比确认与增量修改。
- 创建 / 删除 Topic。

### 消息
- 只读拉取，不加入消费组、不提交 Offset；Latest / Earliest / 指定 Offset / 指定 Timestamp。
- 实时消费：从当前位点开始持续接收新数据，不回退历史；消费中可实时过滤。
- 单次最多预览 100000 条；支持分区选择，以及关键字 / 正则两种过滤模式（Key / Value / Headers），支持一键导出过滤结果。
- 消息详情面板可整体显示 / 隐藏；Key / Headers / Message 分栏切换，仅 Message 栏提供 Text / JSON / Hex / Base64 / XML 解码。
- 单条 / 批量消息发送，支持 Text / Hex / Base64 编码、Headers 与 `{i}` 占位符。
- JSON / CSV 导出，包含解码值与原始字节。

### 消费组
- 消费组列表，支持 Group ID 与 State 过滤。
- 成员 Client ID、Host、分配分区，以及每分区 Current Offset / Log End Offset / Lag。
- Offset 修改：Earliest / Latest / 指定 Offset / 指定 Timestamp / 逐分区指定 Offset；确认弹窗展示受影响分区与目标位点，支持导出分区积压 JSON / CSV。

### 质量与打包
- Go 单元测试、kfake 协议集成测试、MyGo 无窗口 UI 测试与端到端测试。
- 三端构建脚本 `scripts/build-all.sh`，可产出 macOS `.app / .dmg`、Windows `.exe` 与 Linux 二进制 / `.deb` / `.rpm` / `.tar.gz`。
