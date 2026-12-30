# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

## v0.2.2 (2026-12-30)

### English

#### Diagnostics, lifecycle and audit ledger
- **Consumer-group rebalance diagnostics**: the member section now surfaces generation ID, assignor / reassign protocol style (cooperative vs eager), static / dynamic membership mix, idle members, assignment gap, per-member lag and max partition lag with tooltips, and per-member diagnostic columns derived from the existing group detail without extra broker requests.
- **Topic lifecycle inspection**: the all-Topics list and its XLSX export gain a read-only lifecycle section that flags empty topics, topics with no writes for 7 days, replication-factor deviation from the cluster's user-topic default, and cleanup-policy / retention conflicts (`compact` with finite retention, `delete` with `-1`). Lifecycle diagnostics load automatically on connect and after Topic refreshes, and the XLSX export adds cleanup policy and lifecycle summary columns.
- **Local read-only audit ledger**: write operations append structured records (time, connection, environment, operation, target resource, result and error summary) to `audit.jsonl` (`0600`); the settings Logs page opens a read-only viewer with no edit, delete or clear action. Read-only guard denials and send-message outcomes are audited, and records never include message payloads, passwords or tokens.

#### Topic, message and group UX refinements
- **Topic visualization clarity**: the Broker × Partition legend now shows live counts for Leader / ISR / lagging / missing roles with per-role tooltips, and the throughput empty state shares the Partition volume title / hint baseline and hierarchy.
- **Message toolbar and JSON preview**: the duplicate count input and preset dropdown are merged into one editable preset combobox; the filter placeholder is shortened so it no longer truncates; JSON details gain a one-click Format JSON preview toggle that never changes the raw message bytes.
- **Pinned message columns**: messages can pin extra table columns extracted from Headers or top-level JSON fields (for example `trace-id` or `eventType`) from a checked menu; choices persist per connection and topic and can be cleared in one click.
- **Consumer-group polish**: the header joins State and protocol tags cleanly without a dangling ` / `; when no lag snapshot exists the Lag Δ table shows `Baseline: none`, explains how to create one and de-emphasizes the column; lagging topics get one-click chips that open that Topic's message browser and locate it in the sidebar.

#### Health, settings, connection precheck and LogDirs
- **Health card readability and navigation**: Brokers tile subtitles wrap instead of clipping (for example `Expected 2 · Controller Online`), and anomalous-topic chips jump directly to the all-Topics list with that topic's primary anomaly filter applied (offline > under-replicated > leader skew).
- **Theme picker and palettes**: the picker offers only Follow-system, Light and Dark; Light uses OxideTerm Code Light and Dark uses OxideTerm Magnetite, with legacy light/dark theme names migrating by brightness.
- **Persistent connectivity summary**: `Test connectivity` results are persisted per connection and shown as a one-line summary such as `TCP OK · 12ms`; reopening the editor keeps the summary with address details collapsed until View details is clicked.
- **LogDirs topic drill-down**: clicking a log directory row lists the largest topics occupying that directory with log size, directory share, partition count and a rest-summary for dirs with more than eight topics.

#### Review fixes and quality
- **Credential safety, isolation and update hardening**: corrupted `credentials.json` now aborts read-modify-write updates instead of wiping other stored secrets; consumer-group tabs, cluster overview cards and status-bar context stay bound to their own tab profile instead of the currently active connection; update downloads use public release URLs only and never send the update token or call the GitHub asset API; archive extraction caps per-entry size, total uncompressed bytes, entry count and symlink target length; per-broker Prometheus scrapes run with bounded parallelism; regex message filtering caches compiled expressions, parallelizes large windows and runs windows above 4096 records off the UI thread with cancellation; Windows ZIP updates validate entry paths, entry count and expanded size before extraction; audit ledger rotates at 4 MiB, private files/debug logs tighten permissions before writing, and message cache files are created with `O_EXCL`.
- **Lifecycle and audit reliability**: lifecycle diagnostics now load immediately after connecting, reset in-flight state on reconnect/disconnect, compare cold-topic cutoffs against current log ends with conservative handling of partial ListOffsets errors, and successful/failed message sends are audited without payloads.
- **Stable message browse toolbar**: the fetched/matched count and live scan progress now share one fixed-height single-line status strip with ellipsis and tooltip; long counts no longer wrap or stack into the filter controls, and progress updates no longer reflow or shift the toolbar, stop button or message table while fetching.
- **Unified borderless workspace and three refined themes**: divider lines between the top tab bar, sidebar folder footer, workspace detail area and bottom status bar are removed, keeping only a soft vertical-gradient divider between the sidebar and workspace; card, table and detail-panel outer borders and extra separators are cleaned up; themes are reduced to Light, Dark and Follow-system with refined palettes.
- **Unified pane backgrounds**: Light paints the sidebar, top chrome, workspace, cards, tables and status bar with one Code Light alabaster canvas (#f8f9fb), and Dark paints every pane with one Magnetite charcoal canvas (#17191a), eliminating white/gray and black/black-brown seams between panes.
- **Theme picker row and calm lock screen**: the three theme previews (Follow-system, Light, Dark) sit together in one row for quick selection, and the lock-screen badge no longer draws a pulsing transparent ring box that blinked at its top-left (only the one-shot badge pop-in remains).
- **Message toolbar, pinned columns, composer and status-bar theme toggle**: the fetch count is a standard select matching the start-position control, the usage hint and fetched/matched count share one fixed-height line, the pinned-column button shows a pin icon, count and chevron with a wider complete menu, the send composer uses aligned full-width two-column target settings with right-aligned encoders and send action, and the bottom status bar toggles light/dark mode in one click.
- **Tests and release**: 316 test cases (P0 101 / P1 186 / P2 29) pass, including 3/30-cluster tab-group operation isolation, the stable browse toolbar, message composer/pinned-column polish, status-bar theme toggle, the unified borderless layout and three-theme migration plus new unit, state integration and headless UI coverage for group diagnostics, lifecycle rules and cold detection, audit permissions/viewer, all UX fixes and review regressions; `./scripts/qa-gate.sh` passes build, vet, MyGo vet, tests, race tests and license checks. `mygo.json`, runtime fallback version, README badges, bilingual guides, v0.2.2 test cases/report, website version/JSON-LD, CSP hashes, sitemap and documentation pages are synced to v0.2.2.

### 中文

#### 诊断、生命周期与审计账本
- **消费组重平衡诊断**：成员区新增 Generation ID、分配策略 / 重平衡方式（协作式 / 主动式）、静态 / 动态成员构成、空闲成员、分区分配差、每成员 Lag 与最大分区 Lag（含 Tooltip），以及基于已加载消费组详情计算的逐成员诊断列，不额外发起 Broker 请求。
- **Topic 生命周期巡检**：全部 Topics 列表与 XLSX 导出新增只读巡检：标记空 Topic、7 天无写入的冷 Topic、副本数偏离集群用户 Topic 默认值，以及清理策略 / 保留冲突（`compact` 配合有限保留、`delete` 配合 `-1`）。连接成功后与刷新 Topic 后自动加载诊断，XLSX 导出新增清理策略与生命周期诊断列。
- **本地只读审计账本**：写操作以结构化记录（时间、连接、环境、操作类型、目标资源、结果与错误摘要）追加到 `audit.jsonl`（`0600`）；设置 → 日志可打开只读查看器，不提供编辑、删除或清空入口。只读护栏拦截与发送消息结果也会入账，记录不含消息正文、密码或 Token。

#### Topic、消息与消费组体验修复
- **Topic 可视化更清晰**：Broker × Partition 图例显示 Leader / ISR / 落后副本 / 缺失的实时单元格计数与 Tooltip；吞吐空态与「分区消息量」标题 / 说明共用 Baseline 对齐与层级。
- **消息工具栏与 JSON 预览**：重复的条数输入与预设下拉合并为一个可编辑预设组合控件；过滤占位符缩短后不再截断；消息详情新增一键「格式化 JSON」预览与「还原 JSON」，仅改变预览、不改原始消息字节。
- **消息固定列**：可从勾选菜单固定由 Headers 或顶层 JSON 字段（如 `trace-id`、`eventType`）提取的自定义表格列；按连接与 Topic 持久化并可一键清除。
- **消费组细节打磨**：顶部 State 与协议标签洁净拼接，不再出现悬空 ` / `；无 Lag 基线时 Lag Δ 表显示 `基线：未设置`、提示保存快照并弱化表头；滞后 Topic 提供一键快捷入口，点击打开该 Topic 的消息浏览并在侧栏定位。

#### 健康卡、设置、连接预检与 LogDirs
- **健康卡可读性与跳转**：Brokers 指标块副文本自动换行不再截断（如 `期望 2 · Controller 在线`）；点击异常 Topic 芯片直接跳转全部 Topics 列表并应用该 Topic 的主要异常筛选（离线 > 副本不足 > Leader 倾斜）。
- **主题选择器与配色**：主题仅保留跟随系统、浅色与深色，浅色采用 OxideTerm Code Light 配色、深色采用 OxideTerm Magnetite 配色，旧主题名按明暗自动迁移。
- **连通性预检摘要持久化**：`测试连通性` 结果按连接持久化并显示为单行摘要（如 `TCP OK · 12ms`）；重新打开连接编辑时保留摘要，地址明细默认折叠，点击「查看详情」再展开。
- **LogDirs 目录 Topic 下钻**：点击日志目录行后列出占用该目录最大的 Topic、日志大小、目录占比、分区数；超过 8 个 Topic 时给出其余数量与合计。

#### 审查修复与质量
- **凭据安全、隔离与更新加固**：`credentials.json` 损坏时，读-改-写操作会中止并保留原文件，不再清空其他已保存凭据；消费组标签、集群概览卡片与状态栏上下文始终绑定标签所属连接，不再跟随当前激活连接；更新下载仅使用公开发布地址，不发送更新 Token，也不调用 GitHub 资源 API；归档解压限制单条目大小、解压总字节、条目数量与符号链接目标长度；Prometheus 按 Broker 抓取采用有界并发；正则消息过滤缓存已编译正则、对大窗口并行过滤，并在超过 4096 条时移至后台线程计算且支持取消；Windows ZIP 更新在解压前校验条目路径、数量与展开大小；审计账本到达 4 MiB 时轮转，私有文件 / 调试日志在写入前收紧权限，消息缓存文件使用 `O_EXCL` 创建。
- **生命周期与审计可靠性**：连接成功后立即加载生命周期诊断；重连 / 断开清除加载标志与旧结果；冷 Topic 判断使用当前日志末端并对 ListOffsets 部分错误保守处理；发送消息成功 / 失败均写入审计且不含正文。
- **消息浏览工具栏稳定**：已拉取 / 匹配条数与扫描进度统一显示在固定高度的单行状态栏（超长省略并提供 Tooltip）；长计数不再换行堆叠到过滤控件，拉取时进度刷新也不再让工具栏、停止按钮或消息列表跳动。
- **无边框统一布局与三种主题**：去除顶部标签栏、侧边栏新建文件夹、右侧详情页与底部状态栏之间的分割线，仅保留侧边栏与右侧工作区之间的浅色渐变分割线；清理详情页卡片、表格与详情面板的外边框及多余分隔线；主题精简为浅色、深色与跟随系统，并重新打磨明暗配色。
- **窗格背景统一**：浅色模式下侧边栏、顶部栏、工作区、卡片、表格与状态栏统一使用 Code Light 的 #f8f9fb 画布色，深色模式下所有窗格统一使用 Magnetite 的 #17191a 炭黑色，消除窗格之间白色 / 灰色、黑色 / 黑褐色不一致。
- **主题选择器单行与锁屏优化**：三张主题预览卡片（跟随系统、浅色、深色）放在同一行便于一键选择；锁屏图标不再绘制一闪一闪的透明脉冲方框，仅保留一次性弹入动效。
- **消息工具栏、固定列、发送页与状态栏主题切换**：条数改为与起始一致的标准下拉框；提示与已拉取 / 匹配条数合并同一单行；固定列按钮补齐图钉图标、数量与下拉箭头并加宽菜单完整展示；发送页重新对齐为两列等宽目标设置、编码右对齐与整行输入区；底部状态栏支持一键切换浅色 / 深色模式。
- **测试与发布**：316 条测试用例（P0 101 / P1 186 / P2 29）全部通过，新增 3/30 集群标签组操作隔离、消息浏览状态栏稳定性、消息工具栏 / 固定列 / 发送页与状态栏主题切换、统一无边框布局与三种主题迁移、消费组诊断、生命周期规则与冷 Topic 检测、审计权限 / 查看器、体验修复及审查回归的单元、状态集成与无窗口 UI 测试；`./scripts/qa-gate.sh`（build / vet / mygo vet / test / test -race / licenses）全绿。`mygo.json`、运行时默认版本、README 徽章、双语使用指南、v0.2.2 测试用例 / 报告、官网版本 / JSON-LD、CSP 哈希、sitemap 与文档页同步至 v0.2.2。
