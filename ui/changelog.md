# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

## v0.1.7 (2026-12-24)

### English

#### Operations insight (read-only)
- **Topic / partition health checks**: health snapshots classify every partition as Offline, Under-replicated or Leader-skewed (bounded skew heuristic: ideal leaders per broker plus half again, minimum +1) with per-partition details. The overview health card gains a diagnostic strip with clickable anomaly counters and anomalous-topic shortcuts; the Topics card adds shared anomaly filter chips, filtered dynamic height and inline anomalous-partition expansion; the sidebar Topics group shows an anomaly badge, per-topic badges and a clear-filter action. Healthy clusters and sparse data hide these rows and keep cards compact. Entries open the reassignment workspace with the topic context.
- **Broker Controller marker**: the overview Brokers table marks the Controller with a compact pill. Controller baselines are kept per connection; a change observed during refresh or reconnect posts a short notification-center entry once per change (the first observation only seeds the baseline).
- **LogDirs analysis**: the overview disk card stays a dynamic-height summary (capped directory rows, a "View all directories" drill-down entry and a partial-failure warning). The new standalone LogDirs tab filters by Broker, searches directory paths case-insensitively, sorts by usage / log size / partition count / Broker (unknown usage always last, stable Broker-then-path tie-break), caps and scrolls the table at the detail row limit, keeps healthy brokers' directories when some DescribeLogDirs shards fail, and shows clear notices for unsupported old brokers. Unknown capacity renders a dash placeholder instead of "0 B", and a failed refresh stays visible above the retained stale directories.

#### Partition reassignment workspace (high-risk writes)
- **Distribution matrix and preview**: a dedicated per-connection tab opens from the Topic partitions pane, the sidebar Topic context menu and the overview health strip / inline anomaly detail. Pick a Topic, toggle target replicas per Broker cell (Leader / replica / `+` markers), and review a validated preview: replication factor must stay fixed, and duplicates / unknown brokers / empty targets / in-flight partitions are rejected with inline errors; "Reset draft" clears local changes.
- **Guards, progress and cancellation**: executing and cancelling both open a confirmation dialog summarizing the affected partitions. Read-only profiles disable execution and cancellation in the UI and are rejected again by the state layer and the kafka `GuardWrite` layer; `prod` profiles require typing the Topic name (`RequiresTypedConfirm` includes reassignment). After submission the workspace polls in-flight reassignments every second, shows per-partition adding / removing progress and offers confirmed cancellation. In-flight requests lock the Topic context, matrix and selector; closing the tab, resetting the connection or WSClock eviction discards late callbacks by operation generation and stops polling. Drafts, previews, filters and progress stay isolated per connection.

#### UI, fixes and quality
- **Typography and spacing tokens**: views now use five semantic font sizes and 4-point spacing tokens, with a guard test rejecting raw font sizes and numeric gaps; collapsible cards use a compact 22px chevron and tight padding, removing blank areas and duplicate collapse hints. Overview, partition, consumer-group and governance cards keep content-driven heights.
- **Message detail and sidebar**: the message detail pane removes the duplicate "resend to original partition" action, keeps "Clone to send", and saves each section's full content from a single "Save as..." action beside Copy. Sidebar Topics and consumer-group letter anchors use a registered anchor table so jumps still work after lists refresh and rebuild rows, and expanded sections inside nested folders now inherit the connection folder-depth indent instead of drifting left, and each connection row shows a single status dot that folds in the environment color once connected (test environments no longer repeat two green dots; connecting and error states keep their warning / danger colors).
- **Windows in-place update**: the update helper is written as a plain-ASCII PowerShell script with all paths passed through environment variables (safe for non-ASCII user names and spaces), waits for the running process, targets the current executable's directory for NSIS `/S /D=...` (validating the exit code), stages portable zips before copying, logs outcomes and relaunches the new executable.
- **Fixes found in QA**: added the missing English catalog entry for the reassignment preview summary; kept LogDirs refresh errors visible; replaced misleading `0 B` capacity with a dash placeholder; hid the Topics health filter row on healthy clusters; hid stale inline anomaly details when the active filter or a topic refresh removes that topic; locked reassignment context and editing during in-flight requests; discarded late execute / cancel callbacks after tab close or reset.
- **Docs & website**: the user guide is now bilingual (`docs/guide.en.md` alongside `docs/guide.md`), illustrated with 10 English / Chinese screenshots (adding health checks, LogDirs analysis and partition reassignment to the original 7), and published as standalone website pages at `/docs.html` and `/zh/docs.html` with navigation, footer, sitemap, canonical / hreflang, TechArticle JSON-LD and CSP updates. README galleries and links include the new screenshots and docs pages.
- **Quality**: 238 test cases executed under the QA rules (P0 89 / P1 128 / P2 21); 9 defects fixed with regression tests; `./scripts/qa-gate.sh` (build, vet, mygo vet, tests, race, licenses) passed; 10x2 English / Chinese documentation screenshots were regenerated and website copy, version, JSON-LD and CSP hashes were updated to v0.1.7.

### 中文

#### 运维洞察（只读）
- **Topic / 分区健康检查**：健康快照将分区分类为离线、副本不足或 Leader 倾斜（倾斜阈值：每 Broker 理想 Leader 数再加一半、至少 +1），并保留逐分区明细。概览健康卡片新增可点击异常计数的诊断条与异常 Topic 捷径；Topics 卡片新增共享异常筛选芯片、过滤后动态高度与行内异常分区展开；侧栏 Topics 分组显示异常徽标、逐 Topic 异常徽标与清除筛选按钮。健康集群与稀疏数据自动隐藏这些行、保持卡片紧凑；入口可带 Topic 上下文打开副本重分配工作区。
- **Broker Controller 标记**：概览 Brokers 表以紧凑标记显示当前 Controller。每个连接独立记录基线；刷新或重连检测到变更时向通知中心写入一条短提示（首次观测只建立基线，不误报）。
- **LogDirs 磁盘目录分析**：概览磁盘卡片保持动态高度摘要（目录行封顶、提供「查看全部目录」下钻入口与部分失败警告）。新增独立 LogDirs Tab：按 Broker 过滤、路径大小写不敏感搜索、按使用率 / 日志大小 / 分区数 / Broker 排序（未知使用率始终排最后，主键相同按 Broker→路径稳定兜底），表格按详情上限动态高度并表内滚动；部分 Broker 采集失败时保留健康节点目录，旧版本不支持时给出明确提示。容量未知显示 `-` 占位而非 `0 B`；刷新失败在保留的旧目录表上方显示错误，旧数据可重试。

#### 分区副本重分配（高危写操作）
- **分布矩阵与变更预览**：独立按连接隔离的 Tab，可从 Topic 分区面板、侧栏 Topic 右键菜单与概览健康条 / 行内异常明细打开。选择 Topic 后可在 Broker×分区矩阵中切换目标副本（Leader / 副本 / `+` 标记），查看校验后的变更预览：副本因子必须保持不变，重复 Broker、不存在的 Broker、空目标与进行中分区会被明确拒绝并内联提示；「重置草稿」清空本地修改。
- **护栏、进度与取消**：执行与取消均弹出确认框汇总受影响分区。只读连接在界面禁用执行 / 取消，并由状态层与 kafka `GuardWrite` 再次拦截；`prod` 连接要求输入 Topic 名称确认（`RequiresTypedConfirm` 已包含副本重分配）。提交后每秒轮询进行中的重分配，展示逐分区添加 / 移除进度并提供确认取消。执行 / 取消进行中会锁定 Topic 上下文、矩阵与选择器；关闭 Tab、重置连接或 WSClock 驱逐会按操作代际丢弃迟到回调并停止轮询。草稿、预览、筛选与进度按连接隔离。

#### 界面、修复与质量
- **排版与间距令牌**：视图统一使用 5 档语义字号与 4 点间距令牌，并新增门禁测试拒绝裸字号与裸正整数间距；折叠卡片使用 22px 紧凑箭头与紧凑内边距，移除大片空白与重复收起提示。概览、分区、消费组与治理卡片保持按内容动态高度。
- **消息详情与侧栏**：消息详情移除重复的「重发到原分区」按钮，保留「克隆到发送区」，并在右上角「复制」旁新增「另存为…」按当前分栏保存完整内容。侧栏 Topics 与消费组字母锚点改用注册表，列表刷新重建行后跳转仍有效；多层子文件夹内的连接展开后，子分组继承文件夹深度缩进，不再左偏；侧栏连接行合并为单个状态点，已连接时直接使用环境色（测试环境不再出现两个绿点，连接中与失败仍保留警告 / 危险色）。
- **Windows 原地更新**：更新助手改为纯 ASCII PowerShell 脚本并通过环境变量传递所有路径（兼容非 ASCII 用户名与空格），等待当前进程退出后以 NSIS `/S /D=…` 定向当前程序目录并校验退出码，便携 zip 先解压再覆盖，记录日志并重启新程序。
- **QA 发现并修复**：补齐副本重分配预览摘要缺失的英文翻译；LogDirs 刷新失败不再被旧快照隐藏；容量未知使用 `-` 占位而非误导性的 `0 B`；健康集群隐藏 Topics 健康筛选行以保持紧凑；筛选切换或 Topic 刷新后自动隐藏被过滤 Topic 的展开异常明细；执行 / 取消进行中锁定重分配上下文与草稿编辑；关闭 Tab 或重置后丢弃迟到的执行 / 取消回调。
- **文档与官网**：使用指南补齐英文版（`docs/guide.en.md`，与 `docs/guide.md` 对应），截图扩充到 10 张中英文对照（在原有 7 张上新增健康检查、LogDirs 分析与分区副本重分配），并生成官网独立文档页 `/docs.html` 与 `/zh/docs.html`，同步导航、页脚、sitemap、canonical / hreflang、TechArticle JSON-LD 与 CSP；README 图库与链接同步更新。
- **质量验证**：按 [测试规则](docs/qa-test-case-rules.md) 执行 238 条用例（P0 89 / P1 128 / P2 21），修复 9 项缺陷并补回归测试，`./scripts/qa-gate.sh`（build / vet / mygo vet / test / race / licenses）全绿；重新生成 10×2 中英文文档截图，官网文案、版本、JSON-LD 与 CSP 哈希同步至 v0.1.7。

---
