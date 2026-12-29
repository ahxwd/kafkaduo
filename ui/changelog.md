# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

## Unreleased

### English

#### Cluster tab groups
- **Top tab groups by cluster**: the top tab strip places every open tab of one cluster into one bordered group identified by its cluster name and environment color, keeping first-open group order. Clicking any tab or the group header switches both the active tab and the active cluster to that group's cluster.

#### Themed menus, centered jumps and zero idle traffic
- **Unified drawn menus**: the window now draws every context menu and overflow menu with the active app theme, so the sidebar right-click menu and the row `⋯` menu share one style across all themes instead of mixing system and in-app popovers.
- **Centered sidebar letter jumps**: clicking a `Jump to X` letter anchor centers the first matching row in the sidebar viewport rather than parking it at the bottom edge.
- **No idle background data pulls**: warmed Kafka session clients now close 5 seconds after their last borrower finishes, preventing franz-go's periodic metadata refresh from sending unsolicited traffic while the app is idle; re-selecting a cached profile only reloads data that was actually evicted, and no Kafka or Prometheus refresh runs without an explicit user-triggered operation.

#### Interaction fixes and message export
- **Sidebar scrollbar dragging**: the transparent shortcut strip above the sidebar tree no longer intercepts left-button presses (and the tree's hit test now claims only its scrollbar track), so the wide sidebar scrollbar can be grabbed and dragged with the left mouse button while right-click still opens the sidebar shortcut menu.
- **Value-only message exports**: all message exports in Topic message browsing (toolbar JSON / CSV buttons, filtered exports and right-click Save selected messages) now write only each record's raw Value, one value per line, matching command-line redirection output. The previous app-constructed JSON report with metadata and Base64 fields and the multi-column CSV layout are gone.

### 中文

#### 集群标签组
- **顶部标签按集群分组**：顶部标签栏将同一集群的所有已打开标签放入同一个带边框的标签组，组头显示集群名称与环境色，按首次打开顺序排列；点击任意标签或组头都会同时切换活动标签并激活对应集群。

#### 统一菜单、居中跳转与空闲零流量
- **统一主题绘制菜单**：窗口内所有右键菜单与更多菜单统一使用当前应用主题自绘，侧边栏右键菜单与连接行 `⋯` 菜单在不同主题下风格一致，不再混用系统菜单与应用浮层。
- **侧边栏字母跳转居中**：点击 `跳转到 X` 字母锚点后将首个匹配行居中显示在侧边栏视口，不再停在最底部边缘。
- **空闲不后台拉取数据**：预热 Kafka 会话客户端在最后一个操作结束后 5 秒自动关闭，杜绝 franz-go 周期性元数据刷新在无操作时产生偷跑流量；切回已缓存连接只补载真正被淘汰的数据，没有用户触发的操作就不会发起 Kafka 或 Prometheus 刷新请求。

#### 交互修复与消息导出
- **侧边栏滚动条拖拽**：侧边栏连接树上方透明的快捷菜单条不再拦截左键按下（连接树仅在滚动条轨道区域接管指针），因此可以按住左键拖动加宽的侧边栏滚动条，同时右键仍可打开侧边栏快捷菜单。
- **消息导出仅输出 Value**：Topics 浏览消息中的所有导出（工具栏 JSON / CSV 按钮、过滤态导出及右键「保存选中消息」）现在只按行输出每条消息的原始 Value，与命令行重定向结果一致；不再生成应用自行构造的元数据 / Base64 JSON 报文或多列 CSV。

## v0.2.0 (2026-12-29)

### English

#### Message selection and context export
- **Multi-select message table**: clicking a row selects it, Shift-click selects a contiguous range, Ctrl/Cmd-click toggles individual rows and Ctrl/Cmd+A selects every visible message. A right-click context menu now offers **Save selected messages** and **Save single message**.
- **Save selected messages (TXT / JSON)**: exports the selected records in display order as readable TXT blocks (Topic, Partition, Offset, Timestamp, Key, Headers, Value) or as lossless JSON with raw Base64 payloads. Hidden/filtered or stale selection keys are ignored, live-tail buffers are snapshotted before the dialog opens, and exports stream to `0600` files.
- **Save single message (Key / Value)**: saves the clicked row's decoded Key or Value using the current decode mode and suitable `.txt` / `.json` / `.xml` filename; the existing multi-row selection is preserved when right-clicking another row.

#### Cluster health navigation and LogDirs entry
- **Clickable cluster health tiles**: Brokers scrolls to the Brokers table card; Topics and Partitions open the connection's all-Topics list; Under-replicated and Offline partitions open that list with the shared `under_replicated` / `offline` health filter applied and a clearable filter chip; Disk usage opens the LogDirs analysis tab. Every action uses the card's explicit profile ID so multi-cluster state stays isolated.
- **LogDirs analysis entry points**: the expanded sidebar **Cluster** group now has a visible **Log Directory Analysis** row (with directory count / log bytes summary) beside Cluster Overview, registered for tab-to-sidebar locating. Connection right-click and overflow menus add a **Cluster Tools** submenu with Cluster Overview, Log Directory Analysis, Topics and Consumer Groups, and the scrollbar Current Connection menu also exposes Log Directory Analysis.
- **Isolation coverage**: the real kfake mutation isolation matrix remains at **2 / 20 / 200 clusters** with simultaneous warmed sessions; a separate health-filter / LogDirs navigation isolation test covers 3 and 30 profile runtimes.
- **Platform-named release assets**: every installer, portable package and standalone binary now includes its platform and architecture (`macos`, `windows`, `linux`) in the filename, e.g. `kafkaduo-<version>-macos-arm64.dmg`, `kafkaduo-<version>-windows-amd64-setup.exe`, `kafkaduo-<version>-linux-amd64.deb` and `kafkaduo-<version>-linux-amd64-portable.tar.gz`; the in-app updater accepts both the new names and legacy assets.
- **Platform shortcut hints**: copy feedback and multi-select tooltips now show the primary shortcut modifier for the host platform (Cmd on macOS, Ctrl on Windows/Linux), and modifier-click tests use the platform primary modifier.

#### Design system and interaction polish
- **Screenshot and CJK rendering**: the headless screenshot pipeline now registers a CJK-capable font and verifies painted glyphs, so Chinese documentation screenshots and website assets render every label correctly; all ten screenshots were regenerated.
- **Table clarity**: overview Brokers, compact log directories, Topic partitions, LogDirs and batch-governance tables now use explicit column priorities, minimum widths and aligned headers so English and Chinese headers no longer truncate or overlap.
- **Interaction affordances**: clickable health tiles gained chevrons, hover/pressed/focus styles and filter chips; Topic maintenance actions use outlined chips (destructive actions in danger style); table selection and active rows use a consistent accent tint and left indicator; message fetch is the primary action.
- **Sidebar density**: default width increased to 312px, environment/read-only/writable badges are compact and neutral, ACL rows stay single-line, and the footer adds a visible shortcut-menu button beside New folder.
- **Copy and dialog cleanup**: proper singular/plural wording for directory and anomaly counts, consistent offline replica fixtures, a single Refresh menu with last-collected time, and a streamlined connection dialog with one footer action row and live test/connectivity status.
- **Theme and accessibility**: theme previews show semantic color swatches, selected themes carry a check badge, system-follow mode explains its behavior, One Light Flat accent contrast meets WCAG AA, an automated contrast audit covers every palette, and typography minimums and hit targets were raised.
- **Command palette and semantics**: Cmd/Ctrl+K opens a keyboard-navigable command palette across actions, connections, tabs, Topics and consumer groups; Leader vs Replica and safe/ warning/danger usage colors are visually distinct.

#### List selection, context menus and sidebar polish
- **All-Topics / all-consumer-groups multi-selection**: both lists now have a select-all checkbox with mixed state, Ctrl/Cmd+A select-all, Shift-click range selection, Ctrl/Cmd-click toggling and row-level Ctrl/Shift selection without opening the detail tab. Selected rows are highlighted and the right-click menu on rows and blank list space exposes open/copy, select all, clear selection and export actions (including macOS two-finger press).
- **Sidebar folder move submenu and scrollbar summon**: connection context menus now merge every folder target into one **Move to folder** submenu instead of repeating one item per folder. The right-edge scrollbar strip shows a hover rail/tooltip for short connection lists, keeps scrollbars visible for overflowing lists, and reliably opens the sidebar shortcut menu from the right edge at any list length.

#### Topic and consumer-group XLSX export
- **All-Topics list export**: each row has a checkbox, the toolbar shows the live selected count, and the **Export** menu provides **Export selected data to XLSX** and **Export all data to XLSX**. The workbook includes Topic name, partition count, replica count, retention, sync replication or sync flush, message timestamp type, max message batch bytes and description (filled from ksqlDB topic metadata when configured). Configs are fetched in batched `DescribeConfigs` requests over the warmed session client.
- **All-consumer-groups list export**: the same checkbox, selected-count and Export menu workflow exports selected or all consumer groups to XLSX with group ID, state, member count, Topic count, total lag, protocol type, protocol, group type, coordinator and error columns.
- **Shared dependency-free XLSX writer**: both workbooks are generated by a standard-library OOXML writer with inline strings, frozen header row, auto-filter, column widths and XML 1.0 character sanitization (control characters removed while supplementary Unicode such as emoji is preserved). Selection state is isolated per connection runtime and cleared on disconnect/reset. Exports write `0600` files after the native save dialog.

#### Kafka protocol alignment
- **INT32 partition parsing**: `state.ParsePartition` now parses partition input directly as signed 32-bit `INT32` (`0..2147483647`), matching the Kafka protocol partition field. Negative, overflow and oversized values such as `4294967296` or `999999999999999999999999` are rejected as `分区选择无效` and can never wrap to partition 0.

#### Appearance, themes, log retention and message readability
- **Custom background image**: Settings → General → Appearance can pick a local PNG / JPEG (max 32 MiB, max 8192×8192), preview it, clear it or reset it to default. The image is stored atomically as `background_image` (`0600`) in the config directory and renders behind translucent panels and chrome.
- **Quieter frame borders**: Window chrome, sidebar, card, table and panel outlines were softened to low-alpha hairline separators; nested inset and visualization panels rely on tonal surfaces instead of extra borders.
- **Validated display inputs**: Font size (80–140%), UI zoom (70–160%) and window opacity (50–100%) changed from drop-downs to text inputs with unit hints, range validation and explicit error messages; each has an individual Reset button and a trailing `%` is accepted.
- **Additional themes**: Added Catppuccin Latte, Solarized Light, Nord, Dracula, Tokyo Night, Catppuccin Mocha and Gruvbox Dark, grouped by light / dark in the theme picker and covered by the automated contrast audit.
- **Debug log archive retention**: `debug.log` rotates into `debug-<time>.log.gz` (`0600`) when it reaches 4 MiB or a new day starts; archives older than the configurable 1–90 day retention period (default 7), beyond 200 files or above 64 MiB total are pruned automatically. Settings → Logs adds retention input, archive statistics and Compress & clean now.
- **Readable selected message rows**: Message list timestamp and size cells now inherit the row's primary text color instead of muted gray, so the selected blue row keeps every column legible and message content uses a consistent primary font color.

#### Quality and release
- **Automated coverage**: 280 test cases (P0 99 / P1 154 / P2 27) pass, including new state/UI tests for message multi-select and TXT/JSON/Key/Value context exports, Topic/group XLSX selection, workbook structure and escaping, batched topic configs, INT32 partition boundaries, custom background images, validated display inputs, curated theme contrast, debug log archive retention and selected message row readability. `./scripts/qa-gate.sh` passes (build, vet, mygo vet, tests, race tests, licenses).
- **Release assets and site**: `mygo.json` and runtime fallback version updated to 0.2.0; README badges, bilingual guides, v0.2.0 test cases/report, website version/JSON-LD, CSP hashes, sitemap and documentation pages refreshed for v0.2.0, with refreshed platform-named installers, portable packages and standalone binaries for macOS, Windows and Linux.

### 中文

#### 消息多选与右键导出
- **消息列表多选**：单击选择单条，Shift 点击选择连续范围，Ctrl/Cmd 点击切换单条选择，Ctrl/Cmd+A 全选当前可见消息；右键菜单提供「保存选中消息」与「保存单条消息」。
- **保存选中消息（文本 / JSON）**：按列表顺序将选中记录导出为可读文本块（Topic、Partition、Offset、Timestamp、Key、Headers、Value）或保留原始 Base64 载荷的无损 JSON。被过滤隐藏或已失效的选择键不会混入，打开保存对话框前会复制记录快照以隔离实时消费更新，文件以 `0600` 流式写入。
- **保存单条消息（Key / Value）**：按当前解码方式保存所点击行的 Key 或 Value，并使用对应的 `.txt` / `.json` / `.xml` 文件名；右键其它行时保持已有选择集不变。

#### 集群健康跳转与日志目录入口
- **集群健康指标可点击**：Brokers 滚动定位到 Brokers 表；Topics 与分区打开当前连接的全部 Topics 列表；副本不足与离线分区按共享健康筛选 `under_replicated` / `offline` 打开该列表并显示可清除的筛选标签；磁盘使用率打开日志目录分析标签页。所有动作均显式绑定所属连接，多集群状态互不串扰。
- **日志目录分析多入口**：展开的侧边栏「集群」分组在「集群概览」旁新增可见的「日志目录分析」行（显示目录数量 / 日志大小摘要）并注册标签定位；连接右键与更多菜单新增「集群工具」子菜单（集群概览 / 日志目录分析 / Topics / 消费组），滚动条「当前连接」菜单也提供日志目录分析入口。
- **隔离覆盖**：真实 kfake 多集群变更隔离矩阵保持 **2 / 20 / 200 集群**（真实预热会话同时在线）；另新增 3 与 30 个 profile 运行时的健康筛选 / LogDirs 导航隔离测试。
- **发布产物明确标注平台**：所有安装包、便携包与单文件可执行程序的文件名均包含平台与架构（`macos` / `windows` / `linux`），例如 `kafkaduo-<version>-macos-arm64.dmg`、`kafkaduo-<version>-windows-amd64-setup.exe`、`kafkaduo-<version>-linux-amd64.deb` 与 `kafkaduo-<version>-linux-amd64-portable.tar.gz`；应用内更新器同时兼容新命名与历史产物。
- **平台快捷键提示**：复制反馈与多选提示会按宿主平台显示主快捷键修饰键（macOS 为 Cmd，Windows/Linux 为 Ctrl），修饰键点击测试统一使用平台主修饰键。

#### 设计系统与交互细节打磨
- **截图与中文字体**：离屏截图管线注册可用的 CJK 字体并校验实际绘制像素，中文文档截图与官网资源不再缺失字形；10 张中英文截图全部重新生成。
- **表格可读性**：概览 Brokers、紧凑型日志目录、Topic 分区、LogDirs 与批量治理表格采用明确的列优先级、最小宽度与表头对齐，中英文表头不再截断或重叠。
- **交互可发现性**：可点击健康指标加入箭头、悬停/按下/焦点样式与筛选 chip；Topic 维护操作改为带边框 chip（破坏性操作为危险色）；表格选中行与活动行统一为强调色底纹与左侧指示条；拉取消息作为主按钮。
- **侧栏密度**：默认宽度调整为 312px，环境 / 只读 / 可写徽标更紧凑且可写不再使用危险红，ACL 行保持单行，底部新建文件夹旁新增可见的快捷菜单按钮。
- **文案与弹窗整理**：目录与异常数量支持英文单复数，离线副本示例数据保持一致，概览合并为单个刷新菜单并显示最近采集时间，新建连接弹窗仅保留底部操作栏并实时展示测试/连通性状态。
- **主题与可访问性**：主题预览显示语义色板，选中主题带勾选标记，跟随系统模式补充行为说明，One Light Flat 强调色对比度达到 WCAG AA，新增覆盖全部配色的对比度审计；同时提高最小字号与点击命中区。
- **命令面板与语义**：Cmd/Ctrl+K 打开可用键盘导航的命令面板，覆盖操作、连接、标签、Topic 与消费组；Leader 与副本按钮、安全/警告/危险使用率配色进一步区分。

#### 列表多选、右键菜单与侧栏优化
- **全部 Topics / 消费组列表多选**：两个列表均新增带半选态的全选复选框、Ctrl/Cmd+A 全选、Shift 点击范围选择、Ctrl/Cmd 点击切换以及行级 Ctrl/Shift 多选（不打开详情标签），选中行高亮显示；行与列表空白处的右键菜单提供打开/复制、全选、清空选择和导出操作（支持 macOS 双指按压）。
- **侧栏文件夹移动子菜单与滚动条唤出**：连接右键菜单将所有文件夹目标合并为一个「移动到文件夹」子菜单，不再逐个平铺。短连接列表下侧栏右缘滚动条悬停显示轨道与提示，溢出列表保持滚动条可见，任意长度均可从右缘可靠呼出侧栏快捷菜单。

#### Topic 与消费组 XLSX 导出
- **全部 Topics 列表导出**：每行提供复选框，工具栏显示实时已选数量，「导出」菜单提供「导出已选中数据到XLSX」与「导出全部数据到XLSX」。工作簿包含 Topic 名称、分区数、副本数、老化时间、是否同步复制或同步落盘、消息时间戳类型、批处理消息最大值与描述信息（配置 ksqlDB 时从其 Topic 元数据读取）。配置通过预热会话客户端批量 `DescribeConfigs` 获取。
- **全部消费组列表导出**：相同的逐行复选框、已选计数与导出菜单支持将选中或全部消费组导出为 XLSX，包含消费组 ID、状态、成员数、Topic 数、总积压 (Lag)、协议类型、协议、组类型、Coordinator 与错误信息列。
- **共享零依赖 XLSX 写入器**：两类工作簿均由标准库 OOXML 写入器生成，支持内联字符串、冻结表头、自动筛选、列宽与 XML 1.0 字符清理（移除控制字符并保留 emoji 等补充平面 Unicode）。勾选状态按连接运行时隔离，断开/重置时清空；通过系统保存对话框后写入 `0600` 文件。

#### Kafka 协议对齐
- **INT32 分区解析**：`state.ParsePartition` 直接按 Kafka 协议分区字段的有符号 32 位 `INT32`（`0..2147483647`）解析。负数、溢出及超范围值（如 `4294967296`、`999999999999999999999999`）统一提示「分区选择无效」，不会再回绕为分区 0。

#### 外观、主题、日志保留与消息可读性
- **自定义背景图**：设置 → 通用 → 外观可选择本地 PNG / JPEG（最大 32 MiB、最大 8192×8192）、预览、清除或恢复默认。图片以 `0600` 原子保存为配置目录的 `background_image`，启用后在半透明面板与窗口边框后方渲染。
- **边框降噪**：窗口框架、侧栏、卡片、表格与面板描边统一改为低透明度细线；内嵌框与可视化子面板改用底色层次区分，不再叠加多余边框。
- **显示参数输入校验**：字体大小（80–140%）、界面缩放（70–160%）与窗口透明度（50–100%）由下拉框改为带单位提示、上下限校验与明确错误提示的文本输入框，支持尾随 `%`、单项重置以及底部「恢复默认」。
- **新增流行主题**：新增 Catppuccin Latte、Solarized Light、Nord、Dracula、Tokyo Night、Catppuccin Mocha 与 Gruvbox Dark，按浅色 / 深色分组展示并全部纳入自动对比度审计。
- **调试日志压缩归档**：`debug.log` 达到 4 MiB 或跨天时自动压缩为 `debug-<时间>.log.gz`（`0600`）；超过可配置保留周期（1–90 天，默认 7 天）、归档数量 200 个或总大小 64 MiB 的旧归档自动清理。设置 → 日志新增保留周期、归档统计与「立即压缩并清理」。
- **消息选中行可读性**：消息列表的时间戳与大小列改为继承当前行的主文字颜色，不再固定灰色；选中消息变蓝后所有列仍清晰可读，消息内容统一使用主文字字体颜色。

#### 质量与发布
- **自动化验证**：280 条测试用例（P0 99 / P1 154 / P2 27）全部通过，新增消息多选与 TXT/JSON/Key/Value 右键导出、Topic/消费组 XLSX 勾选与工作簿结构/转义、批量 Topic 配置读取、INT32 分区边界、自定义背景图、显示参数输入校验、流行主题对比度、调试日志归档保留与消息选中行可读性等状态层与 UI 测试；`./scripts/qa-gate.sh`（build / vet / mygo vet / test / race / licenses）全绿。
- **发布产物与官网**：`mygo.json` 与运行时默认版本更新为 0.2.0；README 徽章、双语使用指南、v0.2.0 测试用例与测试报告、官网版本/JSON-LD、CSP 哈希、sitemap 与独立文档页同步至 v0.2.0，并重新产出带平台命名的 macOS / Windows / Linux 安装包、便携包与单文件产物。
