# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. Version numbers follow Semantic Versioning.
本文件记录 KafkaDuo 各版本的新增功能、变更、修复与安全改进。版本号遵循语义化版本；英文说明在前，中文在后。

## v0.1.3 (2026-12-21)

### English

#### App lock and biometrics
- **App lock screen rework**: the lock screen title is now "KafkaDuo is locked", with "All connections are closed. Enter your password to unlock and continue." and the password field labeled "Enter password to unlock". The top of the lock screen shows the app icon with a pulsing ring; the card is wider and no longer shows version info at the bottom. Locking and unlocking play fade / scale / card slide-up / icon bounce animations, and the lock screen keeps a draggable top area and the macOS traffic-light buttons.
- **Biometric unlock**: added the `biometric` package — macOS uses LocalAuthentication (Touch ID), Windows uses Windows Hello (UserConsentVerifier), and unsupported platforms such as Linux hide the entry automatically. System verification is **only triggered when the user clicks "Unlock with Touch ID / Windows Hello"**, never automatically when the lock screen appears; failures show an inline hint while password unlock stays available. Settings → General → App lock gains an "Enable biometric unlock" switch with a device-support hint; the preference persists in `preferences.json` (`biometric_unlock`).
- **Tests**: added `biometric` package tests, `state/app_lock_test.go` biometric unlock cases (success / cancel / failure / preference off), and `ui/app_lock_test.go` coverage for lock screen copy, the biometric button and lock/unlock animation styles.

#### Settings center rework
- **Categories and search**: settings categories are consolidated into General / Message browsing / Consumers & Topics / Visualization / Logs / About. A new "Search settings" box filters categories by Chinese or English keywords and jumps to the first match, showing "No matching settings" when nothing matches.
- **Remove version display**: the version number beside the settings dialog title and at the bottom of the left sidebar are no longer shown (it remains on the About page).
- **General consolidation**: appearance (theme preview grid, app icon picker, language: follow system / 中文 / English), display & layout (font, font size, interface zoom, window opacity, sidebar position), sidebar, startup behavior, config directory, export & import settings (JSON file excluding passwords, app lock hash, backup key and update token; applied immediately on import while keeping local connections), backup & restore, and app lock all live under General.
- **Appearance applied live**: theme previews are grouped into System theme, Light themes and Dark themes sections, and clicking a card selects it; app icons support default / dark / light / mono variants plus a custom icon picked from a local PNG / JPEG image (center-cropped to a square 512px PNG stored in the config dir), pushed to the Dock / window at runtime; fonts support system default / sans-serif / serif / monospace, resolved to fonts installed on each OS and applied to the whole window.
- **Consumers & Topics**: added a configurable "Lag monitor threshold" (used to highlight total lag warnings on the consumer group detail page), keeping the lag highlight threshold, heartbeat window and snapshot retention count; Create Topic defaults gain "Default retention (hours)", prefilled and validated in the Create Topic dialog and written to topic config via `retention.ms`.
- **Log feedback**: the Logs category adds a "Report an issue" button that zips the debug log (reads the full `debug.log` when present, otherwise the in-memory snapshot) with environment info, copies the archive path to the clipboard and opens a pre-filled GitHub new-issue page with the title and environment.
- **About and updates**: the About page links to the website, GitHub, sponsor and open-source licenses; "Changelog" now opens a scrollable in-app dialog showing the bundled `CHANGELOG.md` locally instead of navigating to GitHub. Software updates support the automatic check toggle, update channel and manual "Check for updates"; the custom update feed and access token settings were removed and update checks always read GitHub Releases.
- **Apply button**: settings now include an "Apply" button that saves without closing the dialog, while "Save settings" still applies and closes.
- **English copy**: completed English translations for all new strings in this round and tightened long English sentences.
- **Tests**: added tests for settings search, Apply button, export / import JSON, feedback zip / Issue URL, app icon variants, Create Topic retention validation and settings category integrity, and updated existing settings navigation tests.

#### Window style and system integration
- **Platform-adaptive title bar**: window chrome follows the running OS — macOS draws custom red / yellow / green window controls at the top-left (close / minimize / maximize, also visible on the lock screen, hiding native buttons to avoid duplicates) with × / − / + glyphs on hover; **the settings dialog and every dialog (`appDialog` / `appDialogFor`) also pin these controls above the overlay and keep them clickable** (verified in a real run that the traffic lights stay visible and clickable when a dialog is open). Windows / Linux keep native title bar buttons and reserve space via the `TitleBar` metric; custom title bar buttons stay on the left.
- **macOS system menu bar**: injects a native menu at startup (KafkaDuo / Edit / View / Window) and adds "Settings…" (⌘,) to the app menu wired to the in-app settings dialog; it does not open while locked.
- **Tests**: added `main_test.go` verifying platform-adaptive window options and the app menu "Settings…" item, and updated title bar button position assertions for the macOS traffic-light area.

#### Docs and UI screenshots
- Rewrote `README.md`: English by default with a `README.zh-CN.md` Chinese translation, trimmed to feature highlights, preview screenshots, downloads, quick start, source build, data security and contributing; regenerated English and Chinese screenshots from the current build using a headless Go render test (`docs/screenshots/en`, `docs/screenshots/zh-CN`).
- **Changelog**: every version in `CHANGELOG.md` now leads with English notes and follows with the Chinese version, so both the in-app changelog and GitHub Release notes show English first.

### 中文

#### 应用锁与生物识别
- **应用锁界面重做**：锁屏标题改为「KafkaDuo已锁定」，说明为「所有连接已断开。输入密码解锁以继续使用。」，密码输入框标签改为「输入密码解锁」；锁屏顶部展示应用图标与脉冲光环，卡片加宽并移除底部版本信息；锁定与解锁时播放淡入 / 缩放 / 卡片上滑 / 图标回弹动画，锁屏顶部保留可拖拽区域与 macOS 红绿灯按钮。
- **生物识别解锁**：新增 `biometric` 包，macOS 使用 LocalAuthentication（Touch ID），Windows 使用 Windows Hello（UserConsentVerifier），Linux 等不支持平台自动隐藏入口；**仅在用户点击「使用 Touch ID / Windows Hello 解锁」时**才唤起系统验证，不会在锁屏出现时自动调用，失败时在锁屏内提示并保留密码解锁。设置 → 通用 → 应用锁新增「启用生物识别解锁」开关与设备支持状态提示；配置持久化到 `preferences.json`（`biometric_unlock`）。
- **测试**：新增 `biometric` 包测试、`state/app_lock_test.go` 生物识别解锁测试（成功 / 取消 / 失败 / 偏好关闭）、`ui/app_lock_test.go` 锁屏文案、生物识别按钮与锁屏动画样式测试。

#### 设置中心重构
- **分类与搜索**：设置左侧分类合并为「通用 / 消息浏览 / 消费者与 Topics / 可视化 / 日志 / 关于」；新增「搜索设置」输入框，按中英文关键词过滤分类并自动跳转到首个匹配分类，无匹配时显示「没有匹配的设置」。
- **去除版本显示**：设置对话框顶部标题旁与左侧栏底部的版本号不再显示（版本号仍保留在「关于」页）。
- **通用整合**：外观（主题预览卡片网格、应用图标选择、界面语言跟随系统 / 中文 / English）、显示与布局（字体、字体大小、界面缩放、窗口透明度、侧边栏位置）、侧边栏、启动行为、配置目录、导出与导入设置（JSON 文件，不包含密码 / 应用锁哈希 / 备份密钥 / 更新 Token，导入后立即应用并保留本机连接状态）、备份与恢复、应用锁全部收拢到通用。
- **外观生效**：主题预览按「系统主题 / 浅色主题 / 深色主题」分组展示，点击卡片即选；应用图标支持默认 / 深色 / 浅色 / 单色变体，并支持选择本地 PNG / JPEG 图片作为自定义图标（居中裁剪为 512px 方形 PNG 保存到配置目录），在运行时推送到 Dock / 窗口；字体支持系统默认 / 无衬线 / 衬线 / 等宽，解析为各系统已安装字体并应用到整个窗口。
- **消费者与 Topics**：新增可配置的「积压监控阈值」（用于消费组详情页总积压告警高亮），保留 Lag 高亮阈值、心跳窗口与快照保留份数；创建 Topic 默认值新增「默认保存周期（小时）」，创建 Topic 对话框会预填并校验保存周期，通过 `retention.ms` 写入 Topic 配置。
- **日志反馈**：日志分类新增「反馈问题」按钮，把调试日志（优先读取完整 `debug.log`，否则使用内存快照）与环境信息压缩为 zip，复制路径到剪贴板并打开预填标题 / 环境信息的 GitHub Issue 新建页面。
- **关于与更新**：关于页提供官网、GitHub、赞助、开源许可链接；「更新日志」改为在应用内以可滚动对话框本地展示内置的 `CHANGELOG.md`，不再跳转 GitHub。软件更新支持自动检查更新开关、更新通道与手动「检查更新」；移除了自定义更新源与访问 Token 配置，更新检查固定读取 GitHub Releases。
- **应用按钮**：设置底部新增「应用」按钮，保存当前设置但不关闭对话框；「保存设置」继续在应用后关闭对话框。
- **英文与文案**：补齐本轮全部新增界面文案的英文翻译，精简英文长句。
- **测试**：新增设置搜索、应用按钮、导出 / 导入 JSON、反馈 zip / Issue URL、应用图标变体、创建 Topic 保存周期校验、设置分区完整性测试，并更新既有设置导航测试。

#### 窗口风格与系统集成
- **平台自适应标题栏**：根据运行系统切换窗口样式——macOS 在左上角绘制红 / 黄 / 绿三个窗口控制点（关闭 / 最小化 / 最大化，锁定界面同样可见，隐藏系统原生按钮避免重复），悬停时显示 × / − / + 符号；**设置与所有弹窗（`appDialog` / `appDialogFor`）也在遮罩层上方固定显示并保持可点击**（已验证真实运行时弹窗打开后红绿灯保持高亮且可点击）；Windows / Linux 保留系统原生标题栏按钮并通过 `TitleBar` 指标预留空间，自定义标题栏按钮始终位于左侧。
- **macOS 系统菜单栏**：应用启动时注入原生菜单（KafkaDuo / 编辑 / 显示 / 窗口），在应用菜单中加入「设置…」（⌘,）并连接到应用内设置对话框，锁屏状态下不会打开。
- **测试**：新增 `main_test.go` 验证窗口选项平台适配与应用菜单「设置…」行为，更新标题栏按钮位置断言以适配 macOS 红绿灯区域。

#### 文档与界面截图
- 重写 `README.md`：默认英文并提供 `README.zh-CN.md` 中文版，精简为特性亮点、界面预览、下载、快速开始、构建、数据安全与贡献说明；基于当前版本使用 Go 无窗口渲染测试重新生成英文与中文界面截图（`docs/screenshots/en`、`docs/screenshots/zh-CN`）。
- **更新日志双语**：`CHANGELOG.md` 所有版本均改为英文在前、中文在后，应用内更新日志与 GitHub Release 说明统一优先展示英文。

## v0.1.3 initial (2026-12-20)

### English

#### Typed confirmation for destructive deletes
- **Deleting topics / consumer groups always asks for typed confirmation**: in every environment (dev / test / staging / prod) deleting a topic or a consumer group opens a confirmation dialog that requires manually typing "确认" (Confirm); the delete button stays disabled for empty or mismatched input and only executes when the text matches. Other high-risk operations on `prod` connections (editing configs, adding partitions, deleting records, modifying group offsets, editing ACLs) still require typing the resource name.
- **Tests**: added `ui/delete_confirm_test.go` covering topic and consumer group deletion in all four environments (empty and wrong input keep the dialog open; typing "确认" closes it), and updated existing production-confirmation and end-to-end delete tests.

#### Sidebar groups and folders
- **Connection folders**: the sidebar header adds "New folder" with create, rename and delete (folder context menu). Connections can be moved via the connection context menu, the `⋯` menu ("Move to folder: <name>" / "Remove from folder") or the group field in the new/edit connection dialog. Folders collapse and show a connection count; deleting a folder only moves its connections back to the top level. The folder list and assignment persist in `preferences.json` and `connections.json` (`folder` field).
- **Pick a group when creating / editing connections**: "Basic info" adds an optional group field (empty by default, shown at top level). Type a new group name or click an existing group chip; saving auto-creates missing groups (reusing case-insensitive duplicates, erroring and keeping the dialog open above 40 characters), and editing prefills the current group.
- **Blank-area create and drag-to-folder**: right-clicking (macOS two-finger click) an empty part of the connection tree opens a "New connection / New folder" menu at the pointer; plain left-click no longer triggers it. Dragging a connection onto a folder row or its tree moves it into that folder (folder outlined while hovered); dropping on blank space moves it back to the top level. Context-menu and `⋯` move entries remain.
- **Compact rows and double-click connect**: connection rows drop the inline Connect / Reconnect / Disconnect buttons, keeping the expand arrow, status dot, name, environment dot / badge, read-only badge and `⋯` menu. Connect / Reconnect / Disconnect live in the `⋯` and context menus according to live state ("Connecting…" while connecting); double-clicking a disconnected row connects it, while a single click still expands / collapses.
- **Sidebar search polish**: connection, Topics and consumer group search boxes share a magnifier icon and one-click clear (`×`) button. Typing a connection keyword auto-expands collapsed folders with matches and hides folders without matches; active Topics / group filters keep their section expanded and show the no-match hint.
- **Independent groups**: under the connection tree, Cluster (overview), ksqlDB (object browser) and ACL (permissions) become separately collapsible groups; Topics and consumer groups keep their collapse and search behavior. Collapse state is stored per connection.
- **Alignment and noise reduction**: Topics / group search boxes align left with list names; topic rows drop the inline "N partitions" text (kept in tooltips and the copy context menu); group lag badges gain padding and right margin.

#### Topic and consumer group visualizations
- **Topic partition distribution**: the topic partitions page gains a read-only visualization card with four KPIs per row (estimated total and delta since last refresh, 0–100 balance score, healthy ISR partitions, watermark span) and a one-line diagnosis (no leader / offline replicas / low ISR / skew / too few messages / balanced). A Broker × Partition matrix draws role-colored cells for leader / ISR replica / lagging replica / missing, with hover details; clicking a cell opens Browse messages with that partition preselected. Horizontal partition-size bars highlight partitions well above average and also link to Browse messages; the throughput sparkline samples only on refresh / live consumption and shows a single-line hint instead of an empty chart when fewer than two samples exist.
- **Consumer group insights**: the group detail page gains a collapsible insights section with a state pill (Stable / Rebalancing / Empty), total lag (highlighted above threshold), committed / Log End progress bar, member coverage, `Lag Δ` (reusing lag baseline snapshots, `—` without one) and a one-line diagnosis. A top-3 partition lag ranking (rest expandable) marks the assigned client ID or "Unassigned" and clicking a row highlights that partition in the table below; a compact member-assignment lane shows partitions per member, marking idle members "Unassigned".
- **Bounded sampling and isolation**: `state/viz_state.go` keeps fixed-capacity 90-point ring buffers keyed by connection ID + scope so topic throughput and group lag / TPS samples never grow unbounded; switching tabs, stopping live consumption, switching groups or disconnecting / deleting a connection pauses and clears samples. New Chinese / English strings; all colors come from theme semantic tokens and work in light, dark and custom themes.
- **Tests**: added `kafka/viz_metrics_test.go` (empty topic, balanced / skewed, missing ISR, no leader, empty group, lag ordering and snapshot delta), `state/viz_state_test.go` (ring overwrite, multi-connection isolation, cleanup on disconnect, pause on tab switch / stopping consumption) and `ui/viz_test.go` (empty samples, non-overlapping KPIs, matrix / bar selection, group overview / ranking / lanes / collapse / table highlight, light and dark themes).
- **Layout and anti-squeeze**: visualization cards, diagnosis blocks, lanes and tables explicitly fill the workspace with consistent gaps and padding. Topic insights use a full-width KPI header, an equal-height two-column grid (Broker matrix / skew summary with diagnosis, top partition / average share / skew count and throughput chart) and full-width partition bars. The skew table's first column uses `MinWidth` so the header never truncates to `Partiti...`, and heights are computed from header + rows + padding so the last row is never clipped (member table fixed too). Group insights place member lanes beside the lag ranking in an equal-height two-column grid; the Lag / TPS heartbeat header splits title / trend pill / window on the left and TPS / Lag Δ / current lag on the right with explicit spacing, shows a centered single-line empty state, and trend charts use equal-width columns; sidebar sparklines gain horizontal padding and gap from lag numbers.
- **Tests**: `ui/viz_test.go` adds layout regression assertions for full-width KPI headers, equal Broker matrix / skew summary widths and heights aligned with the bar panel, full-width bar rows, skew table first-column width and unclipped last row, equal-height group ranking / lane grid, non-overlapping heartbeat header and equal trend columns, centered single-line empty state and sidebar spacing.

#### Persistent lag snapshots and catch-up estimates
- **Persistent storage**: every "Save lag snapshot" appends history to a 0600 `lag_snapshots.json` that survives restarts and is restored when reloading the group list / detail; deleting a group or connection removes its snapshots.
- **Retention count**: Settings → Consumers adds "Lag snapshots kept" (default 5; choices 1 / 3 / 5 / 10 / 20; configurable 1–50); older snapshots are dropped automatically and existing history is trimmed when saving settings.
- **Produce / consume rates and catch-up**: the snapshot dialog computes the interval, produce rate (Log End growth), consume rate (committed offset growth), net catch-up rate and estimated catch-up time (no lag / cannot catch up / duration) from saved snapshots, and lists the six most recent snapshots; with fewer than two it asks to keep sampling.

#### Settings category rearrangement
- Settings categories become General / Message browsing / Consumers / Topics / Visualization / App lock / Logs / Backup & restore / About: General holds appearance, display & layout, sidebar and startup; Consumers holds lag highlight threshold, heartbeat window and snapshot retention; Topics holds create-topic defaults; Visualization holds the metrics source; About holds version, config directory and online updates.
- All new strings are translated in Chinese and English.

#### Rendering and layout fixes
- **Pinned status bar and lock entry**: the bottom status bar (with the one-click Lock button at the bottom right) moves out of the workspace and pins to the window bottom across all tabs and pages; every modal dialog keeps the status bar above the overlay and reserves bottom space so Lock stays visible and clickable.
- **Scrollable settings**: the settings dialog content starts at the top, has a definite height and scrolls to the last items instead of being vertically centered, clipped and covered by footer buttons.
- **Clear app lock confirmation**: "Clear app lock password" opens its own confirmation dialog asking for the current password (Enter submits); empty or wrong passwords show an inline hint without closing, Cancel keeps the password, and success clears the password, disables auto-lock and resets drafts in the settings form.
- **KPI wrapping**: group overview stat blocks use a 96px minimum column width and `NoShrink` so labels and values never wrap over each other.
- **Heartbeat empty state**: with fewer than two Lag / TPS samples the block becomes a single-line hint (sample count and window) instead of two blank charts; with enough samples the trend header, stats and two mini charts return.
- **Tab deduplication**: Cluster overview, consumer group, ksqlDB and ACL tabs deduplicate by connection ID + tab kind, focusing an existing tab and collapsing legacy duplicate tabs for the same cluster.
- **Tables and toolbars**: numeric columns (Partition, Current Offset, Log End Offset, Lag, Lag Δ) use a monospace font, right alignment and no wrapping; "uncommitted" is muted italic; snapshot/export toolbar buttons share height and spacing.
- **Card density**: group summary and heartbeat merge into one Overview & trends card; with no active members the member section collapses to one line so the partition lag table gets the height.

#### Tests
- Added `kafka/snapshots_test.go` (rates, net catch-up, ETA, fewer than two snapshots, total fallback), `storage/snapshots_test.go` (round-trip, 0600 permissions, corrupt tolerance), `state/v016_test.go` (persistence / trimming / reload / delete cleanup, folder CRUD and assignment, singleton tabs) and `ui/v016_test.go` (new categories, retention count, folders and independent groups, snapshot rate dialog, duration formatting).
- `ui/ui_test.go` checks duplicate tabs (including close buttons) and the heartbeat empty state / collapsed member hint.
- Added `ui/v016_fixes_test.go`: the pinned Lock button stays in place and clickable across tab switches, settings and folder dialogs; settings content scrolls from the top to the bottom items clear of footer and status bar; blank-area left-click does not open the menu while right-click opens it, and drag-to-folder / drop-to-blank move connections.
- Added `ui/v016_search_folder_test.go`: matching connections inside collapsed folders expand when searching and the clear button restores collapse; saving a new group name in the connection dialog creates the folder, existing groups are reused, empty stays top level and over-long names keep the dialog open.
- Updated end-to-end / interaction tests: connections connect by double-clicking the row, disconnect / reconnect use the `⋯` menu and inline Reconnect / Disconnect buttons are gone.
- Added `ui/viz_test.go` coverage for empty samples, KPI overlap, matrix / bar selection, group ranking expand / collapse, member lanes, Lag Δ `—` without snapshots and light / dark rendering.

#### Low-memory scanning, Auto decoding and heartbeat charts
- **Unified fetch / scan cap (100,000 records) and memory**: the hard limit for message browsing and scanning is unified at **100,000 records** (down from 10,000,000); presets become `100 / 500 / 1000 / 5000 / 20000 / 100000` in both the message toolbar and Settings → Message browsing. Older `preferences.json` or imported / restored backups above 100000 are silently clamped to 100000 on load.
- **Single scan path**: removed the preview / streaming huge-scan switch and the 200 MiB heap budget polling (`runtime.ReadMemStats`), leaving `kafka.FetchMessagesDetailed` as the only path. It inspects up to 100000 records, keeps the 48 MiB raw payload budget and bounded window semantics: `Latest` keeps the newest records within budget, other start offsets keep the earliest and stop when the next record exceeds the budget, and a single oversized record is kept alone. Summaries mark whether the scan limit was hit, the 48 MiB budget truncated results, or the scan was stopped.
- **Scan progress and filter hits**: while fetching, the UI shows records scanned, matched, kept and bytes read, supports "Stop scanning" while keeping partial results, and matches keyword / regex filters against raw Key / Value / Headers bytes at the protocol layer without copying payloads for misses or decoding every record.
- **Streaming export**: `kafka.ExportMessagesTo` writes chunked JSON / CSV without assembling the whole document or holding a second record slice; only live consumption copies records. Detail decoding (including nested Auto) is lazy and memoized per selected message, while list rows keep lightweight preview metadata.
- **Memory return calibration**: `debug.FreeOSMemory` runs only after at least 8 MiB of payload is released (large fetch / scan / export / live window close) and no heavy task is running, debounced by 3 seconds; small fetches and normal tab closes no longer trigger stop-the-world collections. Disconnect, tab close, stopping live consumption and app lock release fetch buffers, sampling rings and pending callback references.
- **Tests and benchmarks**: boundary tests cover the 100000 limit, clamping old configs / backups, 48 MiB budget truncation, cancel / stop flag reset and no goroutine / buffer leaks; added `state` filter / window benchmarks and `kafka` streaming export allocation and chunked-write assertions.
- **Smart decoding (Auto)**: new `Auto` mode (`kafka/decode_auto.go`) detects and formats JSON, XML, Protobuf wire format, MsgPack, Avro container files (OCF) and Base64 / Gzip / Zlib / Bzip2 byte streams with nested layers (e.g. Base64(Gzip(JSON))), falling back to a hex preview. Available as the default decode mode in settings and as an Auto segment in the message detail decoder.
- **App lock entry**: removed the title bar lock icon; the lock button with a lock glyph now sits at the far bottom-right of the status bar (shown once an app-lock password exists) and locks / disconnects everything in one click.
- **Time zone setting**: Settings → Message browsing adds a time zone picker (follow system, UTC and 30+ Asian, European, African, American and Oceanian zones); Local time formats message timestamps in the chosen zone while UTC and raw timestamp modes are unaffected, applied immediately and restored at startup.
- **Zero-config visual monitoring**: the client caches 5 / 10 / 30 minutes of group lag and committed-offset samples in memory (Settings → Cluster monitoring, heartbeat window); each list / detail refresh records a sample, the group detail header shows Lag trend and consume rate (TPS) mini charts with a verdict (catching up / slowing / possibly stuck / stable / sampling), and sidebar group rows show a sparkline. No Prometheus or Grafana required; disconnect clears samples. The topic partitions page adds a Skew diagnosis tab computing per-partition record share and disk share (via `DescribeLogDirs`), warning above 2× average (warning / severe) with likely causes (key distribution / large or compressed messages / mixed) and per-partition records, size, share and status.
- **Sidebar polish and environment border**: removed placeholder "Load topics and groups after connect" text; crisp fixed-size SVG expand / collapse chevrons; aligned indentation plus an ACL entry row and env dot on connection rows. Connections gain `env_color` (`red` / `orange` / `yellow` / `green` / `blue` / `purple` / `gray` or follow environment) and the dialog a "Top warning border color" option; the workspace shows a 4px warning border (prod red, staging orange, test green, dev none) with matching sidebar dots.
- **ACL permission management**: new ACL tab loads rules via `DescribeACLs`, aggregates by Principal / Host / resource type / resource name / pattern into a matrix across the nine Kafka operations (read, write, describe, create, delete, alter, describe_configs, alter_configs, all) with ✓ / ✗ / · and fuzzy filtering. A form grants or revokes `read / write / describe` in one click (auto `User:` prefix, `*` host default, Topic / Group / Cluster resources, Literal / Prefixed patterns), with row-level revoke, `modify_acl` write guards, read-only interception, `prod` typed resource confirmation, auto refresh and toasts.
- **i18n and tests**: completed Chinese / English strings (including 35 time zone labels) and added `kafka/` tests for Auto decoding, streaming scan, skew diagnosis, ACL normalization / matrix / kfake operations, heartbeat trends and TPS, plus `ui/` tests for border persistence, time zone / heartbeat / Auto settings, ACL matrix, scan summaries, skew report, heartbeat rendering and updated app lock / sidebar tests.

#### Environment badges, read-only mode and operations
- **Environment badges and read-only mode**: connections gain `env` (`dev` / `test` / `staging` / `prod`, default `dev`, compatible with old configs) with badges in the sidebar and top context bar. `read_only` (default false) shows a locked state in the connection dialog, sidebar, context bar and topic views, and blocks writes at state and UI layers: deleting topics, editing topic configs, adding partitions, deleting records, sending messages, modifying group offsets and deleting groups.
- **Production typed confirmation**: high-risk operations on `prod` connections require typing the topic name or group ID in the confirmation dialog.
- **Topic operations**: added an Add partitions dialog (new total must exceed the current count, submitted via `CreatePartitions` and refreshing watermarks) and Delete records dialog (delete records before an offset for selected or all partitions, advancing Log Start Offset, clamping above Log End, per-partition feedback). Both join the read-only and production confirmation guards.
- **Clone and resend / oversized details**: message detail adds Clone to composer and Resend to original partition, prefilling Key, Headers, Value, encoding and target partition and switching to the send tab; cloning is local and works read-only. Encoding fidelity maps Text / pretty JSON / Hex / Base64 / XML text fallback, using Hex for non-UTF-8 binary payloads. Detail bodies above 64 KiB collapse to a 16 KiB UTF-8-safe preview with Expand / Collapse and Save as… actions, resetting when selection changes.
- **Delete consumer group**: only inactive, empty groups can be deleted (members or non-Empty state are blocked with a hint); confirmation is required and `prod` requires typing the group ID. Baselines and details are cleaned and the list refreshed.
- **Lag snapshots per group**: the partition lag table adds Save lag snapshot / Clear snapshot storing per-group baselines, a `Lag Δ` column showing changes with semantic colors and "New" for new partitions, plus baseline time, baseline total lag, current total lag and total Δ, with an explanatory hint. View snapshots… opens a comparison dialog (baseline lag, current lag, Δ, status such as new / disappeared / increased / decreased / unchanged), supports Export snapshot JSON and Clear snapshot; disconnect clears all snapshots.
- **App lock and auto-lock**: a new App lock settings category sets / changes / clears a password (at least 4 characters; changing / clearing verifies the current one). Passwords are stored only as a random-salt PBKDF2-HMAC-SHA256 (100000 iterations) hash in 0600 `credentials.json`. Manual locking (title bar / status bar button / settings) closes settings, disconnects everything, clears tabs, runtime data and snapshots, and replaces the workspace with the lock screen. Auto-lock can be 1 / 5 / 15 / 30 / 60 minutes or off (default off, requires a password) and resets on pointer or key activity. Enter unlocks on success; errors keep the lock screen with a hint; the lock entry is hidden without a password and the locked screen keeps a draggable top strip.
- **Layout fixes and polish**: topic partition table fills remaining height and scrolls all partitions (fixing ~21-row clip on 50-partition topics); topic config list scrolls above the status bar; message list / detail columns no longer overflow or slide under the status bar; the status bar shows connection name / state, load hints, tab context, topic count, auto-lock state, Lock button and debug marker; the resource monitoring card is hidden until a Prometheus source is configured, leaving a lightweight "Configure metrics source" link.
- **i18n and tests**: added Chinese / English strings and `kafka/` integration tests (kfake add partitions, delete records, delete group, read-only guards, snapshot deltas), `storage/` app lock hash tests, `state/` permission / lock tests and `ui.NewTester` interaction tests covering badges, read-only disabling, typed production confirmation, cloning, oversized details, lag snapshot dialog / export, group deletion, scrolling, hidden resource card and app lock / unlock / auto-lock.

#### Title bar rework, settings center and multi-connection isolation
- **New features**: hidden native title bar replaced by a custom-drawn one with no brand text and settings / sidebar toggle icon buttons at the left (flipped when the sidebar is on the right). The sidebar uses compact single-row connection nodes with inline connect / reconnect / disconnect and `⋯` menu, overall collapse, search by name / address / `client.id` and expand-all / collapse-all; version and backup / restore entries move into settings. Settings use vertical category cards and add Display & layout (font size, zoom, opacity, sidebar left / right) plus message time display, hide internal topics, default partitions / replicas, lag highlight threshold, auto-connect, auto-backup, version and online updates. Text in message details, names, config values, hints and main table rows can be selected and copied. Each connection gets its own background context / cancel, metrics HTTP transport and runtime data so switching or disconnecting one does not affect others; new / copied / imported connections get distinct random `client.id` values.
- **Compatibility and stability**: added Kafka 0.10.0 / 0.10.1 / 0.10.2 cluster versions, compatible `ListOffsets` v0 watermark parsing and lag recalculation, and friendly "broker is too old" messages; unsupported `DescribeLogDirs` shows an info hint rather than raw shard errors; new connections default chroot to `/` and edit-save feedback / persistence is fixed.
- **Fixes**: decoupled background fetching from UI refresh with coalesced updates; live consumption reuses the row-count limit as its bounded window and follows the latest messages; split total received from kept rows to fix high-throughput freezes and stale lists; fixed Kafka 0.10.x `ListOffsets` v0 zero Log End / lag values; upgraded `mygo` to `v1.0.0-beta.14` for GDI first-frame warnings and built with the GUI subsystem to avoid a console window.
- **Performance and memory**: added a 48 MiB raw payload budget per preview beside the 100000 row cap (`Latest` keeps newest, other starts keep earliest, always at least one record); live consumption uses an in-place bounded window (count + 48 MiB) reusing capacity and clearing discarded slots; franz-go fetch defaults become 8 MiB per request, 2 concurrent fetches and 64 MiB decompression cap (overridable via `fetch.*` extended properties); `debug.FreeOSMemory` runs after releasing at least 8 MiB when idle for 3 seconds; startup defaults `GOGC=50` and a 512 MiB soft memory limit when unset; export streams chunks (`ExportMessagesTo`), filters reuse scan buffers and progress updates are coalesced per frame.

### 中文

### 新增与改进

#### 删除操作强制人工确认
- **删除 Topic / 消费组统一输入「确认」**：无论连接环境是 dev / test / staging 还是 prod，删除 Topic 与删除消费组都会弹出确认对话框并要求手动输入「确认」；输入框为空或内容不匹配时「确认删除」按钮保持禁用，输入完全匹配后才能执行删除。`prod` 连接下的其它高危操作（修改配置、增加分区、删除记录、修改消费组 Offset、修改 ACL）仍保留输入资源名确认。
- **测试**：新增 `ui/delete_confirm_test.go` 覆盖 dev / test / staging / prod 四种环境下删除 Topic 与消费组均需输入「确认」（空输入、错误输入不关闭，输入「确认」后才关闭对话框）；同步更新原有生产确认与端到端删除测试。

#### 侧边栏分组与文件夹
- **连接文件夹**：侧边栏顶部新增「新建文件夹」，支持创建、重命名、删除文件夹（右键文件夹菜单），并可通过连接右键菜单、`⋯` 菜单「移动到文件夹：<名称> / 移出文件夹」或新建 / 编辑连接弹窗的「分组（可选）」把连接归入对应分组；文件夹可折叠并显示连接数量，删除文件夹只把连接移回顶层、不会删除连接配置。文件夹列表与连接归属分别持久化到 `preferences.json` 与 `connections.json`（`folder` 字段）。
- **新建 / 编辑连接时选择分组**：「基础信息」新增「分组（可选）」，默认留空（显示在顶层）；可直接输入新分组名，或点击「已有分组」中的按钮选择已有分组；保存时自动创建不存在的分组（重名不区分大小写时复用已有分组，超过 40 个字符时报错并保持弹窗打开），编辑连接时预填当前分组。
- **空白区新建与拖拽归组**：在侧边栏连接树空白区域右键点击（macOS 触控板双指按压）可在点击位置弹出「新建连接 / 新建文件夹」菜单，左键点击空白区域不再触发；按住连接行拖到文件夹行或文件夹内连接树即可移入该文件夹（悬停时文件夹高亮描边），拖到空白区域则移出文件夹回到顶层。右键菜单与 `⋯` 菜单的移动入口继续保留。
- **连接行精简与双击连接**：连接行移除行内「连接 / 重连 / 断开」按钮，只保留展开箭头、状态点、连接名称、环境色点 / 环境徽标、只读徽标与 `⋯` 菜单，减少视觉占用；连接 / 重新连接 / 断开连接统一放入右侧 `⋯` 菜单与右键菜单（按连接实时状态显示，连接中显示「正在连接…」），断开状态下双击连接行即可直接连接，左键单击仍用于展开 / 收起。
- **侧边栏搜索优化**：连接、Topics、消费组搜索框统一使用带放大镜图标与一键清除按钮（`×`）的搜索框；输入连接关键字时自动展开包含匹配连接的折叠文件夹并隐藏无匹配文件夹，Topics / 消费组过滤关键字生效时对应分组保持展开，无匹配时继续显示提示。
- **独立分组**：连接树下把「集群（集群概览）」「ksqlDB（对象浏览）」「ACL（ACL 权限）」拆分为各自可折叠的独立分组，Topics 与消费组保持原有折叠与搜索；分组折叠状态按连接独立保存。
- **对齐与降噪**：Topics / 消费组搜索框与列表名称左对齐；Topic 行不再内联「N 分区」文字（保留在悬浮提示与右键复制菜单），消费组右侧 Lag 数字徽标增加内边距与右留白，避免贴边。

#### Topic 与消费组可视化
- **Topic 分区分布可视化**：Topic 分区页顶部新增只读可视化卡片——一行 4 个 KPI（估算总量及较上次刷新增量、0–100 均衡度、ISR 健康分区数、水位跨度）与一句话诊断（无 Leader / 离线副本 / ISR 不足 / 倾斜 / 消息量过少 / 均衡）；Broker × Partition 矩阵按 Broker 分行、分区分列绘制色块区分 Leader / ISR 副本 / 落后副本 / 缺失，悬停显示角色详情，点击色块跳转到「浏览消息」并预选对应分区；分区消息量水平条形图展示各分区占比并克制高亮显著高于平均线的分区，点击条形同样联动跳转；吞吐迷你曲线仅在刷新消息 / 实时消费时追加采样，采样点少于 2 个时显示单行采样提示而不渲染空白图框。
- **消费组可视化**：消费组详情页顶部新增可折叠可视化区——状态胶囊（Stable / Rebalancing / Empty）、总积压 Lag（超阈值高亮）、已提交 / Log End 进度条、成员覆盖率、`Lag Δ`（复用 Lag 基线快照，无快照显示 `—`）与一句话诊断；分区 Lag 排行按积压降序展示 Top 3（其余可展开 / 收起），标注绑定的 Client ID 或「未分配」，点击排行条定位并高亮下方积压表对应分区；成员分配泳道用紧凑分区胶囊展示每个成员的分区分配，空转成员标记「未分配」。
- **有界采样与隔离**：`state/viz_state.go` 按「连接 ID + 作用域」维护固定容量（90 点）环形缓冲，Topic 吞吐与消费组 Lag/TPS 采样均不会无界增长；切走标签、停止实时消费、切换消费组或断开 / 删除连接时自动暂停并清理对应缓冲；新增中英文词条，全部颜色取自主题语义 Token，适配浅色 / 深色与自定义主题。
- **测试**：新增 `kafka/viz_metrics_test.go`（空 Topic、均匀 / 倾斜、ISR 缺失、无 Leader、空消费组、Lag 排序与快照 Δ）、`state/viz_state_test.go`（环形缓冲定长覆盖、多连接隔离、断开清理、标签切换与停止消费暂停采样）、`ui/viz_test.go`（空采样单行空态且不预留图框、KPI 文本不重叠、点击矩阵 / 条形联动预选分区、消费组概览 / 排行展开 / 泳道 / 折叠 / 定位积压表、浅色与深色主题渲染）。
- **布局与防挤压收口**：全部可视化卡片、诊断块、泳道与表格显式撑满工作区宽度并统一卡片间距与内边距，消除右侧大片留白；Topic 可视化改为「KPI 顶栏（均分整行）→ 2 列等高网格（Broker 矩阵 / 倾斜摘要，含诊断、最高分区 / 平均占比 / 倾斜分区与吞吐曲线）→ 满幅分区条形图（轨道随宽度伸缩、填充按占比百分比绘制）」，倾斜诊断表首列设置 `MinWidth` 避免表头截断为 `Partiti...`，表格高度按表头 + 行数 + 内边距计算确保底部行不被裁剪（成员表同步修复）；消费组可视化将「成员分配泳道」纳入与 Lag 排行并排的等高 2 列网格占满右半区，消除窄列孤岛感；「Lag / TPS 心跳」标题区改为左右分栏（左侧标题 / 趋势胶囊 / 窗口说明，右侧 TPS / Lag Δ / 当前 Lag 指标，显式间距不重叠），采样不足时单行空态居中且不叠字，趋势图改为自适应等宽分栏；侧边栏消费组行 sparkline 增加水平内边距与 Lag 数字拉开间距。
- **测试**：`ui/viz_test.go` 新增布局回归断言——Topic KPI 顶栏撑满、Broker 矩阵 / 倾斜摘要等宽等高且与满幅条形面板同边、条形行撑满、倾斜诊断表首列最小宽度与末行不裁剪、消费组排行 / 泳道等高 2 列网格、心跳左右分栏不重叠与趋势图等宽分栏、采样空态单行居中、侧栏 sparkline 与 Lag 数字间距。

#### 消费组 Lag 快照持久化与追平估算
- **持久化保存**：每次「保存 Lag 快照」都会追加一条历史并写入 `0600` 的 `lag_snapshots.json`，关闭应用后不清空，重新加载消费组列表 / 详情时自动恢复；删除消费组或删除连接会同步清理对应快照。
- **保留份数**：设置 → 消费者新增「Lag 快照保留份数」（默认 5，可选 1 / 3 / 5 / 10 / 20，可配置范围 1–50），超出份数时自动丢弃最旧快照；保存设置时立即裁剪已有历史。
- **写入 / 消费速率与追平估算**：快照对话框基于保存的多份快照计算统计区间、写入速率（Log End 增长）、消费速率（已提交位点增长）、净追赶速率与预计追平时间（已无积压 / 无法追平 / 具体时长），并展示最近 6 条快照历史；不足 2 份时提示继续采样。

#### 设置分类重排
- 设置左侧分类调整为「通用 / 消息浏览 / 消费者 / Topics / 可视化 / 应用锁 / 日志 / 备份与恢复 / 关于」：通用包含外观、显示与布局、侧边栏、启动行为；消费者包含 Lag 高亮阈值、心跳窗口、快照保留份数；Topics 包含创建 Topic 默认值；可视化包含监控指标源；关于包含当前版本、配置目录、在线更新。
- 同步补齐全部新增文案的中英文词条。

#### 渲染与布局修复
- **状态栏固定与锁入口**：底部状态栏（含右下角一键「锁定」按钮）从工作区移出并固定在窗口最底部，切换任意标签 / 页面位置不变；所有模态弹窗（设置、连接编辑、文件夹、备份恢复、快照、确认对话框等）改为在遮罩之上保留状态栏并预留底部空间，弹窗打开时「锁定」按钮仍然可见可点击，不会再被弹窗盖住。
- **设置内容可滚动**：修复设置弹窗内容区被垂直居中并裁剪、下方设置项被底部按钮盖住且无法滚动的问题；内容区现在从顶部开始排列，拥有明确高度并可滚动到底部项（如「启动行为」「侧边栏隐藏内部 Topic」），底部按钮与状态栏不再遮挡设置项。
- **清除应用锁确认对话框**：设置 → 应用锁的「清除应用锁密码」不再复用修改密码的「当前密码」输入框，点击后弹出独立确认对话框，要求输入当前应用锁密码（支持 Enter 提交）：留空或密码错误时在对话框内提示且不关闭，取消不会清除密码；确认成功后关闭对话框并清除密码、关闭自动锁定、重置设置表单中的密码草稿。
- **KPI 区换行**：消费组概览统计块设置最小列宽（96）与 `NoShrink`，标签与数值均禁止折行，避免标签折行压住数字。
- **心跳空态**：Lag / TPS 心跳采样少于 2 个时整块替换为单行空态提示（已记录样本数与窗口说明），不再绘制两个空白图框；样本充足后恢复趋势标题、统计与两张迷你折线图。
- **标签页去重**：集群概览、消费组、ksqlDB、ACL 标签改为按「连接 ID + 标签类型」单例去重，重复打开只聚焦已有标签，并折叠历史遗留的同名同集群重复标签。
- **表格与工具栏**：数值列（Partition、Current Offset、Log End Offset、Lag、Lag Δ）统一等宽字体、右对齐并禁止折行，「未提交」改为弱化斜体灰字；「保存 Lag 快照 / 查看快照… / 清除快照 / 导出 JSON / 导出 CSV」统一按钮高度与间距。
- **卡片密度合并**：消费组摘要与心跳合并为一张「概览与趋势」卡片；无活跃成员时成员区折叠为单行提示，把高度还给分区积压表格。

#### 测试
- 新增 `kafka/snapshots_test.go`（写入 / 消费速率、净追赶、ETA、快照不足 2 份、总量回退计算）、`storage/snapshots_test.go`（`lag_snapshots.json` 往返 / 0600 权限 / 损坏容错）、`state/v016_test.go`（快照持久化 / 裁剪 / 重载恢复 / 删除清理、文件夹 CRUD 与归组、标签单例去重）、`ui/v016_test.go`（设置新分类与快照保留份数、侧边栏文件夹与独立分组、快照速率对话框、时长格式化）。
- `ui/ui_test.go` 新增回归断言：同名同集群标签不重复（含标签栏关闭控件计数）、心跳空采样不渲染空白双框且成员空态折叠为单行。
- 新增 `ui/v016_fixes_test.go`：底部状态栏「锁定」在标签切换、设置弹窗与文件夹弹窗（`DialogFor` 路径）下位置固定且可点击进入锁屏；设置弹窗内容从顶部开始并可滚动到底部项且不被底部按钮 / 状态栏遮挡；侧边栏空白左键不弹菜单而右键弹出新建连接 / 新建文件夹菜单，拖拽连接移入文件夹与拖出到空白区域。
- 新增 `ui/v016_search_folder_test.go`：折叠文件夹内匹配连接在搜索时自动展开显示、点击搜索框清除按钮恢复折叠状态；连接弹窗输入新分组名保存时自动创建文件夹、选择已有分组不重复创建、留空保持在顶层、超长分组名校验失败保持弹窗打开。
- 更新端到端与交互测试：侧边栏连接改由双击连接行连接，断开 / 重连通过 `⋯` 菜单完成，并断言行内不再出现「重连 / 断开」按钮。
- 新增 `ui/viz_test.go` 覆盖 Topic / 消费组可视化：空采样单行空态且不预留图框、KPI 标签无重叠、点击矩阵与分区条形联动「浏览消息」并预选分区、消费组 KPI / Lag 排行展开收起 / 成员泳道 / 折叠 / 排行点击定位积压表、Lag Δ 无快照显示 `—`、浅色与深色主题渲染。

### 低内存扫描、Auto 解码与心跳图

##### 新增与改进

##### 统一消息拉取 / 扫描（上限 100,000 条）与内存优化
- **上限统一收敛**：消息浏览与扫描的硬上限统一为 **100,000 条**（原 10,000,000 条），单次拉取 / 扫描最多检查并返回 100000 条；条数预设调整为 `100 / 500 / 1000 / 5000 / 20000 / 100000`（消息浏览工具栏与设置 → 消息浏览均提供）。旧版 `preferences.json` 或导入 / 恢复的备份中大于 100000 的默认条数在加载时静默 clamp 至 100000，不报错。
- **单一扫描路径**：移除「预览 / 超大规模流式扫描」双路径切换与 200 MiB 堆预算检查（`runtime.ReadMemStats` 轮询），统一为 `kafka.FetchMessagesDetailed` 单一路径：最多检查 100000 条记录，保留结果复用 48 MiB 原始载荷字节预算与有界窗口语义；`Latest` 在预算内保留最新记录，其他起始位置保留最早记录并在下一条超出预算时停止，单条超大记录仍单独保留。结果摘要同时标出是否达到扫描上限、是否因 48 MiB 载荷预算截断或已手动停止。
- **扫描进度与过滤命中**：拉取期间实时展示已扫描、匹配、保留条数与读取字节数，支持「停止扫描」取消并保留已扫描到的部分结果；关键字 / 正则过滤在扫描时同步匹配并统计命中，匹配在协议层直接基于 Key / Value / Headers 原始字节完成，不为未命中记录复制载荷、不逐条智能解码。
- **流式导出**：新增 `kafka.ExportMessagesTo` 逐条分块写出 JSON / CSV，导出不再在内存中拼接整份文档或持有第二份记录切片；仅实时消费运行中才复制切片，稳定预览结果直接流式写出。消息详情解码（含 Auto 多层解码）改为按选中消息与解码方式懒生成并 memo 化，列表模型只保留轻量预览元数据。
- **内存归还校准**：`debug.FreeOSMemory` 仅在释放载荷达到 8 MiB 阈值（大拉取 / 大扫描 / 大导出 / 大实时窗口关闭）且无进行中的抓取、导出等重任务时延迟 3 秒触发；小拉取与普通关闭标签不再触发 stop-the-world 回收。断开连接、关闭标签、停止实时消费、应用锁均释放抓取缓冲、采样环形缓冲与挂起回调引用。
- **测试与基准**：更新并新增边界测试覆盖 100000 上限校验、旧配置 / 备份 clamp、48 MiB 字节预算截断（小预算等价验证）、取消 / 停止后标志复位与无 goroutine / 缓冲泄漏；新增 `state` 过滤与消息窗口基准、`kafka` 流式导出分配基准与分块写出断言。

##### 智能消息解码（Auto）
- **无 Schema 自动识别**：新增 `Auto` 解码模式（`kafka/decode_auto.go`），自动识别并格式化 JSON、XML、Protobuf 线格式、MsgPack、Avro 容器文件（OCF），以及 Base64、Gzip、Zlib、Bzip2 等编码 / 压缩字节流（支持多层嵌套，如 Base64(Gzip(JSON))）；无法识别时回退十六进制预览。
- **全局接入**：设置中默认解码方式新增 `Auto（智能识别）`，消息详情解码栏新增 `Auto` 分段；消息详情按需对选中消息执行解码并缓存结果。

##### 应用锁入口调整
- 移除标题栏锁定图标，应用锁统一收至底部状态栏最右下角：带锁图标的「锁定」按钮（设置应用锁后显示），点击即可一键锁定并断开全部连接、清空运行时与快照。

##### 多国时区设置
- 设置 → 消息浏览新增「时区」选择：跟随系统（本地时区）、UTC 以及亚洲、欧洲、非洲、美洲、大洋洲 30 余个国家 / 地区时区；「本地时间」模式按所选时区格式化消息时间，UTC 与原始时间戳模式不受影响，保存后立即生效并在启动时恢复。

##### 零配置可视化监控
- **Lag / TPS 心跳图**：客户端在本地内存缓存最近 5 / 10 / 30 分钟（设置 → 集群监控「Lag 心跳窗口」可切换）的消费组 Lag 与已提交位点采样；每次刷新消费组列表或详情记录一次采样，消费组详情顶部展示「积压趋势（Lag）」与「消费速率（TPS）」两张迷你折线图，并给出趋势判断：正在追赶 / 正在变慢 / 疑似卡死 / 稳定 / 采样中；侧边栏消费组行同步展示迷你 sparkline。无需 Prometheus 或 Grafana，断开连接会清空采样缓存。
- **分区倾斜一键诊断**：Topic 分区页新增「倾斜诊断」，统计各分区消息条数占比与磁盘大小占比（结合 `DescribeLogDirs`）；当分区占比超过平均 2 倍时以颜色预警（预警 / 严重），并提示可能原因（Key 分布问题 / 大消息或压缩差异 / 混合原因），展示逐分区条数、大小、占比与状态。

##### 侧边栏优化与多环境视觉隔离
- **侧边栏树形优化**：去除「连接后加载 Topics 与消费组」「连接后自动加载消费组」占位文字；展开 / 收起箭头替换为清晰的 SVG 图标并固定尺寸对齐；Topic 与消费组行统一缩进，新增「ACL 权限」入口行，连接行显示环境色点。
- **顶部警戒边框**：连接新增 `env_color`（`red` / `orange` / `yellow` / `green` / `blue` / `purple` / `gray` 或跟随环境默认）；连接弹窗新增「顶部警戒边框颜色」，工作区顶部显示 4px 警戒边框（生产默认红色、预发橙色、测试绿色、开发无边框），侧栏连接节点同步显示色点，多窗口切换时避免误操作生产数据。

##### ACL 权限可视化管理
- **权限矩阵**：侧边栏新增「ACL 权限」标签页，通过 `DescribeACLs` 拉取规则并按 `Principal / Host / 资源类型 / 资源名称 / 匹配模式` 聚合为矩阵，列对应 9 个 Kafka Operation（read / write / describe / create / delete / alter / describe_configs / alter_configs / all），以 ✓ / ✗ / · 展示允许 / 拒绝 / 未设置；支持模糊过滤。
- **一键读写授权 / 撤销**：表单填写 Principal（自动补全 `User:`）、Host（留空按 `*`）、资源类型（Topic / Group / Cluster）、资源名称与匹配模式（Literal / Prefixed），一键授予或撤销 `read / write / describe` 权限；矩阵行末也提供「撤销读写」。
- **安全守卫**：新增 `modify_acl` 写操作，接入只读模式拦截与 `prod` 连接输入资源名二次确认；提交后自动刷新矩阵并给出 Toast 反馈。

##### 国际化与测试
- 补充 v0.1.5 全部新增界面与提示的中英文词条（含 35 个时区标签）。
- 新增 `kafka/` 测试：智能解码（JSON / XML / Protobuf / MsgPack / Avro / Base64 与压缩链 / Hex 回退）、流式扫描（上限 / 保留 / 匹配 / 进度 / 取消 / 内存预算）、分区倾斜诊断、ACL 规范化 / 矩阵 / kfake 创建查询删除、消费组心跳趋势与 TPS；新增 `ui/` 测试：连接弹窗警戒边框持久化、设置时区 / 心跳窗口 / Auto 解码、ACL 矩阵渲染与校验、流式扫描摘要与倾斜报告、心跳卡片趋势渲染；同步更新应用锁与侧边栏相关测试。

### 环境标识、只读模式与运维操作

##### 新增与改进

##### 连接环境标识与只读模式
- **环境标识**：连接新增 `env` 字段（`dev` / `test` / `staging` / `prod`，默认 `dev`，旧配置与导入文件自动兼容）；连接弹窗可选择环境，侧栏连接节点与顶部上下文条展示克制的环境徽标（开发 / 测试 / 预发 / 生产）。
- **只读模式**：连接新增 `read_only` 字段（默认 `false`）；开启后连接弹窗、侧栏、顶部上下文条与 Topic 视图展示只读锁定态，状态层与 UI 层同时拦截 / 禁用全部写操作：删除 Topic、修改 Topic 配置、增加分区、删除记录、发送消息、修改消费组 Offset 与删除消费组。
- **生产环境二次确认**：`prod` 连接下的高危操作（删除 Topic、修改 Topic 配置、增加分区、删除记录、修改消费组 Offset、删除消费组）需在确认弹窗中输入资源名（Topic 名或消费组 ID）后才能执行。

##### Topic 运维操作
- **增加分区**：分区视图新增「增加分区」对话框，可填写新的分区总数（必须大于当前分区数）；通过 `CreatePartitions` 提交并刷新水位。
- **删除记录**：分区视图新增「删除记录…」对话框，可按分区或全部分区删除指定 Offset 之前的记录（推进 Log Start Offset）；位点超过 Log End 时按 Log End 处理，并逐分区反馈结果。
- 上述操作与原有删除 Topic、配置修改、发送消息、Offset 修改统一接入只读与生产二次确认守卫。

##### 消息详情克隆与超大详情
- **克隆到发送区 / 重发到原分区**：消息详情检查器新增两个操作，自动带入 `Key`、`Headers`、`Value`、对应编码方式与目标分区（自动或固定原分区），切换到「发送消息」子标签并给出 Toast 反馈；克隆只读写本地状态，只读模式下仍可使用。
- **编码保真**：克隆按当前解码模式映射输入编码（Text / JSON 美化 / Hex / Base64 / XML 回退文本），非 UTF-8 二进制载荷自动回退 Hex，避免往返损坏。
- **超大详情折叠与另存为**：单条详情正文超过 64 KiB 时默认折叠为 16 KiB 预览（UTF-8 安全截断），支持「展开全文 / 折叠全文」切换与「另存为…」将完整内容保存到文件；切换选中消息时自动恢复折叠状态。

##### 消费组删除与 Lag 快照对比
- **删除消费组**：仅允许删除非活跃的空消费组（存在成员或处于非 `Empty` 状态时拦截并提示），需二次确认；`prod` 连接需输入消费组 ID；删除成功后清理对应 Lag 基线与详情并刷新列表。
- **Lag 快照按组保存与对比**：消费组积压表新增「保存 Lag 快照 / 清除快照」，按消费组分别保存当前分区积压作为基线；表格新增 `Lag Δ` 列逐分区展示与基线的差值（积压增长 / 下降使用语义色，新分区标记「新增」），并展示基线保存时间、基线总 Lag、当前总 Lag 与总 Lag Δ；保存后基线条下方给出「Lag Δ 含义与查看快照入口」说明。
- **查看快照对话框**：积压表工具栏新增「查看快照…」（组无基线时禁用），打开「Lag 快照对比」对话框查看逐分区基线 Lag、当前 Lag、Lag Δ 与状态（新增分区 / 分区已消失 / 积压增加 / 积压减少 / 持平），展示基线总 Lag、当前总 Lag 与总 Lag Δ；支持「导出快照 JSON」与「清除快照」。断开连接会清空全部快照。

##### 应用锁与自动锁定
- **应用锁密码**：设置新增「应用锁」分类，可设置 / 修改 / 清除应用锁密码（至少 4 个字符；修改与清除需验证当前密码）。密码仅以随机盐 + PBKDF2-HMAC-SHA256（100000 次迭代）哈希保存在 `0600` 的 `credentials.json`，不保存明文；修改密码会重新生成盐值。
- **手动锁定**：标题栏锁定图标、状态栏「锁定」按钮与设置中的「立即锁定」可随时锁定应用。锁定后立即关闭设置弹窗、断开全部连接（含连接中的会话）、清空所有标签页 / 运行时数据 / 消费组 Lag 快照，并以锁屏界面替换整个工作区（不渲染侧栏、工作区与对话框），仅保留密码输入与解锁按钮。
- **无操作自动锁定**：可在设置中选择 1 / 5 / 15 / 30 / 60 分钟或关闭（默认关闭，需先设置密码）；指针移动或按键会重置计时。超时后自动锁定并断开所有连接。
- **解锁**：输入正确密码或按 Enter 解锁并恢复工作区；密码错误时保持锁定并提示「密码错误，请重试」；未设置密码时不会展示锁定入口。锁屏顶部保留可拖动窗口条以移动无边框窗口。

##### 布局修复与体验优化
- **分区表完整滚动**：修复 Topic 分区页在分区较多（如 `__consumer_offsets` 的 50 个分区）时只显示约 21 行且无法滚动的问题，分区表现在占满剩余高度并可滚动查看全部分区。
- **配置页底部遮挡修复**：修复 Topic 配置页最后一条配置被底部状态栏遮挡的问题，配置列表占满剩余高度并独立滚动。
- **消息浏览布局修复**：修复消息列表与详情分栏在部分窗口尺寸下详情面板溢出窗口、控件被状态栏遮挡的问题。
- **状态栏信息丰富**：状态栏左侧展示连接名与状态、Topics 加载提示；右侧展示当前标签上下文（`Topic <名称> · N 分区` / 消费组名 / 集群概览 / ksqlDB）、Topics 数量、自动锁定状态（已关闭或 N 分钟）与「锁定」按钮、调试日志标记。
- **未配置资源监控时隐藏卡片**：集群概览仅在配置 Prometheus 指标源并加载健康数据后展示资源监控卡片；未配置时不再占用页面空间，仅在集群健康卡片头部保留「配置指标源」轻量入口。

##### 国际化与测试
- 新增环境徽标、只读模式、生产确认、增加分区、删除记录、克隆 / 重发、折叠 / 另存为、消费组删除、Lag 快照对话框与导出、应用锁 / 锁屏、状态栏上下文与资源监控提示等中英文词条。
- 补充 `kafka/` 集成测试（`kfake` 覆盖增加分区、删除记录、删除消费组、只读守卫与快照差值）、`storage/` 应用锁哈希 / 校验 / 损坏容错测试、`state/` 权限 / 锁定解锁 / 密码管理 / 自动锁定偏好测试、`ui.NewTester` 交互测试（环境与只读徽标、只读禁用、生产二次确认、克隆与超大详情、Lag 快照查看与导出、删除消费组、分区表滚动、配置页底行可见、资源监控隐藏、应用锁设置 / 标题栏与状态栏锁定 / 锁屏解锁 / 无操作自动锁定）。

### 标题栏重构、设置中心与多连接隔离

#### 新增与改进
- **标题栏重构**：隐藏原生标题栏，改为自绘标题栏；去除品牌文字，最左侧保留设置与侧边栏收起 / 展开图标按钮（侧边栏停靠右侧时图标自动翻转）。
- **侧边栏紧凑树与折叠搜索**：连接行压缩为单行树节点，行内显示连接 / 重连 / 断开与 `⋯` 菜单，摘要信息收进悬浮提示；支持整体收起 / 展开、按连接名称 / 地址 / `client.id` 搜索以及「全部展开 / 全部收起」；移除底部版本号与备份 / 恢复入口，统一迁入设置。
- **设置中心**：分类卡片式纵向排列；新增「显示与布局」设置（字体大小、界面缩放、窗口透明度、侧边栏左侧 / 右侧）；补充消息时间显示、隐藏内部 Topic、默认分区 / 副本、Lag 高亮阈值、启动自动连接、自动备份等配置项；设置顶部与在线更新卡片显示当前版本，备份与恢复分类提供备份 / 恢复入口。
- **文本选中复制**：消息详情、Topic / 消费组名称、连接名称、配置值、提示文本与主要表格行支持鼠标拖选复制。
- **多连接运行时隔离**：每个连接拥有独立的后台上下文与取消机制、指标抓取 HTTP 传输与运行时数据，切换 / 断开一个连接不影响其他在线连接；新建 / 复制 / 导入连接自动生成互不相同的随机 `client.id`。

#### 兼容性与稳定性
- **Kafka 0.10.x 兼容**：新增 `0.10.0`、`0.10.1`、`0.10.2` 集群版本选项；对旧版 Broker 的 `ListOffsets` v0 水位做兼容解析与 Lag 重算；对「broker is too old」返回友好提示。
- **旧版集群能力探测**：集群概览识别 `DescribeLogDirs` 版本不支持，仅作信息提示，不再显示原始 shard 错误。
- **连接配置默认值**：新建连接 chroot 默认 `/`；修复编辑连接的保存反馈与持久化问题。

#### 修复
- **实时消费卡死与不刷新**：后台拉取与 UI 刷新解耦并按固定节奏合并刷新；实时消费复用「条数」作为保留窗口并自动跟随最新消息；拆分累计接收数与保留条数，修复高吞吐下界面卡顿与列表不更新。
- **消费组 Lag**：修复 Kafka 0.10.x 上 `ListOffsets` v0 导致 Log End Offset 为 0 / Lag 为 0 的问题，按兼容位点重算每分区与总 Lag。
- **启动弹终端与首帧警告**：升级 `mygo` 到 `v1.0.0-beta.14` 修复 GDI 首帧绘制失败日志；改用 `go tool mygo build` 输出 GUI 子系统程序，打开应用不再弹出终端窗口。

#### 性能与内存优化
- **消息预览字节预算**：单次预览在 100000 条计数上限之外增加 48 MiB 原始载荷字节预算；`Latest` 保留最新记录，其他起始位置保留最早记录并停止拉取，至少保留一条；历史记录中无用的候选不再无限占用内存。
- **实时消费窗口就地更新**：实时消费使用有界消息窗口（计数 + 48 MiB 字节预算），追加复用容量、裁剪只移动起点并清空被丢弃槽位，刷新不再整窗复制；待刷新批次也使用有界窗口，避免大条数下每批复制整个窗口。
- **抓取客户端内存上限**：franz-go 默认单 Broker 50 MiB、并发抓取不限、单批解压上限 1 GiB；现默认每次抓取 8 MiB、最多 2 个并发、解压上限 64 MiB（`fetch.*` 扩展属性可覆盖）。
- **空闲内存归还**：仅在释放载荷 ≥ 8 MiB 且无进行中的重任务时防抖 3 秒执行 `debug.FreeOSMemory`（大拉取 / 大扫描 / 大导出 / 大实时窗口关闭后）；启动默认 `GOGC=50`（未设置 `GOGC` 时）并设置 512 MiB 软内存上限（未设置 `GOMEMLIMIT` 时），兼顾堆占用与回收稳定性。
- **导出与过滤分配**：导出改为流式分块写出（`ExportMessagesTo`），不拼接整份导出字符串、不重复切片；消息详情解码按需懒生成并 memo 化；关键字 / 正则过滤复用扫描缓冲、不按全部消息数预分配结果切片；进度回写按帧合并。

## v0.1.2

### English

#### Connections and authentication
- **Composable discovery**: Broker bootstrap (`bootstrap.servers`) and ZooKeeper discovery can both be enabled. When bootstrap addresses are configured they seed the client and other brokers come from Kafka Metadata, while ZooKeeper results feed discovery info, offline-broker detection and test hints; with only ZooKeeper enabled, named listeners are matched via `listener_security_protocol_map` (`EXTERNAL` first, then other non-`INTERNAL`, finally `INTERNAL`).
- **Kafka cluster version picker**: supports `0.11`, `1.0`, `1.1`, `2.0`–`2.8`, `3.0`–`3.7` (default `3.7`), enforced through `kgo.MaxVersions` and shown in connection info and the connectivity test.
- **Connectivity test**: concurrently probes TCP connectivity of each `bootstrap.servers` or `zk_hosts` endpoint, showing per-address result, latency, failure reason and a reachability summary.
- **SCRAM and JAAS**: adds `SCRAM-SHA-256` / `SCRAM-SHA-512`, paste or import of `jaas.conf` / `sasl.jaas.config` with automatic detection of `PlainLoginModule` / `ScramLoginModule`, mechanism and credentials (including `user_<name>="<pass>"`); `OAuthBearer` and Kerberos (GSSAPI) show clear unsupported hints; `sasl.jaas.config` is isolated in `credentials.json`.
- **Extended property presets**: added a "JAAS config (sasl.jaas.config)" preset template.

#### Multiple connections and sidebar
- **Concurrent connections**: each connection has isolated runtime data (brokers / topics / health snapshots / groups / ksqlDB); every connected profile shows its own data when expanded. Clicking a topic, group or overview of another connection switches to it and opens the tab; disconnecting one connection leaves others online.
- **Connection context menu**: expand / collapse, connect, reconnect, disconnect, edit, copy and delete.
- **Sidebar collapse and search**: Topics and consumer group sections collapse / expand independently (`▾` / `▸`) with "Search topic" and "Search consumer group ID" boxes saved per connection and no-match hints.
- **Compact two-line connection rows**: expand arrow, status dot, name and primary action (connect / `⋯` menu) on the first line; status or access summary on the second; `client.id` and discovery mode live in the tooltip.

#### Cluster overview and health monitoring
- **Cluster health card**: health state (healthy / warning / critical), 0–100 score, brokers online / expected, topic count, partitions with leaders, under-replicated (ISR < replicas), offline partitions, offline replicas, offline brokers and issue details (no-leader partitions, low ISR, offline brokers, unavailable controller, disk / CPU / memory / IO pressure).
- **Resource monitoring card**: CPU (average, cores, load1), memory, disk IO, disk capacity and network rates; supports Prometheus text metrics with `{host}` / `{broker}` placeholders per broker, guides configuration when unset and degrades gracefully on partial failures.
- **Disk and log directories**: `DescribeLogDirs` shows each broker's log directories, size, partition count, volume capacity / free space / usage and cordoned flag.
- **Broker list**: Node ID, Host, Port, Rack, Controller, source (Bootstrap / ZooKeeper), chroot / Listener and effective config preview.

#### Message browsing, sending and detail search
- **Live consumption**: receives new messages from each partition's current Log End Offset without rewinding or committing offsets, can be stopped at any time and keeps filters active.
- **In-detail search**: the detail inspector searches the current detail tab (Key / Headers / Message), highlighting all matches with a distinct current match that scrolls into view; previous / next, Enter for next and `N / M matches` / `No matches` status.
- **JSON Value sending**: the Value encoding adds a `JSON` mode with live validation and one-click 2-space formatting; the protocol layer rejects invalid JSON before sending while header values stay text.
- **Filtered export**: JSON / CSV export switches to Filtered JSON / CSV when filters are active and exports only matching records.

#### Consumer groups and offsets
- **Fuzzy lag filtering**: the partition lag table search matches Topic, partition, Current / Log End Offset, lag, member and error fields case-insensitively with space-separated AND terms; shows a no-match hint and clears on group switch.
- **On-demand offset editing**: the edit icon (`✎`) sits beside the group name; the editor and last result start collapsed and reset on group switch; a refresh-group icon (`↻`) is added.
- **Per-partition offsets**: assign different target offsets per partition with "Set all to Log End" / "Set all to Current" shortcuts; the confirmation dialog lists Current / Log End / lag / target per partition and flags targets above Log End.
- **Lag export**: JSON / CSV including group, state, export time (`exported_at` / `exported_at_ms`), totals and per-partition Current / Log Start / Log End / Lag / member.

#### ksqlDB integration
- **Connection settings**: configure ksqlDB URL, username, password and skip-TLS-verify in the connection dialog or ksqlDB tab; passwords stay in `credentials.json`.
- **Object browser**: browse `Streams / Tables / Queries / Topics`; `DESCRIBE` shows fields, queries and stats for streams / tables; queries show state, type, sinks, schema and SQL; topics open the matching Kafka topic tab.
- **SQL console**: `SELECT / WITH` stream results through `/query` (up to 500 rows with truncation hint, showing `queryId` and received rows, stoppable); `SHOW / DESCRIBE / CREATE / INSERT / DROP / TERMINATE` use `/ksql` with table or command output; a live query log records status and errors.
- **History and logs**: SQL, status, duration, row count, errors and logs persist to `ksqldb_history.json` (up to 100 entries) and can be reloaded or cleared.

#### Backup, restore and security
- **Backup / restore**: saves all connections, SASL passwords, `sasl.jaas.config`, ksqlDB credentials, preferences and update token as JSON via "Back up now" into `backups/` or "Save as JSON…".
- **Post-quantum encrypted backups**: with a key set, uses **ML-KEM-768 + AES-256-GCM** (`SHAKE256` seed → encapsulated shared secret → HKDF-SHA3-256 → AES-256-GCM); the key lives only in `0600` `credentials.json`; without a key backups are plain JSON.
- **Auto backup**: enabled by default every 24 hours, keeping 7 copies (interval 1–720 h and keep 1–100 configurable, rotating old files).
- **Restore behavior**: disconnects everything, closes tabs and clears runtime data before replacing config / credentials / preferences; accepts encrypted and legacy plaintext exports and never auto-connects afterwards.
- **Credential isolation**: SASL passwords, `sasl.jaas.config`, ksqlDB passwords, update token and backup key exist only in `0600` `credentials.json`; `connections.json`, exports and default backups never contain plaintext passwords.

#### Themes
- **Flat theme lineup**: Settings → Appearance → Theme adds five palettes: dark **One Dark Pro Flat** (`#282c34` canvas, `#2c313a` cards, `#61afef` accent) and **One Dark Pro Night Flat** (`#16191d` canvas, `#1e2227` cards); light **One Light Flat** (`#fafafa` canvas, `#383a42` text, `#4078f2` accent), **GitHub Light** (white canvas, `#f6f8fa` sidebar, `#0969da` accent) and **GitHub Light Flat** (white canvas, `#d0d7de` hairlines).
- **Native appearance linkage**: choosing a theme switches title bar, window buttons and native menus to the matching light / dark appearance; keys persist in `preferences.json` (`one-dark-pro-flat`, `one-dark-pro-night-flat`, `one-light-flat`, `github-light`, `github-light-flat`) and restore at startup, unknown values falling back to follow-system.

#### Settings, debugging and online updates
- **Settings dialog**: theme (follow system / light / dark / the five curated themes), language (中文 / English), message browsing defaults (limit, start, filter mode, decode mode, show detail), cluster metrics source, startup behavior, backup & restore, online updates, debug mode and config directory.
- **Full UI language switch**: lightweight `i18n` catalog keyed by Chinese source strings; switching rebuilds the view and translates sidebar, workspace, dialogs, toasts and status text, persisted across restarts.
- **Debug mode**: collects connection, refresh, fetch, live consumption, send, topic config, group, offset and connectivity logs (no passwords or tokens) into `debug.log` with a 1000-line memory buffer and preview / copy / export / clear / open-directory actions.
- **Protocol debugging**: records address resolution, ZooKeeper node registration and resolved addresses, final seed list, raw Metadata brokers, per-dial original address / DNS / rewrite candidates / latency and raw operation errors.
- **Online updates**: checks GitHub Releases (`ahxwd/kafkaduo`) or a custom JSON feed with semantic version comparison, stable / prerelease channels, per-platform asset detection, isolated access token and MyGo signed in-app self-update when configured.

#### Changes and optimizations
- Auto update check at startup is off by default (`auto_check_updates`), opt-in in Settings → Online updates; `auto_connect` is also off by default so first launch connects nothing.
- First launch opens an empty workspace guiding connection creation.
- Connection dialog ignores backdrop clicks and Esc, keeping the dialog, draft and focus; only Cancel / Save / Save and reconnect close it.
- Adaptive layout: group detail fills the workspace, the member table sizes to rows and the partition lag table stretches to fill the window on resize / maximize; expanding the offset editor switches to a scrollable layout. Topic send composer fills the workspace with a growing Value editor.
- Full table columns: wider partition lag columns (Partition / Current Offset / Log End Offset / Lag / member) with tooltips for long topics and members; consistent column widths with the member table.
- Removed duplicated entries: the group filter and list in the group detail are removed (search lives in the sidebar); the group field in the connection dialog and overview is hidden while old configs remain.
- Copy unification: "Reset consumer group offset" becomes "Modify consumer group offset" across buttons, dialogs and results; topic message totals use exact thousands separators.
- UI and icons: unified spacing, radii, borders and semantic color tokens; sidebar icons use 28×28 hit areas with 16px glyphs; refresh brokers no longer re-triggers health collection; filters use zero-allocation `ContainsFold` and reused regex buffers (~8.7× faster keyword filter benchmark on 5000 messages); sidebar topic filtering is memoized.
- Filtered export: export buttons switch to filtered variants with `filtered-messages` filenames when filters are active.

#### Fixes
- **Multi-connection isolation**: fixed missing topics / groups on some expanded connected profiles; disconnecting resets only that connection's runtime data.
- **Reconnect focus**: fixed focus jumping back to the first connection when reconnecting the second; the tree and action buttons stay mounted (buttons disabled) while reconnecting.
- **Disconnected state**: disconnecting closes that connection's tabs, clears topics / groups / health snapshots and collapses its sidebar tree; opening tabs or refreshing is blocked while disconnected and resumes after reconnect.
- **Connection operations**: edit / copy / delete are only enabled while disconnected; menu items are disabled and blocked at state level when connected or connecting, including delete confirmation.
- **Named ZooKeeper listeners**: fixed fallback to internal `host:port` for `EXTERNAL://...:9093` / `INTERNAL://...:9092` listeners (clients rewrote them to `127.0.0.1`, occasionally dialing local 9092 and timing out group / message fetches).
- **Loopback addresses and timeouts**: fixed Kubernetes port-map / Docker / NAT clusters where broker metadata or hostname resolution returns loopback addresses, causing operations to dial `127.0.0.1:9092`; candidates are tried as same-port remote seed host → direct / remote literal IP → other hostnames while keeping the broker port, then the original address; loopback addresses are removed from the seed list for plaintext and SASL_SSL/TLS.
- **Nested error hints**: fixed friendly errors wrapping other friendly errors (e.g. nested connection-refused text).
- **Partition lag filter**: fixed matching only Topic and not lowercasing input (uppercase queries had no effect) by fuzzy matching all fields case-insensitively with multi-term AND.
- **Detail search and JSON validation**: invalid JSON is now rejected before sending and detail search recomputes matches when the tab or decode mode changes.

#### Tests
- Added `storage/backup_test.go`: plaintext / post-quantum backup round-trips, ciphertext without plaintext key, wrong-key and tamper detection, no salt / nonce reuse, rotation retention, credential isolation and legacy export compatibility.
- Added `kafka/ksqldb_test.go`: URL validation, `/info` / `/healthcheck` / Basic Auth, object listing and `DESCRIBE`, `/ksql` tables and commands, SQL errors, `/query` NDJSON streaming and cancellation, schema parsing and identifier quoting.
- Added `kafka/connectivity_test.go`, `kafka/loopback_test.go`, `kafka/groups_export_test.go`, `kafka/topic_configs_integration_test.go`: connectivity probing, loopback rewriting and candidate order, lag export, topic config updates.
- Added `state/backup_test.go`, `state/multi_conn_test.go`, `state/filter_bench_test.go`: backup and restore, multi-connection runtime isolation, filter benchmarks.
- Added `ui/themes_test.go`: theme keys / labels / native light-dark mapping, token completeness for all five palettes, and pixel sampling verifying theme switching in settings, saving and restore on restart.
- Added UI black-box and end-to-end tests: backup / restore dialogs, language switching, connection dialog staying open, dual discovery and Kafka version persistence, lag fuzzy filter and column widths, adaptive layouts, sidebar collapse, refresh button, detail search highlighting, JSON Value sending and formatting, ksqlDB browsing / console / history, multi-connection sidebar switching and reconnect focus, connectivity test.
- Full `go test ./...`, `go test -race`, `go vet ./...` and `go tool mygo vet .` pass; Windows amd64 builds and packages and macOS 15.3 app launch verified.

### 中文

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

### English

First usable release, built on Go + MyGo Native UI v1.0.0-beta.13 with native GPU rendering and no WebView, supporting macOS / Windows / Linux.

#### Connections and access
- Broker bootstrap and ZooKeeper `host:port + chroot` discovery with automatic chroot normalization and listener matching by security protocol.
- `PLAINTEXT`, `SASL_PLAINTEXT (PLAIN)` and `SASL_SSL (PLAIN)` security modes.
- Explicit `client.id` and ordered `ExtraProperties`: enable / disable, reorder, presets, bulk JSON editing and effective config preview.
- Step-by-step connection test, reconnect, disconnect, save and reconnect, and cleanup of config plus isolated passwords when deleting connections.

#### Broker / Topic
- Left tree per connection: cluster overview, Topics and consumer groups.
- Topic partition table: leader, replicas, ISR, ISR health, start / end offsets and message counts.
- Topic configs: fetch, search, inline edit, reset to default, change diff confirmation and incremental updates.
- Create / delete topics.

#### Messages
- Read-only fetch without joining a group or committing offsets: Latest / Earliest / specific Offset / specific Timestamp.
- Live consumption from the current point without rewinding, with live filters.
- Up to 100000 preview records per fetch; partition selection and keyword / regex filters over Key / Value / Headers with one-click export of filtered results.
- Show / hide the message detail panel; tabs for Key / Headers / Message, with Text / JSON / Hex / Base64 / XML decoding on Message.
- Single and batch sending with Text / Hex / Base64 encoding, headers and `{i}` placeholders.
- JSON / CSV export containing decoded values and raw bytes.

#### Consumer groups
- Group list with Group ID and State filters.
- Member client ID, host and assigned partitions, plus per-partition Current Offset / Log End Offset / Lag.
- Offset modification: Earliest / Latest / specific Offset / specific Timestamp / per-partition offsets; the confirmation dialog lists affected partitions and targets, and partition lag exports to JSON / CSV.

#### Quality and packaging
- Go unit tests, kfake protocol integration tests, headless MyGo UI tests and end-to-end tests.
- `scripts/build-all.sh` builds macOS `.app` / `.dmg`, Windows `.exe` and Linux binaries / `.deb` / `.rpm` / `.tar.gz`.

### 中文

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
