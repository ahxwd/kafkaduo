# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

## v0.1.5 (2026-12-22)

### English

#### Interface and layout
- **Merged top chrome row**: the separate title bar is gone and the tab strip shares one row with the sidebar actions (new connection, sidebar collapse / expand) and native window controls at y=0 — macOS keeps a 64–72px traffic-light safe area on the left, while Windows and Linux reserve caption-button space on the right and start the actions at the left edge. All top-row actions use the same 28×28 button and 14px SVG icon so they align vertically with each other and with the window controls. Only empty chrome space drags the window; tabs, buttons and inputs do not. The old top-row search button was removed because the sidebar search field already carries its own magnifier.
- **Slimmer sidebar and inline folder creation**: the bottom "nodes and resources" summary was removed so the connection tree fills the space down to the status bar; folder creation moved from a modal dialog to an inline form at the very bottom of the sidebar (with validation, Enter to save and Esc-style cancel). When the sidebar is collapsed the creation entry disappears and any unfinished inline form is cancelled, so the hidden sidebar cannot add folders. Inline topic / consumer-group search, nested folders and the tree interactions are unchanged.
- **Status bar rework**: the left side shows the active connection dot, name, environment badge and read-only state; the middle-right shows process RSS / CPU with a compact one-click **Release** button (narrow windows use the short `88MB · 12%` form); the far-right anchor group holds `[Search all tabs] [Notifications N] [Settings] [Lock]` in fixed order, is 24×24 with a separator, keeps the lock hidden until an app lock is set, and stays visible and clickable above tabs and dialogs.
- **Workspace overview**: content now fills the full workspace width. On wide windows the disk / log directory card and the Brokers card share a `1.35fr : 1fr` two-column grid with aligned cards and numeric columns; narrow windows stack them and fold secondary text first so window controls and the four status anchors are never pushed out.
- **Notification center**: a bell anchor aggregates memory-release results, update results, load errors and connection failures into one panel with unread count, mark-all-read and clear actions.
- **Environment guard line**: the 4px environment guard line now sits at the top of the right-hand workspace directly below the merged chrome row instead of across the full window top — it still reflects the active connection environment (production red, staging amber, development accent, none transparent/neutral) without clashing with the red / yellow / green traffic lights or Windows/Linux caption buttons.

#### Sidebar, folders, topics and tabs
- **Three levels of nested folders**: folders can be nested up to three levels with cycle and depth guards, deletion promotes a nested folder's children one level, and connections / folders can be moved between groups. Capacity limits were raised to 2000 connections and 200 folders, with legacy configuration clamped on load.
- **Batch connect and one-click disconnect**: connecting a folder walks its nested connections with bounded concurrency, reports progress, and can be cancelled so queued and in-flight attempts stop promptly; disconnecting a folder disconnects every online or connecting connection in its subtree, cancels a running batch job first, discards all runtime / cached message / metric session data without saving it, and keeps the saved connection profiles and credentials untouched.
- **New Topic workflow**: creating a topic is available directly from the sidebar and the overview Topics card, prefilled with sensible defaults (partitions, replication factor, min in-sync replicas and common topic configs).
- **Tab management**: tabs carry environment and connection disambiguation with tooltips; right-clicking a tab closes the current tab, all tabs to the left or all tabs to the right (cached message data for closed tabs is released); an **All tabs** switcher lists every open tab with filtering by connection, environment, type and name.
- **Collapsed sections**: topics, consumer groups and other sidebar sections can be collapsed, with keyboard-focusable quick search.

#### Performance and memory
- **WSClock memory scheduler**: per-connection app state is handed back and rehydrated through a WSClock-style scheduler that supports hand advancing, pinning, budget eviction, three progressive release tiers and rehydration of evicted connections.
- **Process monitor**: a lightweight sampler reports RSS and CPU for the running app; the status bar Release button trims cached message buffers and optional buffers and reports the reclaimed amount in the notification center.
- **Bounded visualisation history**: the metrics history ring buffer defaults to 90 points and is isolated per connection and scope so disconnecting or switching tabs never mixes samples.

#### In-app updates and distribution
- **Download and install inside the app**: the update dialog downloads the package for the running platform in the background (portable zip on macOS, setup installer on Windows, portable tarball on Linux), shows download and install progress, and replaces the installed copy in place — on macOS the new `KafkaDuo.app` replaces the old bundle, on Linux the portable directory is updated file by file, and on Windows a detached helper waits for the app to exit and runs the silent installer or unpacks the portable zip. Restart from the success banner to launch the new version.
- **Mirror acceleration**: the update card adds an optional **Download mirror** field accepting a prefix mirror such as `https://gh-proxy.com/` or a `{url}` template; downloads try the mirror first and automatically fall back to GitHub direct when it fails, and the value is validated and stored in preferences (`update_mirror`).
- **Fixed asset links**: release assets use `browser_download_url` instead of the GitHub API asset endpoint, so browsers and mirrors no longer receive `https://api.github.com/repos/.../releases/assets/...`; the API endpoint remains only as a token-authenticated fallback for private repositories.
- **Update checks honor feed settings**: manual and startup checks pass the configured custom feed URL and access token to the release lookup, in addition to the channel.
- **Portable builds**: GitHub Actions publishes no-install packages alongside installers — portable `.zip` for macOS and Windows and `.tar.gz` for Linux.
- **Verified update packages and HTTPS-only mirrors**: the release now ships `SHA256SUMS.txt`; every downloaded package is verified against the official SHA-256 from release metadata or that checksum file (resolved from the release source, never through a mirror), a mismatching mirror download is discarded and the download falls back to the official URL, plain `http://` mirrors are rejected, streams are capped at asset size + 20% + 1 MiB, and macOS `.dmg` mounting no longer uses `hdiutil -noverify`.

#### Licensing, quality and documentation
- **License switched to AGPL-3.0**: KafkaDuo is now licensed under the GNU Affero General Public License v3.0 (AGPL-3.0-or-later); `LICENSE` contains the full AGPL v3.0 text. Added `THIRD_PARTY_NOTICES.md` with dependency attributions and full license texts, `scripts/check-licenses.sh` to verify direct, indirect and transitive module licenses, and SPDX headers in Go source files.
- **Test coverage**: added layout and geometry regression tests for merged window controls, icon alignment, workspace-top guard line, status anchors and the inline sidebar-bottom folder creator (including collapsed-sidebar hiding) across 1280×720 / 1440×900 and high-DPI scaling; a QA guard matrix proving read-only, typed confirmation and disconnect guards block writes; WSClock scheduler tests; nested-folder, batch-connect / disconnect and session-discard tests; and a license gate script.
- **Documentation and screenshots**: README, in-app About / changelog and the website were refreshed, and all ten English / Chinese screenshots were regenerated at 1440×900 from the new interface.
- **Code-review hardening**: Windows `credentials.json` is encrypted with DPAPI (legacy plaintext files still load); app-lock hashing uses standard-library `crypto/pbkdf2`; new encrypted backups derive their seed with Argon2id while legacy SHAKE256 backups remain decryptable; previews and scans reuse the profile's warmed Kafka session client instead of rebuilding one on every fetch; DNS resolution failures are no longer rewritten to seed hosts; `SaveProfiles` writes `credentials.json` before `connections.json`; the UI distinguishes the Latest window from hitting the scan limit, shows a "still waiting for the broker" hint after 3 seconds with zero records, and warns inline that mirrors cannot vouch for integrity on their own.

### 中文

#### 界面与布局
- **合并顶栏**：移除独立的第二行标题栏，Tab 栏与侧栏动作（新建连接、侧栏收起 / 展开）以及原生窗口控制按钮合并到 y=0 的同一行——macOS 左侧预留 64–72px 红黄绿安全区，Windows / Linux 右侧预留窗口控制按钮宽度并由最左侧开始放侧栏动作。顶栏动作统一为 28×28 按钮与 14px SVG 图标，使新建连接、折叠按钮与窗口控制按钮垂直对齐。仅顶栏空白段可拖动窗口，Tab、按钮与输入框阻止拖动。侧栏搜索框本身已有放大镜图标，因此移除了重复的顶栏搜索按钮。
- **侧栏瘦身与底部内联创建文件夹**：移除底部「节点与资源摘要」，连接树铺满至状态栏上方；新建文件夹从模态弹窗改为侧边栏最底部的内联表单（带校验、回车保存与取消）。侧边栏收起时创建入口一并隐藏并取消未完成的输入，避免隐藏状态下仍能新建文件夹造成逻辑混乱。内联 Topic / 消费组搜索、嵌套文件夹与树交互保持不变。
- **状态栏重排**：左侧展示活跃连接状态点、名称、环境徽标与只读状态；中右侧显示进程 RSS / CPU 与紧凑的「释放」一键按钮（窄窗显示 `88MB · 12%` 短格式）；最右侧固定锚点组按 `[全部标签][通知中心 N][设置][锁定]` 顺序排列，24×24 加分隔线，未设置应用锁时隐藏锁定，在所有 Tab 与弹窗之上始终可见、可点击。
- **工作区概览**：内容占满工作区宽度；宽屏下「磁盘与日志目录」与「Brokers」按 `1.35fr : 1fr` 组成两列自适应网格，卡片内边距与数值列对齐统一；窄窗自动堆叠并优先折叠次要文案，保证窗口控制按钮与右侧四个锚点不会被挤出。
- **通知中心**：铃铛锚点把内存释放结果、更新结果、加载错误和连接失败聚合到一个面板，支持未读计数、全部已读与清空。
- **环境警戒线**：4px 环境警戒线改为展示在右侧工作区顶部（合并顶栏正下方），不再横贯整个窗口顶部——仍按活跃连接环境着色（生产红色、预发琥珀色、开发强调色，无环境时透明 / 中性），并与红黄绿窗口按钮及 Windows / Linux 控制按钮颜色错开，避免突兀碰撞。

#### 侧栏、文件夹、Topic 与 Tab
- **三层嵌套文件夹**：文件夹最多支持三层嵌套并带有深度与循环校验；删除嵌套文件夹会将其子项提升一级；连接与文件夹支持在分组间移动。容量上限提升至 2000 个连接、200 个文件夹，旧配置在加载时自动钳制。
- **文件夹批量连接与一键断连**：连接文件夹时会以受控并发遍历其嵌套连接并显示进度，可随时取消，排队中与进行中的尝试都会尽快停止；断连文件夹会断开其子树中所有在线或连接中的连接，先取消运行中的批量连接任务，并丢弃全部运行时 / 缓存消息 / 指标会话数据（不保存），同时保留已保存的连接配置与凭据。
- **新建 Topic 流程**：可从侧栏与概览页 Topic 卡片直接进入新建 Topic，并预填合理的默认分区数、副本因子、最小同步副本与常用配置。
- **Tab 管理**：Tab 项带有环境与连接消歧信息及悬停提示；右键可关闭当前 Tab、左侧全部或右侧全部（并释放已关闭 Tab 的缓存消息数据）；「全部标签」切换器列出所有已打开 Tab，并支持按连接、环境、类型与名称过滤。
- **折叠分组**：Topics、消费组等侧栏分组可折叠，并提供可键盘聚焦的快速搜索。

#### 性能与内存
- **WSClock 内存调度器**：多连接的 AppState 通过 WSClock 风格调度器换出与重水合，支持时钟指针推进、钉住、按预算驱逐、三级渐进释放与驱逐后重水合。
- **进程监控**：轻量采样器上报应用 RSS 与 CPU；状态栏「释放」按钮回收缓存消息缓冲与可选缓冲，并在通知中心给出释放量。
- **可视化历史上限**：指标历史环形缓冲默认 90 个采样点，并按连接与 scope 隔离，断开连接或切换 Tab 不再串数据。

#### 应用内更新与分发
- **客户端内直接下载并覆盖安装**：更新弹窗在后台下载当前平台安装包（macOS 免安装 zip、Windows setup 安装程序、Linux 免安装 tar.gz），实时显示下载与安装阶段并直接覆盖原有安装——macOS 用新的 `KafkaDuo.app` 替换旧应用包，Linux 逐文件更新便携目录，Windows 由独立后台脚本等待应用退出后静默运行安装程序（或解压免安装包）。完成后在成功提示处点击「立即重启」即可启动新版本。
- **下载镜像加速**：更新卡片新增「下载镜像（可选）」输入框，可填写前缀式镜像（如 `https://gh-proxy.com/`）或 `{url}` 模板；下载优先走镜像，失败自动回退 GitHub 直连，地址会校验格式并保存到偏好设置（`update_mirror`）。
- **修复资源链接**：发布资源统一改用 `browser_download_url`，不再把 GitHub API 资源端点交给浏览器或镜像；API 端点仅在私有仓库携带 Token 时作为兜底。
- **检查更新应用更新源配置**：手动与启动检查会把设置的自定义更新源 URL 与访问 Token 一并传给检查逻辑，而不只传更新通道。
- **免安装版本**：GitHub Actions 在安装包之外同步发布免安装包——macOS / Windows 便携 `.zip` 与 Linux 免安装 `.tar.gz`。
- **更新包完整性校验与仅限 HTTPS 镜像**：Release 新增 `SHA256SUMS.txt`；每个下载的安装包都会按发布元数据或该校验文件中的官方 SHA-256 验证（校验值始终从发布源获取，绝不经过镜像），镜像下载校验不匹配会丢弃并回退到官方直连；拒绝明文 `http://` 镜像；下载流按安装包大小 + 20% + 1 MiB 封顶；macOS `.dmg` 挂载不再使用 `hdiutil -noverify`。

#### 开源协议、质量与文档
- **开源协议切换为 AGPL-3.0**：KafkaDuo 现采用 GNU Affero General Public License v3.0（AGPL-3.0-or-later），仓库根目录 `LICENSE` 为完整 AGPL v3.0 文本；新增 `THIRD_PARTY_NOTICES.md` 记录依赖许可归属与全文，新增 `scripts/check-licenses.sh` 核查直接 / 间接 / 传递依赖许可证，并为 Go 源码补充 SPDX 版权头。
- **测试覆盖**：新增窗口控制按钮合并行、图标垂直对齐、工作区顶部警戒线、状态栏锚点与侧栏底部内联创建文件夹（含收起隐藏）的布局与几何回归测试（覆盖 1280×720 / 1440×900 与高 DPI 缩放）；新增 QA 护栏矩阵证明只读、二次确认与断开保护无法绕过；以及 WSClock 调度器、嵌套文件夹、批量连接 / 一键断连与会话数据丢弃测试和许可证门禁脚本。
- **文档与截图**：README、应用内「关于」/ 更新日志与官网同步刷新，10 张中英文界面截图以 1440×900 重新生成。
- **代码评审加固**：Windows 的 `credentials.json` 使用 DPAPI 加密（旧版明文文件仍可读取）；应用锁哈希改用标准库 `crypto/pbkdf2`；新加密备份使用 Argon2id 派生种子，旧版 SHAKE256 备份仍可解密；预览 / 扫描复用已连接会话预热好的 Kafka 客户端，不再每次拉取都重建客户端；DNS 解析失败不再改写为种子节点；`SaveProfiles` 先写 `credentials.json` 再写 `connections.json`；界面区分 Latest 正常窗口与达到扫描上限，零记录等待 3 秒后显示「仍在等待 Broker 响应」提示，并在填写镜像时内联提示镜像无法自行保证完整性。

> 说明 / Note：v0.1.5 之前的版本内置的仍是旧的「浏览器下载」逻辑，因此首次需要手动安装一次 v0.1.5；之后检查到更新即可在客户端内直接下载并覆盖安装。
