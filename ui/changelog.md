# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

## v0.2.1 (2026-12-29)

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

#### Installer-first updates and native macOS window controls
- **Correct update package selection**: About → Update now now chooses the installer package matching the current release artifacts instead of the portable package. On macOS it prefers the architecture-matched `kafkaduo-<version>-macos-<arch>.dmg`, falling back to the portable zip or standalone binary only when no dmg is published. Windows keeps selecting `kafkaduo-<version>-windows-<arch>-setup.exe`, and Linux keeps selecting the self-installable `kafkaduo-<version>-linux-<arch>-portable.tar.gz` because `.deb` / `.rpm` packages require a system package manager. Legacy and partial release asset names remain supported as fallbacks.
- **Native macOS traffic lights**: macOS now keeps AppKit's native close, minimize and zoom buttons over the hidden title bar instead of drawing custom red / yellow / green dots. This removes the click ghosting artifact and keeps native hover, press, full-screen and modal behavior consistent in the main window, lock screen and dialogs.

#### Quality and release
- **Automated coverage**: 286 test cases (P0 99 / P1 160 / P2 27) pass, including new state/UI tests for cluster tab groups, unified drawn context menus, centered sidebar letter jumps, idle Kafka session clients closing without background traffic, raw Value-only message exports and left-button sidebar scrollbar dragging. `./scripts/qa-gate.sh` passes (build, vet, mygo vet, tests, race tests, licenses).
- **Release assets and site**: `mygo.json` and runtime fallback version updated to 0.2.1; README badges, bilingual guides, v0.2.1 test cases/report, website version/JSON-LD, CSP hashes, sitemap and documentation pages refreshed for v0.2.1, with refreshed platform-named installers, portable packages and standalone binaries for macOS, Windows and Linux.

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

#### 安装版更新与 macOS 原生窗口按钮
- **正确的更新包选择**：「关于 → 立即更新」现在按当前发布产物优先选择安装版，而不是便携版。macOS 优先选择与当前架构匹配的 `kafkaduo-<version>-macos-<arch>.dmg`，仅在缺少 dmg 时回退到便携 zip 或单文件二进制；Windows 继续优先选择 `kafkaduo-<version>-windows-<arch>-setup.exe`；Linux 继续选择可应用内自动覆盖的 `kafkaduo-<version>-linux-<arch>-portable.tar.gz`（`.deb` / `.rpm` 需由系统包管理器安装）。同时兼容旧版与不完整发布资产命名作为回退。
- **macOS 原生窗口控制按钮**：macOS 在隐藏标题栏上保留系统原生的关闭、最小化与缩放按钮，不再自绘红 / 黄 / 绿圆点。修复点击虚影问题，并让主窗口、锁屏与弹窗中的原生悬停、按压、全屏与模态行为保持一致。

#### 质量与发布
- **自动化验证**：286 条测试用例（P0 99 / P1 160 / P2 27）全部通过，新增集群标签组、统一主题自绘菜单、侧边栏字母跳转居中、空闲 Kafka 会话客户端关闭且无后台流量、仅输出原始 Value 的消息导出，以及侧边栏滚动条左键拖拽等状态层与 UI 测试；`./scripts/qa-gate.sh`（build / vet / mygo vet / test / race / licenses）全绿。
- **发布产物与官网**：`mygo.json` 与运行时默认版本更新为 0.2.1；README 徽章、双语使用指南、v0.2.1 测试用例与测试报告、官网版本/JSON-LD、CSP 哈希、sitemap 与独立文档页同步至 v0.2.1，并重新产出带平台命名的 macOS / Windows / Linux 安装包、便携包与单文件产物。
