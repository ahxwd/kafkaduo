# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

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
- **Changelog**: `CHANGELOG.md` and release notes lead with English notes and follow with the Chinese version, so both the in-app changelog and GitHub Release notes show English first; only the current release is bundled, with older notes available on previous GitHub Releases.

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
- **更新日志双语与精简**：`CHANGELOG.md` 与发布说明改为英文在前、中文在后，应用内更新日志与 GitHub Release 说明统一优先展示英文；仅保留本次发布内容，历史版本说明查看之前的 GitHub Releases。
