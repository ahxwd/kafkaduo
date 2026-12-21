# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

## v0.1.4 (2026-12-21)

### English

#### Settings
- **Independent settings page**: settings now open as a workspace page instead of a modal dialog — clicking blank space or the sidebar never dismisses it, unsaved edits stay put while browsing connections, and the page shows an explicit "Close" button in its header ("Save settings" still applies and closes). Blank-area clicks no longer close the settings window.
- **Default theme GitHub Light Flat**: new installs and unset / legacy theme preferences now default to **GitHub Light Flat** (pure white canvas + hairline borders) instead of follow-system; the follow-system option stays available in the theme picker, and its preview card now shows a split miniature window — half dark, half light — so it reads as both appearances instead of only the current one.

#### Connection setup
- **JAAS config from PLAINTEXT**: the connection dialog's JAAS helper is now available while the security protocol is still PLAINTEXT (the default for new connections). Kafka's PLAINTEXT itself performs no SASL authentication, so parsing or importing a `jaas.conf` / `sasl.jaas.config` automatically switches the protocol to `SASL_PLAINTEXT` and fills the mechanism and credentials, with a hint explaining the switch. Existing `SASL_PLAINTEXT` / `SASL_SSL` JAAS import and credential isolation are unchanged. Added `TestConnectionDialogJAASFromPlaintextAutoSwitches`.

#### Data safety
- **Production typed confirmation supports copy & paste**: the typed-confirmation field for high-risk operations on production connections (delete topic, alter config, add partitions, delete records, reset offsets, delete group, ACL changes) now has a "Copy resource name" button that puts the exact name on the clipboard with an "already copied" hint, so long topic or group names can be pasted (Ctrl/Cmd+V) instead of typed by hand. The gate itself is unchanged. Added `TestProdConfirmFieldCopyAndPaste` (clipboard write + real Ctrl+V paste).
- **Sidebar delete dialog hardened**: the sidebar's delete-topic confirmation dialog now uses the same "type 确认 to delete" gate as the in-topic dialog (it previously had no gate); added `TestSidebarDeleteTopicDialogRequiresConfirmWord`.
- **Sidebar navigation for long lists**: the sidebar tree's scrollbar is now a VS Code-style wide bar (10 DIP thumb in a 14 DIP flush track with subtle track fill and darker hover / drag states) instead of the default 6 DIP thumb, so long topic / group lists can be grabbed without aiming. Letter anchor strips appear under the Topics and consumer-group filters once a list passes 20 entries — tapping a letter scrolls that letter's first row into view — and both filters show a live "filtered/total" counter. Covered by `TestSidebarScrollbarStyle`, `TestSidebarLetterStripJumpsAndCounts`, `TestSidebarLetterStripHiddenForShortLists`.
- **Resource bounds against pathological input**: saved connections are capped at 2000 and sidebar folders at 200 (adding or duplicating past the cap shows a clear toast; editing existing entries still works); backup / export restores refuse documents larger than 64 MB or carrying more than 2000 connections without touching the current workspace; settings imports refuse files over 16 MB; profile fields are clamped on normalize (name 100 chars, bootstrap 500, credentials 256, extra properties 64 rows with 8 KB values), so a million-connection import can no longer freeze the sidebar or flood storage. Covered by `TestUpsertProfileConnectionCap`, `TestCreateFolderCap`, `TestRestoreBackupRejectsTooManyConnections`, `TestRestoreBackupRejectsOversizedRaw`, `TestNormalizeClampsHostileProfile` and `TestSidebarRendersAtConnectionCap` (first frame stays instant with a full sidebar).
- **Multi-connection isolation tests**: two clusters connected at once with identical topic and consumer-group names — deleting on one cluster never touches the other; verified end-to-end on real (in-memory) clusters through independent Kafka clients (`TestBlackboxSameNameTopicsAcrossClustersStayIsolated`, `TestBlackboxSameNameGroupsAcrossClustersStayIsolated`, `TestBlackboxDeleteTopicRefusalKeepsBrokerIntact`).

#### Build and release
- **Portable builds**: `scripts/build-all.sh` now packages no-install builds alongside installers — the macOS `.app` as `kafkaduo-<version>-<arch>-portable.zip`, the Windows `KafkaDuo.exe` with its resources as `kafkaduo-<version>-windows-amd64-portable.zip`, and keeps Linux's `kafkaduo-<version>-linux-<arch>.tar.gz` (extract and run `./kafkaduo`). Existing `.dmg`, NSIS setup and `.deb` / `.rpm` installers are unchanged. The script also accepts `GOOS/GOARCH` targets so CI can build a single target.
- **Release workflow and docs**: GitHub Actions now builds through `scripts/build-all.sh` and publishes installers and portable packages together; the README download table documents both forms.

### 中文

#### 设置
- **独立设置页面**：设置改为工作区内的独立页面，不再以模态弹窗呈现——点击空白处或侧边栏都不会关闭设置，浏览连接时未保存的修改保持不动；页面头部提供明确的「关闭」按钮（「保存设置」仍在应用后关闭）。点击空白区域不会再关闭设置窗口。
- **默认主题 GitHub Light Flat**：新安装与未设置 / 旧版主题偏好的默认主题改为 **GitHub Light Flat**（纯白画布 + 细线边框），不再默认跟随系统；「跟随系统」仍可在主题选择中使用，且其预览卡片改为黑白各半的迷你窗口，直观表达两种外观而不是只显示当前外观。

#### 连接配置
- **PLAINTEXT 下导入 JAAS 配置**：新建连接默认安全协议为 `PLAINTEXT` 时，连接弹窗同样提供「JAAS 配置（jaas.conf）」入口。Kafka 的 `PLAINTEXT` 本身不进行 SASL 认证，因此解析或导入 `jaas.conf` / `sasl.jaas.config` 后会自动将安全协议切换为 `SASL_PLAINTEXT` 并填充机制、用户名与密码，同时给出切换提示；原有 `SASL_PLAINTEXT` / `SASL_SSL` 的 JAAS 导入与凭据隔离保持不变。新增 `TestConnectionDialogJAASFromPlaintextAutoSwitches`。

#### 数据安全
- **生产环境二次确认支持复制粘贴**：生产连接高危操作（删 Topic、改配置、增加分区、删记录、改 Offset、删消费组、改 ACL）的资源名确认输入框新增「复制资源名」按钮，一键把资源名复制到剪贴板并提示「已复制」，长名称可直接 Ctrl/Cmd+V 粘贴，无需手打；确认门槛本身不变。新增 `TestProdConfirmFieldCopyAndPaste`（剪贴板写入 + 真实 Ctrl+V 粘贴验证）。
- **侧栏删除弹窗加固**：侧栏的删除 Topic 确认弹窗与 Topic 页内弹窗保持一致，同样需要输入「确认」二字才能执行（原先无门禁）；新增 `TestSidebarDeleteTopicDialogRequiresConfirmWord`。
- **长列表侧栏导航**：侧栏树的滚动条改为 VS Code 风格宽条（10 DIP 拇指 + 14 DIP 贴边轨道，带浅色轨道底与更深的悬停/拖拽态），替代默认 6 DIP 细条，长 Topic / 消费组列表一抓就中；Topics 与消费组过滤框在列表超过 20 条时显示字母锚点条——点击字母直接跳到该字母首行——并在过滤框旁实时显示「过滤/总数」计数。覆盖测试：`TestSidebarScrollbarStyle`、`TestSidebarLetterStripJumpsAndCounts`、`TestSidebarLetterStripHiddenForShortLists`。
- **资源上限防拒绝服务**：保存的连接上限 2000 个、侧栏文件夹上限 200 个（超限新建/复制给出明确提示，编辑已有连接不受影响）；备份/导出恢复拒绝超过 64 MB 或含超过 2000 个连接的文档，且不触碰现有工作区；设置导入拒绝超过 16 MB 的文件；连接字段在归一化时钳制长度（名称 100 字符、地址 500、凭据 256、扩展属性 64 行且单值 8 KB）——百万级连接导入不再可能冻结侧栏或写爆存储。覆盖测试：`TestUpsertProfileConnectionCap`、`TestCreateFolderCap`、`TestRestoreBackupRejectsTooManyConnections`、`TestRestoreBackupRejectsOversizedRaw`、`TestNormalizeClampsHostileProfile`、`TestSidebarRendersAtConnectionCap`（满载侧栏首帧仍为毫秒级）。
- **多连接隔离测试**：两个集群同时在线且存在同名 Topic / 同名消费组，在其中一个集群删除绝不波及另一个集群；通过真实（内存）集群与独立 Kafka 客户端端到端验证（`TestBlackboxSameNameTopicsAcrossClustersStayIsolated`、`TestBlackboxSameNameGroupsAcrossClustersStayIsolated`、`TestBlackboxDeleteTopicRefusalKeepsBrokerIntact`）。

#### 构建与发布
- **支持免安装版本**：`scripts/build-all.sh` 在安装包之外同步打包免安装程序——macOS 的 `.app` 打包为 `kafkaduo-<版本>-<架构>-portable.zip`，Windows 的 `KafkaDuo.exe` 及同目录资源打包为 `kafkaduo-<版本>-windows-amd64-portable.zip`，并保留 Linux 的 `kafkaduo-<版本>-linux-<架构>.tar.gz`（解压后直接运行 `./kafkaduo`）；原有 `.dmg`、NSIS 安装程序与 `.deb` / `.rpm` 保持不变。脚本同时支持传入 `GOOS/GOARCH` 目标，供 CI 只构建单个目标。
- **发布工作流与文档**：GitHub Actions 改为通过 `scripts/build-all.sh` 构建，同时发布安装包与免安装版本；README 下载表格同步说明两种交付形式。
