# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

## v0.1.8 (2026-12-26)

### English

#### Performance, memory and disk cache
- **Lazy per-profile runtime allocation**: rendering sidebar rows for saved offline connections no longer materializes a full `ProfileRuntime` (Topics/Groups/health, ksqlDB, ACL, LogDirs, reassign signals) per connection; runtimes are created on demand when a connection is connected or a profile-specific view first needs runtime data. In the 2000-connection sidebar cap test, pprof `inuse_space` dropped from 31,312.96 kB to ~7.1 MB (a representative sample, about -77%), steady frame time improved from ~10.1 µs to ~6–9 µs, and idle runtime allocations fell from 2000 to 0.
- **Per-tab disk message cache**: switching away from a Topic tab moves its message window into a private per-tab cache file and releases heap references; the window is restored when the tab becomes active again (preview caches are removed after restore). Live tails append the complete logical window (count + 48 MiB budget) to the cache while RAM keeps only the newest 8 MiB hot slice; background tail tabs keep zero hot records and switching back restores the newest slice with sequence-based de-duplication.
- **Isolation, encryption and cleanup**: cache files live in `cache/messages/` with `0700` directory / `0600` file permissions, opaque length-prefixed SHA-256 filenames from `(profileID, tabID)`, and AES-256-GCM encryption using a random key held only in process memory (never persisted), so connections and tabs never share or leak files. Files are deleted immediately on tab close, disconnect, app lock, backup restore, LRU eviction, memory-scheduler release, window close and app quit (including any orphan files), the process key is cleared, and all leftover cache files are removed at startup. Tampered, corrupt or truncated cache records are rejected safely. Live-tail summaries keep only received / retained counts without cache hints.
- **Tests and report**: added `state/message_cache_test.go` (round-trip, encryption/tamper rejection, permissions, count/byte bounds, compaction, corrupt data rejection, cross-connection isolation, preview release, close/startup cleanup, simultaneous dual-cluster live tails, real kfake live-tail spill/restore/cleanup, heap release across 10 tabs) and updated `ui/disk_cache_view_test.go`; appended results to `docs/performance-report-2026-12-26.md`.
- **Performance report**: state filter/window benchmarks were re-run and documented with before/after memory, render timing, icon and binary-size measurements in `docs/performance-report-2026-12-26.md`.

#### Code review hardening and regression coverage
- **Atomic backup restore validation**: backup profile normalization, folder depth/name/count limits and active-profile resolution now complete before any live session is torn down. A malformed but parseable backup is rejected with the existing connections, tabs, runtime and messages untouched. Successful restore also closes warmed session clients, clears per-cluster visualization rings, shared fallbacks and saved lag snapshots instead of leaving stale data behind.
- **Bounded local file reads in the UI**: backup restore, settings import, JAAS config import, custom app icon and feedback debug-log reads are size-limited before parsing/loading; feedback reads only the tail of debug.log instead of the whole file. Backup/settings/template/debug exports use private writes that tighten existing file permissions to 0600.
- **Credential and permission hardening**: credentials.json is tightened to 0600 before loading even when corrupt; the config directory and backups directory are enforced 0700; debug.log and CPU/heap/goroutine profile exports tighten existing files to 0600; redacted connection exports now clear every sensitive extra property (`kafka.SensitiveExtraKey`: passwords, JAAS, tokens, auth headers, keystore/truststore keys, etc.), not only `sasl.jaas.config`.
- **Backup metadata and scheduler I/O**: backup metadata parsing no longer decodes or retains the embedded data/payload for large backups; backup listing streams metadata from each file; periodic auto-backup checks use directory metadata (`LatestBackupTime`) instead of reading and parsing every backup every 30 seconds.
- **Numeric and boundary guards**: partition inputs (fetch, live tail, produce, consumer-group offset reset and delete-records paths) now share `state.ParsePartition`, which parses every value with the signed 32-bit range of Kafka's protocol partition field (INT32, 0..2147483647), uniformly rejects negative and out-of-range input (for example `4294967296` or `999999999999999999999999`), and can never wrap to partition 0; topic create/retention/partition APIs reject out-of-range partition counts, replication factors and retention hours; `ReleaseMemory` is a safe no-op without a UI context; startup cache cleanup ignores an empty store directory; `scripts/qa-gate.sh` is executable as documented.
- **Validation**: added regression tests in `state/backup_test.go`, `state/app_state_test.go`, `state/profiling_test.go`, `state/guards_test.go`, `storage/store_test.go`, `ui/private_file_test.go`, `ui/boundary_parse_test.go`; full gate (`build`, `vet`, `mygo vet`, tests, `-race`, licenses), cross-platform builds and benchmarks were re-run.
- **Multi-cluster simultaneous-session isolation matrix**: expanded `state/multi_cluster_scale_test.go` to 2 / 20 / 200 real kfake clusters with live warmed sessions held simultaneously, per-cluster unique topics, and per-cluster Offset reset, consumer-group delete and topic delete verification; verified runtimes, session clients and all non-target brokers stay isolated.

#### Packaging, icon size, portable and installer packages
- **Portable, installable and standalone deliverables**: `scripts/build-all.sh` keeps all three deliverables per target under `build/<goos>-<arch>/`: a standalone self-contained binary (`kafkaduo-<version>-<goos>-<arch>[.exe]`), a portable no-install package (macOS `kafkaduo-<version>-<arch>-portable.zip` with `KafkaDuo.app`, Windows `kafkaduo-<version>-windows-<arch>-portable.zip`, Linux `kafkaduo-<version>-linux-<arch>.tar.gz`) and an installer (macOS `kafkaduo-<version>-<arch>.dmg`, Windows `kafkaduo-setup-<version>-<arch>.exe`, Linux `kafkaduo_<version>_<arch>.deb` and `kafkaduo-<version>-1.<rpm-arch>.rpm`). `mygo.json` enables `linux.formats: ["deb","rpm"]`, and the GitHub release workflow asserts each platform stages at least the standalone binary + portable package + installer.
- **Smaller embedded icon**: replaced the 1024×1024 RGBA icon (614,514 B) with a 512×512 indexed PNG (33,274 B, -94.6%) in both `resources/icon.png` and the embedded `ui/assets/icon.png`. `mygo.json` sets `"resourcesExclude": ["icon.png"]` to keep the source icon out of packaged resources while still using it as the native app-icon source. Linux/Windows/macOS arm64 binaries shrank by ~0.44–0.58 MB; `TestAppIconVariants` enforces 512×512, ≤ 64 KB and byte-identical source/embedded icons.
- **Updater compatibility**: `update.PickAsset` / `PickUpdateAsset` support portable packages and installers (portable zip / setup exe / tar.gz preferred for in-app updates; dmg/deb/rpm and standalone binaries supported as fallbacks), and `update.SelfInstall` installs them in place (macOS `.app` swap or standalone replacement, Linux portable directory or standalone replacement, Windows setup/portable helper or standalone `.exe` replacement).
- **Docs and site copy**: README, website download panels and architecture notes describe installable packages, portable no-install packages and standalone binaries; no independent `kafkaduo.icon`/`icon.png` file is shipped.

#### Message export, Topic/Group XLSX and protocol alignment
- **Message multi-select and context export**: the message table supports single selection, Shift-click range selection and Ctrl/Cmd+A select-all. Right-clicking opens "Save selected messages" (export the selected records as TXT or JSON) and "Save single message" (save the clicked record's Key or Value). Exports preserve display order, ignore hidden/stale selection keys, stream through 0600 private files, and snapshot records before opening the save dialog so live tails keep updating safely.
- **Topic list checkboxes and XLSX export**: the all-Topics list adds per-Topic checkboxes, a live selected count and an Export menu with "Export selected data to XLSX" and "Export all data to XLSX". The XLSX includes Topic name, partition count, replica count, retention, sync replication or sync flush, message timestamp type, max message batch bytes and description (ksqlDB topic metadata when configured). Configs are fetched in batched DescribeConfigs requests over the connection session, selection is isolated per connection runtime, and the workbook is written by a dependency-free standard-library XLSX writer.
- **Consumer-group list checkboxes and XLSX export**: the all-consumer-groups list adds the same per-row checkboxes, live selected count and Export menu ("Export selected data to XLSX" / "Export all data to XLSX"). The XLSX includes group ID, state, members, Topic count, total lag, protocol type, protocol, group type, coordinator and error message; checked group IDs are isolated per connection runtime and cleared on disconnect/reset.
- **Kafka INT32 partition parsing**: `state.ParsePartition` now parses directly as signed 32-bit INT32 (0..2147483647), matching the Kafka partition protocol field and rejecting negative/overflow input without wrap-around.

#### Sidebar workflows and resource navigation
- **Multi-select and batch folder drag**: connection rows support Ctrl/Cmd-click toggling and Shift-click selection of a visible contiguous range, with a live selected-count indicator in the sidebar status line. Dragging any selected row moves every selected profile into a folder (or back to the top level) in one atomic `connections.json` update; folder top-right counts reactively include all nested descendant connections.
- **Full Topics and consumer-group lists**: clicking a connection's sidebar Topics or consumer-group header opens a searchable right-hand list bound to that explicit connection. Clicking a list row jumps to the matching Topic detail tab or consumer-group detail tab and locates its sidebar row. List tabs are per-connection singletons and show a loading hint on first load.
- **Top-tab hover details and clearer hierarchy**: hovering a top tab shows its type/title plus owning connection/cluster name (disambiguated when needed), environment, address, `client.id`, connection status and connection ID. Expanded Topics / consumer-group / cluster / ksqlDB / ACL rows are indented right of their section chevron while retaining nested-folder depth indentation.
- **Explicit profile-bound navigation**: cluster overview, Topic, consumer-group, ksqlDB and ACL tab open helpers now all accept an explicit profile ID (`Open*For`), and sidebar rows / resource lists use them so navigating from one connection never resolves whichever connection happens to be active.

#### Review fixes and multi-cluster isolation
- **Review pass fixes**: fixed sidebar resource rows that still opened tabs via the active connection after switching, added explicit profile APIs for overview / ksqlDB / ACL navigation, removed redundant ACL reloads when bindings are already loaded, and added clear loading/empty feedback in the all-Topics and all-groups lists.
- **Multi-cluster verification**: automated black-box and state tests connect two clusters with same-named Topics and consumer groups and verify the new lists, row jumps, explicit navigation helpers and multi-select folder drags remain bound to their own clusters, preserving sessions, runtimes, tabs and broker data.

#### Quality and release
- **Automated coverage**: 258 test cases (P0 93 / P1 140 / P2 25) pass, including regression tests for sidebar multi-select/batch drag, reactive folder counts, resource lists, tab hover tooltips, child indentation, loading states, dual-cluster isolation, message multi-select/context export and Topic/consumer-group list XLSX export; `./scripts/qa-gate.sh` passes (build, vet, mygo vet, tests, race tests, licenses).
- **Release assets and site**: `mygo.json` / runtime version updated to 0.1.8; documentation screenshots, bilingual user guides, standalone `/docs` and `/zh/docs` pages, homepage changelog/download copy, JSON-LD, CSP hashes and sitemap refreshed for v0.1.8.

### 中文

#### 性能、内存与磁盘缓存
- **按需创建 Profile 运行时**：渲染已保存离线连接的侧栏行时，不再为每个连接预分配完整的 `ProfileRuntime`（Topics/消费组/健康、ksqlDB、ACL、LogDirs、重分配信号）；仅在连接建立或对应视图首次需要运行时数据时惰性创建。在 2000 连接侧栏上限测试中，pprof `inuse_space` 从 31,312.96 kB 降至典型约 7.1 MB（代表性样本，约 -77%），稳定帧耗时从约 10.1 µs 改善至约 6–9 µs，离线连接运行时分配从 2000 个降至 0 个。
- **按标签隔离的消息磁盘缓存**：切换离开 Topic 标签页时，将其消息窗口写入该标签独立的私有缓存文件并释放堆引用；切回时恢复窗口（预览恢复后删除缓存文件）。实时消费将完整逻辑窗口（条数 + 48 MiB 预算）追加到缓存，内存仅保留最新 8 MiB 热窗口；后台消费标签不保留热记录，切回时恢复最新热窗口并用单调追加序号去重。
- **隔离、加密与及时清理**：缓存位于 `cache/messages/`，目录 `0700`、文件 `0600`，文件名是 `(profileID, tabID)` 长度前缀 SHA-256，跨连接、跨标签完全隔离；内容使用仅在进程内存中的随机 256-bit 密钥进行 AES-256-GCM 加密（密钥不落盘），篡改/损坏/异常长度记录会被安全拒绝。关闭标签页、断开连接、锁定应用、备份恢复、LRU 淘汰、内存调度释放、关闭窗口与退出程序时立即删除对应/全部缓存文件并清零进程密钥，启动时清理全部遗留缓存。实时消费摘要不显示缓存提示。
- **测试与报告**：新增 `state/message_cache_test.go`（往返、加密/篡改拒绝、权限、条数/字节限额、压缩、损坏拒绝、跨连接隔离、预览释放、关闭/启动全量清理、双集群同时实时消费隔离、真实 kfake 实时消费溢出/恢复/清理、10 标签堆内存释放）并更新 `ui/disk_cache_view_test.go`；结果追加到 `docs/performance-report-2026-12-26.md`。
- **性能报告**：重新执行状态层过滤/消息窗口基准，并将内存、渲染耗时、图标与二进制体积的前后对比记录在 `docs/performance-report-2026-12-26.md`。

#### 代码审查与安全加固
- **备份恢复先校验后切换**：备份中的连接规范化、文件夹深度/名称/数量限制与活动连接解析全部在断开任何现有会话之前完成；语法有效但文件夹超限的备份会被拒绝，现有连接、标签、运行时与消息保持不变。成功恢复时会关闭旧的预热会话客户端、清空各连接的 visualization 环形缓冲、共享回退状态与已保存的 Lag 快照，避免残留旧集群数据。
- **UI 本地文件读取限额**：恢复备份、导入设置/JAAS、自定义图标选择与反馈日志读取均先限制大小再解析/加载；反馈包只读取 debug.log 尾部而非整文件。备份/设置/模板/调试日志导出改用私有写入，新建或将已有文件权限收紧至 0600。
- **凭据与权限加固**：credentials.json 在加载前即收紧到 0600（含损坏文件）；配置目录与备份目录强制 0700；debug.log 与 CPU/Heap/Goroutine 剖析导出会将已有文件收紧到 0600；脱敏连接导出现在会清空所有敏感扩展属性值（复用 `kafka.SensitiveExtraKey`：各类密码、JAAS、Token、认证头、keystore/truststore 等），而不仅是 `sasl.jaas.config`。
- **备份元数据与调度 I/O**：备份元数据解析不再解码或保留大备份的数据/密文载荷；备份列表按文件流式读取元数据；自动备份周期检查改用目录元数据（`LatestBackupTime`），不再每 30 秒读取并解析所有备份文件。
- **数值与边界护栏**：拉取消息/实时消费/发送消息/消费组重置 Offset/删除记录等入口统一使用 `state.ParsePartition`，按 Kafka 协议有符号 INT32 分区字段范围（0..2147483647）解析，统一拒绝负数及超范围输入（如 `4294967296`、`999999999999999999999999`），不再回绕为分区 0；创建 Topic、保留周期与分区扩容接口拒绝超范围的分区数、副本因子和保留小时数；`ReleaseMemory` 在无 UI 上下文时安全空操作；启动清理忽略空配置目录；`scripts/qa-gate.sh` 恢复可执行权限，与文档中的 `./scripts/qa-gate.sh` 一致。
- **验证**：在 `state/backup_test.go`、`state/app_state_test.go`、`state/profiling_test.go`、`state/guards_test.go`、`storage/store_test.go`、`ui/private_file_test.go`、`ui/boundary_parse_test.go` 增加回归测试；重新执行完整门禁（`build`、`vet`、`mygo vet`、测试、`-race`、许可检查）、跨平台构建与基准测试。
- **多集群同时在线隔离矩阵**：`state/multi_cluster_scale_test.go` 扩展为 2 / 20 / 200 个真实 kfake 集群、真实预热会话同时在线，每集群含同名 Topic/消费组与独立 Topic，逐集群验证 Offset 重置、删除消费组、删除 Topic；所有运行时 Topic 列表、预热客户端与非目标 Broker 数据均保持隔离。

#### 打包、图标体积、便携包与安装包
- **便携免安装、可安装与单文件全部打包**：`scripts/build-all.sh` 每个目标在 `build/<goos>-<arch>/` 下同时保留三类产物：自包含单文件二进制（`kafkaduo-<version>-<goos>-<arch>[.exe]`）、便携免安装包（macOS `kafkaduo-<version>-<arch>-portable.zip` 含 `KafkaDuo.app`、Windows `kafkaduo-<version>-windows-<arch>-portable.zip`、Linux `kafkaduo-<version>-linux-<arch>.tar.gz`）与安装包（macOS `kafkaduo-<version>-<arch>.dmg`、Windows `kafkaduo-setup-<version>-<arch>.exe`、Linux `kafkaduo_<version>_<arch>.deb` 与 `kafkaduo-<version>-1.<rpm-arch>.rpm`）。`mygo.json` 启用 `linux.formats: ["deb","rpm"]`，GitHub Release 工作流强制校验每个平台至少暂存单文件、便携包与安装包。
- **缩小内嵌图标**：将 `resources/icon.png` 与内嵌的 `ui/assets/icon.png` 从 1024×1024 RGBA（614,514 B）替换为 512×512 索引色 PNG（33,274 B，-94.6%）；`mygo.json` 设置 `"resourcesExclude": ["icon.png"]`，不再把源图标复制进打包产物，但仍用于生成原生应用图标。Linux / Windows / macOS arm64 二进制分别减少约 0.44–0.58 MB；`TestAppIconVariants` 验证 512×512、≤ 64 KB 以及源图标与内嵌图标字节一致。
- **更新器兼容**：`update.PickAsset` / `PickUpdateAsset` 支持便携包与安装包（应用内更新优先选择 macOS 便携 zip、Windows setup exe、Linux tar.gz，并兼容 dmg/deb/rpm 与单文件二进制），`update.SelfInstall` 支持原地覆盖安装（macOS 替换 `.app` 或单文件、Linux 更新便携目录或单文件、Windows 静默安装/解压便携包或替换 `.exe`）。
- **文档与官网**：README、官网下载面板与架构说明同步说明安装包、便携免安装包与单文件可执行程序，并说明不附带独立 `kafkaduo.icon`/`icon.png`。

#### 消息导出、Topic/消费组 XLSX 与协议对齐
- **消息多选与右键导出**：消息列表支持单击、Shift 点击连续多选与 Ctrl/Cmd+A 全选；右键菜单提供「保存选中消息」（按 TXT 或 JSON 导出已选记录）与「保存单条消息」（保存所点击记录的 Key 或 Value）。导出保持列表顺序、忽略被过滤或已失效的选择键，通过 0600 私有文件流式写入，并在打开保存对话框前复制记录快照，实时消费继续更新也不会串改导出数据。
- **Topic 列表勾选与 XLSX 导出**：全部 Topics 列表增加逐行复选框、已选计数与「导出」菜单（「导出已选中数据到XLSX」/「导出全部数据到XLSX」）。XLSX 包含 Topic 名称、分区数、副本数、老化时间、是否同步复制或同步落盘、消息时间戳类型、批处理消息最大值与描述信息（配置 ksqlDB 时填充其 Topic 描述）。配置通过预热会话批量 `DescribeConfigs` 获取，勾选状态按连接运行时隔离，工作簿由零依赖标准库 XLSX 写入器生成。
- **消费组列表勾选与 XLSX 导出**：全部消费组列表同样增加逐行复选框、已选计数与「导出」菜单（「导出已选中数据到XLSX」/「导出全部数据到XLSX」）。XLSX 包含消费组 ID、状态、成员数、Topic 数、总积压 (Lag)、协议类型、协议、组类型、Coordinator 与错误信息；勾选状态按连接运行时隔离，并在断开/重置时清空。
- **Kafka INT32 分区解析**：`state.ParsePartition` 直接按有符号 32 位 INT32（0..2147483647）解析，与 Kafka 分区协议字段一致，负数与超范围输入统一拒绝且不回绕。

#### 侧栏操作与资源导航
- **多选与批量拖入文件夹**：连接行支持 Ctrl/Cmd 点击切换选择、Shift 点击选择连续可见范围，侧栏状态行实时显示已选数量；从任一已选行拖到文件夹或空白区域，会以一次原子 `connections.json` 写入移动全部已选连接到目标文件夹（或顶层）。文件夹右上角计数改为响应式统计，包含所有嵌套子文件夹中的连接。
- **完整 Topics / 消费组列表**：点击连接侧栏的 Topics 或消费组标题行，会在右侧打开该显式连接的完整可搜索列表；点击列表项跳转到对应 Topic 详情或消费组详情标签，并定位侧栏对应行。列表标签按连接单例去重，首次加载时显示加载提示而非空白。
- **顶部标签悬浮信息与子项缩进**：悬停顶部标签显示标签类型/标题、所属连接/集群（同名时带地址消歧）、环境、地址、`client.id`、连接状态与连接 ID。展开后的 Topics / 消费组 / 集群 / ksqlDB / ACL 子项向右缩进到分组箭头右侧，同时保留多级文件夹深度缩进。
- **全入口显式绑定来源连接**：集群概览、Topic、消费组、ksqlDB 与 ACL 标签打开方法均提供显式 `Open*For(profileID)`，侧栏行与资源列表全部改用显式接口，从某个连接触发导航时不会按当前激活连接解析目标。

#### 审查修复与多集群隔离
- **代码审查修复**：修复侧栏资源行在切换连接后仍通过激活连接打开标签的问题；补齐概览 / ksqlDB / ACL 的显式 Profile 导航接口；已加载 ACL 时不再重复请求；为全部 Topics / 消费组列表补充首次加载与空态反馈。
- **多集群隔离验证**：新增黑盒与状态层测试，同时连接两个含同名 Topic 与消费组的集群，验证新列表、行跳转、显式导航接口与多选拖文件夹均绑定各自集群，不串扰会话、运行时数据、标签或 Broker 数据。

#### 质量与发布
- **自动化验证**：258 条测试用例（P0 93 / P1 140 / P2 25）全部通过，覆盖侧栏多选与批量拖拽、文件夹计数实时刷新、资源列表、标签悬浮信息、子项缩进、加载状态、双集群隔离、消息多选/右键导出与 Topic / 消费组列表 XLSX 导出；`./scripts/qa-gate.sh`（build / vet / mygo vet / test / race / licenses）全绿。
- **发布产物与官网**：`mygo.json` 与运行时默认版本更新为 0.1.8；文档截图、中英文使用指南、官网独立 `/docs` 与 `/zh/docs` 页面、首页更新日志/下载说明、JSON-LD、CSP 哈希与 sitemap 全部同步至 v0.1.8。
