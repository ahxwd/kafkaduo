# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

## Unreleased (2026-12-26)

### English

#### Performance, memory and disk cache
- **Lazy per-profile runtime allocation**: rendering sidebar rows for saved offline connections no longer materializes a full `ProfileRuntime` (Topics/Groups/health, ksqlDB, ACL, LogDirs, reassign signals) per connection; runtimes are created on demand when a connection is connected or a profile-specific view first needs runtime data. In the 2000-connection sidebar cap test, pprof `inuse_space` dropped from 31,312.96 kB to ~7.1 MB (a representative sample, about -77%), steady frame time improved from ~10.1 µs to ~6–9 µs, and idle runtime allocations fell from 2000 to 0.
- **Per-tab disk message cache**: switching away from a Topic tab moves its message window into a private per-tab cache file and releases heap references; the window is restored when the tab becomes active again (preview caches are removed after restore). Live tails append the complete logical window (count + 48 MiB budget) to the cache while RAM keeps only the newest 8 MiB hot slice; background tail tabs keep zero hot records and switching back restores the newest slice with sequence-based de-duplication.
- **Isolation, encryption and cleanup**: cache files live in `cache/messages/` with `0700` directory / `0600` file permissions, opaque length-prefixed SHA-256 filenames from `(profileID, tabID)`, and AES-256-GCM encryption using a random key held only in process memory (never persisted), so connections and tabs never share or leak files. Files are deleted immediately on tab close, disconnect, app lock, backup restore, LRU eviction, memory-scheduler release, window close and app quit (including any orphan files), the process key is cleared, and all leftover cache files are removed at startup. Tampered, corrupt or truncated cache records are rejected safely. Live-tail summaries keep only received / retained counts without cache hints.
- **Tests and report**: added `state/message_cache_test.go` (round-trip, encryption/tamper rejection, permissions, count/byte bounds, compaction, corrupt data rejection, cross-connection isolation, preview release, close/startup cleanup, simultaneous dual-cluster live tails, real kfake live-tail spill/restore/cleanup, heap release across 10 tabs) and updated `ui/disk_cache_view_test.go`; appended results to `docs/performance-report-2026-12-26.md`.
- **Performance report**: state filter/window benchmarks were re-run and documented with before/after memory, render timing, icon and binary-size measurements in `docs/performance-report-2026-12-26.md`.

#### Packaging, icon size and single-binary downloads
- **Single-file executables only**: `scripts/build-all.sh` now keeps exactly one self-contained binary per target (`kafkaduo-<version>-<goos>-<arch>[.exe]`) under `build/<goos>-<arch>/` and discards MyGo's intermediate app bundles, desktop entries, install scripts, installer archives and standalone icon files. The GitHub release workflow asserts that each platform stages exactly one file, so users download one binary with no `kafkaduo.icon`, `icon.png`, `kafkaduo.png` or resource directory.
- **Smaller embedded icon**: replaced the 1024×1024 RGBA icon (614,514 B) with a 512×512 indexed PNG (33,274 B, -94.6%) in both `resources/icon.png` and the embedded `ui/assets/icon.png`. `mygo.json` sets `"resourcesExclude": ["icon.png"]` to keep the source out of packages while still using it as the native app-icon source. Linux/Windows/macOS arm64 binaries shrank by ~0.44–0.58 MB; `TestAppIconVariants` now enforces 512×512, ≤ 64 KB and byte-identical source/embedded icons.
- **Updater compatibility**: `update.PickAsset` / `PickUpdateAsset` recognize standalone release binaries, and `update.SelfInstall` installs them in place (atomic executable replacement preserving permissions on macOS/Linux; detached PowerShell replacement on Windows) while keeping legacy zip/dmg/tar.gz/installer support.
- **Docs and site copy**: README, website download panels and architecture notes now describe single-file binary downloads and the removed standalone icon resources.

### 中文

#### 性能、内存与磁盘缓存
- **按需创建 Profile 运行时**：渲染已保存离线连接的侧栏行时，不再为每个连接预分配完整的 `ProfileRuntime`（Topics/消费组/健康、ksqlDB、ACL、LogDirs、重分配信号）；仅在连接建立或对应视图首次需要运行时数据时惰性创建。在 2000 连接侧栏上限测试中，pprof `inuse_space` 从 31,312.96 kB 降至典型约 7.1 MB（代表性样本，约 -77%），稳定帧耗时从约 10.1 µs 改善至约 6–9 µs，离线连接运行时分配从 2000 个降至 0 个。
- **按标签隔离的消息磁盘缓存**：切换离开 Topic 标签页时，将其消息窗口写入该标签独立的私有缓存文件并释放堆引用；切回时恢复窗口（预览恢复后删除缓存文件）。实时消费将完整逻辑窗口（条数 + 48 MiB 预算）追加到缓存，内存仅保留最新 8 MiB 热窗口；后台消费标签不保留热记录，切回时恢复最新热窗口并用单调追加序号去重。
- **隔离、加密与及时清理**：缓存位于 `cache/messages/`，目录 `0700`、文件 `0600`，文件名是 `(profileID, tabID)` 长度前缀 SHA-256，跨连接、跨标签完全隔离；内容使用仅在进程内存中的随机 256-bit 密钥进行 AES-256-GCM 加密（密钥不落盘），篡改/损坏/异常长度记录会被安全拒绝。关闭标签页、断开连接、锁定应用、备份恢复、LRU 淘汰、内存调度释放、关闭窗口与退出程序时立即删除对应/全部缓存文件并清零进程密钥，启动时清理全部遗留缓存。实时消费摘要不显示缓存提示。
- **测试与报告**：新增 `state/message_cache_test.go`（往返、加密/篡改拒绝、权限、条数/字节限额、压缩、损坏拒绝、跨连接隔离、预览释放、关闭/启动全量清理、双集群同时实时消费隔离、真实 kfake 实时消费溢出/恢复/清理、10 标签堆内存释放）并更新 `ui/disk_cache_view_test.go`；结果追加到 `docs/performance-report-2026-12-26.md`。
- **性能报告**：重新执行状态层过滤/消息窗口基准，并将内存、渲染耗时、图标与二进制体积的前后对比记录在 `docs/performance-report-2026-12-26.md`。

#### 打包、图标体积与单文件下载
- **只发布单文件可执行程序**：`scripts/build-all.sh` 每个目标只在 `build/<goos>-<arch>/` 保留一个自包含二进制（`kafkaduo-<version>-<goos>-<arch>[.exe]`），丢弃 MyGo 生成的中间应用包、桌面入口、安装脚本、安装/压缩包与独立图标文件。GitHub Release 工作流强制校验每个平台恰好暂存 1 个文件，用户下载后只有一个二进制，不再包含 `kafkaduo.icon`、`icon.png`、`kafkaduo.png` 或资源目录。
- **缩小内嵌图标**：将 `resources/icon.png` 与内嵌的 `ui/assets/icon.png` 从 1024×1024 RGBA（614,514 B）替换为 512×512 索引色 PNG（33,274 B，-94.6%）；`mygo.json` 设置 `"resourcesExclude": ["icon.png"]`，不再把源图标复制进打包产物，但仍用于生成原生应用图标。Linux / Windows / macOS arm64 二进制分别减少约 0.44–0.58 MB；`TestAppIconVariants` 新增 512×512、≤ 64 KB 以及源图标与内嵌图标字节一致的断言。
- **更新器兼容**：`update.PickAsset` / `PickUpdateAsset` 识别独立发布二进制，`update.SelfInstall` 支持原地覆盖安装（macOS/Linux 保留权限原子替换可执行文件，Windows 通过退出后运行的 PowerShell 助手替换 `.exe`），同时保留旧版 zip/dmg/tar.gz/安装包兼容逻辑。
- **文档与官网**：README、官网下载面板与架构说明同步改为单文件二进制下载，并说明不再附带独立图标资源。

## v0.1.8 (2026-12-26)

### English

#### Sidebar workflows and resource navigation
- **Multi-select and batch folder drag**: connection rows support Ctrl/Cmd-click toggling and Shift-click selection of a visible contiguous range, with a live selected-count indicator in the sidebar status line. Dragging any selected row moves every selected profile into a folder (or back to the top level) in one atomic `connections.json` update; folder top-right counts reactively include all nested descendant connections.
- **Full Topics and consumer-group lists**: clicking a connection's sidebar Topics or consumer-group header opens a searchable right-hand list bound to that explicit connection. Clicking a list row jumps to the matching Topic detail tab or consumer-group detail tab and locates its sidebar row. List tabs are per-connection singletons and show a loading hint on first load.
- **Top-tab hover details and clearer hierarchy**: hovering a top tab shows its type/title plus owning connection/cluster name (disambiguated when needed), environment, address, `client.id`, connection status and connection ID. Expanded Topics / consumer-group / cluster / ksqlDB / ACL rows are indented right of their section chevron while retaining nested-folder depth indentation.
- **Explicit profile-bound navigation**: cluster overview, Topic, consumer-group, ksqlDB and ACL tab open helpers now all accept an explicit profile ID (`Open*For`), and sidebar rows / resource lists use them so navigating from one connection never resolves whichever connection happens to be active.

#### Review fixes and multi-cluster isolation
- **Review pass fixes**: fixed sidebar resource rows that still opened tabs via the active connection after switching, added explicit profile APIs for overview / ksqlDB / ACL navigation, removed redundant ACL reloads when bindings are already loaded, and added clear loading/empty feedback in the all-Topics and all-groups lists.
- **Multi-cluster verification**: automated black-box and state tests connect two clusters with same-named Topics and consumer groups and verify the new lists, row jumps, explicit navigation helpers and multi-select folder drags remain bound to their own clusters, preserving sessions, runtimes, tabs and broker data.

#### Quality and release
- **Automated coverage**: 255 test cases (P0 93 / P1 137 / P2 25) pass, including regression tests for sidebar multi-select/batch drag, reactive folder counts, resource lists, tab hover tooltips, child indentation, loading states and dual-cluster isolation; `./scripts/qa-gate.sh` passes (build, vet, mygo vet, tests, race tests, licenses).
- **Release assets and site**: `mygo.json` / runtime version updated to 0.1.8; documentation screenshots, bilingual user guides, standalone `/docs` and `/zh/docs` pages, homepage changelog/download copy, JSON-LD, CSP hashes and sitemap refreshed for v0.1.8.

### 中文

#### 侧栏操作与资源导航
- **多选与批量拖入文件夹**：连接行支持 Ctrl/Cmd 点击切换选择、Shift 点击选择连续可见范围，侧栏状态行实时显示已选数量；从任一已选行拖到文件夹或空白区域，会以一次原子 `connections.json` 写入移动全部已选连接到目标文件夹（或顶层）。文件夹右上角计数改为响应式统计，包含所有嵌套子文件夹中的连接。
- **完整 Topics / 消费组列表**：点击连接侧栏的 Topics 或消费组标题行，会在右侧打开该显式连接的完整可搜索列表；点击列表项跳转到对应 Topic 详情或消费组详情标签，并定位侧栏对应行。列表标签按连接单例去重，首次加载时显示加载提示而非空白。
- **顶部标签悬浮信息与子项缩进**：悬停顶部标签显示标签类型/标题、所属连接/集群（同名时带地址消歧）、环境、地址、`client.id`、连接状态与连接 ID。展开后的 Topics / 消费组 / 集群 / ksqlDB / ACL 子项向右缩进到分组箭头右侧，同时保留多级文件夹深度缩进。
- **全入口显式绑定来源连接**：集群概览、Topic、消费组、ksqlDB 与 ACL 标签打开方法均提供显式 `Open*For(profileID)`，侧栏行与资源列表全部改用显式接口，从某个连接触发导航时不会按当前激活连接解析目标。

#### 审查修复与多集群隔离
- **代码审查修复**：修复侧栏资源行在切换连接后仍通过激活连接打开标签的问题；补齐概览 / ksqlDB / ACL 的显式 Profile 导航接口；已加载 ACL 时不再重复请求；为全部 Topics / 消费组列表补充首次加载与空态反馈。
- **多集群隔离验证**：新增黑盒与状态层测试，同时连接两个含同名 Topic 与消费组的集群，验证新列表、行跳转、显式导航接口与多选拖文件夹均绑定各自集群，不串扰会话、运行时数据、标签或 Broker 数据。

#### 质量与发布
- **自动化验证**：255 条测试用例（P0 93 / P1 137 / P2 25）全部通过，覆盖侧栏多选与批量拖拽、文件夹计数实时刷新、资源列表、标签悬浮信息、子项缩进、加载状态与双集群隔离；`./scripts/qa-gate.sh`（build / vet / mygo vet / test / race / licenses）全绿。
- **发布产物与官网**：`mygo.json` 与运行时默认版本更新为 0.1.8；文档截图、中英文使用指南、官网独立 `/docs` 与 `/zh/docs` 页面、首页更新日志/下载说明、JSON-LD、CSP 哈希与 sitemap 全部同步至 v0.1.8。
