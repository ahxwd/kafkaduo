# KafkaDuo v0.2.2 QA 测试方案与执行清单

> 红线：所有自动化测试只使用 `kfake`、`127.0.0.1` 临时端口或 mock transport，严禁连接或写入任何真实 / 生产 Kafka 集群；测试不读取真实凭据文件。任何需要真实集群的用例一律不进入门禁。

> 测试用例生成与执行规则见 [测试用例生成与发布前测试规则](qa-test-case-rules.md)：**每次发布/更新前必须按规则生成或更新 `docs/test-cases-vX.Y.Z.md` 并完成确认范围内的测试与报告**；用户也可随时触发用例生成/执行。当前版本用例文档见 [v0.2.2 测试用例](test-cases-v0.2.2.md) 与 [v0.2.2 测试报告](test-report-v0.2.2.md)。

## 1. 测试矩阵

| 模块 | 测试类型 | 前置隔离 | 输入与边界 | 预期结果 | 优先级 |
| --- | --- | --- | --- | --- | --- |
| WSClock 内存调度 | 白盒（state） | 独立 `newStateWithStore` / 临时配置目录 | 4 态 Active→Warm→Cold→Evicted；pinned 选中/tail/work；软预算与超时 | 单 tick 单圈、二次机会、逐级释放 rings/messages/idle；切回重水合；钉住不被驱逐（`TestMemoryScheduler*`、`TestMemorySchedulerEvictsAndRehydratesAppState`） | P0 |
| 3 层文件夹嵌套 | 白盒（state） | 临时 store，无网络 | 3 层路径合法；第 4 层拒绝；移动到自身/子孙拒绝；删除中层上移一级、删顶层归顶层 | 返回 `ErrFolderDepth` / 循环错误；连接与子文件夹不丢失且路径规范（`TestNestedFolderDepthAndCycleGuards`、`TestDeleteNestedFolderPromotesOneLevel`） | P0 |
| 容量上限 2000 连接 / 200 文件夹 | 白盒 + UI 渲染 | 临时 store；内存构建 2000 连接 / 200 文件夹 | 连接 0 / 1 / 200 / 2000 接受、2001 拒绝；文件夹 0 / 1 / 200 接受、201 拒绝；嵌套隐式祖先计入配额；导入/备份超限拒绝 | `MaxConnections=2000`、`MaxFolders=200`；超限原子拒绝；首帧 <10s、稳态 <500ms（`TestCapacityBoundaryMatrix`、`TestUpsertProfileConnectionCap`、`TestCreateFolderCap`、`TestNestedFolderCapAndImportSetLimits`、`TestSidebarRendersAtConnectionCap`） | P0 |
| 动态高度与留白收敛 | 白盒 + UI 渲染 | 0 / 1 / 长列表数据；宽窗 1440 与窄窗 <1180 | `fitRowsHeight` / `fitTableHeight` 下限、上限与窄窗折叠；概览卡片随 Brokers / Topics 行数收缩并顶部对齐；分区 / 成员 / 积压表封顶后表内滚动、首行可见；三端底栏四锚点仍可达且不重叠 | 空态与单行收缩到下限，宽屏上限 8（概览）/12（详情）行、窄窗 5/7 行；卡片无固定大留白；锚点与控件无重叠（`TestFitRowsHeightClampsAndFloors`、`TestFitTableHeightUsesChromeCapAndFloor`、`TestOverviewCardHeightsFollowContent`、`TestOverviewCardsTopAlignedAndSpacingUniform`、`TestTopicPartitionTableDynamicHeight`、`TestGroupDetailTablesDynamicHeight`、`TestNarrowWindowFourAnchorsReachableWithDynamicContent`） | P0 |
| 隐藏文案覆盖率（i18n） | 静态扫描 + 单元测试 | 仓库全部 Go 源文件 | 所有 `tr/trf/i18n.T/key` 字面量 key 均存在于 `Catalog` 且英文非空、格式动词一致 | 无缺失 key；新增文案必须同步英文（`TestCatalogCoversEveryLiteralKey`、`TestCatalogVerbsMatchSource`） | P1 |
| 一键释放内存与堆回落 | 白盒 + UI 点击 | 独立 state + `ui.NewTester`，替换 `runMemoryTrim` 钩子 | 选中连接与活动标签缓存保留；空闲连接消息 / 配置 / 可视化缓存清理；释放中防重入与冷却期内忽略重复点击；报告文案与通知中心；GC 后堆内存回落 | 钉住数据不丢；`trims` 只按合法点击递增；note 含释放量与已清理缓存；释放 16 MiB 保留载荷后堆回落 ≥ 一半（`TestClearInactiveCachesKeepsPinnedData`、`TestReleaseMemoryDebouncesAndReports`、`TestInactiveCacheReleaseReturnsHeapMemory`） | P0 |
| 批量连接治理 | 白盒 + UI 页面 | 临时 store；kfake / 本地监听器；不触发真实连接 | 属性修改高风险二次确认；批量重命名重名/非法整批拦截；连通性检测并发 6 / 20s 超时 / 取消 / 旧任务隔离；Topic 配置对比差异与单侧标记；无效连接清理在线跳过与 prod/只读确认；模板导入导出剥离凭据与冲突策略 skip/rename/merge | 页面与六个 Tab 正常渲染；护栏无法绕过；模板不含密码 / Token / 认证头；合并不改变现有 ID / 文件夹 / 环境 / 只读标记与凭据（`ui/governance_test.go`、`state/batch_governance_test.go`、`state/templates_governance_test.go`、`state/topic_compare_test.go`、`state/cleanup_rename_test.go`） | P0 |
| `chrome_layout_slots` 回退 | UI 布局（ui.NewTester） | `chromeGOOS` 注入 + `SetTitleBar` | 无标题栏指标（全 0）；macOS Left=72/78；Windows/Linux Right=138/150 | 回退 macOS Leading=72、Win/Linux Trailing=138 且 `Fallback=true`；有宿主值时采用宿主值（`TestChromeLayoutSlotsFallback`） | P1 |
| 90 点环形缓冲隔离 | 白盒（state） | 内存 `VizStore` | 默认容量、200 次追加、跨连接/跨 scope、`ClearScope` | 长度恒为 90，窗口 `[110..199]`；连接与 scope 互不串扰（`TestVizStoreRingFixedCapacity`、`TestVizStoreMultiConnectionIsolation`、`TestVizRingDefault90AndIsolation`） | P1 |
| 过期异步回调丢弃 | 白盒（state） | kfake / 本地监听器 | 取消 fetch/tail、重连重置、文件夹批量取消 | 旧回调不写信号；loading 标志复位；状态回到 idle；无泄漏 goroutine（`TestFetchMessagesCancelResetsStateAndGoroutines`、`TestReconnectResetsInFlightFlags`、`TestConnectFolderCancelStopsQueuedAndInFlight`） | P0 |
| 内联放大镜搜索 | 黑盒 E2E（ui / kfake） | kfake 集群；或静态 signal | 展开态点击搜索输入过滤；折叠态点击快速检索自动展开并聚焦；清空恢复；无匹配提示 | 仅匹配项显示、计数 `1/2`、折叠→展开、清空还原（`TestSidebarSearchTopicsAndGroups`、`TestCollapsedSectionQuickSearch`、`TestBlackBoxSidebarTopicFilter`、`TestSidebarLetterStripJumpsAndCounts`） | P1 |
| 新建 Topic 默认参数 | 黑盒 UI | 临时 store；静态/`kfake` | 概览 Topics 卡片入口；设置默认分区/副本/保留/压缩/清理/minISR；空名称/只读/prod 确认 | 入口位于「刷新 Topic」右侧；默认参数回填；校验与只读拦截；生产需输入资源名（`TestOverviewTopicsNewTopicEntry`、`TestCreateTopicDialogUsesDefaultRetention`、`TestSettingsCategorizedNewOptionsPersist`） | P1 |
| Tab 右键与全部标签 | 黑盒 UI + state | 多标签状态 | 关闭当前/左侧全部/右侧全部；锚点为空；全部标签按连接/环境/类型/名称过滤并跳转 | 锚点保留、活动标签回退、缓存释放；浮层过滤正确且一键切换后关闭（`TestTabContextMenuAndAllTabsSwitcher`、`TestCloseTabsLeftAndRightBatches`） | P1 |
| 通知中心聚合 | 黑盒 UI | 临时 store | 更新、连接失败、内存释放三种既有 signal 变化 | 铃铛未读角标累加为 3；打开聚合展示；标记已读；清空显示「暂无通知」（`TestNotificationCenterAggregatesEvents`） | P1 |
| 状态栏 RSS/CPU 与释放 | 黑盒 UI + state | 注入 `ProcessCPU/ProcessMem`；`ReleaseMemory` | 宽窗 `RSS 88MB · CPU 12%`；窄窗 `88MB · 12%`；重复点击防重入；采样节流 | 窄窗文案精简；按钮可点击；释放完成后写 note 并生成通知（`TestStatusBarResourceFormatAndRelease`、`TestProcessSamplerAndThrottle`） | P1 |
| 锁屏 / 重连恢复 | 黑盒 UI | `lockTestState` 临时 store | 密码锁、无操作自动锁定、设置弹窗下锁定、重连保留标签 | 锁定后无业务文案与锚点；状态栏最右四锚点固定顺序 `[🔍][🔔][⚙][🔒]` 且弹窗下可点击（`TestStatusBarLockButtonLocksAndUnlocks`、`TestStatusBarLockFixedAcrossPagesAndDialogs`、`TestStatusBarAnchorOrderAndReachability`、`TestReconnectResetsInFlightFlags`） | P0 |
| 数据边界与存储容错 | 白盒（kafka/state/storage） | 临时目录 + kfake | 扫描上限 100000、旧配置 clamp、48 MiB 预算截断、超大详情 UTF-8 截断、空采样单行、`0600` 凭据、JSON 损坏/篡改、损坏 / 截断 / 空备份恢复、空工作区与单连接恢复 | 上限被 clamp 且不越界；截断保持合法 UTF-8；权限 0600；损坏文件与损坏备份回退 / 报错且不破坏现有工作区（`TestClampFetchLimit`、`TestFetchScanByteBudget`、`TestNormalizeClampsHostileProfile`、`TestLoadClampsLegacyFetchLimit`、`TestLoadTightensLooseCredentialsPermissions`、`TestLoadMissingFilesAndCorruptFile`、`TestEncryptedBackupRejectsTamperedKDFIterations`、`TestRestoreRejectsCorruptedBackupPreservesState`、`TestRestoreBackupZeroAndOneConnection`） | P0 |
| 安全与合规 | 白盒 + 脚本 | 仅 kfake / 内存文件 | 只读拦截、非生产删除「确认」、prod 删除/修改资源名确认、资源名可复制、取消/断开后不写、日志与导出脱敏、无操作锁定重置、依赖许可证 | 所有写操作先过护栏；断开/只读不发出请求；密码/令牌不落日志；许可证全部兼容 AGPL-3.0（`TestGuardMatrixKeepsTopicIntact`、`TestReadOnlyBlocksMutatingStateOperations`、`TestReadOnlyBlocksKSQLWriteStatements`、`TestProdConfirmFieldCopyAndPaste`、`scripts/check-licenses.sh`、`THIRD_PARTY_NOTICES.md`） | P0 |
| 多集群同名资源隔离（2/20/200 集群同时在线） | 白盒（state）+ UI 黑盒 + kfake 多集群 | 每集群独立 kfake；同名 Topic `orders` 与消费组 `shared-group` | 状态层逐集群 Offset 重置/删组/删 Topic；UI 打开 A 确认框后切换激活连接 B；只读 A + 可写激活 B；2/20/200 集群逐个操作（真实预热会话同时在线） | 只影响显式目标连接；其它集群 Broker Topic/消息水位/消费组/Offset 完全不变；旧弹窗不因激活连接切换而改目标；只读目标全部被拦截（`state/mutation_isolation_test.go`、`state/multi_cluster_scale_test.go`、`ui/blackbox_mutation_isolation_test.go`、`ui/blackbox_multi_cluster_test.go`） | P0 |
| 侧栏多选、资源列表与标签悬浮（2026-12-26 追加） | UI 黑盒 + state + kfake 多集群 | 5 连接 + 文件夹；双 kfake 同名资源 | Ctrl/Shift 多选范围与批量拖文件夹；文件夹计数含嵌套实时刷新；点击侧栏 Topics/消费组打开右侧完整列表并点击跳转；顶部标签悬浮显示连接/集群信息；展开子项相对箭头右移缩进；双集群同名资源隔离 | 已选计数正确；批量拖拽原子更新且不扰会话/runtime；列表按 ProfileID 单例绑定并定位侧栏；悬浮信息含地址/client.id/状态/连接 ID 且不泄漏另一集群；子项在箭头右侧缩进；Broker 数据不变（`ui/sidebar_usability_test.go`、`ui/blackbox_sidebar_isolation_test.go`、`state/folder_batch_test.go`、`state/list_tabs_isolation_test.go`） | P0 |
| 性能与三端 UI | UI 渲染 + pprof | 2000 连接静态状态；平台注入 | 2000 级连接树交互；宽屏 1380 网格 1.35fr:1fr；窄屏 1040 无溢出；macOS/Windows/Linux 合并顶栏 | 顶栏与 Tab 同行；macOS 左留 64–72px、Windows/Linux 右留 138px；4px 顶边贯穿；右下四锚点不挤出（`TestSidebarRendersAtConnectionCap`、`TestGuardBorderSpansFullWindow`、`TestMergedChromeRowMacLayout`、`TestMergedChromeRowWindowsLinuxLayout`、`TestWorkspaceFillsWidthAndNarrowLayoutNoOverflow`） | P0 |
| Topic/分区健康检查（只读） | 白盒（kafka/state）+ UI | 临时 state / kfake；静态健康快照 | Offline / Under-replicated / Leader skew 分类与阈值边界；跨概览筛选芯片、Topics 表、侧栏徽标共享 `TopicHealthFilter`；行内展开与筛选切换隐藏 | 分类与计数一致；健康集群隐藏诊断条与筛选行；筛选联动并动态收紧高度（`kafka/health_topics_test.go`、`ui/v019_features_test.go`、`ui/v017_qa_regression_test.go`） | P0 |
| Broker Controller 标记 | 白盒（kafka/state）+ UI | 临时 state；通知中心 | Controller 标记；首次基线不误报；刷新变更按 Seq 去重并写通知中心；断开重连重置基线 | 标记准确；仅变更产生一条通知；多连接基线隔离（`state/v019_features_test.go`、`ui/v019_features_test.go`） | P0 |
| LogDirs 磁盘目录分析（只读） | 白盒（kafka/state）+ UI | kfake；shard 失败注入；临时 state | 健康/旧版本合集；部分 Broker 失败保留其余目录；Broker 过滤、路径搜索、使用率/大小/分区/Broker 排序；动态高度与窄窗上限；刷新失败提示与容量未知占位 | 部分失败有警告且数据可用；未知 Usage 恒排最后；失败提示不隐藏旧数据；容量未知显示 `-`（`kafka/logdirs_test.go`、`state/v019_features_test.go`、`ui/v019_features_test.go`、`ui/v017_qa_regression_test.go`） | P0 |
| 分区副本重分配（高危写） | 白盒（kafka/state）+ UI + kfake 集成 | kfake 3 Broker；临时 state；UI 点击确认框 | 矩阵草稿与 RF 固定校验；预览/重置；只读 UI+state+GuardWrite 三重拦截；prod 输入 Topic 名；轮询与取消确认；执行中锁定上下文；关闭/驱逐丢弃迟到回调；多连接隔离 | 非法目标被拒；只读无写请求；prod 未输入不可执行；回调按 opGen 丢弃；状态按连接隔离（`kafka/reassignment_test.go`、`state/v019_features_test.go`、`state/v017_qa_test.go`、`ui/v019_features_test.go`、`ui/v017_qa_regression_test.go`） | P0 |
| 消息多选导出与资源列表 XLSX（v0.1.9） | UI 黑盒 + state + kafka | 临时 store / kfake | 消息单击/Shift/Ctrl+A 多选；右键保存选中消息 TXT/JSON 与单条 Key/Value；Topic/消费组列表勾选、已选计数与「导出已选中/全部数据到XLSX」；INT32 分区解析边界 | 导出内容仅含选中项且顺序正确；XLSX 列完整、XML 转义正确；文件 0600；勾选状态按连接隔离；分区负数/溢出被拒 | `ui/message_export_test.go`、`ui/topics_export_test.go`、`ui/groups_export_test.go`、`state/topics_export_test.go`、`state/groups_export_test.go`、`kafka/export_test.go`、`kafka/topic_configs_integration_test.go`、`state/app_state_test.go` | P1 |
| 健康跳转、命令面板与设计系统（v0.2.0） | UI 黑盒 + state + 更新器 + 截图回归 | 临时 store / kfake / headless 截图 | 健康指标跳转与筛选 fail-closed；侧栏 LogDirs 入口与可见快捷菜单；Cmd/Ctrl+K 命令面板；表格列宽与主题对比度；平台命名产物与更新器兼容；CJK 字体与 20 张中英文截图 | 跳转与筛选显式绑定连接；快照缺失/淘汰清空筛选；命令面板可键盘执行；对比度达标；产物含平台/架构且兼容旧命名；中文截图无缺字 | `ui/health_actions_test.go`、`state/health_logdirs_isolation_test.go`、`ui/command_palette_test.go`、`ui/contrast_test.go`、`ui/format_text_test.go`、`ui/shortcuts_test.go`、`update/install_test.go`、`ui/screenshots_test.go` | P0 |
| v0.1.7 修复回归 | 自动化 + UI | 临时 store / 模拟 host | 缺失英文 key；I18n 覆盖率；Windows 更新脚本环境变量与 `/D` 参数；侧栏锚点注册表；消息详情另存为；令牌与折叠高度；1040/1440 布局 | 全部回归通过（`ui/v017_qa_regression_test.go`、`i18n/catalog_coverage_test.go`、`update/install_test.go`、`ui/sidebar_anchor_test.go`、`ui/design_tokens_test.go`） | P0 |
| 标签组、统一菜单、居中跳转与空闲零流量（v0.2.1） | UI 黑盒 + state + 会话池 | 临时 store / kfake / 双连接交错标签 | 顶部标签按集群分组、点击标签/组头切换集群；侧边栏右键与 `⋯` 菜单统一主题自绘；字母锚点跳转目标居中；侧边栏滚动条左键拖拽；消息导出仅输出原始 Value；空闲会话客户端 5 秒关闭且活跃借用不被误关 | 同集群标签同组且点击切换；两入口均为应用内 RoleMenu 无系统菜单；跳转目标位于视口中央；无操作时无后台 Kafka/Prometheus 拉取；Value 导出逐行一致；2/20/200 隔离矩阵保持通过（`ui/chrome_tabs_test.go`、`ui/menu_consistency_test.go`、`ui/sidebar_anchor_test.go`、`ui/sidebar_scroll_test.go`、`ui/message_export_test.go`、`state/session_client_test.go`） | P0 |

| 诊断、生命周期、审计与体验修复（v0.2.2） | 白盒（kafka/state）+ UI 黑盒 + 导出 | 临时 store / kfake / 静态快照 | 消费组重平衡诊断与成员 Lag；Topic 生命周期空/冷/RF 偏离/策略冲突与连接后自动加载；只读审计账本 `audit.jsonl` 0600 与发送审计；8 项 UX 修复（矩阵图例计数与吞吐对齐、条数合并控件/占位符/JSON 预览格式化、消费组头/基线提示/滞后 Topic 捷径、主题网格居中、消息 Headers/JSON 固定列、健康卡换行与异常 Topic 跳转、连通性摘要持久化、LogDirs 目录 Topic 下钻）；冷 Topic 当前末端与部分错误保守判定 | 诊断值/筛选/导出列正确；审计只追加 0600 且无可编辑入口、不含载荷；图例计数与矩阵一致；固定列提取准确且原始字节不变；摘要跨重开保留且明细折叠；目录 Topic 按大小降序；连接后生命周期自动加载、重连标志复位；全部 309 条用例通过（`kafka/group_diagnostics_test.go`、`kafka/topic_lifecycle_test.go`、`state/audit_ledger_test.go`、`state/lifecycle_audit_integration_test.go`、`state/message_columns_connectivity_test.go`、`kafka/message_columns_test.go`、`ui/ux_fixes_test.go`、`ui/feature_diag_test.go`、`state/multi_cluster_tabbar_isolation_test.go`、`ui/blackbox_tabgroup_isolation_test.go`、`ui/chrome_tabs_test.go`、`docs/test-cases-v0.2.2.md`） | P0 |

## 2. 护栏防绕过矩阵

| 护栏 | 绕过尝试 | 预期 | 自动化验证 |
| --- | --- | --- | --- |
| `read_only` | 直接调用 state 写方法（发送/创建/删除/改配置/加分区/删记录/重置 Offset/删消费组）绕过 UI | 全部在发请求前拦截并提示只读，界面数据不变 | `state/v014_test.go: TestReadOnlyBlocksMutatingStateOperations`；`kafka/acl_test.go: TestACLReadOnlyGuard`；`state/v018_qa_test.go: TestGuardMatrixKeepsTopicIntact` |
| 全环境删除确认 | 删除 Topic / 空消费组只点按钮不输入「确认」；非生产环境不输入「确认」 | 按钮禁用，确认词不匹配不执行；每个 Dialog 打开时清空旧输入；非生产环境必须输入「确认」 | `ui/delete_confirm_test.go`；`ui/groups_view.go`/`ui/sidebar.go` 确认字段 |
| `prod` 资源名确认 | 非 prod 或 prod 未输入精确资源名；prod 删除 Topic/空消费组只输入通用「确认」；不同写操作类别 | 仅 prod 且删除 Topic/删空消费组/改配置/加分区/删记录/重置 Offset/改 ACL/重分配需精确资源名；通用「确认」或错误资源名不可执行；dev 删除需「确认」 | `kafka/v014_test.go: TestEnvAndReadOnlyGuards`；`ui/delete_confirm_test.go`；`ui/blackbox_safety_test.go`；`state/v018_qa_test.go: TestGuardMatrixKeepsTopicIntact` |
| 对话框资源名复制 | 打开删除 Topic/消费组、重置 Offset、改配置、ACL、重分配等确认弹窗 | 资源名文本可选中；点击「复制资源名」后剪贴板等于精确目标名并显示复制反馈；粘贴可满足 prod 确认输入 | `ui/v014_test.go: TestProdConfirmFieldCopyAndPaste`；`ui/delete_confirm_test.go` |
| 多集群同名资源隔离 / 旧弹窗串集群 | 2/20/200 个集群（真实预热会话同时在线）使用同名 Topic/消费组；打开 A 的确认弹窗后切换激活连接为 B；只读 A + 可写激活 B | 所有修改/删除只作用于显式目标集群；其它集群 Broker 数据、消费组与 Offset 不变；旧弹窗保持来源连接；只读 A 全部被拦截且 B 不变 | `state/mutation_isolation_test.go`；`state/multi_cluster_scale_test.go`；`ui/blackbox_mutation_isolation_test.go`；`ui/blackbox_multi_cluster_test.go` |
| 批量治理高风险确认 | 批量关闭只读 / 强制设为 prod 只点预览不点二次确认；清理只读或 prod 连接；模板合并试图改写凭据 / 护栏标记 | 预览后必须再次点击「确认高风险修改 / 确认高风险清理」才持久化；模板合并保留现有 ID、名称、文件夹、环境 / 只读标记与已保存凭据；模板导出 / 导入剔除全部凭据 | `ui/governance_test.go: TestGovernanceBatchEditRequiresProdAndUnlockConfirmation`、`TestGovernanceInvalidCleanupFlow`；`state/batch_governance_test.go`；`state/templates_governance_test.go: TestExportTemplateStripsEveryCredential`、`TestTemplateImportStripsEmbeddedCredentials` |
| 取消 / 断开 / 切连接后的延迟写 | 取消批量连接后旧回调回写；断开后调用删除；重连后旧请求回包 | 旧回调按 context generation 丢弃；断开后写方法直接返回；只读/断开状态不触达 broker | `state/folder_connect_test.go: TestConnectFolderCancelStopsQueuedAndInFlight`；`state/fetch_state_test.go: TestFetchMessagesCancelResetsStateAndGoroutines`；`state/audit_test.go: TestReconnectResetsInFlightFlags`；`state/v018_qa_test.go: TestGuardMatrixKeepsTopicIntact` |
| 副本重分配护栏 | 只读直接调用执行/取消；prod 未输入 Topic 名称；执行中切换 Topic / 关闭 Tab / 驱逐 | UI 禁用且在 state 与 kafka `GuardWrite` 再次拦截；prod 要求精确输入 Topic 名；进行中锁定上下文并按代际丢弃迟到回调 | `state/v019_features_test.go`、`state/v017_qa_test.go`、`kafka/reassignment_test.go`、`ui/v019_features_test.go`、`ui/v017_qa_regression_test.go` |

## 3. 新增 / 更新测试文件清单

**新增（v0.1.7）**

- `kafka/health_topics.go`、`kafka/logdirs.go`、`kafka/reassignment.go` 及对应 `*_test.go`：Topic 健康分类、LogDirs 采集/过滤/排序、副本重分配计划/预览/执行/取消/轮询。
- `state/health_extras.go`、`state/logdirs.go`、`state/reassign.go`、`state/v019_features_test.go`、`state/v017_qa_test.go`：按连接隔离的 Controller 变更检测、LogDirs 状态、重分配工作区状态与护栏/忙锁/代际测试。
- `ui/logdirs_view.go`、`ui/reassign_view.go`、`ui/v019_features_test.go`、`ui/v017_qa_regression_test.go`：LogDirs 分析页、副本重分配工作区、健康诊断条/筛选/侧栏徽标/Controller 标记/磁盘卡下钻及修复回归测试。
- `ui/design_tokens_test.go`：设计令牌与折叠卡片高度门禁。
- `docs/test-cases-v0.1.7.md`、`docs/test-report-v0.1.7.md`：本版用例与测试报告/缺陷清单。

**新增（侧栏可用性 2026-12-26）**

- `ui/resource_lists_view.go`、`ui/sidebar_usability_test.go`：按连接隔离的全部 Topics / 消费组列表、列表行跳转、侧栏 Ctrl/Shift 多选与批量拖拽、文件夹计数刷新、顶部标签悬浮信息、子项缩进。
- `ui/blackbox_sidebar_isolation_test.go`：双 kfake 同时在线同名资源下验证新列表/跳转/多选拖拽不跨集群。
- `state/folder_batch_test.go`、`state/list_tabs_isolation_test.go`：批量移动文件夹原子/持久化/隔离与列表标签显式 ProfileID 绑定。

**新增（多集群独立性与误删防护）**

- `state/mutation_isolation_test.go`：显式 profile 写操作不串集群、只读目标 + 可写激活连接矩阵、ACL 授权跨集群隔离。
- `state/multi_cluster_scale_test.go`：2/20/200 集群建立真实预热会话同时在线，含同名 Topic/消费组与每集群唯一 Topic，逐集群重置 Offset、删除消费组、删除 Topic 的数据隔离。
- `ui/blackbox_mutation_isolation_test.go`：删除 Topic / 删除消费组 / 重置 Offset 确认弹窗在激活连接切换后仍绑定来源集群。
- `ui/delete_confirm_test.go`、`ui/blackbox_safety_test.go`、`ui/blackbox_multi_cluster_test.go`：更新 prod 删除必须输入资源名、非生产确认词与资源名复制门禁。

**新增（v0.1.6 阶段三 / 四）**

- `ui/dynamic_layout_test.go`：动态高度公式、概览卡片收缩与顶对齐、分区 / 成员 / 积压表上限与窄窗折叠、窄窗四锚点可达断言。
- `i18n/catalog_coverage_test.go`：扫描全仓库 `tr/trf/i18n.T/i18n.Tf` 字面量 key，验证英文翻译 100% 覆盖。
- `state/capacity_matrix_test.go`：连接 0 / 1 / 200 与文件夹 0 / 1 / 200 边界矩阵、空 / 单连接备份恢复、损坏备份拒绝且保留工作区。
- `state/memory_release_test.go`：空闲缓存清理保留钉住数据、一键释放按钮路径与冷却、释放后 Go 堆回落。
- `ui/governance.go`、`ui/governance_test.go`：批量连接治理工作区页面（六个 Tab）与其 UI 测试。
- `state/batch.go`、`state/rename.go`、`state/cleanup.go`、`state/templates.go`、`state/topic_compare.go`、`state/profiling.go`、`kafka/template.go`、`storage/template.go`：批量治理、模板与性能剖析实现。
- `state/batch_governance_test.go`、`state/cleanup_rename_test.go`、`state/templates_governance_test.go`、`state/topic_compare_test.go`、`state/profiling_test.go`：对应白盒测试。

**新增（v0.1.5 QA 基建）**

- `ui/app_shell.go`：UI-only 外壳状态（顶栏动作、全部标签浮层、通知中心聚合），不修改 state/storage/kafka。
- `ui/chrome_layout.go`：`chromeLayoutSlots` 槽位回退、右侧工作区顶部 4px 环境警戒线、合并顶栏、Tab 栏、全部标签浮层。
- `ui/v018_layout_test.go`：布局 / 通知 / 状态栏测试（见矩阵）。
- `ui/v018_geometry_test.go`：窗口控制与 Tab 同行、图标对齐、工作区顶部警戒线、侧栏底部内联建文件夹与折叠隐藏、高 DPI 缩放及故障注入自检。
- `state/folder_connect_test.go`：3 层文件夹批量连接并发/取消、一键断连丢弃运行时缓存且保留保存配置。
- `state/v018_qa_test.go`：护栏矩阵 + 默认 90 点环形缓冲隔离 + 进程采样节流。
- `scripts/qa-gate.sh`：一键门禁（含可选 pprof）。
- `docs/qa-test-plan.md`：本方案。

**更新**

- `ui/workspace.go`：移除独立标题栏与工作区 context 行，合并顶栏 + Tab 栏；状态栏 RSS/CPU/释放与最右四锚点；Root 挂载 4px 顶边与浮层。
- `ui/sidebar.go`：头部瘦身（动作移到合并顶栏，保留内联搜索、3 层文件夹与树形交互）。
- `ui/brokers_view.go`：宽屏「磁盘与日志目录」+「Brokers」1.35fr:1fr 自适应网格、窄屏堆叠、卡片占满宽度、数字列右对齐与最小文本宽。
- `ui/theme.go` / `ui/icons.go`：状态栏锚点样式令牌与铃铛图标（全部使用 Semantic Tokens）。
- `ui/display_prefs_test.go`：适配新的合并顶栏与右下锚点位置。

## 4. 关键用例骨架（节选，完整代码见文件）

```go
// ui/v018_layout_test.go — macOS / Windows / Linux 合并顶栏与拖拽隔离
tt := ui.NewTester(func() { Root(st) }, 1280, 820)
tt.SetTitleBar(ui.TitleBar{Height: 32, Left: 72, Bottom: 32})
tt.Frame()
guard, _ := tt.Find("环境警戒边框") // Y=合并顶栏高, X=右侧工作区左缘, H=4
tab, _ := tt.Find("订单主题")        // Y 在 guard 下方同一行
if tt.DragRegionAt(ui.Point{X: 1256, Y: guard.Y + guard.H + 18}) != true { t.Fatal("blank drag region") }
if tt.DragRegionAt(tab.Center()) { t.Fatal("tab must block drag") }
```

```go
// ui/v018_layout_test.go — 状态栏最右固定锚点顺序与弹窗可达
labels := []string{"全部标签", "通知中心", "打开设置", "锁定"}
prev := float32(-1)
for _, l := range labels {
    r, _ := tt.Find(l)
    if r.X <= prev || r.W < 24 || r.H < 24 { t.Fatalf("anchor %s order/size: %+v", l, r) }
    prev = r.X + r.W
}
```

```go
// state/v018_qa_test.go — 仅 kfake 的护栏零写入验证
cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
st.setConnState(p.ID, ConnState{Status: StatusIdle})
st.DeleteTopic(nil, "orders")
if !hasOrders() { t.Fatal("disconnected profile still deleted the topic") }
```

## 5. 门禁命令与发布准出标准

```bash
go build ./...
go vet ./...
go tool mygo vet .
go test ./...
go test -race ./...
bash scripts/check-licenses.sh
# 或一键执行：
./scripts/qa-gate.sh

# pprof 检查（QA_PROFILE=1 时脚本自动执行）
QA_PROFILE=1 ./scripts/qa-gate.sh
# 等价手工命令：
go test ./ui -run TestSidebarRendersAtConnectionCap -count=1 \
  -cpuprofile /tmp/kafkaduo-cpu.out -memprofile /tmp/kafkaduo-mem.out
go tool pprof -top -nodecount=20 /tmp/kafkaduo-cpu.out
go tool pprof -top -alloc_space -nodecount=20 /tmp/kafkaduo-mem.out
go test ./state -run '^$' -bench 'Benchmark' -benchmem -benchtime=200ms
```

**发布阻断红线（任一不满足即禁止发版）**

1. `go build ./...`、`go vet ./...`、`go tool mygo vet .` 有任何错误（含 MyGo 信号 untracked / 绑定内写 / 静态 Effect 告警）。
2. `go test ./...` 或 `go test -race ./...` 任意失败、超时或出现 DATA RACE。
3. `scripts/check-licenses.sh` 存在 `MISSING` / `UNKNOWN` / 与 `THIRD_PARTY_NOTICES.md` 不一致的依赖许可证；AGPL-3.0 不兼容依赖（如强 copyleft 链接）进入主程序。
4. `TestSidebarRendersAtConnectionCap` 首帧 >10s 或稳态帧均 >500ms；`pprof` 显示单帧内新增无界分配或 2000 连接下内存持续增长。
5. 任何测试连接真实 / 生产 Kafka、写入真实凭据，或护栏矩阵（只读、删除确认、prod 确认、断开/取消不写）出现绕过。
6. 状态栏最右四锚点在 1040px 窄窗或模态弹窗下被挤出视口 / 不可点击；窗口控制按钮、新建连接与折叠图标未对齐；4px 警戒线未位于右侧工作区顶部或与窗口按钮重叠；侧栏收起仍可新建文件夹。
7. 发布（打 tag / 发布更新）前未按《测试用例生成与发布前测试规则》生成或更新 `docs/test-cases-vX.Y.Z.md`、未完成确认范围内测试与测试报告/缺陷清单（用户明确豁免的除外）。
