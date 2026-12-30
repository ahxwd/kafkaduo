# KafkaDuo v0.2.2 测试报告与缺陷清单

> 报告日期：2026-12-30 · 版本：v0.2.2（main） · 依据：[测试用例生成与发布前测试规则](qa-test-case-rules.md)、[v0.2.2 测试用例](test-cases-v0.2.2.md)
> 关联：[QA 测试方案](qa-test-plan.md)、[更新日志](../CHANGELOG.md)、[v0.2.1 测试报告](test-report-v0.2.1.md)

## 1. 测试概况

| 项 | 内容 |
| --- | --- |
| 测试版本 | v0.2.2（基线 v0.2.1 + 消费组重平衡诊断 + Topic 生命周期巡检与导出 + 本地只读审计账本 + 8 项 Topic/消息/消费组/设置/健康/连接/LogDirs 体验修复 + 代码审查修复） |
| 测试环境 | macOS 15.3 arm64 · Go 1.27.3 · MyGo v1.0.0-beta.14 |
| 测试范围 | 全量 316 条用例（P0 101 / P1 186 / P2 29）：保留 v0.2.1 全部 286 条用例并新增 GRP-17–GRP-19、TOP-16–TOP-17、SYS-19–SYS-20、UX-01–UX-19、REG-28–REG-30、MSG-22，覆盖新功能、边界值、异常、安全红线、i18n、导出、黑盒 UI 交互与代码审查回归 |
| 数据与隔离 | 自动化测试使用 `t.TempDir` / 独立 `KAFKADUO_HOME`；Kafka 使用 kfake 内存集群与 `127.0.0.1` 临时端口；未连接任何远端或生产集群；未使用真实凭据 |
| 平台验证 | 本机 macOS arm64 运行全量 Go 测试、vet、MyGo vet、race、许可证检查、CJK 截图生成与对比度审计；三端安装包与便携包由 GitHub Actions `v0.2.2` tag 工作流构建 |
| 执行方式 | Go 单元/集成测试、`ui.NewTester` 无窗口黑盒 UI 交互测试、截图回归与 `./scripts/qa-gate.sh` 一键门禁；按既有决策 Q3 不做本地产物人工冒烟 |

## 2. 执行统计

| 指标 | 数量 |
| --- | --- |
| 用例总数 | 316 |
| 已执行 | 316（100%，自动化与回归映射） |
| 通过 | 316 |
| 失败 | 0 |
| 阻塞 / 未执行 | 0 / 0 |
| P0 | 101 条，全部通过 |
| P1 | 186 条，全部通过 |
| P2 | 29 条，全部通过 |

| 模块 | 用例数 | 其中 P0 | 执行结果 |
| --- | --- | --- | --- |
| CONN 连接配置 | 21 | 5 | 全部通过 |
| SIDE 会话/侧栏 | 25 | 6 | 全部通过 |
| FOLD 文件夹 | 10 | 4 | 全部通过 |
| OVER 集群概览 | 9 | 2 | 全部通过 |
| TOP Topic | 17 | 8 | 全部通过 |
| MSG 消息浏览 | 22 | 3 | 全部通过 |
| SEND 发送消息 | 8 | 3 | 全部通过 |
| GRP 消费组 | 19 | 5 | 全部通过 |
| ACL 权限 | 8 | 3 | 全部通过 |
| KSQL ksqlDB | 8 | 1 | 全部通过 |
| GOV 批量治理 | 14 | 8 | 全部通过 |
| SET 设置 | 19 | 5 | 全部通过 |
| LOCK 应用锁 | 8 | 3 | 全部通过 |
| BAK 备份恢复 | 9 | 4 | 全部通过 |
| UPD 在线更新 | 7 | 2 | 全部通过 |
| SYS 系统/内存/调试/审计 | 20 | 9 | 全部通过 |
| SEC 安全护栏 | 8 | 8 | 全部通过 |
| COMP 兼容/布局 | 6 | 2 | 全部通过 |
| HLT 分区健康 | 7 | 2 | 全部通过 |
| CTRL Controller | 4 | 2 | 全部通过 |
| LOGD LogDirs | 8 | 2 | 全部通过 |
| REAS 副本重分配 | 10 | 5 | 全部通过 |
| REG 修复回归 | 30 | 9 | 全部通过 |
| UX 体验修复 | 19 | 0 | 全部通过 |
| **合计** | **316** | **101** | **全部通过** |

## 3. 代码审查与缺陷清单

本版先完成用户要求的 8 项体验修复，随后对全部改动（含上一轮新增的消费组诊断、生命周期巡检与审计账本）做代码审查并修复以下缺陷：

| 编号 | 缺陷/需求项 | 预期结果 | 修复与回归证据 |
| --- | --- | --- | --- |
| R-0.2.2-1 | 连接成功后未自动加载 Topic 生命周期诊断；重连/取消时 `TopicLifecycleLoading` 未复位导致后续刷新被永久拦截 | 连接完成即加载生命周期；重连/断开清空旧结果与加载标志 | `state/app_state.go` 连接成功路径触发 `RefreshTopicLifecycleFor`，`resetInFlightFor` 复位生命周期状态；`state/lifecycle_audit_integration_test.go`（REG-28）验证连接后加载 |
| R-0.2.2-2 | 冷 Topic 判定使用旧 Topic 快照日志末端，且 ListOffsets 部分错误可能把活跃 Topic 误报为冷 Topic | 使用当前日志末端比较，部分错误时保守不判冷 | `kafka/topic_lifecycle.go` 增加当前 end offset 查询与 `allKnown` 保护；`TestDetectInactiveTopicsKfake` 验证快照后新写入不误判、未来截止可判冷、空 Topic 不参与 |
| R-0.2.2-3 | 发送消息成功/失败未进入审计账本，与只读拦截记录及审计操作标签不一致 | 发送成功与失败均追加结构化记录且不包含消息正文 | `SendMessage` 回调增加 `auditWrite`（仅 partition/count 摘要）；`TestConnectLoadsTopicLifecycleAndSendIsAudited` 验证记录与载荷隔离（SYS-20） |
| R-0.2.2-4 | 删除连接后遗留该连接的连通性报告与消息固定列偏好 | 删除连接时清理对应偏好，其他连接不受影响 | `DeleteProfile` 调用 `ForgetConnectivityReport` 与 `forgetPinnedColumnsForProfile`；`state/message_columns_connectivity_test.go` 验证持久化、清理与重启恢复 |
| R-0.2.2-5 | Topic 矩阵图例无计数；吞吐空态与分区消息量层级/基线不一致 | 图例显示四类角色实时计数；空态与分区消息量统一 Baseline 与层级 | `ui/topic_viz.go`；`TestTopicVizEmptySamplesAndNoOverlap`、`TestTopicMatrixLegendCounts`（UX-01/UX-02） |
| R-0.2.2-6 | 消息条数输入与预设重复；过滤占位符截断；JSON 全文只能手动阅读 | 合并为单个可编辑预设控件；占位符完整；详情支持一键格式化/还原预览且原始字节不变 | `ui/topic_view.go`、`i18n/catalog.go`；`TestMessagesToolbarSingleFetchLimitPresetsAndPlaceholder`、`TestMessageDetailJSONFormatPreviewOnly`（UX-03–UX-05） |
| R-0.2.2-7 | 消费组头部 `consumer /` 悬空斜杠与间距；无 Lag 基线时 Lag Δ 全为 — 但无解释；滞后 Topic 缺少快捷入口 | 协议标签洁净拼接；显示「基线：未设置」并弱化表头；非零 Lag Topic 一键打开消息浏览并定位侧栏 | `ui/groups_view.go`；`TestGroupHeaderProtocolLagBaselineAndLaggingTopicShortcut`（UX-06–UX-08） |
| R-0.2.2-8 | 主题名称拼写需确认；深色 8 张主题卡片 5+3 留下不对称空白 | 名称精确为 Catppuccin Latte；主题网格按可用宽度均衡分行并居中（8 张为 4+4） | `ui/settings_modal.go`、`ui/themes.go`；`TestSettingsThemeGridBalancedCenteredAndSpelling`（UX-09） |
| R-0.2.2-9 | 消息表无法固定 Headers / JSON 字段列 | 菜单可勾选 Header 或顶层 JSON 字段作为自定义列，按连接+Topic 持久化并可清除，原始字节不变 | `kafka/message_columns.go`、`state/message_columns.go`、`ui/topic_view.go`；`TestDiscoverAndExtractMessageColumns`、`TestPinnedMessageColumnsPersistPerProfileAndTopic`、`TestMessageTablePinnedColumnsFromHeadersAndJSON`（UX-10） |
| R-0.2.2-10 | 健康卡 Brokers 副文本被截断（`Expected 2 · Controller Onli...`）；异常 Topic 芯片误开副本重分配 | 副文本自动换行完整显示并可 Tooltip；芯片直达全部 Topics 列表并应用该 Topic 主要异常筛选 | `ui/brokers_view.go`、`kafka/health_topics.go`；`TestOverviewBrokersTileWrapsControllerStatus`、`TestOverviewHealthStripFiltersTopicsExpandsAndOpensReassign`（UX-11） |
| R-0.2.2-11 | 连通性测试结果关闭弹窗后丢失，重开需重新测试或展开详情 | 按连接持久化单行摘要（如 `TCP OK · 12ms`），重开默认折叠地址明细，可一键展开 | `state/connectivity.go`、`storage/store.go`、`ui/conn_modal.go`；`TestConnectivitySummaryPersistsAcrossReopenWithoutDetail`、`TestConnectivitySummaryTextFormats`（UX-12） |
| R-0.2.2-12 | LogDirs 目录行无法查看占用该目录的 Topic 明细 | 点击目录行列出按大小排序的 Top Topic、占比与分区数；切换目录更新且不串旧数据 | `kafka/logdirs.go`、`kafka/health.go`、`ui/logdirs_view.go`、`state/logdirs.go`；`TestCollectLogDirsHealthyKfake`、`TestLogDirsRowClickListsTopTopicsBySize`（UX-13） |
| R-0.2.2-13 | 新增组诊断/生命周期/固定列/连接摘要文案缺少英文翻译或格式动词不一致 | i18n 扫描全部通过且中英文动词一致 | `i18n/catalog.go`；`go test ./i18n` |
| R-0.2.2-14 | 3/30 集群在 Tab 组场景下的同名 Topic / 消费组操作隔离缺少专项回归 | 3/30 集群跨 Tab 切换后显式/ Tab 绑定操作只影响目标集群，其他集群同名数据与 Tab 不变 | `state/multi_cluster_tabbar_isolation_test.go`（3/30 集群真实预热会话 + 交错 Tab + DeleteRecords/ResetOffsets/DeleteGroup/DeleteTopic）、`ui/blackbox_tabgroup_isolation_test.go`（3 集群标签组 UI 黑盒）、`ui/chrome_tabs_test.go: TestTabGroupsKeep30InterleavedClustersSeparate`；`REG-30` |
| R-0.2.2-15 | 消息浏览页条数/状态文本在窄工作区换行堆叠到过滤控件；拉取消息时扫描进度反复刷新推动按钮与列表频闪 | 状态栏与扫描进度固定高度单行显示（超长省略 + Tooltip），拉取过程中工具栏、停止按钮与消息列表位置保持不变 | `ui/topic_view.go`；`ui/ux_fixes_test.go: TestMessageStatusStripSingleLineAndStableDuringScan`（MSG-22） |
| R-0.2.2-16 | 顶部标签栏、侧边栏新建文件夹、右侧详情页与底部状态栏之间存在多条分割线与卡片/表格/详情面板外边框，页面分割感强 | 仅保留侧边栏与右侧工作区之间的浅色渐变分割线，其余布局分割线、卡片/表格/详情面板外边框与多余分隔线去除 | `ui/theme.go`、`ui/sidebar.go`、`ui/chrome_layout.go`、`ui/workspace.go`、`ui/topic_view.go`及各详情视图；`TestUnifiedBorderlessSurfacesAndSidebarDivider`（UX-14） |
| R-0.2.2-17 | 主题选择器保留 11 套自定义配色，主题过多且未与无边框视觉统一；旧主题偏好需要平滑迁移 | 仅保留跟随系统、浅色、深色三种主题，更新明暗配色并通过对比度审计；旧命名主题按明暗自动迁移 | `ui/themes.go`、`ui/settings_modal.go`、`ui/theme.go`；`TestThemeModesAndLabels`、`TestAppThemePalettes`、`TestThemePreviewShowsOnlyThreeModes`、`TestSettingsSelectOneOfThreeThemes`（UX-15） |
| R-0.2.2-18 | 消息浏览条数控件样式与起始不一致；提示行与已拉取计数分占两行；固定列按钮缺少图标/完整展示 | 条数改为标准下拉框且与起始同高；提示与状态同行；固定列按钮带图钉、数量、箭头与加宽菜单 | `ui/topic_view.go`、`ui/icons.go`；`TestMessagesToolbarSingleFetchLimitPresetsAndPlaceholder`、`TestMessageStatusStripSingleLineAndStableDuringScan`、`TestMessageTablePinnedColumnsFromHeadersAndJSON`（UX-17/18） |
| R-0.2.2-19 | 发送消息页右侧大块空白、控件未对齐 | 目标设置两列等宽，编码选择器右对齐，输入区铺满整行，发送操作靠右对齐 | `ui/topic_view.go`（`sendPane`）；发送页 UI 回归与截图检查（UX-19） |
| R-0.2.2-20 | 亮色 / 深色主题需采用 OxideTerm Code Light / Magnetite 配色且旧值平滑迁移 | 使用 Code Light 与 Magnetite 色板（muted 微调满足 AA），旧主题按明暗迁移 | `ui/themes.go`；`TestAppThemePalettes`、`TestThemePalettesMeetContrastAudit`（UX-15） |
| R-0.2.2-21 | 缺少状态栏一键切换浅色 / 深色模式入口 | 状态栏增加太阳 / 月亮主题按钮，一键切换并持久化 | `ui/workspace.go`、`ui/icons.go`；`TestStatusBarOneClickThemeToggle`（UX-16） |
| R-0.2.2-22 | 浅色 / 深色下不同窗格背景分别为白色与灰色、黑色与黑褐色 | 浅色所有窗格统一 #f8f9fb，深色所有窗格统一 #17191a（Background = Surface） | `ui/themes.go`；`TestAppThemePalettes`、`TestUnifiedBorderlessSurfacesAndSidebarDivider` |
| R-0.2.2-23 | 设置外观主题分散为三组纵向排列；锁屏后 KafkaDuo 图标左上角有透明脉冲方框闪烁 | 三张主题卡片同一行展示；移除锁屏脉冲方框与循环动画，仅保留一次性弹入动效 | `ui/settings_modal.go`、`ui/lock_screen.go`；`TestThemePreviewShowsOnlyThreeModes`、`TestSettingsThemeGridBalancedCenteredAndSpelling`、`TestLockScreenAnimationStyles`（图标区域稳定校验） |

无未关闭的 P0/P1 缺陷或阻塞项。

## 4. 验证证据

| 验证项 | 证据（自动化与命令） | 结果 |
| --- | --- | --- |
| 全量测试 | `go test ./...`（根包、biometric、i18n、kafka、state、storage、ui、update 全部 `ok`） | 通过 |
| 质量门禁 | `./scripts/qa-gate.sh`（`go build ./...`、`go vet ./...`、`go tool mygo vet .`、`go test ./...`、`go test -race ./...`、`scripts/check-licenses.sh`） | 通过 |
| 新增功能白盒 | `kafka/group_diagnostics_test.go`、`kafka/topic_lifecycle_test.go`、`state/audit_ledger_test.go`、`state/lifecycle_audit_integration_test.go`、`state/message_columns_connectivity_test.go`、`kafka/message_columns_test.go` | 通过 |
| 新增体验黑盒 UI | `ui/ux_fixes_test.go`（8 项体验修复、矩阵图例计数、条数合并控件、JSON 预览、固定列、基线提示、主题网格、健康卡换行与芯片、连通性持久化、LogDirs 行下钻） | 通过 |
| 旧功能回归 | `ui/v019_features_test.go`、`ui/v014_test.go`、`ui/viz_test.go`、`ui/screenshots_test.go` 等全量 UI 用例 | 通过 |
| i18n 覆盖 | `i18n/catalog_coverage_test.go`：扫描 2886 个字面量 key，英文非空且格式动词一致 | 通过 |
| 设计令牌 | `ui/design_tokens_test.go`（无裸字号/裸正间距） | 通过 |
| 截图与官网 | `KAFKADUO_SCREENSHOTS=1 go test ./ui -run 'TestGenerateScreenshots|TestScreenshotFontRendersCJK' -count=1` 生成中英文 20 张 1440×900 PNG；`python3 scripts/build-site-docs.py` 重建 `/docs` 与 `/zh/docs`；`_headers` JSON-LD CSP sha256 与首页版本/更新日志同步 v0.2.2 | 通过 |
| 多集群隔离回归 | `state/multi_cluster_scale_test.go`（2/20/200 kfake 同时在线）、`state/mutation_isolation_test.go`、`ui/blackbox_*isolation_test.go` | 通过 |
| 3/30 集群 Tab 组操作隔离 | `state/multi_cluster_tabbar_isolation_test.go: TestMultiClusterTabBarOperationIsolation3And30`（3/30 集群唯一 Offset/消息/唯一 Topic 校验全量 Broker 状态，Tab 交错并从另一集群 Tab 激活时执行删除记录/重置组/删组/删 Topic）、`ui/blackbox_tabgroup_isolation_test.go: TestBlackboxTabGroupsKeep3ClusterMutationsIsolated`（3 集群标签组头切换 + 删除甲 Topic + 重置乙 Group，核对丙与甲数据）、`ui/chrome_tabs_test.go: TestTabGroupsKeep30InterleavedClustersSeparate`（30 集群同名 Tab 分组与组头选择） | 通过 |
| 安全护栏回归 | `state/guard`/`v018_qa_test.go`、`kafka/acl_test.go`、`ui/delete_confirm_test.go`、`ui/blackbox_safety_test.go` | 通过 |

## 5. 遗留问题、风险与放行结论

| 项 | 说明 | 建议动作 |
| --- | --- | --- |
| macOS / Windows / Linux 产物 | 由 GitHub Actions `v0.2.2` tag 工作流在三端 runner 构建并上传 | 发布后核对 v0.2.2 Release 资产命名与 `SHA256SUMS.txt` |
| 生命周期诊断额外只读请求 | 连接/刷新 Topic 后自动调用 DescribeConfigs 与 ListOffsets 时间戳查询，均为有界只读请求，失败时降级不阻断主流程 | 后续如需进一步降低首屏开销可做按需缓存或节流 |
| 固定列字段发现 | 仅扫描当前已拉取消息前 200 条中的 Headers 与顶层 JSON 字段；深层嵌套字段不单独发现，超长值预览截断到 512 字符 | 如后续需要嵌套路径可扩展字段选择器 |
| 真实 Kafka / ksqlDB 容器 | 沿用 kfake 内存集群与 mock，无远端/真实凭据 | 后续按需用 `127.0.0.1` 临时容器抽查 |

**放行结论：可上线。** 全量 316 条用例自动化映射通过，P0 101 条无阻塞；用户要求的 8 项体验修复、上一轮诊断/生命周期/审计功能与代码审查发现的 4 类可靠性问题均已修复并有回归测试；`./scripts/qa-gate.sh` 全绿。

## 6. 发布前检查清单

- [x] 已生成/更新 `docs/test-cases-v0.2.2.md`，保留 v0.2.1 全部 286 条用例并新增 23 条覆盖本版全部新增/变更功能
- [x] 上一版本 P0 用例全部保留并回归；已修复缺陷均有回归用例
- [x] 多集群独立性约束保持覆盖：2/20/200 集群同名 Topic/消费组隔离、旧弹窗切换激活连接、只读目标 + 可写激活连接、prod 资源名确认、对话框资源名复制
- [x] 用例统计与实际行数一致（316 条，P0 101 / P1 186 / P2 29）
- [x] 已执行全量自动化测试、vet、MyGo vet、race、许可证门禁与截图回归并产出本测试报告
- [x] 官网版本、JSON-LD、CSP 哈希、sitemap 与双语文档页同步 v0.2.2
- [x] 已完成代码审查并修复缺陷（R-0.2.2-1 至 R-0.2.2-23）
