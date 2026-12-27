# KafkaDuo v0.1.8 测试报告与缺陷清单

> 报告日期：2026-12-26 · 版本：v0.1.8（main） · 依据：[测试用例生成与发布前测试规则](qa-test-case-rules.md)、[v0.1.8 测试用例](test-cases-v0.1.8.md)
> 关联：[QA 测试方案](qa-test-plan.md)、[v0.1.6 测试用例](test-cases-v0.1.6.md)、[更新日志](../CHANGELOG.md)

## 1. 测试概况

| 项 | 内容 |
| --- | --- |
| 测试版本 | v0.1.8（基线 v0.1.7 + 侧栏多选/资源列表/标签悬浮/子项缩进 + 审查修复与显式 Profile 导航） |
| 测试环境 | macOS arm64（darwin/arm64）· Go 1.27.3 · MyGo v1.0.0-beta.14 |
| 测试范围 | 全量 255 条用例：保留 v0.1.7 全部 253 条 + v0.1.8 审查修复 SIDE-20–SIDE-21 共 2 条 |
| 数据与隔离 | 所有测试使用临时配置目录与 `KAFKADUO_HOME`；Kafka 使用 kfake 内存集群与 `127.0.0.1` 临时端口；未连接任何远端或生产集群；未使用真实凭据 |
| 平台验证 | macOS arm64 本地构建与测试；`GOOS=windows go build ./...`、`GOOS=linux go build ./...`、`GOOS=darwin GOARCH=arm64 go build ./...` 均通过 |
| 执行方式 | P0 → P1 → P2 顺序；Go 单元/集成测试（含 kfake）、`ui.NewTester` 无窗口渲染与点击断言、设计令牌与 i18n 覆盖率门禁、`./scripts/qa-gate.sh`；不安排本地产物人工冒烟（Q3），不启动本地真实 Kafka 容器（Q2 允许，但 kfake 已覆盖协议路径） |

## 2. 执行统计

| 指标 | 数量 |
| --- | --- |
| 用例总数 | 255 |
| 已执行 | 255（100%） |
| 通过 | 255 |
| 失败 | 0（审查发现的 2 项问题均已修复并复测通过；历史缺陷保持关闭） |
| 阻塞 / 未执行 | 0 / 0 |
| P0 | 93 条，全部通过 |
| P1 | 137 条，全部通过 |
| P2 | 25 条，全部通过 |

| 模块 | 用例数 | 其中 P0 | 执行结果 |
| --- | --- | --- | --- |
| CONN 连接配置 | 21 | 5 | 全部通过 |
| SIDE 会话/侧栏 | 21 | 6 | 全部通过 |
| FOLD 文件夹 | 10 | 4 | 全部通过 |
| OVER 集群概览 | 9 | 2 | 全部通过 |
| TOP Topic | 14 | 8 | 全部通过 |
| MSG 消息浏览 | 18 | 3 | 全部通过 |
| SEND 发送消息 | 8 | 3 | 全部通过 |
| GRP 消费组 | 15 | 5 | 全部通过 |
| ACL 权限 | 8 | 3 | 全部通过 |
| KSQL ksqlDB | 8 | 1 | 全部通过 |
| GOV 批量治理 | 14 | 8 | 全部通过 |
| SET 设置 | 12 | 3 | 全部通过 |
| LOCK 应用锁 | 8 | 3 | 全部通过 |
| BAK 备份恢复 | 9 | 4 | 全部通过 |
| UPD 在线更新 | 7 | 2 | 全部通过 |
| SYS 系统/内存/调试 | 13 | 7 | 全部通过 |
| SEC 安全护栏 | 8 | 8 | 全部通过 |
| COMP 兼容/布局 | 6 | 2 | 全部通过 |
| HLT 分区健康（新增） | 7 | 2 | 全部通过 |
| CTRL Controller（新增） | 4 | 2 | 全部通过 |
| LOGD LogDirs（新增） | 8 | 2 | 全部通过 |
| REAS 副本重分配（新增） | 10 | 5 | 全部通过 |
| REG 修复回归（含追加更新） | 17 | 5 | 全部通过 |
| **合计** | **255** | **93** | **全部通过** |

## 3. 缺陷清单（累计由本轮发布线发现并修复，18 项）

| 编号 | 缺陷标题 | 环境 / 版本 | 复现步骤 | 预期结果 | 实际结果 | 严重程度 | 优先级 | 影响范围 | 证据 / 复现率 | 处置 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| D-01 | 副本重分配预览摘要缺少英文翻译 | macOS / v0.1.7 开发态 | 1. 打开 `ui/reassign_view.go` 的预览摘要 key<br>2. 运行 `go test ./i18n/` | 所有 tr 字面量均有英文 translation | `TestCatalogCoversEveryLiteralKey` 失败：`%d 个分区将变更 · %s · %d 个未变` 无英文；英文界面回退中文 key | 一般 | P1 | 英文界面 · 重分配预览 | i18n 覆盖率测试输出 / 100% | 已修复：`i18n/catalog.go` 补英文翻译；覆盖率测试转绿（REG-05） |
| D-02 | LogDirs 刷新失败时错误被旧快照隐藏 | macOS / v0.1.7 开发态 | 1. 打开已加载快照的 LogDirs Tab<br>2. 触发刷新并令请求失败（`Err` 写入） | 页面显示失败原因并保留旧目录可重试 | `errorBanner` 在 `len(snap.Dirs)>0` 时返回空字符串，失败完全不可见 | 严重 | P1 | LogDirs 刷新错误反馈 | `ui/v019_features_test.go` / `ui/v017_qa_regression_test.go` / 100% | 已修复：`ui/logdirs_view.go` 始终显示 `ld.Err`；回归 `TestLogDirsRefreshErrorVisibleAndUnknownCapacity`（LOGD-08） |
| D-03 | 容量未知时显示「0 B」与「卷容量 0 B」 | macOS / v0.1.7 开发态 | 1. 构造 `CapacityKnown=false`（Kafka < 3.3 或远程存储）快照<br>2. 查看统计卡 | 容量未知显示占位符 `-` 与未知原因 | 「可用容量」显示 `0 B`，副标题「卷容量 0 B」，误导为磁盘已满 | 一般 | P2 | LogDirs 统计卡 · 旧版本/远程存储 | `TestLogDirsRefreshErrorVisibleAndUnknownCapacity` / 100% | 已修复：未知容量统一 `-` +「容量未知（Kafka < 3.3 或远程存储）」（LOGD-08） |
| D-04 | 健康集群仍显示 Topics 健康筛选行（0/0/0） | macOS / v0.1.7 开发态 | 1. 用 TopicHealth 全健康（计数均为 0）集群渲染概览<br>2. 观察 Topics 卡 | 无异常时隐藏筛选行，卡片按内容收紧 | 只要 TopicHealth 非空就渲染「健康筛选」与三个 0 计数按钮，增加高度且无操作价值 | 一般 | P1 | 概览动态高度 · 健康集群 | 新增回归 `TestOverviewHealthyTopicHealthKeepsTopicsCardCompact` / 100% | 已修复：`AnomalyTopicCount()==0 && filter==""` 时不渲染筛选行（HLT-04） |
| D-05 | 筛选或刷新后仍显示被隐藏 Topic 的展开异常明细 | macOS / v0.1.7 开发态 | 1. 按 Offline 筛选并展开 `orders`<br>2. 切换筛选为 Leader 倾斜<br>3. 或刷新 Topic 列表移除 `orders` | 展开区随 Topic 一起隐藏 | 展开区仍显示 `orders 异常分区（1）` 且回退展示全部异常，与上方过滤表不一致 | 一般 | P1 | Topics 内联异常展开 | 新增回归 `TestTopicsExpandedAnomalyHidesWhenFilteredOrRemoved` / 100% | 已修复：校验 `MatchesFilter(filter)` 且 Topic 仍在当前行集合中（HLT-06） |
| D-06 | 执行/取消进行中仍可切换 Topic、刷新或编辑草稿 | macOS / v0.1.7 开发态 | 1. 在 `Executing` / `Canceling` 期间操作 Topic 选择器、矩阵单元格或刷新<br>2. 从侧栏/健康条带其它 Topic 打开重分配 | 进行中锁定上下文，完成或重置后恢复 | 可切换上下文并重置草稿/触发新加载，操作结果会显示到错误 Topic 上且与执行流程冲突 | 严重 | P1 | 副本重分配执行/取消上下文安全 | 新增回归 `TestReassignBusyContextGuards`、`TestReassignViewLocksDraftWhileBusy` / 100% | 已修复：state 层 `OpenReassignTabFor`/`SetReassignTopic`/`ReloadReassign`/`ToggleReassignTarget` 忙时拦截；UI 选择器与矩阵在忙时禁用（REAS-09） |
| D-07 | 关闭 Tab / 重置后迟到执行回调仍可写回旧工作区 | macOS / v0.1.7 开发态 | 1. 发起慢速执行/取消<br>2. 关闭 Tab 或重置运行时/WSClock 驱逐<br>3. 等待回调完成 | 旧回调被丢弃，不向已销毁状态写结果/重新加载 | 回调未校验操作代际，会写入 Result/Err 并按 Topic 触发计划重载，重新打开 Tab 可能看到旧操作提示 | 严重 | P1 | 副本重分配 · Tab 关闭/WSClock 隔离 | 新增回归 `TestReassignResetDiscardsOperationGeneration` / 100% | 已修复：新增 `opGen`，重置/驱逐/新操作时递增，回调校验代际后丢弃；驱逐同时清理 Executing/Canceling（REAS-08） |

| D-08 | 多层子文件夹内连接展开后子分组左偏 | macOS / v0.1.7 开发态 | 1. 建 A/B/C 三级文件夹并移入连接<br>2. 展开连接查看 Topics/消费组等分组 | 子分组与连接行按文件夹深度对齐 | 展开子列仅固定 `treeIndent`，未计入连接所在深度，三级文件夹下子分组 X=37 小于连接行 X=57 | 一般 | P1 | 侧栏多层文件夹展开对齐 | 新增回归 `TestSidebarExpandedSectionsStayIndentedInsideNestedFolders`（修复前失败/修复后通过）/ 100% | 已修复：`ui/sidebar.go` 展开子列缩进纳入 `depth*treeIndent`；统计更新为 237 用例（REG-07） |

| D-09 | 侧栏连接行显示两个绿点（状态点 + 环境色点重复） | macOS / v0.1.7 开发态 | 1. 连接测试环境（默认绿色）<br>2. 观察侧栏连接行 | 状态与环境合并为单个点，不再重复 | 左侧已连接状态点（绿色）与右侧环境色点（test 默认绿色）并列出现两个绿点，占用宽度且语义重复 | 一般 | P1 | 侧栏连接行 / 状态栏连接点 | 新增回归 `TestConnectionDotColorMergesEnvColor` / 100% | 已修复：`ui/theme.go` `statusDot` 接收环境色并合并为单点（已连接时用环境色，连接中/错误/断开保留状态色），移除 `envColorDot` 及侧栏/状态栏调用；补齐「连接状态」英文翻译（REG-08） |
| D-10 | 侧边栏定位请求在重建后重放导致乱飘 | macOS / v0.1.7 追加更新 | 1. 点击 Topic 标签定位<br>2. 手动滚动后点击其他侧栏 Topic<br>3. 折叠再展开侧边栏 | 保持当前活动标签位置，不重放旧请求 | 旧定位请求被新挂载的侧边栏/连接树重复消费，跳回旧 Topic 或旧集群 | 严重 | P0 | 标签定位 / 侧边栏 | `TestSidebarLocateDoesNotReplayAfterRebuild`、`TestTopicTabLocateAcrossConnections` / 100% | 已修复：shellState 记录根节点/连接树已处理序号并跳过旧请求；补充多连接、文件夹、搜索过滤、重复点击定位回归 |
| D-11 | 主题小按钮样式覆盖主按钮导致主按钮变灰 | macOS / v0.1.7 追加更新 | 1. 在 GitHub Light Flat 及其他主题打开配置/浏览消息/发送页<br>2. 观察主按钮颜色 | 主按钮保持 Accent 主色 | smallBtn 背景覆盖 PrimaryButton 主色，保存变更/拉取消息/发送等全部变灰 | 严重 | P1 | 主题 / 全部主按钮 | `TestPrimaryAndSecondaryButtonContrast`（7 主题像素采样） / 100% | 已修复：拆分布局用 `smallBtn` 与次级按钮 `secondaryBtn`，全局替换次级按钮并保留主按钮语义 |
| D-12 | 生产环境已连接状态点显示红色易误判故障 | macOS / v0.1.7 追加更新 | 1. 连接 prod 连接<br>2. 查看侧栏连接行状态点 | 已连接状态点统一绿色 | 状态点合并环境色，prod 连接后仍为红色，被误认为连接异常 | 一般 | P1 | 侧边栏 / 状态栏连接状态点 | `TestConnectionDotColorMergesEnvColor`、`TestConnectedProductionSidebarDotIsGreen` / 100% | 已修复：连接成功统一 success 绿色；环境红仍保留在顶部警戒边框与环境徽标 |
| D-13 | 顶部标签栏出现横向滚动条 | macOS / v0.1.7 追加更新 | 1. 打开 8 个长标题标签<br>2. 观察顶部标签栏 | 不显示横向滚动条，标签收缩且可手动关闭 | 标签栏使用横向 ScrollView 出现滚动条，标签不收缩 | 一般 | P1 | 顶部标签栏 | `TestChromeTabStripShrinksWithoutScroll` / 100% | 已修复：移除横向滚动容器，标签 220→56 收缩、关闭按钮保持可见、关闭后其余变宽 |
| D-14 | 可写测试环境缺少红色风险标签 | macOS / v0.1.7 追加更新 | 1. 配置 test/dev/staging/prod 可写连接<br>2. 查看侧边栏连接行 | 可写连接显示红色「可写」提示 | 非生产环境只显示环境徽标，无法直观看出可写 | 一般 | P1 | 侧边栏安全提示 | `TestSidebarWritableBadge`（四环境+只读） / 100% | 已修复：侧栏可写连接显示 danger 红色「可写」标签，只读连接仅显示「只读」 |
| D-15 | Topic 页保存变更/拉取消息/发送按钮呈主色蓝 | macOS / v0.1.7 追加更新 | 1. 打开 Topic 配置/浏览消息/发送页<br>2. 对比「实时消费」按钮 | 三个按钮与实时消费一致使用次级按钮样式 | 三者使用 PrimaryButton 主色蓝，视觉层级过重 | 轻微 | P2 | Topic 详情按钮 | `TestPrimaryAndSecondaryButtonContrast` + 全量 UI 测试 / 100% | 已修复：三个按钮改为 `ui.Button(...).Style(secondaryBtn)` |

| D-16 | 同时打开数十个标签时「全部标签」弹层溢出且无法滚动 | macOS / v0.1.7 追加更新 | 1. 打开 50 个标签<br>2. 点击右下角搜索入口打开「全部标签」<br>3. 尝试滚动查看最后一个标签 | 弹层位于窗口内且列表可滚动，最后一项可点击 | 列表使用普通 Column 无滚动容器，底部条目溢出弹层并超出窗口且无法滚动 | 一般 | P1 | 全部标签搜索弹层 | `TestAllTabsOverlayScrollsWithManyTabs`（50 标签，滚动后点击最后一项）/ 100% | 已修复：列表改为按窗口高度自适应的 ScrollView，保留搜索框固定顶部并限制在状态栏上方 |
| D-17 | 侧栏资源行与导航入口仍通过激活连接间接打开标签 | macOS / v0.1.8 审查 | 1. 双连接同时在线并切换激活连接<br>2. 从非激活连接的侧栏点击 Topic/消费组/概览/ksqlDB/ACL | 标签与视图始终归属于点击的来源连接 | 侧栏 Topic/消费组行先 activate 再调用仅接受激活连接的 Open 方法；异步或扩展入口容易按当时激活连接解析目标 | 一般 | P1 | 侧栏导航 / 多集群隔离 | 新增 `state/list_tabs_isolation_test.go` 显式 `Open*For` 断言、`ui/blackbox_sidebar_isolation_test.go` 双 kfake 列表/跳转/拖拽隔离用例 / 100% | 已修复：新增 `OpenBrokersTabFor` / `OpenTopicTabFor` / `OpenGroupsTabFor` / `OpenTopicsListFor` / `OpenGroupsListFor` / `OpenKSQLDBTabFor` / `OpenACLTabFor`，侧栏与列表全部显式绑定 ProfileID；已加载 ACL 不重复请求（SIDE-20 / REG-17） |
| D-18 | 全部 Topics / 消费组列表首次加载时空白无反馈 | macOS / v0.1.8 审查 | 1. 连接已登录但首次 Topics/Groups 拉取尚未完成<br>2. 点击侧栏 Topics / 消费组标题打开右侧列表 | 显示加载中提示与 spinner | 列表为空且无加载文案，仅右上角小 spinner，用户误以为空列表或界面卡住 | 轻微 | P2 | 资源列表首次加载体验 | `ui/sidebar_usability_test.go: TestResourceListLoadingState` / 100% | 已修复：两个资源列表在 Loading 且无数据时显示「加载中…」+ spinner（SIDE-21） |
## 4. 回归与证据映射

| 验证项 | 证据（自动化与命令） | 结果 |
| --- | --- | --- |
| 全量质量门禁 | `./scripts/qa-gate.sh`（go build、go vet、`go tool mygo vet .`、`go test ./...`、`go test -race ./...`、`check-licenses.sh`） | 通过（QA gate passed） |
| 交叉编译 | `GOOS=windows GOARCH=amd64 go build ./...`、`GOOS=linux GOARCH=amd64 go build ./...`、`GOOS=darwin GOARCH=arm64 go build ./...` | 均通过 |
| 新功能协议/状态 | `kafka/health_topics_test.go`、`kafka/logdirs_test.go`、`kafka/reassignment_test.go`、`state/v019_features_test.go`、`state/v017_qa_test.go` | 通过 |
| 新功能 UI 与交互 | `ui/v019_features_test.go`、`ui/v017_qa_regression_test.go`（健康条/筛选/展开、Controller 标记、磁盘卡下钻、LogDirs 过滤排序与部分失败、重分配矩阵/预览/确认/取消/只读/prod/多连接/窄窗/忙锁） | 通过 |
| 设计令牌与 i18n | `ui/design_tokens_test.go`、`i18n/catalog_coverage_test.go`、`ui/changelog_test.go` | 通过 |
| 上一轮修复回归 | `update/install_test.go`（Windows 更新助手）、`ui/sidebar_anchor_test.go`（字母锚点）、`ui/v016_fixes_test.go`（消息详情/设置等）、`ui/v014_*`/`v018_geometry_test.go`（布局与四锚点） | 通过 |
| 文档与官网 | `docs/screenshots/{en,zh-CN}` 10×2 重新生成；`website/public/{index.html,zh/index.html,404.html,sitemap.xml,_headers}` 版本/日期/CSP 哈希与 JSON-LD 同步；`website/README.md`、`docs/guide.md`、`docs/guide.en.md`、README 中英文、`CHANGELOG.md` 与 `ui/changelog.md` 同步；官网独立文档页 `docs.html` / `zh/docs.html`、sitemap 与 _headers CSP 同步 | 通过（发布阶段校验） |

## 5. 遗留问题、风险与放行结论

| 项 | 说明 | 建议动作 |
| --- | --- | --- |
| 真实 Kafka / ksqlDB 容器 | 本轮未启动本地真实容器（Q2 允许而非强制）；协议路径由 kfake + mock 覆盖 | 后续版本可按需用 `127.0.0.1` 临时容器补抽查 |
| 产物人工冒烟 | 按 Q3 不安排本地编译产物人工冒烟；以跨平台构建检查与无窗口 UI 测试为准 | 发布后由用户在三端验收安装包与便携包 |
| macOS 托管 runner | 仓库此前 macOS 托管 runner 曾排队超时（可选任务），Linux/Windows 由 Actions 构建 | 若 Actions macOS 未产出，沿用既有流程用本地 `./scripts/build-all.sh` 产物补传并更新 `SHA256SUMS.txt` |
| 大 Topic 数量性能 | `TopicHealthFor` 为线性查找，超大 Topic 数下健康筛选可能变慢（当前容量用例 20 Topic 无异常） | 记录为优化项，非缺陷，不阻塞发布 |

**放行结论：可上线。** P0 93 条全部通过，无未关闭致命/严重缺陷；审查发现的 2 项问题（D-17/D-18）已修复并补回归；`./scripts/qa-gate.sh` 全绿；剩余为已登记的验证范围说明与性能优化项。

## 6. 发布前检查清单（对照规则第 7 节）

- [x] 已生成 `docs/test-cases-v0.1.8.md`，保留 v0.1.7 全部 253 条并追加 SIDE-20–SIDE-21
- [x] 上一版本 P0 用例全部保留并回归；已修复缺陷均有回归用例；无废弃用例
- [x] 边界值、异常、安全护栏、兼容性、性能容量维度均有对应用例
- [x] 用例统计与实际行数一致（255 条，P0 93 / P1 137 / P2 25，已用脚本核对）
- [x] 待确认问题已沿用 Q1–Q6 确认结论并在用例文档记录
- [x] 已完成全量测试并输出本测试报告 + 缺陷清单（2026-12-26 v0.1.8 审查修复全量回归通过）
- [x] P0 无未关闭致命/严重缺陷；遗留风险已列明并给出放行结论
- [x] `./scripts/qa-gate.sh` 通过（build / vet / mygo vet / test / race / licenses）

## 7. 2026-12-26 安全加固与多集群隔离补充

| 验证项 | 证据（自动化与命令） | 结果 |
| --- | --- | --- |
| 多集群同名资源隔离 | `state/mutation_isolation_test.go`、`state/multi_cluster_scale_test.go`（2/20/200 集群建立真实预热会话同时在线，同名 Topic / 消费组逐集群重置与删除，独立 Topic 与运行时客户端不串集群，非目标集群不变） | 通过 |
| 旧弹窗与激活连接切换 | `ui/blackbox_mutation_isolation_test.go`（删除 Topic / 删除消费组 / 重置 Offset 弹窗打开后切换激活连接到另一集群，仅来源集群变化） | 通过 |
| 只读目标 + 可写激活连接 | `state/mutation_isolation_test.go`（只读 A 的全部写操作在激活可写 B 时仍全部被拦截，A/B Broker 数据均不变） | 通过 |
| 资源名复制与生产确认 | `ui/v014_test.go`、`ui/delete_confirm_test.go`、`ui/blackbox_safety_test.go`（生产删除必须精确资源名；复制按钮写入剪贴板并可粘贴） | 通过 |
| 更新/导出/传输安全 | `update/extract_security_test.go`、`update/integrity_test.go`、`kafka/http_guard_test.go`、`state/session_client_test.go`（私有临时文件、拒绝符号链接/路径穿越、Token 重定向降级保护、跨源重定向拒绝、导出 0600、会话客户端代际/共享借用） | 通过 |
| 门禁 | `./scripts/qa-gate.sh`（build / vet / mygo vet / test / race / licenses） | 通过（QA gate passed） |

**补充结论：** 多集群独立性约束已写入 `docs/qa-test-case-rules.md` v1.1 第 6.3 节；本轮安全加固与隔离测试全部通过，不改变“可上线”结论。

## 8. 2026-12-26 侧栏可用性与多集群隔离补充

| 验证项 | 证据（自动化与命令） | 结果 |
| --- | --- | --- |
| 侧栏 Ctrl/Shift 多选与批量拖拽 | `ui/sidebar_usability_test.go`（Ctrl 切换、Shift 范围、已选计数、从非首项已选行拖入文件夹、普通点击清除、会话/运行时不受影响）、`state/folder_batch_test.go`（批量移动原子性、重复/空 ID、未知文件夹拒绝、配置/持久化不变） | 通过 |
| 文件夹右上角计数 | `ui/sidebar_usability_test.go`（含嵌套子文件夹计数，移入/移出后实时刷新） | 通过 |
| 点击侧栏 Topics / 消费组列表与跳转 | `ui/sidebar_usability_test.go`、`state/list_tabs_isolation_test.go`、`ui/blackbox_sidebar_isolation_test.go`（右侧全部列表、筛选计数、点击行打开对应 Topic/消费组详情并定位侧栏、按连接单例） | 通过 |
| 顶部标签悬浮信息 | `ui/sidebar_usability_test.go`（同名连接消歧、环境/地址/client.id/状态/连接 ID，且不含另一集群 client.id） | 通过 |
| 展开子分组缩进 | `ui/sidebar_usability_test.go`、`ui/sidebar_folder_indent_test.go`（Topic/消费组行位于分组箭头右侧，三级文件夹保持深度缩进） | 通过 |
| 新功能多集群隔离 | `ui/blackbox_sidebar_isolation_test.go`（双 kfake 同时在线同名 orders/shared-group，列表与行跳转按 ProfileID 绑定，批量拖文件夹后两会话仍 Connected、各自 runtime/Broker 数据不变）、`state/list_tabs_isolation_test.go` | 通过 |
| 门禁 | `./scripts/qa-gate.sh`（build / vet / mygo vet / test / race / licenses） | 通过（QA gate passed） |

**补充结论：** SIDE-15–SIDE-19、FOLD-10、REG-17 全部通过；侧栏多选批量拖拽与全部资源列表严格绑定显式 profile，不改变“可上线”结论。

## 9. 2026-12-26 v0.1.8 代码审查修复与发布验证

| 验证项 | 证据（自动化与命令） | 结果 |
| --- | --- | --- |
| 代码审查修复 | 侧栏与资源列表全部改用显式 `Open*For(profileID)`；`state/list_tabs_isolation_test.go` 覆盖概览/ACL/ksqlDB 显式打开与激活连接切换；`ui/sidebar_usability_test.go: TestResourceListLoadingState` 覆盖列表首次加载提示 | 通过 |
| 全量测试与竞态门禁 | `bash scripts/qa-gate.sh`（build / vet / mygo vet / test / test -race / licenses） | 通过（QA gate passed） |
| 截图与官网 | `KAFKADUO_SCREENSHOTS=1 go test ./ui -run TestGenerateScreenshots -count=1` 重新生成 20 张中英文截图；`python3 scripts/build-site-docs.py` 生成 `/docs` 与 `/zh/docs`；首页版本、更新日志、JSON-LD、CSP 哈希与 sitemap 同步 v0.1.8 | 通过 |

**v0.1.8 结论：** 255 条用例全部通过，P0 93 条无阻塞；审查修复 D-17/D-18 已关闭，可发布 v0.1.8。

## 10. 2026-12-26 代码审查修复与全量验证补充

本轮在 v0.1.8 基线上继续做代码审查、边界/安全/性能回归，发现并修复以下问题（均补充自动化回归用例，不改变已发布用例计数）。

| 编号 | 缺陷标题 | 复现步骤 | 预期结果 | 实际结果 | 严重程度 | 优先级 | 影响范围 | 证据 / 回归测试 | 处置 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| D-19 | 文件夹非法的备份导致现有工作区被提前清空 | 1. 连接集群并打开 Topic 标签<br>2. 恢复 `Folder="a/b/c/d"`（超过 3 层）的备份 | 校验失败返回错误，现有连接/标签/消息/运行时保持不变 | 备份解析通过后先断开全部会话并清空 Tab/运行时，随后文件夹校验才失败，工作区被破坏 | 严重 | P0 | 备份恢复 / 数据完整性 | `state/backup_test.go: TestRestoreBackupValidationFailureKeepsLiveState` | 已修复：连接规范化、文件夹限制、活动连接解析全部提前到拆毁现有状态之前 |
| D-20 | 恢复备份遗留旧集群可视化样本、快照与预热客户端 | 1. 旧连接写入 visualization 样本与 Lag 快照并持有预热会话客户端<br>2. 恢复新备份 | 旧样本、快照清空，旧运行时客户端关闭 | 仅清空部分 map，`VizStore`、`lag_snapshots.json` 与 `clientPool` 未清理 | 严重 | P1 | 备份恢复 / 多集群隔离 / 资源泄漏 | `state/backup_test.go: TestRestoreBackupClearsStaleRuntimeCachesAndSnapshots` | 已修复：`dropRuntime` 关闭客户端并清理运行态，`ClearAll`、Lag 快照清空与 scheduler slot 移除 |
| D-21 | 分区输入越过数值上限后回绕为有效分区 | 1. 在拉取消息/实时消费/发送消息/消费组重置分区的输入中填写超出范围的值（如 `4294967296`、`9223372036854775808`） | 统一拒绝并提示分区无效 | `int32(4294967296)` 回绕为 `0`（或负数导致实时消费误选全部分区）；各入口使用 `Atoi`/`ParseInt` 不一致 | 严重 | P0 | 分区输入边界 / 多入口状态层 | `state/app_state_test.go`（`ParsePartition` 按 Kafka signed INT32 解析与边界矩阵、StartTail 溢出回归）、`ui/boundary_parse_test.go`（parsePartitionsField 溢出） | 已修复：新增统一 `state.ParsePartition`，UI 与状态层全部入口均按 Kafka 协议 signed INT32 范围解析并拒绝负数及超范围输入 |
| D-22 | 恢复备份/导入设置/导入 JAAS/自定义图标读取整文件造成内存峰值 | 1. 选择超大文件作为备份/设置/JAAS/图标<br>2. 观察内存 | 超限文件读取前拒绝，不产生整文件内存峰值 | `os.ReadFile` 未限流，备份 64MB 限制在读取后才生效；反馈日志读取整个 debug.log 再截断 | 一般 | P1 | 本地文件导入 / 反馈导出 | `ui/private_file_test.go`、各调用点限额 | 已修复：统一 `readFileLimited` / `readFileTail`，备份 64MB、设置/图标 16MB、JAAS 1MB、日志仅读尾部 5MB |
| D-23 | 已有文件导出/日志/剖析文件权限未收紧 | 1. 预创建 0644 的目标文件<br>2. 导出备份/日志/Heap/CPU 剖析并覆盖 | 文件权限变为 0600 | `os.WriteFile` / `os.OpenFile` 仅对新建文件应用 0600，已有文件保留宽松权限；配置目录与凭据也可能是旧权限 | 一般 | P1 | 凭据备份 / 日志 / 剖析 / 配置目录 | `ui/private_file_test.go`、`state/profiling_test.go`、`state/guards_test.go`、`storage/store_test.go` | 已修复：私有写入 `Chmod`、配置/备份目录 0700、凭据加载前收紧、剖析与日志 0600 |
| D-24 | 脱敏连接导出仅清除 JAAS，敏感扩展属性仍泄漏 | 1. 连接含 `ssl.keystore.password`、`ssl.key.password`、OAuth token、认证头等扩展属性<br>2. 调用 `storage.Export(..., true)` | 所有敏感扩展属性值被清空 | 仅 `sasl.jaas.config` 被清空，其它密钥/Token/认证头仍输出 | 严重 | P0 | 导出脱敏 / 凭据安全 | `storage/store_test.go: TestExportRedactsEverySensitiveExtraProperty` | 已修复：统一复用 `kafka.SensitiveExtraKey` 清空所有敏感扩展属性值 |
| D-25 | 备份元数据查询解码完整载荷且自动备份每 30 秒读取全部备份 | 1. 生成大备份<br>2. 打开备份列表或等待自动备份 tick | 仅解析元数据，自动备份检查不读备份内容 | `BackupMetadata` 解码完整 `Data/Payload`；`AutoBackupIfDue` 每 30 秒通过 `LatestBackup` 全量读取并解析所有备份 | 一般 | P1 | 备份恢复 / 大配置性能 | `storage/store_test.go` 元数据与 `LatestBackupTime` 回归；benchmark / 全量门禁 | 已修复：轻量元数据 envelope、列表按文件流式解析、`LatestBackupTime` 使用目录元数据 |
| D-26 | 数值边界溢出与空值健壮性 | 1. 分区输入超过 int32（已并入 D-21 回归）<br>2. 创建 Topic/保留小时/扩容输入超范围<br>3. `ReleaseMemory(nil)` 或空 `Store.Dir` 启动清理 | 拒绝非法输入 / 安全空操作 | 部分 int 转 int32/int16 回绕；`ReleaseMemory` 无 c 时解引用 panic；空 storeDir 清理相对 `cache/messages` | 一般 | P1 | 状态层边界 / 启动健壮性 | `state/app_state_test.go`、`state/guards_test.go`、`ui/boundary_parse_test.go` | 已修复：int32/int16/retention 上限校验、`cleanupStaleMessageCaches` 空目录保护、`ReleaseMemory` nil context 保护 |
| D-27 | 文档要求的 `./scripts/qa-gate.sh` 不可执行 | 1. 运行 `./scripts/qa-gate.sh` | 直接执行门禁 | `Permission denied`（文件模式 0644） | 轻微 | P2 | 发布门禁 | `git ls-files -s scripts/qa-gate.sh` / `./scripts/qa-gate.sh` | 已修复：文件与 Git 索引均设为可执行 0755 |

**补充验证（2026-12-26）：**
- 全量功能/竞态门禁：`./scripts/qa-gate.sh`（build / vet / mygo vet / test / race / licenses）通过。
- 交叉构建：`GOOS=windows GOARCH=amd64 go build ./...`、`GOOS=linux GOARCH=amd64 go build ./...`、`GOOS=darwin GOARCH=arm64 go build ./...` 通过。
- 性能回归：`go test ./state -run '^$' -bench 'Benchmark' -benchmem -benchtime=200ms` 重跑（过滤/消息窗口路径无回退）；详情补充到 `docs/performance-report-2026-12-26.md` 第 8 节。
- 新增回归用例覆盖上述 D-19–D-27；未改动已发布 v0.1.8 的 255 条用例统计。

## 11. 2026-12-27 多集群同时在线隔离补充（2 / 20 / 200 集群）

| 验证项 | 证据（自动化与命令） | 结果 |
| --- | --- | --- |
| 2 集群同时在线隔离 | `state/multi_cluster_scale_test.go: TestMultiClusterSameNameTopicAndGroupIsolation2And20/clusters=2`：2 个真实 kfake 集群与 2 个 profile 建立真实预热会话同时在线，逐集群 Offset 重置、删除同名消费组、删除同名 Topic，并验证每集群独立 Topic 与客户端不串 | 通过 |
| 20 集群同时在线隔离 | 同测试 `clusters=20`：20 个真实 kfake 集群、20 个同时在线预热会话，逐集群执行重置/删组/删 Topic，验证所有非目标集群、独立 Topic 与会话保持隔离 | 通过 |
| 200 集群同时在线隔离 | `TestTwoHundredClustersSameNameTopicAndGroupDeleteIsolation`：200 个真实 kfake 集群、200 个同时在线预热会话，每集群含 `orders`、`keep` 与唯一 `only-i` Topic，逐集群执行 Offset 重置、删除消费组、删除 Topic；验证全部目标仅删除一次、非目标 Topic/独立 Topic/运行时客户端存活且不串集群 | 通过 |
| Kafka 分区协议范围核对 | Kafka 协议的分区号字段（Metadata / Fetch / Produce 等）在 Kafka 官方协议中为 signed `INT32`（范围 0..2147483647）；`INT64` 用于 Offset / Timestamp 等。`state.ParsePartition` 直接按 Kafka 协议 signed `INT32`（0..2147483647）解析，超范围输入统一拒绝且不会回绕 | 已确认并与 Kafka INT32 协议范围一致 |
| 门禁复测 | `./scripts/qa-gate.sh`（build / vet / mygo vet / test / -race / licenses） | 通过 |

## 12. 2026-12-27 消息多选导出与 Topic / 消费组列表 XLSX 导出

| 验证项 | 证据（自动化与命令） | 结果 |
| --- | --- | --- |
| 消息 Shift 多选与 Ctrl/Cmd+A 全选 | `ui/message_export_test.go: TestMessageMultiSelectAndContextExport`（单击首行、Shift 点击次行得 2 条；Ctrl/Cmd+A 全选 3 条；右键菜单存在「保存选中消息」「保存单条消息」） | 通过 |
| 右键导出选中消息 TXT / JSON | 同测试：通过临时保存对话框执行「保存选中消息 > 导出为文本…」与「导出为 JSON…」，断言 TXT 仅含选中 2 条、JSON `count=2` 且 Offset 为 0/1，未选第 3 条不混入；`kafka/export_test.go` 验证文本导出流式分块 | 通过 |
| 右键导出单条 Key / Value | 同测试：右键未选中的第 3 行保持原多选集合不变，并保存该行 Value（`third-msg`）与 Key（`key-c`），内容及路径 Toast 均正确 | 通过 |
| Topic 列表勾选与 XLSX 导出 | `ui/topics_export_test.go: TestTopicsListSelectionAndXLSXExport`（真实 kfake 两 Topic；勾选 orders 不跳转且已选计数=1；「导出 > 导出已选中数据到XLSX」仅含 orders；「导出全部数据到XLSX」含 orders 与 payments；其它连接 runtime 无勾选） | 通过 |
| XLSX 结构与字段 | `state/topics_export_test.go: TestBuildTopicExportRowsDerivesConfigFields`、`TestTopicListXLSXIsValidWorkbookWithEscapedCells`（8 列表头、老化时间、同步复制或同步落盘、时间戳类型、max.message.bytes、描述信息、XML 转义与控制字符清理、ZIP 包内 6 个 OOXML 部件齐全） | 通过 |
| 批量读取 Topic 配置 | `kafka/topic_configs_integration_test.go: TestIntegrationDescribeTopicsConfigsBatchesTopics`（kfake 多 Topic 批量 `DescribeConfigs` 返回 `retention.ms`） | 通过 |
| 消费组列表勾选与 XLSX 导出 | `ui/groups_export_test.go: TestGroupsListSelectionAndXLSXExport`（勾选 order-group 不跳转、已选计数=1；选中导出仅含 order-group，全部导出含 order-group 与 payments-group；其它连接 runtime 无勾选） | 通过 |
| 消费组 XLSX 结构与字段 | `state/groups_export_test.go: TestBuildGroupExportRowsAndGroupListXLSX`（消费组 ID、状态、成员数、Topic 数、总积压、协议类型、协议、组类型、Coordinator、错误信息；XML 转义与 ZIP 结构正确） | 通过 |
| 门禁 | `./scripts/qa-gate.sh`（build / vet / mygo vet / test / -race / licenses） | 通过 |
