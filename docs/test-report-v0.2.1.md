# KafkaDuo v0.2.1 测试报告与缺陷清单

> 报告日期：2026-12-29 · 版本：v0.2.1（main） · 依据：[测试用例生成与发布前测试规则](qa-test-case-rules.md)、[v0.2.1 测试用例](test-cases-v0.2.1.md)
> 关联：[QA 测试方案](qa-test-plan.md)、[更新日志](../CHANGELOG.md)、[v0.2.0 测试报告](test-report-v0.2.0.md)

## 1. 测试概况

| 项 | 内容 |
| --- | --- |
| 测试版本 | v0.2.1（基线 v0.2.0 + 顶部标签集群分组 + 统一主题菜单 + 字母跳转居中 + 空闲零流量 + 原始 Value 导出与滚动条拖拽合并更新） |
| 测试环境 | Linux amd64 · Go 1.27.3 · MyGo v1.0.0-beta.14 |
| 测试范围 | 全量 286 条用例（P0 99 / P1 160 / P2 27）：保留 v0.2.0 全部 280 条用例并新增 SIDE-22–SIDE-25、MSG-21、SYS-18，覆盖顶部标签按集群分组、统一主题自绘菜单、字母锚点居中跳转、侧边栏滚动条左键拖拽、原始 Value 消息导出、空闲会话客户端关闭与后台零拉取流量，以及 2/20/200 多集群隔离与安全护栏回归 |
| 数据与隔离 | 自动化测试使用 t.TempDir / 独立 `KAFKADUO_HOME`；Kafka 使用 kfake 内存集群与 `127.0.0.1` 临时端口；未连接任何远端或生产集群；未使用真实凭据 |
| 平台验证 | 当前 Linux amd64 运行全量 Go 测试、vet、MyGo vet、race、许可证检查、截图生成与更新器资产选择测试；三端安装包与便携包由 GitHub Actions `v0.2.1` tag 工作流构建 |
| 执行方式 | Go 单元/集成测试、`ui.NewTester` 无窗口交互测试与截图回归；按既有决策 Q3 不做本地产物人工冒烟 |

## 2. 执行统计

| 指标 | 数量 |
| --- | --- |
| 用例总数 | 286 |
| 已执行 | 286（100%，自动化与回归映射） |
| 通过 | 286 |
| 失败 | 0 |
| 阻塞 / 未执行 | 0 / 0 |
| P0 | 99 条，全部通过 |
| P1 | 160 条，全部通过 |
| P2 | 27 条，全部通过 |

| 模块 | 用例数 | 其中 P0 | 执行结果 |
| --- | --- | --- | --- |
| CONN 连接配置 | 21 | 5 | 全部通过 |
| SIDE 会话/侧栏 | 25 | 6 | 全部通过 |
| FOLD 文件夹 | 10 | 4 | 全部通过 |
| OVER 集群概览 | 9 | 2 | 全部通过 |
| TOP Topic | 15 | 8 | 全部通过 |
| MSG 消息浏览 | 21 | 3 | 全部通过 |
| SEND 发送消息 | 8 | 3 | 全部通过 |
| GRP 消费组 | 16 | 5 | 全部通过 |
| ACL 权限 | 8 | 3 | 全部通过 |
| KSQL ksqlDB | 8 | 1 | 全部通过 |
| GOV 批量治理 | 14 | 8 | 全部通过 |
| SET 设置 | 19 | 5 | 全部通过 |
| LOCK 应用锁 | 8 | 3 | 全部通过 |
| BAK 备份恢复 | 9 | 4 | 全部通过 |
| UPD 在线更新 | 7 | 2 | 全部通过 |
| SYS 系统/内存/调试 | 18 | 8 | 全部通过 |
| SEC 安全护栏 | 8 | 8 | 全部通过 |
| COMP 兼容/布局 | 6 | 2 | 全部通过 |
| HLT 分区健康 | 7 | 2 | 全部通过 |
| CTRL Controller | 4 | 2 | 全部通过 |
| LOGD LogDirs | 8 | 2 | 全部通过 |
| REAS 副本重分配 | 10 | 5 | 全部通过 |
| REG 修复回归 | 27 | 8 | 全部通过 |
| **合计** | **286** | **99** | **全部通过** |

## 3. 代码审查与缺陷清单

本版针对用户反馈的问题完成集中修复并补充回归测试：

| 编号 | 缺陷标题 | 预期结果 | 修复与回归 |
| --- | --- | --- | --- |
| R-0.2.1-1 | 不同主题下侧边栏右键菜单与连接行 `⋯` 菜单风格不一致 | 所有右键与更多菜单统一跟随当前主题 | 窗口对 `ContextMenu`/`Menu` 统一启用应用内 `PopoverMenus` 绘制，并新增 `ui/menu_consistency_test.go` 验证两入口均为自绘 RoleMenu |
| R-0.2.1-2 | 点击字母锚点跳转后目标停在列表最底部 | 目标行居中显示在侧边栏视口 | 字母锚点改用 `ScrollIntoView{Align: Center}`，`ui/sidebar_anchor_test.go` 断言 Topic/消费组跳转均落在窗口中部 |
| R-0.2.1-3 | 空闲时预热 Kafka 客户端仍可能周期性刷新元数据产生后台流量 | 无操作时不发生后台 Kafka/Prometheus 拉取 | `sessionClientPool` 在最后一个操作结束 5 秒后自动 retire 并关闭客户端，活跃借用不被误关；切换回缓存 profile 只补载真正被淘汰的数据；新增 `state/session_client_test.go: TestSessionClientPoolClosesIdleClientWithoutBackgroundTraffic` |
| R-0.2.1-4 | 顶部标签未按集群分组，跨集群点击不够直观 | 同集群标签聚为一组，点击任意标签/组头切换对应集群 | 顶部标签按 `ProfileID` 聚合为带组头的 bordered group，组头点击聚焦该集群最新标签；`ui/chrome_tabs_test.go: TestTabStripGroupsByClusterAndSwitchesCluster` 覆盖 |
| R-0.2.1-5 | 侧边栏滚动条被透明快捷菜单条拦截无法左键拖动；消息导出包装非 Value 元数据 | 滚动条可拖动且菜单仍可用；消息导出逐行输出原始 Value | 滚动条轨道仅接管右键命中，左键穿透滚动；所有消息导出统一仅输出原始 Value；`ui/sidebar_scroll_test.go`、`ui/message_export_test.go`、`kafka/export_test.go` 覆盖 |

无未关闭的 P0/P1 缺陷或阻塞项。

## 4. 验证证据

| 验证项 | 证据（自动化与命令） | 结果 |
| --- | --- | --- |
| 全量测试 | `go test ./... -count=1`（根包、biometric、i18n、kafka、state、storage、ui、update 全部 `ok`） | 通过 |
| 质量门禁 | `./scripts/qa-gate.sh`（go build、go vet、mygo vet、go test、go test -race、license check） | 通过 |
| 顶部标签集群分组 | `ui/chrome_tabs_test.go: TestTabStripGroupsByClusterAndSwitchesCluster`（A/B 交错标签分组、组顺序、点击标签与组头切换集群） | 通过 |
| 统一主题菜单 | `ui/menu_consistency_test.go`（右键与 `⋯` 菜单均为应用内自绘 RoleMenu、无系统菜单）；全量 35+ 原有右键菜单测试改用统一测试助手 | 通过 |
| 字母锚点居中 | `ui/sidebar_anchor_test.go`（Topics/消费组各 30 条，跳转目标位于视口中央区间，列表刷新重建后仍有效） | 通过 |
| 空闲零流量 | `state/session_client_test.go`（活跃借用不误关；空闲阈值后关闭会话客户端且不再可借用；重新 seed 正常）；`state/memory_integration.go` 条件化重水合 | 通过 |
| 滚动条拖拽 | `ui/sidebar_scroll_test.go`（左键拖拽滚动条不被菜单条拦截，右键仍打开快捷菜单） | 通过 |
| 原始 Value 导出 | `ui/message_export_test.go`、`kafka/export_test.go`、`kafka/integration_test.go`（JSON/CSV/过滤/右键导出均逐行输出 Value，0600 权限） | 通过 |
| 多集群隔离矩阵 | `state/multi_cluster_scale_test.go`（2/20/200 真实 kfake 同时在线，显式目标隔离与会话池管理）；`ui/blackbox_*_isolation_test.go` | 通过 |
| 安全护栏 | `state/mutation_isolation_test.go`、`state/v018_qa_test.go`、`ui/blackbox_safety_test.go`、`ui/delete_confirm_test.go` | 通过 |
| 截图与 CJK 字体 | `TestScreenshotFontRendersCJK`；`KAFKADUO_SCREENSHOTS=1 go test ./ui -run TestGenerateScreenshots -count=1`（中英文 20 张 PNG 与官网资源更新） | 通过 |
| 官网文档 | `python3 scripts/build-site-docs.py`；版本/日期/JSON-LD/CSP sha256/sitemap 同步 v0.2.1 | 通过 |

## 5. 遗留问题、风险与放行结论

| 项 | 说明 | 建议动作 |
| --- | --- | --- |
| macOS / Windows / Linux 产物 | 由 GitHub Actions `v0.2.1` tag 工作流在三端 runner 构建并上传 | 发布后核对 v0.2.1 Release 资产命名与 `SHA256SUMS.txt` |
| 空闲客户端重连开销 | 会话客户端空闲 5 秒后关闭，后续操作按需创建临时客户端，牺牲少量握手延迟换取空闲绝对零后台流量 | 如后续需要更短延迟可评估按需懒重建预热会话 |
| 真实 Kafka / ksqlDB 容器 | 沿用 kfake 内存集群与 mock，无远端/真实凭据 | 后续按需用 `127.0.0.1` 临时容器抽查 |

**放行结论：可上线。** 全量 286 条用例自动化映射通过，P0 99 条无阻塞；用户反馈的菜单风格、跳转位置与空闲后台流量问题均已修复并有回归测试。

## 6. 发布前检查清单

- [x] 已生成/更新 `docs/test-cases-v0.2.1.md`，保留 v0.2.0 全部 280 条用例并覆盖本版全部新增/变更功能
- [x] 上一版本 P0 用例全部保留并回归；已修复缺陷均有回归用例
- [x] 多集群独立性约束已覆盖：2/20/200 集群同名 Topic/消费组隔离、旧弹窗切换激活连接、只读目标 + 可写激活连接、prod 资源名确认、对话框资源名复制
- [x] 用例统计与实际行数一致（286 条，P0 99 / P1 160 / P2 27）
- [x] 已执行全量自动化测试、vet、MyGo vet、race、许可证门禁与截图回归并产出本测试报告
- [x] 官网版本、JSON-LD、CSP 哈希与 sitemap 同步 v0.2.1
