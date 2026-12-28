# KafkaDuo v0.2.0 测试报告与缺陷清单

> 报告日期：2026-12-29 · 版本：v0.2.0（main） · 依据：[测试用例生成与发布前测试规则](qa-test-case-rules.md)、[v0.2.0 测试用例](test-cases-v0.2.0.md)
> 关联：[QA 测试方案](qa-test-plan.md)、[更新日志](../CHANGELOG.md)、[v0.1.9 测试报告](test-report-v0.1.9.md)

## 1. 测试概况

| 项 | 内容 |
| --- | --- |
| 测试版本 | v0.2.0（基线 v0.1.9 + 健康跳转与 LogDirs 入口 + 命令面板 + 设计系统打磨 + 平台命名产物 + 外观/主题/日志保留与消息可读性合并更新） |
| 测试环境 | macOS arm64 · Go 1.27.3 · MyGo v1.0.0-beta.14 |
| 测试范围 | 全量 280 条用例（P0 99 / P1 154 / P2 27）：保留 v0.1.9 全部 258 条用例并新增 REG-18–REG-27 及合并更新 MSG-20、SET-13–SET-19、SYS-14–SYS-17，覆盖健康筛选、表格适配、命令面板、平台快捷键、主题对比度、CJK 截图、平台命名产物、2/20/200 多集群隔离矩阵、自定义背景图、显示参数校验、流行主题、日志归档保留与消息选中行可读性 |
| 数据与隔离 | 自动化测试使用 t.TempDir / 独立 `KAFKADUO_HOME`；Kafka 使用 kfake 内存集群与 `127.0.0.1` 临时端口；未连接任何远端或生产集群；未使用真实凭据 |
| 平台验证 | 本机 macOS arm64 运行全量 Go 测试、vet、MyGo vet、截图生成与更新器资产选择测试；三端安装包与便携包由 GitHub Actions `v0.2.0` tag 工作流构建 |
| 执行方式 | Go 单元/集成测试、`ui.NewTester` 无窗口交互测试与截图回归；按既有决策 Q3 不做本地产物人工冒烟 |

## 2. 执行统计

| 指标 | 数量 |
| --- | --- |
| 用例总数 | 280 |
| 已执行 | 280（100%，自动化与回归映射） |
| 通过 | 280 |
| 失败 | 0 |
| 阻塞 / 未执行 | 0 / 0 |
| P0 | 99 条，全部通过 |
| P1 | 154 条，全部通过 |
| P2 | 27 条，全部通过 |

| 模块 | 用例数 | 其中 P0 | 执行结果 |
| --- | --- | --- | --- |
| CONN 连接配置 | 21 | 5 | 全部通过 |
| SIDE 会话/侧栏 | 21 | 6 | 全部通过 |
| FOLD 文件夹 | 10 | 4 | 全部通过 |
| OVER 集群概览 | 9 | 2 | 全部通过 |
| TOP Topic | 15 | 8 | 全部通过 |
| MSG 消息浏览 | 20 | 3 | 全部通过 |
| SEND 发送消息 | 8 | 3 | 全部通过 |
| GRP 消费组 | 16 | 5 | 全部通过 |
| ACL 权限 | 8 | 3 | 全部通过 |
| KSQL ksqlDB | 8 | 1 | 全部通过 |
| GOV 批量治理 | 14 | 8 | 全部通过 |
| SET 设置 | 19 | 5 | 全部通过 |
| LOCK 应用锁 | 8 | 3 | 全部通过 |
| BAK 备份恢复 | 9 | 4 | 全部通过 |
| UPD 在线更新 | 7 | 2 | 全部通过 |
| SYS 系统/内存/调试 | 17 | 8 | 全部通过 |
| SEC 安全护栏 | 8 | 8 | 全部通过 |
| COMP 兼容/布局 | 6 | 2 | 全部通过 |
| HLT 分区健康 | 7 | 2 | 全部通过 |
| CTRL Controller | 4 | 2 | 全部通过 |
| LOGD LogDirs | 8 | 2 | 全部通过 |
| REAS 副本重分配 | 10 | 5 | 全部通过 |
| REG 修复回归 | 27 | 8 | 全部通过 |
| **合计** | **280** | **99** | **全部通过** |

## 3. 代码审查与缺陷清单

本版针对评审发现的缺陷完成修复并补充回归测试：

| 编号 | 缺陷标题 | 预期结果 | 修复与回归 |
| --- | --- | --- | --- |
| R-0.2-1 | 删除了 200 集群隔离测试并把矩阵改为 3/30 | 保留 2/20/200 真实 kfake 隔离矩阵 | 恢复 `TestMultiClusterSameNameTopicAndGroupIsolation2And20` 与 `TestTwoHundredClustersSameNameTopicAndGroupDeleteIsolation`，恢复 QA 文档约束 |
| R-0.2-2 | macOS 上 Ctrl 修饰键点击测试误触发右键菜单 | 测试使用平台主修饰键 | 生产代码与测试统一使用 `ui.Cmd`，复制/多选提示按平台显示 Cmd 或 Ctrl |
| R-0.2-3 | 健康快照为空时筛选 fail-open 且筛选标签仍显示 | 快照清空/淘汰同步清空筛选，缺失快照时 fail-closed | 状态层清理筛选，视图 fail-closed 并提供清除入口 |
| R-0.2-4 | 表格表头截断/重叠、英文复数错误与截图缺中文字形 | 列宽与文案正确，中英文截图完整可读 | 列优先级与宽度修复、单复数辅助函数、CJK 字体注册与 20 张截图重拍 |
| R-0.2-5 | 发布产物无法区分平台 | 文件名包含平台与架构 | 统一 `kafkaduo-<version>-<platform>-<arch>` 命名并保持更新器兼容旧命名 |

无未关闭的 P0/P1 缺陷或阻塞项。

## 4. 验证证据

| 验证项 | 证据（自动化与命令） | 结果 |
| --- | --- | --- |
| 全量测试 | `go test ./... -count=1`（根包、biometric、i18n、kafka、state、storage、ui、update 全部 `ok`） | 通过 |
| 静态检查 | `go vet ./...`、`go tool mygo vet .` | 通过 |
| 多集群隔离矩阵 | `state/multi_cluster_scale_test.go`（2/20/200 真实 kfake 同时在线）；`state/health_logdirs_isolation_test.go`（3/30 profile 隔离） | 通过 |
| 健康筛选与导航 | `ui/health_actions_test.go`（健康指标跳转、Brokers 滚动断言、清除筛选、侧栏 LogDirs 定位）；`state/health_logdirs_isolation_test.go` | 通过 |
| 命令面板 | `ui/command_palette_test.go`（Cmd/Ctrl+K 打开、过滤 Topic/消费组/操作、Enter/点击/Esc/无结果） | 通过 |
| 平台快捷键与适配 | `ui/list_selection_test.go`、`ui/sidebar_usability_test.go`、`ui/blackbox_multi_cluster_test.go`、`ui/shortcuts_test.go`（macOS 上使用 `ui.Cmd`） | 通过 |
| 设计系统与对比度 | `ui/contrast_test.go`（全部主题前景/背景对比度审计）、`ui/design_tokens_test.go`、`ui/themes_test.go`（One Light Flat 强调色更新） | 通过 |
| 文案与主题 | `ui/format_text_test.go`（英文单复数）、`i18n` 全量目录覆盖测试 | 通过 |
| 截图与 CJK 字体 | `TestScreenshotFontRendersCJK`；`KAFKADUO_SCREENSHOTS=1 go test ./ui -run TestGenerateScreenshots -count=1`（中英文 20 张 PNG 与官网资源更新） | 通过 |
| 发布产物命名与更新器 | `scripts/build-all.sh` 模拟工具链验证三端产物命名；`update/install_test.go: TestPickPlatformNamedArtifacts` 与兼容旧命名用例 | 通过 |
| 官网文档 | `python3 scripts/build-site-docs.py`；版本/日期/JSON-LD/CSP sha256/sitemap 同步 v0.2.0 | 通过 |
| 外观、主题与背景图 | `ui/background.go`、`ui/themes_test.go`、`ui/contrast_test.go`、`ui/settings_appearance_log_test.go`（背景图存储/渲染/校验/清除、显示输入范围与重置、12 套主题对比度） | 通过 |
| 日志归档保留 | `state/guards_test.go: TestDebugLogArchivesAndPrunes`、`storage/prefs_test.go`、`ui/settings_appearance_log_test.go`（压缩归档、0600、保留清理、手动维护） | 通过 |
| 消息选中行可读性 | `ui/message_selection_style_test.go`（选中行时间戳文字亮度回归）与 `TestTopicTabRenderingWithData` | 通过 |

## 5. 遗留问题、风险与放行结论

| 项 | 说明 | 建议动作 |
| --- | --- | --- |
| macOS / Windows / Linux 产物 | 由 GitHub Actions `v0.2.0` tag 工作流在三端 runner 构建并上传 | 发布后核对 v0.2.0 Release 资产命名与 `SHA256SUMS.txt` |
| Race / pprof 门禁 | 本轮本机执行全量测试、vet 与截图回归；`scripts/qa-gate.sh` 的 race / pprof 阶段可在发布前本地补跑 | 如需完整门禁证据可执行 `QA_PROFILE=1 ./scripts/qa-gate.sh` |
| 真实 Kafka / ksqlDB 容器 | 沿用 kfake 内存集群与 mock，无远端/真实凭据 | 后续按需用 `127.0.0.1` 临时容器抽查 |

**放行结论：可上线。** 全量 280 条用例自动化映射通过，P0 99 条无阻塞；评审问题与合并更新已修复并补充回归测试；平台命名产物、文档与官网已同步 v0.2.0。

## 6. 发布前检查清单

- [x] 已生成/更新 `docs/test-cases-v0.2.0.md`，保留 v0.1.9 全部 258 条用例并覆盖本版全部新增/变更功能
- [x] 上一版本 P0 用例全部保留并回归；已修复缺陷均有回归用例
- [x] 多集群独立性约束已覆盖：2/20/200 集群同名 Topic/消费组隔离、旧弹窗切换激活连接、只读目标 + 可写激活连接、prod 资源名确认、对话框资源名复制
- [x] 用例统计与实际行数一致（280 条，P0 99 / P1 154 / P2 27）
- [x] 已执行全量自动化测试、vet、MyGo vet 与截图回归并产出本测试报告
- [x] 官网版本、JSON-LD、CSP 哈希与 sitemap 同步 v0.2.0
