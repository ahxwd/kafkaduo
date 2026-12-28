# KafkaDuo v0.1.9 测试报告与缺陷清单

> 报告日期：2026-12-27 · 版本：v0.1.9（main） · 依据：[测试用例生成与发布前测试规则](qa-test-case-rules.md)、[v0.1.9 测试用例](test-cases-v0.1.9.md)
> 关联：[QA 测试方案](qa-test-plan.md)、[更新日志](../CHANGELOG.md)、[v0.1.8 测试报告](test-report-v0.1.8.md)

## 1. 测试概况

| 项 | 内容 |
| --- | --- |
| 测试版本 | v0.1.9（基线 v0.1.8 + Kafka INT32 分区解析 + 消息多选与右键导出 + Topic/消费组列表 XLSX 导出） |
| 测试环境 | Linux amd64（Debian 13 容器）· Go 1.27.3 · MyGo v1.0.0-beta.14 |
| 测试范围 | 全量 258 条用例（P0 93 / P1 140 / P2 25）：保留 v0.1.8 全部功能、修复回归、2/20/200 多集群隔离矩阵，并回归 v0.1.9 新增功能 |
| 数据与隔离 | 所有测试使用 t.TempDir / 独立 `KAFKADUO_HOME`；Kafka 使用 kfake 内存集群与 `127.0.0.1` 临时端口；未连接任何远端或生产集群；未使用真实凭据 |
| 平台验证 | Linux amd64 本机构建、打包与测试；`GOOS=linux/windows/darwin`（amd64/arm64）交叉构建；MyGo 交叉构建 macOS arm64/amd64 `.app`（Info.plist 版本 0.1.9） |
| 执行方式 | P0 → P1 → P2 顺序；Go 单元/集成测试、`ui.NewTester` 无窗口交互测试、`QA_PROFILE=1 ./scripts/qa-gate.sh`（含 race、pprof 与基准）、Linux 打包实测；按已确认决策 Q3 不做本地产物人工冒烟 |

## 2. 执行统计

| 指标 | 数量 |
| --- | --- |
| 用例总数 | 258 |
| 已执行 | 258（100%） |
| 通过 | 258 |
| 失败 | 0 |
| 阻塞 / 未执行 | 0 / 0 |
| P0 | 93 条，全部通过 |
| P1 | 140 条，全部通过 |
| P2 | 25 条，全部通过 |

| 模块 | 用例数 | 其中 P0 | 执行结果 |
| --- | --- | --- | --- |
| CONN 连接配置 | 21 | 5 | 全部通过 |
| SIDE 会话/侧栏 | 21 | 6 | 全部通过 |
| FOLD 文件夹 | 10 | 4 | 全部通过 |
| OVER 集群概览 | 9 | 2 | 全部通过 |
| TOP Topic | 15 | 8 | 全部通过 |
| MSG 消息浏览 | 19 | 3 | 全部通过 |
| SEND 发送消息 | 8 | 3 | 全部通过 |
| GRP 消费组 | 16 | 5 | 全部通过 |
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
| HLT 分区健康 | 7 | 2 | 全部通过 |
| CTRL Controller | 4 | 2 | 全部通过 |
| LOGD LogDirs | 8 | 2 | 全部通过 |
| REAS 副本重分配 | 10 | 5 | 全部通过 |
| REG 修复回归 | 17 | 5 | 全部通过 |
| **合计** | **258** | **93** | **全部通过** |

## 3. 代码审查与缺陷清单

本轮对 v0.1.8 之后的全部改动（`1ec7410`、`2515896`、`a972e2b`）进行了逐文件审查，重点覆盖 XLSX 拼接/转义、批量 `DescribeConfigs`、多选状态隔离、导出 goroutine 文件权限与测试可替换保存对话框。共发现并修复 1 项新缺陷：

| 编号 | 缺陷标题 | 环境 / 版本 | 复现步骤 | 预期结果 | 实际结果 | 严重程度 | 优先级 | 影响范围 | 证据 / 回归测试 | 处置 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| D-28 | XLSX 导出清理字符时丢失 emoji 等补充平面 Unicode | Linux / v0.1.9 开发态 | 1. Topic 名称或描述包含 emoji（如 `🚀`）<br>2. 导出 Topic XLSX 并打开 `sheet1.xml` | emoji 原样保留，仅移除 XML 1.0 非法控制字符 | 旧 `sanitizeXMLText` 将字符限制到 `<= U+FFFD`，emoji 被丢弃 | 轻微 | P2 | Topic/消费组 XLSX 导出文本保真 | `state/topics_export_test.go: TestTopicListXLSXIsValidWorkbookWithEscapedCells` 增加 `🚀` 断言 | 已修复：改为完整 XML 1.0 合法字符判定，保留 `U+10000..U+10FFFF`，继续过滤控制字符/代理项与非法值 |

历史缺陷 D-01–D-27 均已随各自版本修复并保持回归通过；本轮未发现 P0/P1 新缺陷或未关闭阻塞项。

## 4. 验证证据

| 验证项 | 证据（自动化与命令） | 结果 |
| --- | --- | --- |
| 全量测试 | `go test ./... -count=1`（根包、biometric、i18n、kafka、state、storage、ui、update 全部 `ok`） | 通过 |
| 质量门禁（含 race / pprof / 基准） | `QA_PROFILE=1 ./scripts/qa-gate.sh`：go build、go vet、`go tool mygo vet .`、`go test ./...`、`go test -race ./...`、`check-licenses.sh`、2000 连接侧栏 pprof、state 基准 | 通过（QA gate passed） |
| Kafka INT32 分区边界 | `state/app_state_test.go: TestParsePartitionKafkaInt32ProtocolBounds`、`ui/boundary_parse_test.go`（`-1`/`2147483648`/`4294967296`/超大值拒绝，`0/1/2147483647` 接受） | 通过 |
| 消息多选与右键导出 | `ui/message_export_test.go: TestMessageMultiSelectAndContextExport`（Shift 范围、Ctrl/Cmd+A 全选、选中 TXT/JSON、单条 Key/Value、未选中行保持选择集、路径 Toast）、`kafka/export_test.go`（TXT 流式输出） | 通过 |
| Topic 列表 XLSX 导出 | `ui/topics_export_test.go: TestTopicsListSelectionAndXLSXExport`（kfake 两 Topic、勾选不跳转、选中/全部导出、跨连接勾选隔离）、`state/topics_export_test.go`（8 列字段、XML 转义/控制字符/emoji、ZIP/OOXML 结构）、`kafka/topic_configs_integration_test.go`（批量 `DescribeConfigs`） | 通过 |
| 消费组列表 XLSX 导出 | `ui/groups_export_test.go: TestGroupsListSelectionAndXLSXExport`（勾选不跳转、选中/全部导出、跨连接勾选隔离）、`state/groups_export_test.go`（10 列字段、Coordinator、XML 转义/ZIP 结构） | 通过 |
| 多集群隔离回归 | `state/mutation_isolation_test.go`、`state/multi_cluster_scale_test.go`（2/20/200 集群真实预热会话同时在线）、`ui/blackbox_mutation_isolation_test.go`、`ui/blackbox_multi_cluster_test.go` | 通过 |
| 交叉编译 | `GOOS=linux GOARCH=amd64`、`GOOS=windows GOARCH=amd64`、`GOOS=darwin GOARCH=arm64`、`GOOS=darwin GOARCH=amd64` 执行 `go build ./...` | 均通过 |
| macOS 应用构建 | `go tool mygo build -platform darwin/arm64,darwin/amd64 -skip-dmg -skip-installer` 生成两个 `KafkaDuo.app`，Info.plist `CFBundleShortVersionString=0.1.9` | 通过（dmg 由 macOS CI runner 产出） |
| Linux 打包实测 | `./scripts/build-all.sh linux/amd64` 产出 v0.1.9 四件套；`dpkg-deb -I` 版本 0.1.9、依赖与文件布局正确；`tar -tzf` 含 `kafkaduo`/desktop/icon；`file` 为 ELF 64-bit x86-64 | 通过 |
| 打包体积 | 单文件 `kafkaduo-0.1.9-linux-amd64` 28,803,335 B；便携 `tar.gz` 10,888,002 B；`.deb` 10,977,506 B；`.rpm` 10,978,815 B | 记录 |
| 性能回归 | `BenchmarkFilterKeyword-4` 2,642,202 ns/op / 3,911,752 B/op / 11 allocs/op；`BenchmarkMessageWindowAddRolling-4` 189.5 ns/op / 0 B/op / 0 allocs/op；2000 连接侧栏渲染测试通过 | 通过 |
| 官网与文档 | `python3 scripts/build-site-docs.py`；JSON-LD 四页 CSP sha256 重算并写入 `website/public/_headers`；版本/日期/sitemap/测试报告链接同步 v0.1.9 | 通过 |

## 5. 遗留问题、风险与放行结论

| 项 | 说明 | 建议动作 |
| --- | --- | --- |
| macOS / Windows 安装包由 CI 构建 | 本机 Linux 只做交叉编译、macOS `.app` 构建与 Linux 安装包实测；macOS `.dmg` 与 Windows NSIS setup/portable zip 由 GitHub Actions 对应 runner 产出 | 发布后检查 v0.1.9 Release 资产齐全并核验 `SHA256SUMS.txt` |
| 真实 Kafka / ksqlDB 容器 | 继续使用 kfake 与 mock；按 Q2 允许但非强制 | 后续可按需用 `127.0.0.1` 临时容器抽查 |
| 文档截图 | 本版无布局改动，20 张中英文截图沿用 v0.1.8 基线 | 后续界面调整时统一重拍 |
| 大 Topic 数性能 | 与 v0.1.8 相同，`TopicHealthFor` 为线性查找，记录为后续优化项 | 非缺陷、不阻塞发布 |

**放行结论：可上线。** 全量 258 条用例通过，P0 93 条无阻塞；代码审查发现的 D-28 已修复并补充回归；`QA_PROFILE=1 ./scripts/qa-gate.sh` 全绿，交叉编译、macOS 应用构建与 Linux 打包实测通过。

## 6. 发布前检查清单（对照规则第 7 节）

- [x] 已生成/更新 `docs/test-cases-v0.1.9.md`，保留 v0.1.8 全部 258 条用例并覆盖本版全部新增/变更功能
- [x] 上一版本 P0 用例全部保留并回归；已修复缺陷均有回归用例；无废弃用例
- [x] 边界值、异常、安全护栏、兼容性、性能容量维度均有对应用例
- [x] 多集群独立性约束已覆盖：2/20/200 集群同名 Topic/消费组隔离、旧弹窗切换激活连接、只读目标 + 可写激活连接、prod 资源名确认、对话框资源名复制
- [x] 用例统计与实际行数一致（258 条，P0 93 / P1 140 / P2 25，已用脚本核对）
- [x] 待确认问题沿用 Q1–Q6 结论并在用例文档记录
- [x] 已按用户明确要求执行全量测试并产出本测试报告 + 缺陷清单
- [x] P0 无未关闭致命/严重缺陷；遗留风险已列明并给出放行结论
- [x] `QA_PROFILE=1 ./scripts/qa-gate.sh` 通过（build / vet / mygo vet / test / race / licenses）
