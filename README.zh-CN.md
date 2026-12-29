# KafkaDuo

**基于 Go 与 MyGo Native UI 构建的高性能、原生跨平台 Apache Kafka 桌面客户端。**

[![Version](https://img.shields.io/badge/version-0.2.2-blue)](https://github.com/ahxwd/kafkaduo/releases)
[![Go](https://img.shields.io/badge/Go-1.27-00ADD8)](https://go.dev)
[![Platform](https://img.shields.io/badge/platform-macOS%20%7C%20Windows%20%7C%20Linux-lightgrey)](#下载)
[![License](https://img.shields.io/badge/license-AGPL--3.0-blue)](LICENSE)

[English](README.md) | 简体中文

![KafkaDuo 集群概览](docs/screenshots/zh-CN/01-overview.png)

KafkaDuo 把日常 Kafka 运维收进一个原生桌面窗口：查看集群、浏览与发送消息、调整 Topic、排查消费组积压、执行 ksqlDB 查询以及管理 ACL。它是单个自包含的可执行程序，界面由 GPU 直接渲染 —— 没有 Electron、没有浏览器内核，纯 Go 无 cgo。

## 为什么选择 KafkaDuo

- **原生轻量** — Go + [MyGo](https://github.com/egoist/mygo) Native UI，GPU 渲染，纯 Go 无 cgo；合并顶栏、对齐图标动作与工作区顶部环境警戒线、带实时 RSS / CPU 与一键内存释放的紧凑状态栏、可用 Cmd/Ctrl+K 打开并搜索连接 / Topic / 消费组 / 标签 / 操作的命令面板，以及从 1040px 窗口起自适应的两列概览网格。卡片、表格与详情区按内容动态计算高度 —— 空态与单行自动收缩不留大片空白，长列表封顶后在表内滚动，窄窗优先折叠次要行；文案精简为「动作 + 状态 + 数字」，解释说明收进 Tooltip。
- **多种接入方式** — Broker 直连或 ZooKeeper 发现，支持 `PLAINTEXT` / `SASL_PLAINTEXT` / `SASL_SSL`（`PLAIN`、`SCRAM-SHA-256`、`SCRAM-SHA-512`）、JAAS 导入、TLS 选项与 Kafka `0.10.0`–`3.7`；最多 2000 个连接与 200 个文件夹可放入三层嵌套文件夹，支持带进度与取消的批量连接 / 一键断连（断连即丢弃会话数据、不保存），文件夹可在侧栏底部内联创建。
- **侧栏高效操作** — Ctrl/Shift 多选连接后可一键批量拖入文件夹，文件夹计数实时包含嵌套连接；点击侧栏 Topics / 消费组在右侧打开该连接的完整可搜索列表并点击跳转，也可勾选 Topics 或消费组后将已选中或全部列表导出为 XLSX；顶部标签按所属集群自动分组（组头显示集群名称与环境色），点击任意标签或组头同时切换活动标签与对应集群；悬停顶部标签即可确认所属集群/连接信息，展开子分组子项清晰缩进。
- **批量连接治理** — 独立工作区页面集中处理批量连接操作：批量修改环境标签 / 只读开关 / ZooKeeper 超时（带受影响预览与高风险二次确认）、批量重命名（前后缀、序号模板或查找替换，实时提示重名冲突）、受控并发的连通性检测（结果写入通知中心）、两个连接间的只读 Topic 配置对比、无效连接清理，以及不含凭据的 JSON 模板导入导出（跳过 / 重命名 / 合并冲突策略）。
- **顺手的消息体验** — 只读预览、实时消费、过滤拉取、发送与克隆重发；Ctrl/Shift/Ctrl+A 多选后右键「保存选中消息」或「保存单条消息」导出 Key/Value（所有消息导出仅按行输出原始 Value，与命令行重定向一致）；`Auto` 智能解码支持 JSON、XML、Protobuf、MsgPack、Avro OCF、Base64、Gzip 等；Tab 支持关闭左侧 / 右侧与可过滤的「全部标签」切换器。
- **面向海量数据** — 按字节预算拉取，低内存流式扫描最高支持 100,000 条记录，不会把所有消息留在内存中；WSClock 内存调度器按需换出并重水合空闲连接状态，指标历史采用隔离的 90 点环形缓冲；每个已连接 profile 在活跃期间复用独立预热的 Kafka 会话客户端，最后一个操作结束 5 秒后自动关闭以保证空闲时零后台 Kafka 流量（预览/扫描拉取保持独占），内存占用统计线性化并按连接缓存。
- **一眼看清问题** — 分区水位、Broker × Partition 矩阵、分区倾斜诊断、集群健康、磁盘容量，以及可选的 Prometheus 资源指标。
- **健康检查、Controller 与 LogDirs 洞察** — 只读的 Topic / 分区健康检查按离线、副本不足与 Leader 倾斜分类，联动概览诊断计数、Topics 筛选、侧栏徽标与行内异常明细；Brokers 表标记当前 Controller 并将变更写入通知中心；概览磁盘卡可下钻到独立 LogDirs 页，支持 Broker 过滤、路径搜索、占用排序与部分失败容错。
- **分区副本重分配工作区** — 独立的高危写操作 Tab，可从 Topic 分区面板、侧栏右键菜单或健康条打开：通过 Broker × 分区矩阵调整目标副本、实时预览变更、确认执行并轮询进度、确认取消；只读连接在界面、状态层与协议层三重拦截，`prod` 连接要求输入 Topic 名称，执行期间锁定 Topic 上下文，关闭 Tab、重置或 WSClock 驱逐会丢弃迟到回调。
- **消费组尽在掌控** — Lag / TPS 心跳趋势、Lag 快照与追平时间估算、逐分区 Offset 修改与空消费组清理。
- **默认安全** — 环境标识、只读连接、高危操作确认（非生产删除需输入「确认」；生产环境删除 Topic / 空消费组必须输入精确资源名，资源名可选中并支持一键复制）、所有修改/删除操作绑定来源连接（切换激活连接不会影响其它集群的同名资源）、凭据在 Unix 上隔离保存在 `0600` 文件中、在 Windows 上使用 DPAPI 加密，可选后量子加密备份（ML-KEM-768 + AES-256-GCM，Argon2id 派生密钥），以及支持 Touch ID / Windows Hello 的应用锁。应用内更新使用官方 SHA-256 校验值验证每个安装包，仅接受 HTTPS 镜像，下载使用私有临时目录并拒绝符号链接/路径穿越归档；更新 Token 与 ksqlDB Basic Auth 仅发送到受信任 HTTPS 源并禁止重定向降级，导出消息/快照文件使用 `0600` 权限。
- **个性化外观** — 支持自定义窗口背景图；按浅色 / 深色分组展示的多套主题（含 Nord、Dracula、Tokyo Night、Catppuccin、Solarized Light 与 Gruvbox Dark）、内置与自定义应用图标、字体；字号、界面缩放与窗口透明度改为带范围校验、单位提示和一键重置的文本输入；以及完整的中文 / English 界面切换。
- **深度诊断** — 调试模式提供实时日志预览、日志导出，以及带文件校验的 CPU / 堆 / Goroutine pprof 剖析导出；调试日志自动压缩为 gzip 归档，保留周期可配置（1–90 天），支持定期与手动压缩清理，避免日志占满磁盘。

## 界面预览

| Topic 分区与分布洞察 | 消息浏览与详情检查器 |
| --- | --- |
| ![Topic 分区水位与分布可视化](docs/screenshots/zh-CN/02-topic.png) | ![消息浏览与解码后的 JSON 详情](docs/screenshots/zh-CN/03-messages.png) |
| **消费组积压与趋势** | **设置中心** |
| ![消费组积压、趋势与分区积压表](docs/screenshots/zh-CN/04-group.png) | ![设置：主题、图标、语言与显示布局](docs/screenshots/zh-CN/05-settings.png) |
| **批量连接治理** | **连接配置弹窗** |
| ![批量连接治理页面与属性修改](docs/screenshots/zh-CN/06-governance.png) | ![新建连接弹窗：发现方式、认证与扩展属性](docs/screenshots/zh-CN/07-connection.png) |
| **Topic / 分区健康检查** | **LogDirs 分析** |
| --- | --- |
| ![Topic 与分区健康检查：异常诊断条、徽标与计数](docs/screenshots/zh-CN/10-health.png) | ![LogDirs 磁盘目录分析：按 Broker 过滤、路径搜索、排序与使用率](docs/screenshots/zh-CN/08-logdirs.png) |
| **分区副本重分配工作区** | **在线使用文档** |
| ![分区副本重分配：分布矩阵、变更预览、进度与取消](docs/screenshots/zh-CN/09-reassign.png) | [打开官网独立文档页](https://kafkaduo.pages.dev/zh/docs) 查看每个界面与操作说明（English: [Docs](https://kafkaduo.pages.dev/docs)） |

## 下载

预编译产物发布在 [Releases](https://github.com/ahxwd/kafkaduo/releases) 页面。每个平台同时发布可安装包、便携免安装包与自包含单文件可执行程序。

| 平台 | 可安装包 | 便携免安装包 | 单文件可执行程序 |
| --- | --- | --- | --- |
| macOS（Apple Silicon） | `kafkaduo-<version>-macos-arm64.dmg` | `kafkaduo-<version>-macos-arm64-portable.zip`（含 `KafkaDuo.app`） | `kafkaduo-<version>-macos-arm64` |
| macOS（Intel） | `kafkaduo-<version>-macos-amd64.dmg` | `kafkaduo-<version>-macos-amd64-portable.zip`（含 `KafkaDuo.app`） | `kafkaduo-<version>-macos-amd64` |
| Windows | `kafkaduo-<version>-windows-amd64-setup.exe` | `kafkaduo-<version>-windows-amd64-portable.zip` | `kafkaduo-<version>-windows-amd64.exe` |
| Linux | `kafkaduo-<version>-linux-amd64.deb` / `kafkaduo-<version>-linux-amd64.rpm` | `kafkaduo-<version>-linux-amd64-portable.tar.gz` | `kafkaduo-<version>-linux-amd64` |

历史版本与更新日志见 [Releases](https://github.com/ahxwd/kafkaduo/releases) 页面。

## 快速开始

1. 新建连接，填写 `bootstrap.servers`（或启用 ZooKeeper 发现并填写 `zk_hosts` / `chroot`）。
2. 选择安全协议与凭据，可按需测试连通性，然后保存。
3. 在左侧双击连接行即可连接，集群概览会自动打开。
4. 展开连接即可浏览 Topics、消费组、ACL 与 ksqlDB，也可以用搜索框快速过滤。

完整操作说明见 [使用指南](docs/guide.md)，也可查看官网独立文档页 [kafkaduo.pages.dev/zh/docs](https://kafkaduo.pages.dev/zh/docs)。

## 从源码构建

需要 Go 1.27.3 或更高版本，以及 `go.mod` 固定的 MyGo CLI 工具链。

```bash
go mod download
go run .                          # 直接运行
go test ./...                     # 单元、协议与无窗口 UI 测试
./scripts/build-all.sh            # 构建当前平台的单文件、便携包与安装包
./scripts/build-all.sh linux/amd64  # 仅构建指定目标（可选）
```

每个目标在 `build/<goos>-<arch>/` 下同时产出单文件可执行程序、便携免安装包与安装包：macOS 产出 `.dmg` 安装包、含 `KafkaDuo.app` 的便携 `.zip` 与单文件二进制；Windows 产出 setup `.exe` 安装包、便携 `.zip` 与单文件 `.exe`；Linux 产出 `.deb`/`.rpm` 安装包、便携 `.tar.gz` 与单文件二进制。所有发布文件名均包含平台（`macos` / `windows` / `linux`）与架构，避免多平台产物混淆。MyGo 的临时打包文件、桌面入口与独立图标会被丢弃，因此不额外附带 `kafkaduo.icon`/`icon.png`。

## 数据与安全

所有配置都保存在本机 `os.UserConfigDir()/KafkaDuo`（可用 `KAFKADUO_HOME` 覆盖）：

- `connections.json` — 连接配置，不包含密码。
- `credentials.json`（Unix 为 `0600`，Windows 使用 DPAPI 加密）— SASL 密码、`sasl.jaas.config`、ksqlDB 密码、应用锁哈希与备份密钥。
- `preferences.json`、`lag_snapshots.json`、`ksqldb_history.json`、`backups/`。
- `cache/messages/` — 私有消息磁盘缓存（目录 `0700`、文件 `0600`）。非活跃 Topic 标签页的消息窗口与实时消费超过内存热窗口的较早记录会写入该目录；文件名是 `(profileID, tabID)` 的不可逆哈希，各连接完全隔离；每个标签的缓存使用由进程内存随机密钥与 `(profileID, tabID)` 派生的独立密钥进行 AES-256-GCM 加密（进程密钥不落盘），退出后残留文件无法解密，不同连接/标签之间也无法互相解密。关闭标签页、断开连接、锁定应用、淘汰缓存、关闭窗口或退出程序时立即删除对应文件，启动时清理全部遗留缓存。

备份可使用你自己持有的密钥加密；密钥丢失后无法恢复加密备份。

## 文档

- [使用指南](docs/guide.md) — 每个界面与操作的详细说明（官网独立文档页：[kafkaduo.pages.dev/zh/docs](https://kafkaduo.pages.dev/zh/docs)；English: [docs/guide.en.md](docs/guide.en.md) / [/docs](https://kafkaduo.pages.dev/docs)）。
- [架构说明](ARCHITECTURE.md) — 项目分层、按连接会话与内存隔离、安全护栏与发布流程。
- [QA 测试方案](docs/qa-test-plan.md) — 测试矩阵、2/20/200 集群隔离矩阵、护栏防绕过门禁与发布阻断红线。
- [测试用例生成与发布前测试规则](docs/qa-test-case-rules.md) — 每次发布/更新前须按规则生成测试用例，也可随时由用户触发；当前版本用例见 [v0.2.1 测试用例](docs/test-cases-v0.2.1.md) 与 [v0.2.1 测试报告](docs/test-report-v0.2.1.md)。
- [更新日志](CHANGELOG.md) — 应用内「设置 → 关于 → 更新日志」也可直接查看。
- [Issues](https://github.com/ahxwd/kafkaduo/issues) — 问题反馈与功能建议。开启调试模式后，「设置 → 日志」可将日志与系统信息打包为 zip 并打开发布页预填 Issue。

## 参与贡献

欢迎提交 Pull Request；较大改动请先开 Issue 讨论。请保持协议层不依赖 UI、日志与导出不泄露凭据，并在提交前运行 `gofmt`、`go vet ./...`、`go tool mygo vet .`、`go test ./...` 与 `./scripts/check-licenses.sh`（`./scripts/qa-gate.sh` 可一键串联上述检查并包含 `-race`）。

## 致谢

- [franz-go](https://github.com/twmb/franz-go) — 纯 Go Kafka 客户端。
- [MyGo](https://github.com/egoist/mygo) — Go 原生界面与窗口运行时。
- [go-zookeeper](https://github.com/go-zookeeper/zk) — ZooKeeper 客户端。

## 许可证

[GNU Affero General Public License v3.0](LICENSE)（AGPL-3.0-or-later）。

第三方依赖的许可归属与声明见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)，可通过
`./scripts/check-licenses.sh` 核查 `go.mod` 直接 / 间接依赖的许可证。
