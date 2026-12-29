# KafkaDuo Architecture

> 适用范围：KafkaDuo v0.2.2（main）
> 关联文档：[README](README.zh-CN.md)、[测试规则](docs/qa-test-case-rules.md)、[QA 测试方案](docs/qa-test-plan.md)

## 1. 技术栈与目录

- **语言 / UI**：Go 1.27 + MyGo Native UI（GPU 渲染，无 Electron / 无 cgo），入口 `main.go`。
- **Kafka 协议层**：`kafka/`，基于 `franz-go` / `kadm`；不依赖 UI，可单独测试。
- **应用状态层**：`state/`，按 profile 隔离 runtime、后台任务、内存调度与异步结果分发。
- **界面层**：`ui/`，视图、对话框、侧栏、工作区标签、主题与国际化绑定。
- **本地存储**：`storage/`，配置、凭据、备份、模板与 JSON 原子写入。
- **应用锁 / 生物识别**：`biometric/` + `storage/app_lock.go`。
- **在线更新**：`update/` + `state/update.go` + `.github/workflows/build-release.yml`。
- **国际化**：`i18n/`（英文目录全覆盖门禁）。

## 2. 核心隔离模型

### 2.1 每连接运行时（ProfileRuntime）

每个保存的集群连接拥有独立的 `state.ProfileRuntime`：

- Broker / Topic / 健康 / 消费组 / ksqlDB / ACL / LogDirs / 副本重分配状态；
- 独立的 `ctx` / `cancel`，断开、重连或删除只取消该连接的任务；
- 独立的工作区标签（标签 ID 含 `profileID`）；
- 独立的可视化 90 点环形缓冲与 Lag 快照缓存。

### 2.2 会话客户端池（sessionClientPool）

- 每个已连接 profile 复用一个预热的 `kgo.Client`，避免 metadata / health / group / topic 刷新反复握手；客户端在最后一个借用操作结束后 5 秒空闲自动关闭（`sessionClientPool` 定时器），防止 franz-go 周期性元数据刷新在无操作时产生后台流量，后续操作按需回退为临时客户端。
- **排除式预览/扫描**：直接分区消费是 client-global 操作，`take()/put()` 保证同一时刻只有一个 fetch 扫描持有客户端。
- **共享管理请求**：metadata / admin 读取可并发借用同一客户端，引用计数保证释放安全。
- **代际管理**：`seedSession` / `endSession` 递增 generation；旧代际客户端在最后一个借用者释放后关闭，不泄漏 socket / goroutine，也不跨集群复用。
- **元数据新鲜度**：长连接会话在 Topic 创建/删除/分区变更后使用直接 Metadata 请求（`freshMetadata`）读取最新拓扑，避免缓存导致刷新滞后。

### 2.3 破坏性操作显式绑定目标连接

- 所有修改/删除类 state API 接收显式 `profileID`（或绑定 `profileID` 的 tab ID），禁止执行时再按“当前激活连接”解析目标。
- 兼容包装方法仅允许在入口解析一次激活连接并立即委托显式版本。
- 删除 Topic / 删除消费组 / 重置 Offset / 修改配置 / ACL / 重分配等弹窗在打开时捕获目标连接；弹窗打开后切换激活连接仍只作用于来源集群。
- 非生产删除需输入「确认」；`prod` 删除 Topic / 空消费组及其它高危写操作需输入精确资源名；弹窗资源名可选中并提供“复制资源名”按钮。

### 2.4 状态层 / 协议层护栏

写操作三重拦截：

1. UI：只读连接禁用按钮；`prod` 弹出资源名确认框。
2. `state.writeBlocked`：统一调用 `GuardWrite` 并在本地阻断。
3. `kafka` 写函数：执行前再次调用 `GuardWrite`，即使绕过 UI/state 也不会发出写请求。

高危操作（`prod`）：删除 Topic / 空消费组、修改 Topic 配置、增加分区、删除记录、重置消费组 Offset、删除消费组、修改 ACL、执行/取消副本重分配需输入精确资源名；发送消息仅受只读模式拦截。

### 2.5 侧栏多选、资源列表与标签悬浮信息

- 侧栏多选仅维护本地 profile ID 集合与 anchor，不触发集群读写；批量拖拽通过 `MoveProfilesToFolder` 一次原子更新 Folder 并持久化，会话、runtime 与其它连接不变。
- 文件夹右上角计数在 UI 侧响应式读取 `Profiles`，统计文件夹及所有嵌套子文件夹连接。
- 点击侧栏 Topics / 消费组标题打开按连接单例的 `TabTopicsList` / `TabGroupsList` 标签；视图只读对应 `ProfileRuntime`，列表行通过 `OpenTopicTabFor` / `OpenGroupsTabFor` 显式绑定来源 ProfileID。
- 顶部标签 Tooltip 由 `workspaceTabTooltip` 根据标签 `ProfileID` 解析连接/环境/地址/状态/连接 ID。
- 顶部标签栏按 `ProfileID` 将同一集群的标签聚合为一个组（组头显示集群名称与环境色）；点击任意标签或组头会调用 `SelectTab` 切换活动标签并激活对应集群。
- 窗口统一使用 `SetMenuPresentation(ui.PopoverMenus)` 在应用内绘制右键/更多菜单以跟随主题；侧栏字母跳转使用居中滚动（`ScrollIntoView{Align: Center}`）；空闲会话客户端关闭后不在无操作时发起后台 Kafka / Prometheus 请求。
- 展开分组子项在 `sectionBody` 中额外左缩进并叠加文件夹深度缩进。

## 3. 内存与性能

- **预览 / 扫描预算**：单次扫描上限 100000 条 + 48 MiB 保留字节预算；大扫描限制堆占用。
- **WSClock 调度器**：连接空闲后按 Active → Warm → Cold → Evicted 逐级释放 rings / 消息窗口 / 诊断缓存，选中连接、Live Tail 与写操作/导出期间通过 pin 保持常驻；调度复杂度 O(n)。
- **缓存占用统计**：`VizStore` 按连接维护字节数（O(1)）；`allProfileFootprints` 单次遍历 tabs / runtimes / viz；Topic 消息字节数缓存避免 UI 定时器重扫大消息集。
- **协议层内存控制**：Prometheus 历史仅保留速率计算所需计数器；Prometheus 响应按行解析并限制大小；健康检查仅为异常分区复制副本/ISR 切片；Live Tail 窗口同时受条数、48 MiB 与刷新节流约束。
- **侧栏惰性运行时**：离线连接行只读取 Profile 元数据，`ProfileRuntime` 在展开分区、筛选、定位、连接或打开具体视图时按需创建；`TestSidebarRendersAtConnectionCap` 断言 2000 个离线连接不预分配任何 runtime（详见 `docs/performance-report-2026-12-26.md`）。
- **消息磁盘缓存**：非活跃 Topic 标签页的消息窗口在切换标签时写入 `cache/messages/` 并释放内存；实时消费把完整逻辑窗口（受“条数”与 48 MiB 预算约束）追加到私有缓存文件，内存热窗口仅保留最新 `MaxTailMemoryBytes`（8 MiB），切换回标签时从磁盘恢复热窗口并保持顺序/去重，活动预览恢复后即删除缓存文件。缓存文件名由 `(profileID, tabID)` 长度前缀哈希生成，目录/文件权限为 `0700/0600`，每个标签独立，不跨连接共享；文件内容使用仅在进程内存中的随机 256-bit 密钥做 AES-256-GCM 加密（AAD 绑定格式版本，篡改或截断会被拒绝），密钥不落盘，进程退出后残留文件不可解密。关闭标签、断开、锁定、备份恢复、WSClock 淘汰、窗口关闭与程序退出时立即清理对应/全部缓存，启动时清除全部遗留缓存。预览窗口因 Fetch 会替换缓存，关闭标签时 `DropTopicData` 统一释放并删除文件。
- **退出清理**：profile 重置 / 删除 / 重连会结束旧会话并关闭旧客户端；异步结果被丢弃时通过 cleanup 回调释放客户端等资源。

## 4. 安全边界

- **凭据**：密码/Token/JAAS/备份密钥/应用锁哈希仅写入 `credentials.json`（Unix 0600；Windows DPAPI）；连接配置、模板、导出与日志不含明文凭据。
- **更新**：SHA-256 校验必选；仅接受 HTTPS 镜像；下载使用私有临时目录与不可预测原子临时文件；ZIP/TAR 解压拒绝符号链接越界与路径穿越；Token 仅发送到精确 HTTPS 更新主机并阻止 HTTPS→HTTP 重定向降级。
- **网络请求**：ksqlDB 仅允许同源重定向并拒绝 URL 内嵌凭据；Prometheus 抓取限制协议与重定向降级；TLS 跳过校验与自签名集群需显式用户开启。
- **导出文件**：消息/详情/快照导出使用 0600 权限；反馈诊断包使用私有随机临时目录。备份/设置/模板/调试日志导出同样强制 0600（覆盖已有文件时收紧权限）；连接导出脱敏清空所有 `kafka.SensitiveExtraKey` 命中的扩展属性值。
- **导入/恢复边界**：恢复备份在断开任何现有会话前完成连接/文件夹校验，格式错误或超限备份不破坏当前工作区；恢复成功同时关闭旧会话客户端并清空旧可视化样本与 Lag 快照。备份/设置/JAAS/自定义图标导入在读取前限制文件大小，反馈日志只读取尾部；备份元数据查询与自动备份周期检查不再读取/解码完整载荷。

## 5. 本地存储布局

默认 `os.UserConfigDir()/KafkaDuo`（`KAFKADUO_HOME` 可覆盖）：

- `connections.json` — 连接配置（不含密码）；
- `credentials.json` — 密码、JAAS、ksqlDB 凭据、更新 Token、备份密钥、应用锁哈希；
- `preferences.json`、`lag_snapshots.json`、`ksqldb_history.json`、`backups/`、`debug.log`。

持久化统一走临时文件 + fsync + rename 原子写入；凭据先写，避免中断丢失。

## 6. 测试与发布门禁

- **规则**：`docs/qa-test-case-rules.md`（v1.1）包含强制的多集群独立性与破坏性操作约束（2/20/200 集群同名 Topic/消费组隔离（真实预热会话同时在线）、旧弹窗切换激活连接、只读目标+可写激活连接、生产资源名确认、资源名复制）。
- **自动化用例**：
  - `state/mutation_isolation_test.go`、`state/multi_cluster_scale_test.go`；
  - `ui/blackbox_mutation_isolation_test.go`、`ui/blackbox_multi_cluster_test.go`、`ui/blackbox_safety_test.go`；
  - 侧栏可用性：`ui/sidebar_usability_test.go`、`ui/blackbox_sidebar_isolation_test.go`、`state/folder_batch_test.go`、`state/list_tabs_isolation_test.go`；
  - 消息磁盘缓存：`state/message_cache_test.go`（往返/加密与篡改拒绝/损坏校验/限额与压缩/跨连接隔离与清理/预览释放/关闭与启动全量清理/真实 kfake 实时消费溢出与切回去重/双集群同时实时消费隔离）、`ui/disk_cache_view_test.go`（实时消费摘要不显示缓存提示）；
  - `update/extract_security_test.go`、`kafka/http_guard_test.go`、`state/session_client_test.go`。
- **门禁**：`./scripts/qa-gate.sh`（build / vet / mygo vet / test / test -race / licenses）。
- **发布**：推送 `v*` tag 触发 `.github/workflows/build-release.yml` 三端构建并创建/更新 GitHub Release 与 `SHA256SUMS.txt`；发布前须按测试规则更新版本用例与测试报告，工作流支持覆盖同名发布资产。
- **发布产物（单文件 + 便携 + 安装包）**：`scripts/build-all.sh` 每个目标同时保留自包含单文件 `kafkaduo-<version>-<goos>-<arch>[.exe]`、便携免安装包（macOS `.zip` / Windows portable `.zip` / Linux `.tar.gz`）与安装包（macOS `.dmg` / Windows setup `.exe` / Linux `.deb`、`.rpm`）；`mygo.json` 保留 `linux.formats: ["deb","rpm"]`，并设置 `resourcesExclude: ["icon.png"]` 防止独立源图标被复制到产物，图标仅作为原生图标生成源与内嵌 `ui/assets/icon.png`（512×512 索引色 PNG）。更新器按便携包/安装包优先并兼容单文件二进制。
