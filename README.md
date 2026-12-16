# KafkaDuo — MyGo Native UI 跨平台 Kafka 客户端

基于 **Go + MyGo Native UI**（`github.com/egoist/mygo` v1.0.0-beta.13）实现的轻量桌面端 Kafka 客户端，对标 Kafka Tool / Offset Explorer：原生 GPU 渲染、零 WebView 依赖、纯 Go 无 cgo，可构建 macOS / Windows / Linux 三端。

---

## 一、已实现功能

### 1. 连接管理（左侧栏）
- 侧栏为**紧凑两行连接项**：第一行是展开箭头、状态点、连接名称与主操作（未连接时显示「连接」，连接后收拢为 `⋯` 菜单：编辑 / 复制 / 删除）；第二行只保留一条状态/接入摘要（`直连 · PLAINTEXT` 或 `已连接 · N Broker / M Topic`，失败时显示原因）。`client.id`、发现方式与安全协议收进名称的 Tooltip，活跃连接在第二行内联「重连 / 断开」。展开后的子项统一为轻量行：集群概览、Topics（搜索框 + 刷新/新建图标按钮）、消费组（状态点 + 积压），不再堆叠说明文字。
- 新建 / 编辑 / 复制 / 删除连接；分组名、连接状态徽标、`client.id` 与接入类型徽标（直连 / `ZK <chroot>` / `PLAINTEXT` / `SASL_PLAINTEXT` / `SASL_SSL`）。
- **SASL 机制与 JAAS 配置**：支持 `PLAIN`、`SCRAM-SHA-256`、`SCRAM-SHA-512`；连接弹窗内可展开「JAAS 配置（jaas.conf）」，粘贴或从文件导入 `KafkaClient { ... };` 或裸 `sasl.jaas.config` 片段后点击「解析并填充」，自动识别 LoginModule、机制与 `username` / `password`（也支持 broker 风格的 `user_<name>="<pass>"`），并写入启用的 `sasl.jaas.config` 扩展属性；`sasl.jaas.config` 的值单独存放在 `0600` 权限的 `credentials.json`，不会以明文落入 `connections.json`，导出选择密码脱敏时也会清空。
- 一键 **测试连接**：分步展示「配置校验 → Broker 地址解析 / ZooKeeper 连通与 chroot 节点发现 → Kafka Broker 握手与元数据」，每步含耗时与可执行的错误提示（超时、连接拒绝、DNS、TLS、SASL、权限等）。
- 连接成功后自动加载 Brokers / Topics / 分区水位，并打开「集群概览」标签页；失败时状态栏与 Toast 给出原因。
- **重新连接 / 断开连接**：连接行提供「重连」「断开」；重连会重新读取最新持久化配置（含隔离存储的密码、显式 `client.id` 与 `ExtraProperties`），刷新 Brokers/Topics 与打开标签的水位，并通过 Toast 反馈；断开会清理该连接的运行时数据但保留配置。
- 编辑连接支持「保存并重连」；删除连接时同步清理持久化配置、隔离密码、连接状态与标签页，当前活跃连接被删除时安全重置工作区。
- 配置导入 / 导出：支持粘贴或选择 JSON 文件导入（ID 冲突自动分配新 ID，不覆盖已有连接），导出可选 **密码脱敏**，支持保存到文件或复制到剪贴板。

### 2. 接入方式
| 发现方式 | 参数 | 说明 |
| --- | --- | --- |
| Broker 直连 | `bootstrap.servers` | 逗号分隔的 `host:port`，支持 IPv6 `[::1]:9092` 与 `PLAINTEXT://` 前缀 |
| ZooKeeper 发现 | `zk_hosts` + `zk_chroot` + `zk_timeout_ms` | 读取 `<chroot>/brokers/ids/*` 的 `endpoints` / `host:port`，按安全协议匹配 listener 拼出 bootstrap 列表；`chroot` 自动规范化（`""`/`"/"`→根、`"kafka"`/`"/kafka/"`→`/kafka`、`/biz/kafka-cluster` 保持不变），弹窗实时预览规范化结果 |

| 安全协议 | 认证机制 | 额外配置 |
| --- | --- | --- |
| `PLAINTEXT` | 无 | — |
| `SASL_PLAINTEXT` | `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` | `sasl_username` / `sasl_password`，或 `sasl.jaas.config`（JAAS 配置） |
| `SASL_SSL` | `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` | `sasl_username` / `sasl_password`（或 JAAS）+ `tls_insecure_skip_verify` |

> JAAS 解析支持 `PlainLoginModule`（映射 `PLAIN`）与 `ScramLoginModule`（默认映射 `SCRAM-SHA-512`，可在「SASL 机制」中切换为 `SCRAM-SHA-256`）；`OAuthBearer` / Kerberos(GSSAPI) 登录模块会被明确拒绝并提示。表单显式填写的机制与凭据优先于 JAAS，未填写时由启用的 `sasl.jaas.config` 补全。

### 3. `client.id` 与灵活扩展属性（`ExtraProperties`）
- `client.id` 是连接配置的一级显式字段，默认强制写入客户端初始化参数；可开启「允许 ExtraProperties 中的 client.id 覆盖显式 ClientID」。
- 扩展属性为**有序键值对列表**：逐行启用/禁用开关、上移/下移、删除、备注；内置预设模板（低延迟调试、大消息拉取、超时与重试调优、client.id 规范模板、发送压缩与确认、JAAS 配置）；支持 **JSON 批量编辑**（`{"k":"v"}` 对象或 `ExtraPropItem` 数组）。
- **生效配置预览**：实时展示合并后的配置与来源（默认基线 → 扩展属性 → 表单字段 → 显式 client.id），密码自动脱敏，可复制 JSON；未映射到 franz-go 的扩展键会明确列出。

### 4. Broker、Topic 与分区水位
- 「集群概览」：
  - **集群健康**：健康状态徽标（健康 / 警告 / 严重）与 0–100 健康评分；Broker 在线/期望数、Controller 状态、Topic 数（含内部 Topic）、分区数与有 Leader 分区、**副本不足（ISR < Replicas）**、**离线分区（无 Leader）**、离线副本、离线 Broker（ZooKeeper 发现时对比登记 Broker）；按严重程度列出问题明细（无 Leader 分区、ISR 不足样本、Broker 离线、Controller 不可用、磁盘使用率偏高、CPU/内存/IO 压力等）。
  - **资源监控**：CPU 使用率（集群平均、核数、Load1）、内存已用/总量与使用率、磁盘 IO 读写速率与利用率、磁盘容量使用率、网络收发速率；URL 支持 `{host}` / `{broker}` 占位符按 Broker 逐个抓取并展示逐 Broker 资源表。指标来自可选 Prometheus 文本格式指标源（JMX Exporter、node_exporter 等），未配置时给出引导与「配置指标源」入口；抓取失败、部分 Broker 失败均优雅降级提示。
  - **磁盘与日志目录**：通过 `DescribeLogDirs` 获取每个 Broker 的日志目录、日志大小、分区数、卷容量 / 可用空间 / 使用率（Kafka 3.3+ 返回卷容量，旧版本或远程存储显示容量未知），每 Broker 一条使用率进度条与目录明细表；支持 cordoned 目录标记。
  - Broker 列表（Node ID、Host、Port、Rack、Controller、来源 Bootstrap/ZooKeeper、chroot/Listener）、连接信息摘要、生效配置预览。
- Topic 列表：搜索过滤、分区数、消息总数；刷新水位。
- 创建 Topic（名称 / 分区数 / 副本因子，校验错误提示）；删除 Topic（二次确认）。
- 左侧按连接组织为**树形结构**：每个连接下可展开「集群概览 / Topics / 消费组」，点击 Topic 或消费组直接在右侧打开对应详情；右侧仅保留**集群概览、Topic 详情、消费组详情**三个标签，重复打开同类对象会替换当前详情而不是无限追加。
- Topic 视图四个子标签：**分区 / 配置 / 浏览消息 / 发送消息**。
  - 分区页：Partition、Leader、Replicas、ISR、**ISR 健康状态**（健康 / 无 Leader / 离线副本 / 副本不足）、Start/End Offset 与消息数。
  - Topic 头部显示分区数与精确消息总数（千分位格式，例如 `2 分区 · 1,234,567 条消息`），不再四舍五入或使用“约”。
  - 配置页：查询 Topic 配置项（当前值、来源 `Topic/Default/Static Broker`、类型、ReadOnly/敏感标记、默认值 synonyms），支持按名称/值/来源搜索、行内编辑、**恢复默认（移除 Topic 级覆盖）**；保存前弹出变更对比（旧值 → 新值 / 移除覆盖），确认后通过增量 AlterConfigs 提交并自动刷新。

### 5. 消息浏览、解码与发送
- 只读预览：**直接分区分配、不加入消费组、不提交任何 Offset**。
- 支持选择分区（全部分区或指定分区）与起始位置：`Latest`（所选分区范围内最新 N 条）、`Earliest`、指定 `Offset`、指定 `Timestamp`（毫秒时间戳或 `2026-01-02 15:04:05` / RFC3339）；单次条数可到 **100000**（较大批次会占用更多内存并延长拉取时间）。
- **实时消费**：点击“实时消费”，从各分区**当前位点（Log End Offset）**开始持续接收新消息（不回退历史、不加入消费组、不提交 Offset），消息实时追加到列表；再次点击“停止”结束。实时消费期间过滤照常生效。
- **过滤模式**：`关键字`（大小写不敏感子串）/ `正则`（Go 正则，如 `orderId.*1`、`abc-\d+`）两种，按 Key / Value / Headers 内容实时过滤，显示匹配数/总数；正则语法错误会给出友好提示；导出 JSON/CSV 时同步导出当前过滤结果。
- 分区水位表（Partition / Leader / Replicas / ISR / Start / End / 消息数）。
- 消息表格：Partition、Offset、Timestamp、Key、Value 摘要、大小；点击行查看详情。
- 详情检查器：可**整体显示 / 隐藏**（隐藏后消息表格铺满，显示更多消息）；内部为 `Key / Headers / Message` **分栏切换**，仅 Message 栏提供 `Text / JSON / Hex / Base64 / XML` 解码，Key/Headers 固定文本展示；区块标题显示大小与解码方式；非 UTF-8 二进制自动回退为十六进制预览并提示；支持复制当前栏内容。
- 导出当前结果：JSON（含 Base64 原始值与解码值）或 CSV；存在过滤条件时按钮切换为「导出过滤 JSON / 导出过滤 CSV」，仅导出当前匹配结果（文件名带 `filtered-messages`）。
- 发送消息：目标分区（自动或指定）、Key/Value（Text / Hex / Base64 编码）、多组 Headers、单条或批量 1–1000 条（`{i}` 占位符替换为序号）；返回写入的 Partition 与 Offset。

### 6. 消费组与 Offset
- 消费组列表：Group、State、成员数、总 Lag、Topics、Coordinator，支持按 **Group ID 与 State 组合过滤**及刷新。
- 详情：成员（Client ID、Host、分配分区）、分区积压表（Current Offset、Log End Offset、Lag、消费成员）。
- **分区积压导出**：积压表支持导出 JSON / CSV，包含消费组、State、导出时间（`exported_at` / `exported_at_ms`）、总积压 / 已提交 / Log End 合计，以及逐分区的 Current / Log Start / Log End / Lag / 消费成员；可用于外部脚本估算何时消费完成（按导出时间与 Lag 计算追赶速度）。
- **修改 Offset**：按 Topic（可选分区列表）修改为 Earliest / Latest / 指定 Offset / 指定 Timestamp，或选择「逐分区指定 Offset」为每个分区填写不同目标值（支持「全部设为 Log End」「全部设为 Current」快捷填充，留空或保持当前值表示不修改该分区）；提交前弹出高风险确认，明确展示**修改方式、受影响分区列表**，以及每个分区的 Current Offset / Log End Offset / Lag / 目标位点（超过 Log End 会标注）；执行后展示成功/失败统计与逐分区 `旧值 → 新值` 结果。

### 7. 设置与在线更新
- 侧栏底部「设置」打开设置弹窗，支持：
  - **外观**：主题（跟随系统 / 浅色 / 深色），保存后立即生效并在下次启动时恢复；
  - **消息浏览默认值**：默认拉取条数（1–100000）、默认起始位置（Latest / Earliest）、默认过滤模式（关键字 / 正则）、默认解码方式（Text / JSON / Hex / Base64 / XML）、拉取后是否默认显示详情面板；仅影响之后新打开的 Topic 标签页；
  - **集群监控**：监控指标源 URL（可选，Prometheus 文本格式；含 `{host}` / `{broker}` 时按 Broker 逐个抓取，否则作为集群级端点），用于集群概览的 CPU / 内存 / 磁盘 IO / 网络指标；
  - **在线更新**：更新通道（稳定版 / 预发布版）、启动时自动检查更新（正式构建生效）、自定义更新源 URL、访问 Token；
  - **配置与数据**：展示配置目录路径并可一键打开。
- **在线更新**：点击「检查更新」后按语义化版本比较当前版本与最新发布版本，展示新版本号、发布日期与更新说明（Markdown 原文）：
  - 默认读取 GitHub Releases（`ahxwd/kafkaduo`），也可填写自定义 JSON 更新源（`{version, notes, page_url, assets:[{name,url}]}`、发布数组或 `{"releases":[...]}`）；私有仓库或自定义源可填写访问 Token（`Authorization: Bearer`）；
  - 支持预发布通道（稳定版跳过 prerelease / draft）；
  - 自动识别当前平台安装包（macOS `.dmg` 区分 arm64 / universal、Windows `.exe` / `.msi`、Linux `.deb` / `.AppImage` / `.tar.gz`），提供「打开发布页面」与「下载安装包」；
  - 若构建启用了 MyGo 签名自更新（`mygo.json` 的 `updates` 配置与签名私钥），优先使用 `mygo.Updater` 应用内下载、显示进度，安装完成后「立即重启」生效；
  - 发现新版本时顶栏显示「发现新版本 vX.Y.Z」入口，侧栏底部显示当前版本号。

---

## 二、快速开始

环境要求：Go ≥ 1.27.3（`go.mod` 声明，Go 1.26 会通过 `GOTOOLCHAIN=auto` 自动切换），macOS 15.3 已验证。

```bash
cd mygo-kafkatool

# 环境自检（本机 macOS 15.3 已通过）
go tool mygo doctor

# 直接运行
go run .

# 开发模式（文件变化自动重建重启）
go tool mygo dev

# 运行全部测试（单元测试 + kfake 协议集成测试 + 无窗口 UI 测试）
go test ./...

# UI 静态检查（信号读取、元素生命周期等）
go tool mygo vet .
```

首次启动会自动打开空工作区：点击左上「＋ 连接」填写配置 → 「测试连接」→「保存连接」→ 在左侧点击「连接」。

---

## 三、构建三端

```bash
# macOS .app + dmg（已验证）
go tool mygo build

# Windows exe + Linux 二进制 / deb / rpm / tar.gz（已验证交叉打包）
go tool mygo build -platform windows/amd64,linux/amd64 -skip-installer -skip-dmg

# 或使用脚本一次性构建三端
scripts/build-all.sh
```

产物位于 `build/<os>-<arch>/`：

| 平台 | 产物 |
| --- | --- |
| macOS | `build/darwin-universal/KafkaDuo.app`、`kafkaduo-0.1.1.dmg`（universal，约 38 MB / 11 MB）；另有 `build/darwin-arm64/KafkaDuo.app`、`kafkaduo-0.1.1-arm64.dmg`（约 18 MB / 5 MB） |
| Windows | `build/windows-amd64/KafkaDuo.exe`（约 20 MB） |
| Linux | `build/linux-amd64/kafkaduo`、`kafkaduo_0.1.1_amd64.deb`、`kafkaduo-0.1.1-1.x86_64.rpm`、`kafkaduo-0.1.1-linux-amd64.tar.gz`、`PKGBUILD`、`install.sh` |

> 说明：Windows / Linux 产物在本机（macOS 15.3）完成编译与打包，未在真实 Windows / Linux 桌面上做实机运行验证；macOS 已完成开发二进制与 `.app` 打包产物的启动截图验证。

### 自动构建与 Release

仓库包含 `.github/workflows/build-release.yml`：推送 `v*` 标签时，GitHub Actions 会并行构建 macOS / Windows / Linux 三端产物，上传为 Actions artifacts，并自动创建 GitHub Release、附带版本说明（来自 `CHANGELOG.md`）与自动生成的 release notes。

发版步骤：

```bash
git tag v0.1.1
git push origin v0.1.1
```

然后打开仓库的 **Actions** 页面查看构建进度；完成后在 **Releases** 页面即可看到 `v0.1.1` 与可下载的安装包。

---

## 四、项目结构

```text
mygo-kafkatool/
├── .github/workflows/build-release.yml # tag 触发三端构建与 GitHub Release
├── main.go                 # 应用入口、窗口初始化（StateKey 记忆窗口位置）
├── mygo.json               # MyGo 应用配置（名称 / 标识 / 版本 / 输出目录）
├── update/                 # 在线更新检查：语义化版本比较、GitHub Release / 自定义源解析、平台安装包匹配
├── kafka/                  # 纯 Go 协议与领域层（不依赖 ui）
│   ├── config.go           # ClusterProfile、ZK chroot 规范化、属性合并与校验、预设、JSON 批量解析
│   ├── zk_resolver.go      # ZooKeeper host:port + chroot 发现、endpoint listener 匹配
│   ├── jaas.go             # JAAS 配置解析（jaas.conf / sasl.jaas.config）、SASL 机制常量与 EffectiveSASL 凭据解析
│   ├── client.go           # franz-go 客户端构建（PLAINTEXT / SASL_PLAINTEXT / SASL_SSL，PLAIN 与 SCRAM-SHA-256/512）、ExtraProperties 映射
│   ├── admin.go            # 分步连接测试、Broker/Topic/分区水位、创建/删除 Topic、错误友好化
│   ├── consumer.go         # 只读消息预览（Latest / Earliest / Offset / Timestamp）、实时 tail 与解码/十六进制预览
│   ├── producer.go         # 单条/批量发送、编码与 {i} 占位符
│   ├── groups.go           # 消费组列表、成员与 Lag、Offset 修改（含逐分区目标）
│   ├── health.go           # 集群健康采集（Metadata + DescribeLogDirs）、评分与问题诊断、磁盘汇总
│   ├── metrics.go          # Prometheus 文本格式指标解析、CPU/内存/磁盘 IO/网络速率与逐 Broker 抓取
│   ├── topic_configs.go    # Topic 配置查询（DescribeConfigs）与增量修改/恢复默认
│   ├── export.go           # 消息与消费组积压的 JSON / CSV 导出
│   └── *_test.go           # 单元测试 + 基于 kfake 的真实协议集成测试
├── storage/
│   └── store.go            # 跨平台配置目录、原子 JSON 读写、密码 / sasl.jaas.config / 更新 Token 隔离（credentials.json 0600）、偏好设置、导入导出
├── state/
│   ├── app_state.go        # MyGo Signals 应用模型、后台 Goroutine + 超时 + Post 回写、重连/断开、Topic 配置任务、偏好默认值
│   ├── update.go           # 更新状态信号、检查/安装更新（原生 Updater + GitHub/自定义源）、更新 Token 保存
│   └── topic_configs_test.go # 配置变更构建与连接状态清理测试
├── ui/                     # 原生 UI 视图（package uiapp，避免与 mygo/ui 重名）
│   ├── theme.go            # 样式 bundles 与小组件
│   ├── sidebar.go          # 紧凑侧栏连接树（两行连接项 + 集群概览/Topics/消费组）、创建/删除/导入/导出弹窗
│   ├── conn_modal.go       # 连接配置弹窗（发现方式、ClientID、认证、扩展属性编辑器、生效配置预览、测试连接、保存并重连）
│   ├── topic_view.go       # 分区/配置/浏览消息/发送消息四子标签、ISR 健康、配置搜索编辑与变更确认、实时消费、过滤模式与详情分栏
│   ├── groups_view.go      # 消费组列表/详情/成员/积压导出与 Offset 修改（批量 + 逐分区）
│   ├── brokers_view.go     # 集群概览（健康评分、资源监控、磁盘日志目录、Brokers、连接信息、生效配置）
│   ├── workspace.go        # 整体布局（可拖拽侧栏 Split）、标签栏、状态栏、空状态、新版本提示与启动检查
│   ├── settings_modal.go   # 设置弹窗（外观 / 消息浏览默认值 / 集群监控 / 在线更新 / 配置目录）
│   ├── ui_test.go          # 基于 ui.NewTester 的无窗口交互测试
│   └── e2e_test.go         # kfake + ui.NewTester 端到端测试（连接/配置/重连/断开）
├── resources/icon.png
├── scripts/build-all.sh
└── .agents/skills/mygo-skills/   # MyGo 官方 agent 指引
```

---

## 五、数据与安全

- 配置目录：`os.UserConfigDir()/KafkaDuo`（macOS `~/Library/Application Support/KafkaDuo`，Linux `~/.config/KafkaDuo`，Windows `%AppData%\KafkaDuo`）；可用环境变量 `KAFKADUO_HOME` 覆盖（便于便携使用与测试）。
- 文件：
  - `connections.json`：连接配置，**不含密码**；
  - `credentials.json`：按连接 ID 隔离保存 SASL 密码与 `sasl.jaas.config`，并保存可选更新访问 Token（`update_token`），权限 `0600`；
  - `preferences.json`：当前连接、侧栏宽度、主题、最近 Topic、消息浏览默认值、监控指标源（`metrics_url`）、更新通道 / 更新源 / 自动检查开关等。
- 所有写入采用 **临时文件 + `Sync` + 原子重命名 + 目录 `Sync`**。
- 生效配置预览、复制 JSON、导出（默认脱敏）均不会泄露明文密码；仅在显式关闭「导出时脱敏密码」时才会写出密码。

---

## 六、验证情况

- `go test ./...` 全部通过（含 `-race`）。
- `go tool mygo vet .` 无告警。
- `kafka/` 集成测试基于 `kfake` 内存 Broker 验证：PLAINTEXT、SASL_PLAINTEXT / SASL_SSL（PLAIN、SCRAM-SHA-256、SCRAM-SHA-512，含自签名 TLS 与跳过校验）、JAAS 解析与凭据回退、Topic 创建/删除、单条/批量/指定分区发送、Latest/Earliest/Offset/Timestamp 拉取、JSON/CSV 导出、消费组列表/详情/四种 Offset 重置与**逐分区精确修改**、消费组积压 JSON/CSV 导出，以及 Topic 配置查询、设置自定义覆盖、恢复默认与批量修改；健康测试覆盖 `CollectHealth`（kfake Metadata + DescribeLogDirs）、健康评分/问题诊断、Prometheus 指标解析（gauge 与 counter 速率、首次采样提示、逐 Broker 模板、部分失败与错误）。
- `ui/` 测试基于 `ui.NewTester` 验证：空状态、新建连接并保存（落盘校验）、ZooKeeper chroot 规范化预览与预设插入、SASL_SSL 字段联动、SASL 机制选择与 JAAS 解析填充/落盘隔离、表单校验、Topic 分区健康、精确消息数与过滤导出按钮、配置搜索/编辑/变更对比、消息浏览与 Hex 解码、发送面板、消费组列表、**逐分区修改 Offset（快捷填充、独立目标输入、确认弹窗）**、集群概览健康/资源/磁盘卡片与未配置指标源引导、设置保存与默认值/指标源持久化生效、在线更新检查（本地 HTTP 更新源）、连接测试失败分步展示；并断言无 untracked 读取、无绑定内写信号、无静态 Effect。
- `update/` 测试覆盖语义化版本比较、GitHub Release 与自定义更新源解析、Token 透传与错误提示、稳定 / 预发布通道、各平台安装包匹配。
- 端到端测试验证：连接（含自动采集集群健康与磁盘信息）→ Topic 配置加载与保存 → 重连/断开（清理健康快照）/再连接 → 消息发送与拉取 → 消费组展示。
- macOS 15.3：`go run .` 与 `go tool mygo build` 产出的 `KafkaDuo.app` 均启动并截图确认窗口渲染正常。

### 已知限制 / 后续可扩展
- ZooKeeper 发现路径：节点解析、listener 选择、chroot 规范化、不可达/超时错误路径已有测试；**尚未在真实 ZooKeeper 集群上联调**（本机无 ZK/Kafka 服务，且未使用 Docker）。
- `ExtraProperties` 中仅部分键有 franz-go 直接映射（`request.timeout.ms`、`metadata.max.age.ms`、`fetch.*`、`socket.timeout.ms`、`retry.backoff.ms`/`reconnect.backoff.ms`、`message.max.bytes`/`batch.size`/`max.request.size`、`compression.type`、`acks`、`linger.ms`、`delivery.timeout.ms`）；其余键保留在配置与预览中并标注「未映射」。
- 在线更新：默认从 GitHub Releases 读取版本信息；当前仓库若为私有仓库，需要在「设置 → 在线更新」填写访问 Token 或配置自定义更新源。真正的应用内自动替换需要 `mygo.json` 配置 `updates`（公钥 + 发布源）并在 CI 中提供签名私钥（`MYGO_UPDATER_PRIVATE_KEY`），否则会以打开发布页面 / 下载安装包的方式更新。
- 集群主机级 CPU / 内存 / 磁盘 IO 指标来自外部 Prometheus 指标源（Kafka 协议本身不提供）；未配置指标源时仅展示协议可获取的健康与磁盘指标。指标源需要从运行 KafkaDuo 的机器可访问；`{host}` 占位符使用 Broker 元数据中的主机名。
- 后续按计划扩展：`mTLS`、`SSH 隧道`、`OAuthBearer` / Kerberos JAAS、消费组实时刷新、更多 ExtraProperties 映射。
