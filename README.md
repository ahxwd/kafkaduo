# KafkaDuo — MyGo Native UI 跨平台 Kafka 客户端

基于 **Go + MyGo Native UI**（`github.com/egoist/mygo` v1.0.0-beta.13）实现的轻量桌面端 Kafka 客户端，对标 Kafka Tool / Offset Explorer：原生 GPU 渲染、零 WebView 依赖、纯 Go 无 cgo，可构建 macOS / Windows / Linux 三端。

---

## 一、已实现功能

### 1. 连接管理（左侧栏）
- 新建 / 编辑 / 复制 / 删除连接；分组名、连接状态徽标、`client.id` 与接入类型徽标（直连 / `ZK <chroot>` / `PLAINTEXT` / `SASL_PLAINTEXT` / `SASL_SSL`）。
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
| `SASL_PLAINTEXT` | `PLAIN` | `sasl_username` / `sasl_password` |
| `SASL_SSL` | `PLAIN` | `sasl_username` / `sasl_password` + `tls_insecure_skip_verify` |

### 3. `client.id` 与灵活扩展属性（`ExtraProperties`）
- `client.id` 是连接配置的一级显式字段，默认强制写入客户端初始化参数；可开启「允许 ExtraProperties 中的 client.id 覆盖显式 ClientID」。
- 扩展属性为**有序键值对列表**：逐行启用/禁用开关、上移/下移、删除、备注；内置预设模板（低延迟调试、大消息拉取、超时与重试调优、client.id 规范模板、发送压缩与确认）；支持 **JSON 批量编辑**（`{"k":"v"}` 对象或 `ExtraPropItem` 数组）。
- **生效配置预览**：实时展示合并后的配置与来源（默认基线 → 扩展属性 → 表单字段 → 显式 client.id），密码自动脱敏，可复制 JSON；未映射到 franz-go 的扩展键会明确列出。

### 4. Broker、Topic 与分区水位
- 「集群概览」：Broker 列表（Node ID、Host、Port、Rack、Controller、来源 Bootstrap/ZooKeeper、chroot/Listener）、连接信息摘要、生效配置预览。
- Topic 列表：搜索过滤、分区数、估算消息总量；刷新水位。
- 创建 Topic（名称 / 分区数 / 副本因子，校验错误提示）；删除 Topic（二次确认）。
- 左侧按连接组织为**树形结构**：每个连接下可展开「集群概览 / Topics / 消费组」，点击 Topic 或消费组直接在右侧打开对应详情；右侧仅保留**集群概览、Topic 详情、消费组详情**三个标签，重复打开同类对象会替换当前详情而不是无限追加。
- Topic 视图四个子标签：**分区 / 配置 / 浏览消息 / 发送消息**。
  - 分区页：Partition、Leader、Replicas、ISR、**ISR 健康状态**（健康 / 无 Leader / 离线副本 / 副本不足）、Start/End Offset 与估算消息数。
  - 配置页：查询 Topic 配置项（当前值、来源 `Topic/Default/Static Broker`、类型、ReadOnly/敏感标记、默认值 synonyms），支持按名称/值/来源搜索、行内编辑、**恢复默认（移除 Topic 级覆盖）**；保存前弹出变更对比（旧值 → 新值 / 移除覆盖），确认后通过增量 AlterConfigs 提交并自动刷新。

### 5. 消息浏览、解码与发送
- 只读预览：**直接分区分配、不加入消费组、不提交任何 Offset**。
- 支持选择分区（全部分区或指定分区）与起始位置：`Latest`（所选分区范围内最新 N 条）、`Earliest`、指定 `Offset`、指定 `Timestamp`（毫秒时间戳或 `2026-01-02 15:04:05` / RFC3339）；单次条数可到 **100000**（较大批次会占用更多内存并延长拉取时间）。
- **消息关键字过滤**：按 Key / Value / Headers 内容实时过滤已拉取消息，显示匹配数/总数；导出 JSON/CSV 时同步导出当前过滤结果。
- 分区水位表（Partition / Leader / Replicas / ISR / Start / End / 消息数）。
- 消息表格：Partition、Offset、Timestamp、Key、Value 摘要、大小；点击行查看详情。
- 详情检查器：`Text / JSON / Hex / Base64` 切换；Key、Headers、Value 分成三个独立带边框的区块，各自可**展开 / 收起**（也有“展开全部 / 收起全部”），区块标题显示大小、解码方式与 Header 数量；非 UTF-8 二进制自动回退为十六进制预览并提示；支持复制 Value。
- 导出当前结果：JSON（含 Base64 原始值与解码值）或 CSV。
- 发送消息：目标分区（自动或指定）、Key/Value（Text / Hex / Base64 编码）、多组 Headers、单条或批量 1–1000 条（`{i}` 占位符替换为序号）；返回写入的 Partition 与 Offset。

### 6. 消费组与 Offset
- 消费组列表：Group、State、成员数、总 Lag、Topics、Coordinator，支持按 **Group ID 与 State 组合过滤**及刷新。
- 详情：成员（Client ID、Host、分配分区）、分区积压表（Current Offset、Log End Offset、Lag、消费成员）。
- **重置 Offset**：按 Topic（可选分区列表）重置为 Earliest / Latest / 指定 Offset / 指定 Timestamp；提交前弹出高风险确认，明确展示**重置模式、受影响分区列表**，以及每个分区的 Current Offset / Log End Offset / Lag / 目标位点；执行后展示成功/失败统计与逐分区 `旧值 → 新值` 结果。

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
| macOS | `build/darwin-universal/KafkaDuo.app`、`kafkaduo-0.1.0.dmg`（universal，约 38 MB / 11 MB）；另有 `build/darwin-arm64/KafkaDuo.app`、`kafkaduo-0.1.0-arm64.dmg`（约 18 MB / 5 MB） |
| Windows | `build/windows-amd64/KafkaDuo.exe`（约 20 MB） |
| Linux | `build/linux-amd64/kafkaduo`、`kafkaduo_0.1.0_amd64.deb`、`kafkaduo-0.1.0-1.x86_64.rpm`、`kafkaduo-0.1.0-linux-amd64.tar.gz`、`PKGBUILD`、`install.sh` |

> 说明：Windows / Linux 产物在本机（macOS 15.3）完成编译与打包，未在真实 Windows / Linux 桌面上做实机运行验证；macOS 已完成开发二进制与 `.app` 打包产物的启动截图验证。

### 自动构建与 Release

仓库包含 `.github/workflows/build-release.yml`：推送 `v*` 标签时，GitHub Actions 会并行构建 macOS / Windows / Linux 三端产物，上传为 Actions artifacts，并自动创建 GitHub Release、附带版本说明（来自 `CHANGELOG.md`）与自动生成的 release notes。

发版步骤：

```bash
git tag v0.1.0
git push origin v0.1.0
```

然后打开仓库的 **Actions** 页面查看构建进度；完成后在 **Releases** 页面即可看到 `v0.1.0` 与可下载的安装包。

---

## 四、项目结构

```text
mygo-kafkatool/
├── .github/workflows/build-release.yml # tag 触发三端构建与 GitHub Release
├── main.go                 # 应用入口、窗口初始化（StateKey 记忆窗口位置）
├── mygo.json               # MyGo 应用配置（名称 / 标识 / 版本 / 输出目录）
├── kafka/                  # 纯 Go 协议与领域层（不依赖 ui）
│   ├── config.go           # ClusterProfile、ZK chroot 规范化、属性合并与校验、预设、JSON 批量解析
│   ├── zk_resolver.go      # ZooKeeper host:port + chroot 发现、endpoint listener 匹配
│   ├── client.go           # franz-go 客户端构建（PLAINTEXT / SASL_PLAINTEXT(PLAIN) / SASL_SSL(PLAIN)）、ExtraProperties 映射
│   ├── admin.go            # 分步连接测试、Broker/Topic/分区水位、创建/删除 Topic、错误友好化
│   ├── consumer.go         # 只读消息预览（Latest / Earliest / Offset / Timestamp）与解码/十六进制预览
│   ├── producer.go         # 单条/批量发送、编码与 {i} 占位符
│   ├── groups.go           # 消费组列表、成员与 Lag、Offset 重置
│   ├── topic_configs.go    # Topic 配置查询（DescribeConfigs）与增量修改/恢复默认
│   ├── export.go           # JSON / CSV 导出
│   └── *_test.go           # 单元测试 + 基于 kfake 的真实协议集成测试
├── storage/
│   └── store.go            # 跨平台配置目录、原子 JSON 读写、密码隔离（credentials.json 0600）、导入导出
├── state/
│   ├── app_state.go        # MyGo Signals 应用模型、后台 Goroutine + 超时 + Post 回写、重连/断开、Topic 配置任务
│   └── topic_configs_test.go # 配置变更构建与连接状态清理测试
├── ui/                     # 原生 UI 视图（package uiapp，避免与 mygo/ui 重名）
│   ├── theme.go            # 样式 bundles 与小组件
│   ├── sidebar.go          # 左侧连接树（集群概览/Topics/消费组）、创建/删除/导入/导出弹窗
│   ├── conn_modal.go       # 连接配置弹窗（发现方式、ClientID、认证、扩展属性编辑器、生效配置预览、测试连接、保存并重连）
│   ├── topic_view.go       # 分区/配置/浏览消息/发送消息四子标签、ISR 健康、配置搜索编辑与变更确认、消息工具栏与详情检查器
│   ├── groups_view.go      # 消费组列表/详情/成员/积压与 Offset 重置
│   ├── brokers_view.go     # 集群概览
│   ├── workspace.go        # 整体布局（可拖拽侧栏 Split）、标签栏、状态栏、空状态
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
  - `credentials.json`：按连接 ID 隔离保存密码，权限 `0600`；
  - `preferences.json`：当前连接、侧栏宽度、主题、最近 Topic 等。
- 所有写入采用 **临时文件 + `Sync` + 原子重命名 + 目录 `Sync`**。
- 生效配置预览、复制 JSON、导出（默认脱敏）均不会泄露明文密码；仅在显式关闭「导出时脱敏密码」时才会写出密码。

---

## 六、验证情况

- `go test ./...` 全部通过（含 `-race`）。
- `go tool mygo vet .` 无告警。
- `kafka/` 集成测试基于 `kfake` 内存 Broker 验证：PLAINTEXT、SASL_PLAINTEXT (PLAIN)、SASL_SSL (PLAIN，含自签名 TLS 与跳过校验)、Topic 创建/删除、单条/批量/指定分区发送、Latest/Earliest/Offset/Timestamp 拉取、JSON/CSV 导出、消费组列表/详情/四种 Offset 重置，以及 Topic 配置查询、设置自定义覆盖、恢复默认与批量修改。
- `ui/` 测试基于 `ui.NewTester` 验证：空状态、新建连接并保存（落盘校验）、ZooKeeper chroot 规范化预览与预设插入、SASL_SSL 字段联动、表单校验、Topic 分区健康、配置搜索/编辑/变更对比、消息浏览与 Hex 解码、发送面板、消费组列表、连接测试失败分步展示；并断言无 untracked 读取、无绑定内写信号、无静态 Effect。
- 端到端测试验证：连接 → Topic 配置加载与保存 → 重连/断开/再连接 → 消息发送与拉取 → 消费组展示。
- macOS 15.3：`go run .` 与 `go tool mygo build` 产出的 `KafkaDuo.app` 均启动并截图确认窗口渲染正常。

### 已知限制 / 后续可扩展
- ZooKeeper 发现路径：节点解析、listener 选择、chroot 规范化、不可达/超时错误路径已有测试；**尚未在真实 ZooKeeper 集群上联调**（本机无 ZK/Kafka 服务，且未使用 Docker）。
- `ExtraProperties` 中仅部分键有 franz-go 直接映射（`request.timeout.ms`、`metadata.max.age.ms`、`fetch.*`、`socket.timeout.ms`、`retry.backoff.ms`/`reconnect.backoff.ms`、`message.max.bytes`/`batch.size`/`max.request.size`、`compression.type`、`acks`、`linger.ms`、`delivery.timeout.ms`）；其余键保留在配置与预览中并标注「未映射」。
- 后续按计划扩展：`SCRAM`、`mTLS`、`SSH 隧道`、消费组实时刷新、更多 ExtraProperties 映射。
