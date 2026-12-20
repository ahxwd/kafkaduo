# KafkaDuo 修改报告（2026-12-18）

- 基线提交：`c4faa53 fix: 兼容旧版 Kafka 并隔离多连接运行时`
- 构建版本：`0.1.2`（GUI 子系统，`go tool mygo build`）

本次提交汇总了侧边栏与标题栏重构、设置中心重做、界面显示与布局能力、消息文本选中复制、实时消费卡死修复、消费组 Lag 修复、Kafka 旧版本兼容增强，以及 `mygo` 升级与无终端窗口构建等工作。

## 一、修复类改动

### 1. 实时消费卡死与结果区不刷新

**问题现象**
- Topic「浏览消息 → 实时消费」在高吞吐场景下，累计接收约 2000 余条后界面卡死；
- 下方消息列表不随实时数据刷新，看起来没有收到消息。

**根因**
- 后台每 `Poll` 一批就投递一次 UI 回调，没有合并限流，高吞吐时 UI 主线程被回调淹没；
- 消息列表没有上限，且每次追加快照都完整复制旧切片，呈 O(n²) 增长，列表、过滤与 GC 开销持续放大；
- 实时消息追加在列表底部视口之外，表格停留在顶部，因此看不到新消息；
- 原“已接收”计数使用列表长度，会把历史快照数据混入统计。

**修复**
- 后台抓取与界面刷新解耦：独立拉取协程只负责取数，Tail 循环按约 80ms 合并待展示记录后统一投递一次 UI 更新，待展示缓冲区同样按窗口上限裁剪；
- 实时消费复用左侧「条数」作为保留窗口（默认 100，范围 1–100000，空值使用默认值，非法值直接提示），只保留最新 N 条；裁剪时复制到新切片释放旧数组；启动实时消费时清空旧快照，运行中修改条数需停止后重新启动生效；
- 列表启用 `FollowEnd()`：实时消费时自动跟随最新消息；向上滚动自动暂停跟随，滚回底部恢复；过滤条件持续生效；
- 新增累计接收计数 `TailReceived`，状态栏分别展示“已接收 X 条”和“保留最近 N 条”，停止后显示“实时消费已停止，共接收 X 条 · 保留最近 N 条”。
- 涉及文件：`kafka/consumer.go`、`state/app_state.go`、`ui/topic_view.go`、`i18n/catalog.go`；新增 `state/tail_test.go`、`ui/tail_limit_test.go`。

### 2. 消费组 Log End Offset 为 0（Kafka 0.10.x）

- `kadm.Lag` 在旧版 Broker 上调用 `ListOffsets` v0 时，`End.Offset` 解析为 `-1`，界面显示 Log End 0 / Lag 0，不满足 `current offset + lag = log end offset`。
- 新增 `repairGroupLagOffsets`：检测到未设置的结束位点后，通过兼容的 `listOffsetsCompat` 重新拉取 start/end offset，并按 kadm 相同规则重算每分区与消费组总 Lag（已提交分区取 `end - commit`，未提交分区取 `end - start`）。
- 涉及文件：`kafka/offsets.go`、`kafka/groups.go`、`kafka/offsets_test.go`。

### 3. 启动弹出终端与首帧绘制警告

- **终端窗口**：此前临时试用包由 `go build` 直接生成，属于 Console 子系统可执行文件，双击会附带终端窗口。现统一使用 `go tool mygo build` 构建，产物为 Windows GUI 子系统（PE subsystem = 2），不再弹出终端。
- **`mygo: native UI shows nothing: SetDIBitsToDevice drew no lines of a 1366x873 frame`**：这是 `mygo v1.0.0-beta.13` 在 Windows GDI 渲染路径的缺陷——首帧像素切片跨 Go 堆 4MB 分段时，`SetDIBitsToDevice` 会静默返回 0 行。已将 `github.com/egoist/mygo` 升级至 `v1.0.0-beta.14`（上游 #3746 修复：绘制失败时改用 DIB section 重试），该警告不再出现。
- 涉及文件：`go.mod`、`go.sum`。

### 4. 文本不能部分选中复制

- 消息详情正文、Topic 名称、消费组 ID、连接名称、配置值、错误与提示文本等启用 `Selectable()`，支持鼠标拖选部分文字后复制；
- 消息列表、分区列表、消费组成员、分区积压、Broker 列表、ksqlDB 结果表等表格启用 `Rows.Selectable()`；
- 涉及文件：`ui/theme.go`、`ui/topic_view.go`、`ui/groups_view.go`、`ui/ksqldb_view.go`、`ui/brokers_view.go` 等；新增 `ui/selection_test.go`。

## 二、界面与交互改动

### 1. 窗口标题栏

- 隐藏系统标题栏，改为应用自绘标题栏（保留原生最小化 / 最大化 / 关闭按钮与拖拽行为）；
- 去除 `KafkaDuo` 品牌文字；
- 最左侧仅保留两个图标按钮：**设置**（齿轮）和**侧边栏收起 / 展开**（设置位于侧边栏按钮左侧）；侧边栏停靠在右侧时，侧边栏图标自动水平翻转；
- 涉及文件：`main.go`、`ui/workspace.go`、`ui/icons.go`、`ui/theme.go`。

### 2. 侧边栏紧凑树形结构

- 顶部移除「连接管理」标题与文字按钮，改为搜索框 +「＋」新建连接图标按钮；
- 第二行显示连接统计 +「全部展开 / 全部收起」，调试模式下在该行显示「调试中」标记；
- 连接行由两行卡片压缩为单行紧凑树节点：展开箭头、状态点、连接名称；行内显示「连接 / 重连 / 断开」小按钮与 `⋯` 更多菜单；发现方式、安全协议、`client.id` 收进悬浮提示；
- 移除第二行摘要、未配置 ksqlDB 时的占位节点等冗余文字；
- 移除侧边栏底部栏：**版本号**与**备份 / 恢复**入口迁入设置弹窗；侧边栏不再显示版本、备份、恢复按钮。
- 涉及文件：`ui/sidebar.go`。

### 3. 设置中心重做

- 左侧分类导航（外观 / 消息浏览 / 侧边栏与操作 / 集群监控 / 备份与恢复 / 在线更新 / 调试与日志），右侧按卡片分组，所有设置子项改为**从上到下、左对齐纵向排列**（不再居中）；
- 新增与调整的设置项：
  - **外观**：主题、界面语言；
  - **显示与布局**：字体大小（90%–130%）、界面缩放（80%–150%）、窗口透明度（100%–75%）、侧边栏位置（左侧 / 右侧）；
  - **消息浏览**：默认拉取条数、默认起始位置、默认过滤模式、默认解码方式、消息时间显示（本地 / UTC / 原始毫秒）、默认显示详情；
  - **侧边栏与操作**：隐藏内部 Topic、创建 Topic 默认分区数 / 副本因子、启动时自动连接上次活跃连接；
  - **集群监控**：监控指标源 URL（支持 `{host}` / `{broker}` 占位符）、Lag 高亮阈值；
  - **备份与恢复**：自动备份间隔、保留份数、启用自动备份、备份加密密钥、备份目录、立即备份、备份…（最近备份 / 另存为 JSON…）、恢复…、打开备份目录；
  - **在线更新**：当前版本号、更新通道、自定义更新源、访问 Token、自动检查更新；
  - **调试与日志**：调试模式、日志预览 / 复制 / 导出 / 清空 / 打开目录、配置目录说明。
- 新增显示设置的即时生效与持久化：字体大小通过全局 `fs()` 缩放所有显式字号并重建共享样式；界面缩放使用 `Context.SetZoom`；窗口透明度写入 `WindowOptions.Opacity` / `SetOpacity`；侧边栏位置在 `ui.Split` 左右布局间切换，并持久化到 `preferences.json`；
- 侧边栏/标题栏中的版本显示与备份/恢复入口改由设置弹窗统一承载：版本显示在设置顶部、导航底部及在线更新卡片；备份/恢复弹窗信号提升到 Root 层，避免侧边栏收起或设置重建时丢失；
- 补齐本轮新增文案的中英文翻译，已无缺失 key；空状态与未连接提示中的“左侧”改为“侧边栏”以适配右侧布局；
- 涉及文件：`ui/settings_modal.go`、`ui/fontscale.go`、`ui/theme.go`、`ui/workspace.go`、`storage/store.go`、`ui/backup_dialogs.go`、`i18n/catalog.go` 等。

### 4. 偏好模型扩展

`storage.Preferences` 新增并持久化：

| 字段 | 说明 | 默认值 / 范围 |
| --- | --- | --- |
| `sidebar_position` | 侧边栏位置 | `left` / `right` |
| `font_scale` | 字体缩放 | `1.0`（0.8–1.4） |
| `zoom` | 界面缩放 | `1.0`（0.7–1.6） |
| `window_opacity` | 窗口透明度 | `1.0`（0.5–1.0） |
| `message_time_mode` | 消息时间显示 | `local` / `utc` / `raw` |
| `hide_internal_topics` | 隐藏内部 Topic | 默认关闭 |
| `default_topic_partitions` | 默认分区数 | `3`（1–4096） |
| `default_topic_replicas` | 默认副本因子 | `1`（1–64） |
| `lag_warn_threshold` | Lag 高亮阈值 | `1` |

同时提供 `Effective*` 归一化方法，越界值自动回退或钳制。

## 三、测试与文档

### 新增测试
- `state/tail_test.go`：实时消费窗口裁剪不别名旧数组、消息 key 存在性；
- `ui/tail_limit_test.go`：121 条消息、条数=50 时只保留最近 50 条，累计接收 121，最新行自动可见，停止后统计正确；
- `ui/display_prefs_test.go`：标题栏仅图标按钮且位于最左、无品牌文字；字体大小 / 缩放 / 透明度 / 右侧侧边栏保存并生效；侧边栏底部迁移到设置验证；
- `storage/prefs_test.go`：显示偏好默认值、范围钳制与持久化；
- `ui/selection_test.go`：文本选中与可复制行为；
- `ui/settings_new_test.go`、`i18n_dialog_test.go` 等补充/调整新设置项断言；
- `kafka/offsets_test.go` 新增 Lag 修复测试。

### 测试结果
- `go test ./kafka/ ./ui/ ./i18n/`：通过；
- `go test ./state/`：仅 `TestDebugLogWritesFileAndPersists` 因 Windows 临时目录文件句柄未释放清理失败（既有平台环境问题，与本次改动无关）；
- `go test ./storage/`：仅原有 `0600` 权限断言在 Windows 返回 `0666` 失败（既有平台差异）；
- `go vet ./ui/ ./i18n/`、`go build ./...`：通过；
- `go tool mygo build`：构建成功，`build/windows-amd64/KafkaDuo.exe` PE subsystem = 2（GUI，无终端）。

### 文档
- 更新 `README.md`、`docs/guide.md` 中标题栏、侧边栏紧凑树、显示与布局设置、备份恢复入口及实时消费行为说明；
- 更新 `CHANGELOG.md` 未发布条目；
- 本报告：`docs/change-report-2026-12-18.md`。

## 四、构建产物与注意事项

- `build/windows-amd64/KafkaDuo.exe`：正式 GUI 可执行文件；
- `build/windows-amd64/kafkaduo-setup-0.1.2-amd64.exe`：安装包；
- 旧的控制台试用包 `build/KafkaDuo-new.exe` 已被 GUI 构建取代，如仍在运行请先关闭，再启动新程序。

## 五、已知事项

- 实时消费运行期间修改左侧「条数」不会影响当前会话，需停止后重新启动生效（与普通拉取共用同一输入，避免运行中突然截断/扩容造成视图跳变）；
- 实时消费保留窗口上限与拉取条数相同（1–100000），设置过大时仍会增加过滤与渲染成本，建议实时观察保持默认 100 条。
