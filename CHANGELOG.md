# KafkaDuo 更新日志

## v0.1.0

首个可用版本，基于 Go + MyGo Native UI v1.0.0-beta.13，原生 GPU 渲染、零 WebView，支持 macOS / Windows / Linux。

### 连接与接入
- Broker 直连与 ZooKeeper `host:port + chroot` 发现，chroot 自动规范化并按安全协议匹配 listener。
- `PLAINTEXT`、`SASL_PLAINTEXT (PLAIN)`、`SASL_SSL (PLAIN)` 三种安全模式。
- 显式 `client.id` 与有序 `ExtraProperties`：启用/禁用、排序、预设、JSON 批量编辑、生效配置预览。
- 分步连接测试、重连、断开连接、保存并重连、删除连接时清理配置与隔离密码。

### Broker / Topic
- 左侧按连接树形展开：集群概览、Topics、消费组。
- Topic 分区表：Leader、Replicas、ISR、ISR 健康状态、Start/End Offset、估算消息数。
- Topic 配置：查询、搜索、行内编辑、恢复默认、变更对比确认与增量修改。
- 创建/删除 Topic。

### 消息
- 只读拉取，不加入消费组、不提交 Offset；Latest / Earliest / 指定 Offset / 指定 Timestamp。
- 单次最多预览 100000 条；支持分区选择与关键字过滤（Key / Value / Headers）。
- Key / Headers / Value 分区块详情，支持展开/收起与 Text / JSON / Hex / Base64 解码。
- 单条/批量消息发送，支持 Text / Hex / Base64 编码、Headers 与 `{i}` 占位符。
- JSON / CSV 导出，包含解码值与原始字节。

### 消费组
- 消费组列表，支持 Group ID 与 State 过滤。
- 成员 Client ID、Host、分配分区，以及每分区 Current Offset / Log End Offset / Lag。
- Offset 重置：Earliest / Latest / 指定 Offset / 指定 Timestamp；确认弹窗展示受影响分区与目标位点。

### 质量与打包
- Go 单元测试、kfake 协议集成测试、MyGo 无窗口 UI 测试与端到端测试；`-race` 通过。
- GitHub Actions 在 tag 推送时构建 macOS / Windows / Linux 安装包，并自动创建 Release 与上传产物。
