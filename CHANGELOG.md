# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

## v0.1.6 (2026-12-23)

### English

#### Interface, dynamic height and concise copy
- **Content-driven heights**: overview cards, partition watermarks, consumer-group member / lag / snapshot tables and skew tables now size to their rows instead of reserving fixed heights. Empty and single-row states collapse to a compact floor, wide-screen overview cards align to the top and shrink with their content, and long lists cap at 8 overview rows / 12 detail rows (narrow windows under 1180 px fold to 5 / 7) with scrolling inside the table. Card spacing stays uniform.
- **Quiet, action-first copy**: subtitles, empty / waiting states and progress labels were reduced to action + state + number; explanations moved into short tooltips (long hints auto-attach on field labels), dangerous dialogs keep a one-line placeholder with the full warning in its tooltip, and duplicated badges were removed. Chinese and English catalogs stay in sync, guarded by a test that fails on any untranslated literal key.

#### Batch connection governance (new workspace page)
- **Batch edit**: select connections and set the environment label, read-only switch and ZooKeeper timeout (1000–600000 ms) in one pass with an affected-connections preview. Turning read-only off or forcing production requires a second confirmation; changes only persist configuration and never connect or reconnect.
- **Batch rename**: prefix, suffix, sequence template (`{n}`, start number, digits) or find-and-replace with optional case sensitivity; live preview flags duplicate or invalid names and blocks the whole batch before one atomic save.
- **Connectivity check**: bounded concurrency 6, 20-second timeout, metadata handshake only; can be cancelled at any time, reports progress and per-connection failures, writes the summary to the notification center and debug log, and never modifies configuration.
- **Topic configuration comparison**: read-only diff of two connections' topic metadata and configs (partitions, replicas, ISR, min.insync.replicas and topic configs) with baseline above target in each cell, highlighted differences, only-baseline / only-target labels, keyword filtering and cancel.
- **Invalid connection cleanup**: scans validation failures, illegal folder paths and same-folder duplicates; online connections are skipped; previews the impact and clears tabs, snapshots and isolated credentials in one persist; production or read-only connections trigger a high-risk confirmation.
- **Connection templates**: export selected, all, folder or single-connection templates to JSON with passwords, tokens, auth headers and JAAS stripped; import with an inline preview of totals, conflicts, folders to create and production warnings. Conflict strategies are skip / rename / merge (merge keeps the existing ID, name, folder, environment, read-only flags and saved credentials). Imports enforce the 16 MiB template cap, 3-level folder depth, 2000-connection / 200-folder caps and cycle checks.

#### Diagnostics and tests
- **pprof export**: debug mode adds CPU sampling (1–60 s, default 10 s) plus heap and goroutine profile export, with file validation and debug-log entries.
- **Quality gates**: new regression tests cover dynamic-height collapse / caps / narrow folding, the capacity matrix (0 / 1 / 200 / 2000 / 2001 connections and 200 folders), corrupted backup restore preserving state, one-click memory release (pinning, re-entry cooldown and live-heap fallback), i18n literal-key coverage and multi-connection guardrails. The folder cap is aligned at 200 with 3-level nesting.
- **Documentation and screenshots**: README, user guide, QA plan, in-app changelog and website are refreshed; all 14 English / Chinese screenshots (seven per language, including the governance page and connection dialog) were regenerated at 1440×900, and the guide image links now point at real files.

### 中文

#### 界面：动态高度与精简文案
- **按内容收缩的动态高度**：概览卡片、分区水位、消费组成员 / 积压 / 快照表与倾斜诊断表改为按行数动态计算高度，不再保留固定高度。空态与单行状态收缩到紧凑下限，宽屏概览卡片顶部对齐并随内容收缩，长列表封顶为概览 8 行 / 详情 12 行（小于 1180px 的窄窗自动降为 5 / 7 行）并在表内滚动，卡片间距保持一致。
- **精简、动作优先的文案**：副标题、空态 / 等待提示与进度文案压缩为「动作 + 状态 + 数字」；解释说明降级为简短 Tooltip（超长提示自动挂到字段标签），危险弹窗只保留单行提示与完整 Tooltip，并移除重复徽标。中英文目录保持同步，并新增测试对未翻译的字面量 key 直接失败。

#### 批量连接治理（新增工作区页面）
- **批量修改属性**：勾选连接后一次性修改环境标签、只读开关与 ZooKeeper 超时（1000–600000 毫秒），应用前可预览受影响连接；关闭只读或强制设为生产需要二次确认；只持久化配置，不会连接或重连。
- **批量重命名**：支持添加前后缀、序号模板（`{n}`、起始序号、位数）与查找替换（可选区分大小写）；实时预览提示重名或非法名称，存在冲突时整批阻止，通过后一次原子持久化。
- **连通性检测**：受控并发 6、单个超时 20 秒、仅元数据握手；可随时取消，显示进度与逐连接失败明细，完成摘要写入通知中心与调试日志，不修改任何配置。
- **Topic 配置对比**：只读对比两个连接的 Topic 元数据与配置（分区数、副本数、ISR、min.insync.replicas 与 Topic 配置），单元格上方为基线值、下方为目标值，差异高亮并标注仅基线 / 仅目标，支持关键词过滤与取消。
- **无效连接清理**：扫描校验失败、文件夹路径非法或同文件夹重名；在线连接自动跳过；清理前预览影响，一次性删除标签页、快照与隔离凭据；包含生产或只读连接时触发高风险确认。
- **模板导入导出**：可按所选、全部、文件夹或单个连接导出 JSON 模板，严格剔除密码、Token、认证头与 JAAS；导入时内联预览总数、同名冲突、待新建文件夹与生产环境告警。同名冲突支持跳过 / 重命名 / 合并（合并保留现有连接 ID、名称、文件夹、环境与只读标记及已保存凭据）；导入校验 16 MiB 上限、3 层文件夹深度、2000 连接 / 200 文件夹上限与循环引用。

#### 诊断与质量
- **pprof 导出**：调试模式新增 CPU 采样导出（1–60 秒，默认 10 秒）以及堆、Goroutine 剖析导出，带文件校验与调试日志记录。
- **质量门禁**：新增回归测试覆盖动态高度的空态 / 单行 / 上限 / 窄窗折叠、容量边界矩阵（连接 0 / 1 / 200 / 2000 / 2001、文件夹 200）、损坏备份恢复保留现有配置、一键内存释放（钉住保护、重入冷却与堆回落）、i18n 字面量 key 覆盖率与多连接护栏；文件夹上限统一为 200（支持 3 层嵌套）。
- **文档与截图**：刷新 README、使用指南、QA 方案、应用内更新日志与官网；中英文共 14 张截图（每种语言 7 张，新增批量治理页与连接弹窗）以 1440×900 重新生成，使用指南中的截图链接已修正为真实文件。
