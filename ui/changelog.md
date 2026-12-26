# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

## v0.1.8 (2026-12-26)

### English

#### Sidebar workflows and resource navigation
- **Multi-select and batch folder drag**: connection rows support Ctrl/Cmd-click toggling and Shift-click selection of a visible contiguous range, with a live selected-count indicator in the sidebar status line. Dragging any selected row moves every selected profile into a folder (or back to the top level) in one atomic `connections.json` update; folder top-right counts reactively include all nested descendant connections.
- **Full Topics and consumer-group lists**: clicking a connection's sidebar Topics or consumer-group header opens a searchable right-hand list bound to that explicit connection. Clicking a list row jumps to the matching Topic detail tab or consumer-group detail tab and locates its sidebar row. List tabs are per-connection singletons and show a loading hint on first load.
- **Top-tab hover details and clearer hierarchy**: hovering a top tab shows its type/title plus owning connection/cluster name (disambiguated when needed), environment, address, `client.id`, connection status and connection ID. Expanded Topics / consumer-group / cluster / ksqlDB / ACL rows are indented right of their section chevron while retaining nested-folder depth indentation.
- **Explicit profile-bound navigation**: cluster overview, Topic, consumer-group, ksqlDB and ACL tab open helpers now all accept an explicit profile ID (`Open*For`), and sidebar rows / resource lists use them so navigating from one connection never resolves whichever connection happens to be active.

#### Review fixes and multi-cluster isolation
- **Review pass fixes**: fixed sidebar resource rows that still opened tabs via the active connection after switching, added explicit profile APIs for overview / ksqlDB / ACL navigation, removed redundant ACL reloads when bindings are already loaded, and added clear loading/empty feedback in the all-Topics and all-groups lists.
- **Multi-cluster verification**: automated black-box and state tests connect two clusters with same-named Topics and consumer groups and verify the new lists, row jumps, explicit navigation helpers and multi-select folder drags remain bound to their own clusters, preserving sessions, runtimes, tabs and broker data.

#### Quality and release
- **Automated coverage**: 255 test cases (P0 93 / P1 137 / P2 25) pass, including regression tests for sidebar multi-select/batch drag, reactive folder counts, resource lists, tab hover tooltips, child indentation, loading states and dual-cluster isolation; `./scripts/qa-gate.sh` passes (build, vet, mygo vet, tests, race tests, licenses).
- **Release assets and site**: `mygo.json` / runtime version updated to 0.1.8; documentation screenshots, bilingual user guides, standalone `/docs` and `/zh/docs` pages, homepage changelog/download copy, JSON-LD, CSP hashes and sitemap refreshed for v0.1.8.

### 中文

#### 侧栏操作与资源导航
- **多选与批量拖入文件夹**：连接行支持 Ctrl/Cmd 点击切换选择、Shift 点击选择连续可见范围，侧栏状态行实时显示已选数量；从任一已选行拖到文件夹或空白区域，会以一次原子 `connections.json` 写入移动全部已选连接到目标文件夹（或顶层）。文件夹右上角计数改为响应式统计，包含所有嵌套子文件夹中的连接。
- **完整 Topics / 消费组列表**：点击连接侧栏的 Topics 或消费组标题行，会在右侧打开该显式连接的完整可搜索列表；点击列表项跳转到对应 Topic 详情或消费组详情标签，并定位侧栏对应行。列表标签按连接单例去重，首次加载时显示加载提示而非空白。
- **顶部标签悬浮信息与子项缩进**：悬停顶部标签显示标签类型/标题、所属连接/集群（同名时带地址消歧）、环境、地址、`client.id`、连接状态与连接 ID。展开后的 Topics / 消费组 / 集群 / ksqlDB / ACL 子项向右缩进到分组箭头右侧，同时保留多级文件夹深度缩进。
- **全入口显式绑定来源连接**：集群概览、Topic、消费组、ksqlDB 与 ACL 标签打开方法均提供显式 `Open*For(profileID)`，侧栏行与资源列表全部改用显式接口，从某个连接触发导航时不会按当前激活连接解析目标。

#### 审查修复与多集群隔离
- **代码审查修复**：修复侧栏资源行在切换连接后仍通过激活连接打开标签的问题；补齐概览 / ksqlDB / ACL 的显式 Profile 导航接口；已加载 ACL 时不再重复请求；为全部 Topics / 消费组列表补充首次加载与空态反馈。
- **多集群隔离验证**：新增黑盒与状态层测试，同时连接两个含同名 Topic 与消费组的集群，验证新列表、行跳转、显式导航接口与多选拖文件夹均绑定各自集群，不串扰会话、运行时数据、标签或 Broker 数据。

#### 质量与发布
- **自动化验证**：255 条测试用例（P0 93 / P1 137 / P2 25）全部通过，覆盖侧栏多选与批量拖拽、文件夹计数实时刷新、资源列表、标签悬浮信息、子项缩进、加载状态与双集群隔离；`./scripts/qa-gate.sh`（build / vet / mygo vet / test / race / licenses）全绿。
- **发布产物与官网**：`mygo.json` 与运行时默认版本更新为 0.1.8；文档截图、中英文使用指南、官网独立 `/docs` 与 `/zh/docs` 页面、首页更新日志/下载说明、JSON-LD、CSP 哈希与 sitemap 全部同步至 v0.1.8。
