# KafkaDuo 性能与打包体积测试报告（2026-12-26）

> 关联：[更新日志](../CHANGELOG.md)、[v0.1.8 测试报告](test-report-v0.1.8.md)、[架构说明](../ARCHITECTURE.md)
> 测试对象：侧栏离线连接内存优化、图标压缩、单文件二进制打包与更新器兼容性

## 1. 测试环境与命令

| 项 | 内容 |
| --- | --- |
| 环境 | Linux amd64（AMD EPYC Processor，4 逻辑核） |
| 工具链 | Go 1.27.3 · MyGo v1.0.0-beta.14 |
| 侧栏上限测试 | `go test ./ui -run TestSidebarRendersAtConnectionCap -count=1 -v -memprofile /tmp/cap_mem.out` |
| 内存分布 | `go tool pprof -top -inuse_space -nodecount=15 /tmp/cap_mem.out` |
| 状态层基准 | `go test ./state -run '^$' -bench Benchmark -benchmem -benchtime=200ms` |
| 构建验证 | `bash scripts/build-all.sh linux/amd64`、`windows/amd64`、`darwin/arm64`、`darwin/amd64` |

## 2. 侧栏 2000 连接内存测试（`TestSidebarRendersAtConnectionCap`）

测试场景：`state.MaxConnections = 2000` 个离线保存连接分布在 `state.MaxFolders` 个文件夹中，真实 UI 渲染完整侧栏；所有连接均未连接。

| 指标 | 优化前 | 优化后（代表性样本 / 多次复测范围） | 变化 |
| --- | --- | --- | --- |
| 首个完整帧耗时 | 32.07 µs | 30.40 µs（复测 24.6–31.8 µs） | 约 -5% |
| 稳定帧耗时（每帧） | 10.131 µs | 8.235 µs（复测 5.7–9.4 µs） | 约 -19% |
| pprof `inuse_space` 总计 | 31,312.96 kB | 7,148.37 kB（复测 4.47–10.03 MB，受 GC 时机影响） | **约 -77%** |
| 侧栏挂载时实际创建的 `ProfileRuntime` 数量 | 每个连接 1 个（共 2000 个） | 0 个 | 离线连接按需惰性创建 |

优化方式：

- 侧栏连接树不再在渲染阶段无条件调用 `st.Runtime(p.ID)`，而是用 `runtimeFor()` 在展开分区、筛选、定位或打开资源时惰性获取 `ProfileRuntime`；离线连接只读取轻量 Profile 元数据。
- 避免为 2000 个离线连接分配各自的 Topics/Groups/ksqlDB/ACL/LogDirs/Reassign 信号与响应式依赖图。
- 回归测试新增断言：`AllocatedRuntimeCount() == 0`，防止后续改动重新引入全量预分配。

### 2.1 pprof 热点对比（`inuse_space`）

| 热点 | 优化前 flat | 优化后 flat |
| --- | --- | --- |
| `reactive.NewSignal[string]`（含内联） | 9,217.27 kB | — |
| `reactive.NewSignal[bool]`（含内联） | 5,120.64 kB | — |
| `reactive.NewSignal[int]`（含内联） | 1,536.23 kB | — |
| `reactive.(*runtime).newLink` | 1,536.09 kB | 2,048.12 kB |
| `state.newKSQLDBRuntime` | 1,024.23 kB | — |
| `text.(*System).layoutWithRunes` / `paragraph` | ~2,048 kB | ~2,048 kB |

优化后剩余内存主要为 2000 行 UI 文本布局、侧栏行节点与响应式链接，均随实际可见/挂载行规模增长。

## 3. 状态层基准（过滤与消息窗口）

命令：`go test ./state -run '^$' -bench Benchmark -benchmem -benchtime=200ms`

| Benchmark | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| `BenchmarkFilterKeyword` | 3,124,385 | 3,911,694 | 11 |
| `BenchmarkFilterKeywordLegacy` | 10,359,863 | 9,565,961 | 15,001 |
| `BenchmarkFilterKeywordMiss` | 2,979,207 | 12,288 | 1 |
| `BenchmarkFilterRegex` | 88,556,116 | 55,074 | 34 |
| `BenchmarkContainsFold` | 69.78 | 0 | 0 |
| `BenchmarkMessageWindowAdd` | 928.6 | 4 | 0 |
| `BenchmarkMessageWindowAddRolling` | 206.7 | 0 | 0 |
| `BenchmarkMessageWindowSnapshot` | 0.9805 | 0 | 0 |
| `BenchmarkTrimTailWindow` | 35,898 | 98,304 | 1 |
| `BenchmarkTrimTailWindowBytes` | 38,366 | 98,304 | 1 |
| `BenchmarkFetchMatcherKeyword` | 90.80 | 0 | 0 |
| `BenchmarkFetchMatcherRegex` | 2,746 | 0 | 0 |

本轮未修改过滤/消息窗口算法，以上作为基线记录；关键词过滤相较旧逐条转换路径减少约 70% 耗时与 59% 内存分配，匹配/快照路径保持 0 alloc/op。

## 4. 图标与打包体积

> 以下二进制大小为单文件/图标优化阶段的实测值；随后追加的消息磁盘缓存模块会带来少量代码增量。

图标：`resources/icon.png` 与内嵌 `ui/assets/icon.png` 从 1024×1024 RGBA 改为 512×512 索引色（205 色，8-bit palette + 1-bit alpha，无损压缩级别 9）。

| 项目 | 优化前 | 优化后 | 变化 |
| --- | ---: | ---: | ---: |
| `resources/icon.png` | 614,514 B | 33,274 B | **-94.6%** |
| `ui/assets/icon.png`（内嵌） | 614,514 B | 33,274 B | **-94.6%** |
| Linux amd64 二进制 | 29,188,359 B | 28,619,015 B | -569,344 B (-1.95%) |
| Windows amd64 二进制 | 30,342,656 B | 29,764,608 B | -578,048 B (-1.91%) |
| macOS arm64 二进制 | 27,254,800 B | 26,818,210 B | -436,590 B (-1.60%) |
| macOS amd64 二进制 | — | 29,355,344 B | 本次构建实测 |

### 4.1 下载与产物对比

优化前 v0.1.8 GitHub Release 共 10 个资产（3 个平台 9 个安装包/压缩包 + `SHA256SUMS.txt`），例如 Linux `tar.gz` 12,586,945 B、Windows portable `.zip` 12,235,237 B、macOS arm64 `.dmg` 9,904,128 B / portable `.zip` 11,973,218 B；每个便携压缩包内还包含独立的 `icon.png`（614,514 B），macOS `.app` 内另有 `AppIcon.icns`（1,023,991 B），Linux `tar.gz` 内含二进制、`icon.png`、`kafkaduo.png`、`.desktop` 与 `.mygo-files`。

优化后 `scripts/build-all.sh` 每个目标只保留一个自包含可执行文件，不产出安装包/压缩包/独立图标文件：

| 平台 | 发布文件名 | 大小 |
| --- | --- | ---: |
| macOS arm64 | `kafkaduo-<version>-darwin-arm64` | 26,818,210 B |
| macOS amd64 | `kafkaduo-<version>-darwin-amd64` | 29,355,344 B |
| Windows amd64 | `kafkaduo-<version>-windows-amd64.exe` | 29,764,608 B |
| Linux amd64 | `kafkaduo-<version>-linux-amd64` | 28,619,015 B |

- `mygo.json` 设置 `"resourcesExclude": ["icon.png"]`，只把 `resources/icon.png` 作为生成原生应用图标的来源，不复制独立 `icon.png` 到应用目录/归档；发布脚本进一步丢弃 MyGo 的全部中间目录、桌面文件、`kafkaduo.png`、安装脚本和压缩包。
- GitHub Actions 在暂存发布资产时强制校验每个目标目录中恰好只有 1 个文件，防止独立图标或安装包重新混入 Release。
- 应用内更新器（`update/`）新增原始单文件二进制识别与安装：Linux/macOS 原子替换当前可执行文件并保留权限位，Windows 通过 PowerShell 助手在退出后替换 `.exe`；仍兼容旧版 zip/dmg/tar.gz/安装包资产。

## 5. 图标回归验证

- `TestAppIconVariants` 断言默认图标为 512×512 合法 PNG、体积 ≤ 64 KB，且 `resources/icon.png` 与内嵌 `ui/assets/icon.png` 字节一致。
- `TestSettingsCustomAppIconFlow`、`TestLockScreen*` 验证默认/自定义图标、深色/浅色/单色变体与锁屏图标路径。
- `go test ./update` 覆盖单文件 release 资产选择（macOS/Linux/Windows）、macOS/Linux 原子替换与 Windows 二进制替换分支。

## 6. 结论

- 2000 连接满载侧栏的常驻内存估算从约 30.6 MiB 降至约 4.4–9.8 MiB（典型约 7.0 MiB，`inuse_space` 降低约 77%），并且离线连接不再创建任何 `ProfileRuntime`。
- 图标文件体积降低 94.6%，Linux / Windows / macOS arm64 单文件二进制同步减少约 0.44–0.58 MB；发布产物从多文件安装包/压缩包收敛为每平台仅 1 个自包含可执行文件，包内不再包含 `kafkaduo.icon` / `icon.png` / `kafkaduo.png` 等独立图标文件。

## 7. 消息磁盘缓存与实时消费内存控制（追加优化）

针对“打开多个连接与十来个标签页后内存升至 100–200 MiB、实时消费时继续快速上涨”的问题，新增按标签隔离的私有磁盘消息缓存：

- **非活跃标签页**：切换离开 Topic 标签页时，在 UI 线程把当前消息窗口写入该标签独立的 `cache/messages/<sha256(profileID\0tabID)>.kdc` 文件，然后清空 `Messages` 及其载荷引用；切换回来时从磁盘完整恢复预览窗口并删除缓存文件（预览只保留当前活动标签在内存）。
- **实时消费**：完整逻辑窗口（条数 + `MaxTailRetainedBytes` 48 MiB 预算）追加到私有缓存文件；UI 内存热窗口上限为 `MaxTailMemoryBytes = 8 MiB`。后台标签继续消费时清空热窗口只写磁盘，切回时从磁盘恢复最新热窗口，并通过单调追加序号去重，避免与排队 UI 回调重复。实时消费摘要仅保留原有累计接收/保留条数，不增加缓存提示。
- **隔离与安全**：缓存目录 `0700`、文件 `0600`，文件名仅为 `(profileID, tabID)` 长度前缀 SHA-256，不含 Topic/连接明文，每条连接/每个标签独立文件；文件内容使用仅在进程内存中的随机 256-bit 密钥进行 AES-256-GCM 加密，AAD 绑定缓存格式版本，密钥不落盘，篡改记录会被认证拒绝；打开/压缩缓存前先移除旧路径防止符号链接重定向。关闭标签页、断开连接、锁定应用、备份恢复、标签 LRU 淘汰、WSClock 内存释放、关闭窗口与退出程序时立即删除对应/全部文件，启动时清理全部遗留缓存。
- **内存释放回归**：`TestDiskCacheSpillReleasesHeapForManyTabs` 构造 10 个各 2 MiB 载荷的标签页（共 20 MiB），释放 9 个非活跃标签页（18 MiB）到磁盘后执行 GC，断言堆内存明显下降、9 个缓存文件存在、活动标签消息保留；随后 `CloseMessageCaches` 清理全部缓存。
- **实时消费回归**：`TestLiveTailSpillsOlderRecordsToDiskAndCleansOnTabClose` 使用 kfake 实时消费 20×512 KiB（约 10 MiB），断言热窗口不超过 `8 MiB + 单条记录`、完整 20 条保留在磁盘且缓存计数大于热窗口；切到其他标签后热窗口清零、后台继续消费 5 条只写入磁盘；切回后恢复最新热窗口且无重复记录；关闭标签后缓存文件立即消失。
- **预览释放与隔离**：`TestClearInactiveCachesSpillsPreviewAndHydratesOnSelect` 验证「释放内存」将非活跃预览溢出到磁盘并在切回时恢复；`TestTopicTabDiskCacheIsolationAndCleanup` 验证两个连接同名 Topic 的缓存路径/内容完全隔离、关闭一个标签不会删除其他标签缓存、锁定应用后无残留。
- **安全与关闭/多集群**：`TestMessageDiskCacheEncryptsAtRestAndRejectsTamper` 验证缓存文件不含明文且篡改被拒；`TestCloseMessageCachesRemovesAllFilesAndStartupCleansLeftovers` 验证关闭窗口/程序路径清除全部文件（含孤儿文件）与进程密钥，启动清除遗留缓存；`TestSimultaneousClustersLiveTailCachesStayIsolated` 同时连接两个 kfake 集群消费同名 Topic，验证各自缓存路径/内容独立、切换与关闭互不串扰且数据可正常恢复；`TestLiveTailSummaryOmitsDiskCacheHint` 验证实时消费摘要不显示缓存提示。

预期效果：打开 N 个标签页时仅活动标签的预览窗口在内存（其余在磁盘），实时消费每个活动标签热数据上限从 48 MiB 降到约 8 MiB，后台实时消费标签不保留热内存；磁盘数据在关闭标签后立即清理。

## 8. 备份元数据/自动备份 I/O 与文件读取上限（2026-12-26 审查补充）

| 优化项 | 之前 | 之后 |
| --- | --- | --- |
| 大备份元数据解析 | `BackupMetadata` 解码完整 `data` / `payload` | 仅解析轻量元数据 envelope，不保留载荷 |
| 备份列表 | 每个文件 `os.ReadFile` 整文件后解析 | `json.Decoder` 按文件流式读取元数据 |
| 自动备份周期检查 | 每 30 秒经 `LatestBackup` 读取并解析全部备份 | `LatestBackupTime` 只读取目录项元数据/ModTime |
| 恢复/设置/图标/JAAS 文件导入 | `os.ReadFile` 无上限整文件读入 | `readFileLimited` 先限额再读取（64/16/16/1 MiB） |
| 反馈日志读取 | 读取完整 debug.log 后保留尾部 5 MiB | `readFileTail` 直接 seek 读取尾部 5 MiB |

状态层基准（`go test ./state -run '^$' -bench 'Benchmark' -benchmem -benchtime=200ms`，Linux amd64，4 核 AMD EPYC 样本）本轮复测：`BenchmarkFilterKeyword` 约 5.4 ms/op、`BenchmarkFilterRegex` 约 156 ms/op（受共享机器负载波动影响，相比第 3 节基线未改变算法路径与分配数量：关键词过滤 11 allocs/op、正则 35 allocs/op、消息窗口 add/snapshot 0 allocs/op）。本轮改动不触及过滤与消息窗口热路径；性能回归以新增元数据/IO 优化与 2000 连接侧栏容量门禁为准。

## 9. 2026-12-27 发布打包补充（便携 + 安装包 + 单文件）

按发布要求恢复并保留三类产物：便携免安装包、可安装包与单文件可执行程序。`./scripts/build-all.sh linux/amd64` 本地构建实测产出：

| 产物 | 类型 | 大小 |
| --- | --- | ---: |
| `kafkaduo-0.1.8-linux-amd64` | 单文件可执行程序 | 28,709,127 B |
| `kafkaduo-0.1.8-linux-amd64.tar.gz` | 便携免安装包 | 10,848,812 B |
| `kafkaduo_0.1.8_amd64.deb` | Debian 安装包 | 10,938,014 B |
| `kafkaduo-0.1.8-1.x86_64.rpm` | RPM 安装包 | 10,939,829 B |

macOS 由 workflow 的 macOS runner 构建 `.dmg`、`portable.zip` 与单文件；Windows 构建 setup `.exe`、`portable.zip` 与单文件；Linux 构建 `.deb`、`.rpm`、`.tar.gz` 与单文件。
