# KafkaDuo User Guide

This guide walks through KafkaDuo in everyday order: from creating your first connection to checking cluster health, browsing and sending messages, managing consumer lag, batch connection governance, ksqlDB, ACLs, settings and backup/restore. For the full feature list and implementation details see the [README](../README.md) and [CHANGELOG](../CHANGELOG.md).

> Screenshots were captured from v0.2.2 (2026-12-30) against sample data from a local Kafka cluster (macOS light theme, 1440x900). Ten screenshots are available in English and Chinese. This guide is also published online at [kafkaduo.pages.dev/docs](https://kafkaduo.pages.dev/docs) (Chinese: [kafkaduo.pages.dev/zh/docs](https://kafkaduo.pages.dev/zh/docs)).

## Interface overview

- **Merged chrome row**: sidebar actions (new connection, collapse / expand sidebar), tabs and native window controls share the top row. macOS reserves the traffic-light safe area on the left; Windows and Linux reserve caption buttons on the right and place sidebar actions leftmost. Only empty chrome space drags the window.
- **Dockable sidebar**: dock left or right in settings (default left). The top holds a connection search box (name / address / client.id) and a count row with Expand all / Collapse all, Govern and the sort menu (default / name ascending / name descending / connected first). The connection tree sits below with an inline "+ New folder" entry at the bottom. Each connection is one compact line: expander, single status dot (uniformly green once connected regardless of environment; connecting, error and idle keep warning, danger and muted colors; the status bar mirrors it), name, environment badge, Read-only or neutral Writable badge, connecting spinner and the `...` menu. Production warnings stay on the red top guard border and environment badge. Double-click a disconnected row to connect. Discovery mode, security protocol and client.id live in the tooltip.
- **Connection folders**: up to 3 nested levels, 200 folders and 2000 connections. Right-click a folder to rename, delete, batch connect, disconnect all, open batch governance or import/export templates. Drag connection or folder rows onto another folder to move them (drop on empty space to move to the top level). Deleting a nested folder promotes its children one level instead of deleting connections. Right-click empty space to create a connection or folder, open governance or import / export templates. Searching connections hides non-matching folders and expands collapsed folders that contain matches.
- **Workspace**: press Cmd+K on macOS or Ctrl+K on Windows/Linux to open the command palette for quick search across connections, Topics, consumer groups, open tabs and global actions. A 4px environment guard line sits at the top of the workspace (red for production, amber for staging, accent for development, transparent when unset). Below it is the tab bar: cluster overview, Topic, consumer groups, ksqlDB, ACL permissions, batch governance and settings. Overview, consumer groups, ksqlDB and ACL deduplicate per connection and tab kind; Topic detail tabs are multi-tab per connection (default 5, configurable 1–10 in Settings, evicting the least recently used tab past the cap). The tab strip has no horizontal scrollbar: tabs cap at 220 and shrink when more open, closed manually by the user; all open tabs of one cluster are grouped in one bordered tab group with a cluster name and environment color header, and clicking any tab or the group header switches both the active tab and the active cluster, expanding, scrolling and highlighting the matching Topic, consumer-group or cluster-overview row in the sidebar; hovering a top tab shows its type/title plus the owning connection, environment, address, client.id, connection status and connection ID. Sidebar context menus and row `...` menus are drawn in the window with the active app theme so every theme keeps one consistent menu style. Clicking a sidebar Topics / consumer groups header opens the full searchable list for that connection on the right (singleton per connection), and clicking a list row jumps to the matching Topic / consumer-group detail and locates its sidebar row. The expanded Cluster group exposes both Cluster Overview and Log Directory Analysis entries; the connection context menu's Cluster Tools submenu also opens Log Directory Analysis, Topics and Consumer Groups. Right-clicking the sidebar scrollbar (or clicking the visible footer `...` button) opens shortcuts for top/bottom, reveal active tab, current connection (cluster overview and log directory analysis open, focus and locate their sidebar row; Topics and consumer groups reveal their sidebar sections), and expand/collapse all. Batch governance and settings are workspace pages rather than modal dialogs and are mutually exclusive.
- **Content-driven heights and concise copy**: overview cards, partition watermarks, consumer-group tables and skew diagnostics size to their content. Empty and single-row states collapse to a compact floor; long lists cap (overview 8 rows, detail 12 rows, or 5 / 7 when the window is narrower than 1180px) and scroll inside the table. Copy keeps action + state + number; explanations live in tooltips.
- **Bottom status bar**: pinned to the bottom across tabs and pages, above dialogs. The left side shows the active connection status dot, name, environment badge and read-only state; the middle-right shows process RSS / CPU with a one-click Release memory action; the right pins All tabs, Notifications, Settings and Lock.

Expanding a connection groups its children into Cluster, ksqlDB, ACL, Topics and Consumer groups sections, each collapsible with per-connection state. Connection rows support Ctrl/Cmd multi-select and Shift range selection with a live selected count; dragging a selected row moves the whole selection into a folder (or back to the top level), and folder top-right counts include nested descendants and refresh immediately. Expanded child rows are indented right of their section chevron. Topics and consumer groups have their own search box and letter anchor strip (shown at 20+ items); clicking an anchor centers the first matching row in the sidebar viewport. Filtered text is saved per connection and keeps that group expanded while active. Clicking an item from another connection switches the active connection and opens the matching tab.

## 1. Connect to a Kafka cluster

![Connection dialog with discovery, authentication and extra properties](screenshots/en/07-connection.png)

Click **New Connection** in the top bar to open the connection dialog. It is grouped into basic information, discovery, transport and authentication, ksqlDB integration (optional) and extra properties. Clicking the overlay or pressing Esc does not close the dialog; entered values stay.

### Basic information

| Field | Description |
| --- | --- |
| Connection name | Required; shown in the sidebar and tabs |
| `client.id` | Explicit client identifier; defaults to a generated `kafkaduo-xxxxxxxx` and is forced into client configuration |
| Kafka cluster version | `0.10.0` to `0.10.2`, `0.11`, `1.0`, `1.1`, `2.0` to `2.8`, `3.0` to `3.7` (default `3.7`), enforced through `kgo.MaxVersions` |
| Environment | `dev` / `test` / `staging` / `prod` (default `dev`); shown as a badge on the sidebar row, tabs and workspace context |
| Top guard border | Follow environment default / red / orange / yellow / green / blue / purple / gray; rendered as a 4px line at the workspace top (production red, staging amber, development accent); the sidebar status dot stays green once connected, while production warnings remain on the guard border and environment badge |
| Write access | "Read-only mode (block every write action)" is off by default; writable connections show a neutral Writable pill in the sidebar while read-only connections show Read-only. When on, it disables and blocks deleting Topics, editing configs, adding partitions, deleting records, sending messages, modifying or deleting consumer groups and editing ACLs |
| Folder (optional) | Empty by default (top level); type a new folder name (supports `parent/child` paths) or pick one from existing folders; missing folders are created on save |

ExtraProperties has its own toggle allowing an enabled `client.id` entry to override the explicit ClientID (off by default).

Deleting a Topic or an empty consumer group requires typing the confirmation phrase 确认 on non-production connections (`dev` / `test` / `staging`); on `prod` connections it requires the exact resource name (Topic name or consumer group ID), so a generic confirmation or wrong name is rejected. Other high-risk actions on `prod` connections (editing Topic configs, adding partitions, deleting records, modifying consumer group offsets, editing ACLs and executing or cancelling partition reassignments) also require typing the resource name. Resource names in confirmation dialogs are selectable and include a one-click Copy resource name button for pasting into the input. Every modify/delete action is bound to the connection that opened the dialog, so switching the active connection can never touch a same-named Topic or consumer group on another cluster. Read-only connections are blocked in the UI, the state layer and the Kafka operations layer.

### Discovery

| Mode | Parameters | Use case |
| --- | --- | --- |
| Broker bootstrap | `bootstrap.servers` | Known brokers, comma separated, supporting IPv6 and `PLAINTEXT://` prefixes |
| ZooKeeper discovery | `zk_hosts`, `zk_chroot`, `zk_timeout_ms` | Discover brokers through `<chroot>/brokers/ids/*`, with chroot normalization and named listener matching |

Both modes can be enabled together. With `bootstrap.servers` set, only those seeds are dialed and other brokers come from Kafka Metadata; ZooKeeper results inform discovery info, offline broker detection and connection-test hints. With ZooKeeper only, named listeners are resolved from `listener_security_protocol_map` (prefer EXTERNAL, then other non-INTERNAL, finally INTERNAL).

When broker metadata or ZooKeeper registrations return a loopback address (`127.0.0.1`, `localhost`, `::1`, `0.0.0.0`) or a hostname resolves locally to loopback, KafkaDuo rewrites dial addresses in order: remote seed host on the same port, the literal remote IP, then other hostnames. If all fail, the original address is kept.

### Transport and authentication

| Protocol | Mechanism | Notes |
| --- | --- | --- |
| `PLAINTEXT` | none | Plaintext for local or test use; JAAS can still be expanded, and parsing or importing switches the protocol to `SASL_PLAINTEXT` |
| `SASL_PLAINTEXT` | `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` | Username and password, or paste / import a JAAS config |
| `SASL_SSL` | `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` | SASL over TLS with an optional skip-verify for self-signed or test setups |

JAAS accepts pasted or imported `jaas.conf` / `sasl.jaas.config`, recognizing `PlainLoginModule` / `ScramLoginModule` and `username` / `password` (including `user_<name>="<pass>"`). OAuthBearer and Kerberos (GSSAPI) show a clear unsupported notice. SASL passwords and `sasl.jaas.config` are isolated in `credentials.json` (`0600` on Unix, DPAPI-encrypted on Windows) and never written to `connections.json`.

### Test and save

- **Test connectivity** probes the TCP port of every address concurrently for the current discovery mode and shows per-address results, latency and a reachable summary. It checks TCP reachability only and does not validate SASL, TLS or the Kafka handshake. Results are persisted per connection as a one-line summary such as `TCP OK · 12ms`; reopening the editor keeps the summary with address details collapsed until Show details is clicked.
- **Test connection** steps through config validation, address resolution / ZooKeeper connectivity and broker discovery, then Kafka handshake and metadata, with durations and friendly errors (timeout, refused, DNS, TLS, SASL, permission).
- **Save** adds the connection to the sidebar; double-click the row or use the `...` / right-click menu to connect. Save and reconnect saves edits and reconnects immediately. Validation failures and online-connection conflicts appear next to the buttons and as a toast.
- **ZooKeeper chroot** defaults to `/`, is normalized on save and always presented as `/`; custom paths such as `/kafka` preview normalization live.

### Extra properties

ExtraProperties supports ordered key-value rows with per-row enable/disable, presets, batch JSON editing and an "Effective config preview". The preview merges in priority order: default baseline, extra properties, form fields, explicit client.id. Secrets are masked and unmapped keys are marked.

## 2. Cluster overview and health monitoring

![Cluster overview and health monitoring](screenshots/en/01-overview.png)

After connecting, KafkaDuo loads brokers, Topics and consumer groups and opens the cluster overview tab. From top to bottom:

- **Cluster health**: the status badge combines state and a 0-100 score, followed by brokers online / expected, Topic count, partitions and leaders, under-replicated partitions (ISR below replicas), offline partitions, offline replicas, disk usage and issues sorted by severity. A clean cluster shows a single "No issues" line.
- **Topic / partition health checks (read-only)**: health snapshots classify each partition as Offline, Under-replicated or Leader-skewed using a bounded skew heuristic (ideal leaders per broker plus half again, minimum +1). When anomalies exist, the health card shows a "Topic health" strip with three clickable anomaly counters and anomalous-topic shortcuts; the Topics card adds shared anomaly filter chips, filtered dynamic height and inline anomaly expansion; the sidebar Topics group adds an anomaly badge, per-topic badges and a clear-filter action. Healthy clusters and sparse data hide these rows and keep cards compact. Anomaly counters filter the shared Topics filter; clicking an anomalous-topic chip opens the all-Topics list with that topic's primary anomaly filter applied (offline > under-replicated > leader skew).
- **Broker Controller marker**: the Brokers table marks the current Controller with a compact pill. Baselines are tracked per connection; a Controller change observed during refresh or reconnect posts one short notification-center entry (first observation only seeds the baseline).
- **Lifecycle and audit**: the all-Topics list adds a read-only Lifecycle inspection strip and badges for empty topics, topics with no writes for 7 days, replication-factor drift from the cluster default and cleanup-policy / retention conflicts; XLSX export adds cleanup policy and lifecycle summary columns. Settings → Logs opens the local read-only change audit ledger; write operations append to `audit.jsonl` (0600) and can be read by time, connection, environment, operation, resource and result with no edit, delete or clear action.

**Disk and log directories**: `DescribeLogDirs` shows each broker's log directories, log size, partitions, volume capacity, usable space and usage, plus cordoned markers (Kafka 3.3+ returns capacity). The card keeps a dynamic-height summary capped at 8 rows, offers "View all directories" to drill into the standalone LogDirs tab, and lists failed brokers with a warning banner when some `DescribeLogDirs` shards fail while keeping the remaining directories.
- **Brokers**: Node ID, Host, Port, Rack, Controller, source (Bootstrap / ZooKeeper), chroot / listener and effective config preview.
- **Clickable cluster health tiles**: Brokers scrolls to the Brokers table; Topics and Partitions open the all-Topics list; Under-replicated and Offline partitions open it with the corresponding health filter and a clearable filter chip; Disk usage opens Log Directory Analysis.
- **Topics**: Topic list with partition and message counts plus "Refresh Topics" and "New Topic". Clicking the sidebar Topics header opens the full Topics list for that connection: check Topics to export, see the selected count and use the Export menu to choose "Export selected data to XLSX" or "Export all data to XLSX". The workbook contains Topic name, partitions, replicas, retention, sync replication or sync flush, message timestamp type, max message batch bytes and description (ksqlDB topic description when configured).

On wide screens the disk card and Brokers card form a `1.35fr : 1fr` grid; narrow windows stack and fold secondary columns. The header offers Refresh health, Refresh Brokers, Refresh Topics and Reconnect. A disconnected or failing connection does not affect data for other online connections.

Resource monitoring is optional: a Prometheus text-format metrics source configured in settings populates CPU, load, memory, disk IO / capacity and network cards per broker using `{host}` / `{broker}` placeholders.

![Topic and partition health checks with diagnostic strip and Topics filter](screenshots/en/10-health.png)

The screenshot above shows a warning state: health score 78, a Topic health strip with 1 offline, 3 under-replicated and 2 Leader-skewed partitions, shortcuts for `orders`, `payments` and `user-events`, and a Topics card filter row using the same shared filter.

## 3. Topics and partition watermarks

![Topic partition watermarks and distribution](screenshots/en/02-topic.png)

Expand a connection in the sidebar and click a Topic to open its tab. The header shows the Topic name, partition count and total messages, with Refresh watermarks and Delete Topic (confirmed by typing 确认 on non-production connections or the exact Topic name on production; the name is selectable and has a one-click copy button, and the action always targets the connection of the current Topic tab).

- **Partitions** shows Partition, Leader, Replicas, ISR, ISR health, Start Offset, End Offset and exact message count, with four controlled actions: Add partitions (enter the new total, which must exceed the current count), Delete records (delete records before a given offset per partition or all partitions, advancing Log Start Offset), Skew diagnosis and Reassign replicas (opens the reassignment workspace for that Topic). The table computes its height from row count and scrolls internally when capped.
- **Skew diagnosis** computes each partition's message share and disk-size share (combined with `DescribeLogDirs`). A partition above 2x the average share is highlighted warning / critical with likely causes (key distribution, large-message concentration or both) and a per-partition table of counts, share, disk size, size share and status.
- **Partition distribution visualization** is a full-width read-only card at the top of the Partitions view. KPI tiles cover estimated total and delta, 0-100 balance, healthy ISR partitions and watermark span. A two-column grid holds the Broker x Partition matrix on the left (Leader / ISR replica / lagging replica / missing cells with hover details) and the skew summary on the right (one-line diagnosis, hottest partition, average share, skewed partitions and a throughput sparkline). A full-width bar chart along the bottom shows partition shares and highlights outliers. Clicking a matrix cell or bar jumps to Browse messages with that partition preselected.
- **Config** queries Topic config entries (value, source Topic / Default / Static Broker, type, read-only / sensitive flags, default value) with search, inline edit and Restore default. Saving opens a diff before committing incremental `AlterConfigs` and refreshing.
- **Browse messages** and **Send messages** are covered in the next section.

Create a Topic from the `+` beside the sidebar Topics group or "New Topic" on the overview Topics card; creation prefills partition, replication and retention defaults and validates name, partition count and replication factor.

## 4. Browsing, searching and sending messages

![Message browser with decoded JSON detail](screenshots/en/03-messages.png)

### Fetch controls

Browse messages is a read-only preview: it uses direct partition assignment, never joins a consumer group and never commits offsets.

- **Partition**: all partitions or one partition.
- **Start position**: `Latest` (latest N), `Earliest`, an explicit `Offset` or a `Timestamp` (milliseconds or `2026-01-02 15:04:05` / RFC3339).
- **Count**: up to 100000 records per fetch, further limited by a 48 MiB raw payload budget. `Latest` keeps the newest records when over budget; other positions keep earliest records and stop, always retaining at least one.
- **Streaming scan**: a bounded scan path supports up to 100,000 records. It keeps only matches (default cap 2000 records / 32 MiB) and streams progress (scanned, matched, kept, bytes read) with a Stop scan button. Every 8192 records it checks Go heap usage and stops early past a 200 MiB budget. The summary tags whether the scan cap, retention cap, memory budget or manual stop ended it.
- **Live consume**: starts at each partition's current Log End Offset without rewinding or committing. On start it clears the previous snapshot, keeps the latest records within the chosen count (default 100) and 48 MiB budget, merges background fetches into a fixed refresh cadence, writes the complete logical window to the tab's private disk cache and keeps only the newest 8 MiB hot slice in RAM. Background tail tabs write only to disk; switching back restores the newest hot slice without duplicates. The list follows the tail (scrolling up pauses follow, scrolling back resumes), received / retained counts are shown separately, and the cache file is deleted immediately when the tab closes.

### Memory budget and idle reclamation

- **Fetch buffers**: per-broker Fetch responses cap at 8 MiB, at most 2 concurrent fetches and a 64 MiB decompressed batch limit. Explicit `fetch.max.bytes` / `fetch.wait.max.ms` ExtraProperties still take precedence.
- **Preview window**: each message preview and live consumer tab retains at most 48 MiB of raw Key / Value / Headers; excess records are released oldest first and dropped records stop referencing their backing arrays.
- **Message disk cache**: switching away from a Topic tab writes its message window to a private file under the config directory's `cache/messages/` (`0700` directory, `0600` files) named by a hash of `(profileID, tabID)`, fully isolated per connection; file contents are encrypted with AES-256-GCM using a random key held only in process memory. Switching back restores previews and removes preview cache files; live tails keep the complete logical window on disk with only an 8 MiB hot slice in RAM. Cache files are deleted immediately on tab close, disconnect, app lock, backup restore, LRU eviction, window close and app quit, and any leftovers are removed at startup.
- **Idle reclamation**: after closing tabs, stopping live consume, disconnecting or finishing large exports, if 3 seconds pass with no new memory work, the app runs GC and returns idle heap to the OS. Startup defaults to `GOGC=50` and a 512 MiB soft memory limit unless `GOGC` / `GOMEMLIMIT` are set.
- **Zero idle background traffic**: warmed Kafka session clients close 5 seconds after their last operation, preventing franz-go periodic metadata refreshes while idle; switching back to a cached profile only reloads data that was actually evicted, and no Kafka or Prometheus refresh is issued without an explicit user-triggered operation.
- **One-click release**: the status bar Release button clears inactive connection caches (inactive Topic previews are first moved to their private disk cache, while the selected connection and active tab stay in memory), then calls `debug.FreeOSMemory` and reports freed bytes in the button hint and notification center. It is disabled while releasing and ignores clicks during cooldown.
- **Idle baseline**: at rest, process memory is dominated by the MyGo native window and graphics stack (about 80 MB working set / 115 MB private); the app's Go heap in an empty state is about 6 MB.

### Filtering and export

Filter mode supports Keyword (case-insensitive substring) and Regex (Go regex) over Key / Value / Headers, showing matched / total counts with live filtering and friendly regex errors. Value also tries matching the smart-decoded text (JSON, Protobuf, Avro, MsgPack, Base64, Gzip and more), so compressed or binary payload text can be filtered directly. With a filter active, export switches to "Export JSON / Export CSV" and covers only matches. Every message export (filtered exports, the CSV / JSON buttons and Save selected messages) emits only each record's raw Value, one value per line, matching command-line redirection output instead of wrapping Topic / Offset / Base64 metadata. The message list supports single click, Ctrl/Cmd-click toggling, Shift-click range selection and Ctrl/Cmd+A select-all; right-click "Save selected messages" exports selected records as TXT or JSON, and "Save single message" saves the clicked record's Key or Value.

### Message detail and search

The message detail inspector sits below the list and can be hidden or shown as a whole:

- Tabs switch between `Key / Headers / Message`. Message supports `Text / JSON / Hex / Base64 / XML / Auto` decoding; non-UTF8 binary falls back to a hex preview. `Auto` requires no Schema Registry and recognizes JSON, XML, Protobuf wire format, MsgPack, Avro Object Container Files (OCF) and Base64 / Gzip / Zlib / Bzip2 layers (including nested combinations such as Base64(Gzip(JSON))), falling back to hex when unknown.
- Top-right Copy copies the current section; Save as... saves the full current section to a file; Clone to send copies Key / Headers / Value and encodings (target partition automatic), switches to Send and shows a toast. Cloning never touches the cluster and works in read-only mode. The duplicate resend-to-original-partition action is intentionally removed.
- Messages over 64 KiB fold to a 16 KiB preview by default with Expand all / Collapse all in the header; Save as... always saves full content. Folding resets when selecting another message.
- Search message detail highlights every match in the current tab's visible sections, makes the active match prominent and scrolls it into view. Previous / next and Enter (next match) are supported, with an `N / M matches` or "No matches" status.

### Sending messages

Switch to Send message:

- **Target**: automatic partition assignment or a specific partition.
- **Key**: `Text / Hex / Base64`.
- **Value**: `Text / JSON / Hex / Base64`. JSON validates live, offers one-click 2-space formatting, and the protocol layer validates again before sending.
- **Headers**: key-value pairs written as text.
- **Single or batch**: 1-1000 records with `{i}` placeholder substitution; results show the actual Partition and Offset written.

## 5. Consumer groups and offset management

![Consumer group lag, trends and partition table](screenshots/en/04-group.png)

Click a consumer group under the sidebar Consumer groups group to open its detail tab:

- **Overview and trend card**: group summary and heartbeat merge into one compact card showing members, partition count, total lag, total committed offsets, total log end, Coordinator address and State; KPI columns use a fixed minimum width and never wrap.
- **Lag / TPS heartbeat**: with fewer than 2 samples a single centered empty line shows recorded samples and the window explanation instead of an empty chart. From 2 samples the header splits: title, trend pill and window note on the left; TPS, Lag delta and current lag on the right, above full-width Lag trend and Consumption rate (TPS) sparklines and a diagnosis (catching up / slowing down / suspected stall / steady). Samples are recorded into a local in-memory cache on each group list refresh or detail capture. Configure the window under Settings, Consumers and Topics, Lag heartbeat window (last 5 / 10 / 30 minutes); no Prometheus or Grafana is required. Sidebar group rows show mini sparklines. Disconnecting clears the sample cache.
- **Consumer group visualization (collapsible)**: a full-width card at the top shows a state pill (Stable / Rebalancing / Empty), total lag (highlighted past threshold), committed / log-end progress bar, member coverage, Lag delta (reusing the lag baseline snapshot, `-` when absent) and a one-line diagnosis. Below, Partition lag ranking and Member assignment swimlanes form an equal-height two-column grid. Ranking shows Top 3 by lag with expand / collapse and marks each row's bound Client ID or Unassigned; clicking a bar locates and highlights the matching partition in the lag table. Swimlanes show each member's partitions, marking idle members Unassigned. Use the chevron beside the title to collapse or expand.
- **Members**: Client ID, Host and assigned partitions. An `Empty` state collapses to a single "No active members" line, returning height to the lag table. The table sizes to content and caps at 12 rows (7 on narrow windows).
- **Partition lag**: per-partition Topic, Partition, Current Offset, Log End Offset, Lag, Lag delta and consumer member. Numeric columns are monospace, right-aligned and no-wrap; unset commits use muted italic. The fuzzy search matches Topic, partition, Current / Log End Offset, Lag, member and error text case-insensitively, supports space-separated multi-keyword AND, shows a hint on no match and clears when switching groups. Toolbar actions Save lag snapshot / View snapshots / Clear snapshot / Export JSON / Export CSV share height and spacing. The table sizes to content and scrolls inside.
- **Export**: JSON and CSV include group, State, export time (`exported_at` / `exported_at_ms`), totals and per-partition rows for external catch-up estimates.
- **Consumer-group list XLSX export**: clicking the sidebar consumer groups header opens that connection's full consumer-group list. Each row can be checked; the toolbar shows the selected count and an Export menu with "Export selected data to XLSX" and "Export all data to XLSX". The workbook contains group ID, state, members, Topic count, total lag, protocol type, protocol, group type, coordinator and error message; checked group IDs are isolated per connection.
- **Lag snapshots and persistence**: Save lag snapshot appends a snapshot and persists it to `lag_snapshots.json`, surviving restarts and restored on reload. Retention is set under Settings, Consumers and Topics, Lag snapshot retention (default 5, choices 1 / 3 / 5 / 10 / 20, max 50) and excess drops the oldest. The table adds a Lag delta column against the latest baseline (growth / decrease use semantic colors, new partitions tagged New) and a header shows baseline time, baseline total lag, current total lag and total delta. View snapshots opens a comparison dialog with per-partition baseline / current / delta and status (new partition / disappeared / increased / decreased / unchanged), plus interval statistics, write rate, consume rate, net catch-up rate and estimated ETA (no backlog / unreachable / duration) computed from stored snapshots, recent snapshot history and Export snapshot JSON / Clear snapshot. Deleting a group or connection cleans its snapshots.
- **Delete group**: the trash button after the name deletes inactive empty groups (disabled with a reason while members are active). Non-production connections require typing 确认; `prod` requires the exact consumer group ID (selectable with a one-click copy button), as does modifying offsets. Delete and offset actions stay bound to the origin connection even if the active connection switches, so same-named groups on other clusters are untouched. Deleting cleans the group's lag baseline.
- **Refresh current group**: the refresh button beside the group name reloads detail.
- **Edit offsets**: the pencil button expands the edit panel (collapsed by default, collapses on group switch). Pick a Topic (all or selected partitions) and target Earliest / Latest / an explicit Offset / Timestamp, or use Set offsets per partition to fill different targets with shortcuts Set all to Log End and Set all to Current. Submitting opens a high-risk confirmation (submitted offsets will be rewritten, per-partition details in the tooltip) listing Current / Log End / Lag / target (marking targets beyond Log End); execution shows success / failure totals and per-partition old to new values.

## 6. ACL management

Click ACL permissions under a connection to turn Kafka ACL command-line rules into a readable permission matrix:

- **Permission matrix**: the Filter ACL permissions box matches Principal / Host / resource type / resource name / pattern with space-separated multi-keyword AND. Each row is one `Principal / Host / Resource type / Resource name / Pattern` combination; columns cover Kafka's 9 operations: `read`, `write`, `describe`, `create`, `delete`, `alter`, `describe_configs`, `alter_configs`, `all`, with cells showing allowed, denied or unset.
- **One-click read-write grant**: enter Principal (required; auto-prefixed to `User:<name>`), Host (blank means `*`), resource type (Topic / Group / Cluster), resource name (Cluster is fixed to `kafka-cluster`) and pattern (Literal / Prefixed). Grant read-write adds Allow rules for `read / write / describe`; Revoke read-write (or the row action) removes those Allow rules without touching Deny or other operations.
- **Guards**: read-only connections disable and block ACL edits. `prod` connections require a confirmation dialog with the resource name, then apply and refresh the matrix. No rules shows "No ACL rules"; full explanations live in tooltips.

## 7. ksqlDB integration

Enter ksqlDB URL, username, password and optional skip-TLS-verify under ksqlDB integration (optional) in the connection dialog, or configure later from the sidebar ksqlDB node. The password is stored in `credentials.json` like Kafka SASL passwords.

- **Object browser**: browse Streams / Tables / Queries / Topics with counts. Streams and Tables run `DESCRIBE` to show field tables, read/write queries and stats; Queries show state, type, sinks, schema and SQL; Topics jump to the matching Kafka Topic tab.
- **SQL console**: `SELECT / WITH` streams through `/query` and appends rows live (up to 500 rows with a truncation hint, showing `queryId` and received rows, stoppable). `SHOW / DESCRIBE / CREATE / INSERT / DROP / TERMINATE` run through `/ksql` showing tables or command messages. The query log records start / finish, row counts and errors. Read-only connections allow read-only queries; write commands are blocked.
- **History and logs**: SQL, status, duration, rows, errors and recent logs persist to `ksqldb_history.json` (up to 100 entries) and can be loaded back or cleared; `/info` and `/healthcheck` are supported.

Without a configured ksqlDB URL the sidebar omits the ksqlDB group and all other features remain unaffected.

## 8. Batch connection governance

![Batch connection governance page with attribute edits](screenshots/en/06-governance.png)

Open the dedicated workspace page from Govern in the sidebar header, Batch governance in a connection or folder context menu, or Batch connection governance on empty tree space. The left side lists connections with search, select all, clear, per-row checkboxes and a selected count. The right side has six tabs:

| Tab | Capability and guards |
| --- | --- |
| Attribute edits | Batch set environment (keep / dev / test / staging / prod), read-only (keep / set read-only / set writable) and ZooKeeper timeout (1000-600000 ms). Preview affected connections lists the changes; disabling read-only or touching `prod` requires another high-risk confirmation click, while normal edits confirm directly. It only persists configuration and never connects, disconnects or reconnects. The selected-connection overview lists current environment, read-only state, timeout and folder |
| Batch rename | Prefix, suffix, sequence template (`{n}`, start number, digits) and find-replace (optional case-sensitive) with live old / new name previews. Duplicate names in a folder or invalid names block the whole batch; applying persists atomically without touching runtime |
| Connectivity check | Bounded concurrency of 6 and a 20s per-connection metadata handshake timeout, cancellable; live completed / total, healthy and failed counts with per-connection failures; the final summary (first 5 failures) goes to the notification center and debug log. It is a read-only probe |
| Topic config comparison | Pick baseline and target connections and an optional Topic keyword filter, then start or cancel a read-only comparison of partition count, replication factor, ISR, `min.insync.replicas` and Topic configs. Cells stack baseline above target with differences highlighted and mark baseline-only / target-only Topics; counts and duration are shown |
| Invalid connection cleanup | Scans local configuration only without connecting. Validation failures, invalid folder paths and duplicate names in a folder are listed; online connections are tagged Online and skipped until disconnected. Select connections and Preview cleanup impact; read-only or `prod` connections require another high-risk confirmation. Cleanup removes tabs, snapshots and isolated credentials together and persists once |
| Template import / export | Export selected, all, a folder or single connections as JSON templates that strictly strip passwords, tokens, auth headers and JAAS credentials. Import shows total, same-name conflicts, folders to create and production warnings inline; conflict strategies are Skip (keep existing), Rename (import as `name (2)` etc.) or Merge (overwrite config while keeping existing ID, name, folder, environment / read-only flags and saved credentials). Imports validate a 16 MiB limit, 3-level folder depth, 2000 connections / 200 folders and cycles, and scrub embedded credentials again |

Template files use the `kafkaduo-connection-template` JSON format and can be shared safely in teams or issues. Close returns to the workspace; opening settings, switching connection tabs or locking the app closes governance automatically.

## 9. Settings, language and in-app updates

![Settings center](screenshots/en/05-settings.png)

Click the gear anchor at the far right of the status bar to open settings. Settings is a workspace page, not a modal dialog: clicking empty space or the sidebar does not close it, connections remain browsable, and unsaved edits stay intact. The left side lists categories (General, Browsing, Consumers and Topics, Visualization, Logs, About) and a search box that jumps to matching categories; the right side stacks cards vertically and scrolls.

- **General**: appearance (theme and language, built-in or custom app icon, custom background image), display and layout (font, font size 80–140%, UI zoom 70–160%, window opacity 50–100%, sidebar position left / right; the three percentage fields are validated text inputs with unit hints and an individual reset to 100%, plus Reset defaults at the bottom for every setting), sidebar (hide internal Topics, sort order), tabs (max Topic tabs per connection 1–10, default 5), startup (auto-connect the last active connection), config directory, export / import preferences (preferences only, never passwords, app-lock hash or backup key), backup and restore, app lock. Themes are limited to follow-system (a half light / half dark mini window preview), Light and Dark, with Light as default; Light uses the OxideTerm Code Light palette and Dark uses OxideTerm Magnetite, legacy theme preferences migrate to their matching brightness, and the bottom status bar offers a one-click light/dark toggle. The workspace uses a unified borderless layout: divider lines between the top tab bar, sidebar folder footer, workspace detail area and bottom status bar are removed, leaving only a light gradient divider between the sidebar and workspace, and cards, tables and detail panels drop outer borders and extra separators. Every pane shares one background per mode: #f8f9fb in Light and #17191a in Dark. Changing theme updates chrome and native window appearance and persists to `preferences.json`; changing language switches the whole UI live and persists. Background images support local PNG / JPEG files (max 32 MiB, 8192×8192), are stored as `background_image` (`0600`) in the config directory, render panels and borders with translucent theme surfaces, and can be previewed or cleared in settings before applying or saving.
- **Browsing**: default fetch count, default start position, default filter mode, default decoding (`Text / JSON / Hex / Base64 / XML / Auto`), timestamp display (local / UTC / raw milliseconds), timezone (system / UTC / 30+ regions), and show detail by default after fetching. Applies to newly opened Topic tabs.
- **Consumers and Topics**: consumer lag highlight threshold, detail lag monitor threshold, Lag heartbeat window (last 5 / 10 / 30 minutes), Lag snapshot retention (default 5, max 50); new Topic defaults for partitions, replication factor, retention (`retention.ms`, default 168 hours), compression, cleanup policy and `min.insync.replicas` (blank follows cluster default).
- **Visualization**: optional monitoring metrics source URL supporting `{host}` / `{broker}` placeholders, for example `http://{host}:7071/metrics` or `http://127.0.0.1:9100/metrics`.
- **Logs**: debug mode toggle, log retention period (1–90 days, default 7), Compress & clean now, Report an issue (bundles logs and system info into a zip and opens a prefilled issue), log file path, compressed archive stats and preview, copy log, Export log..., Clear log and Open log directory. With debug mode on, CPU profile, Export heap profile and Export goroutine profile buttons also appear (section 11).
- **About**: current version, config directory, Open config directory, in-app changelog and open-source licenses, and online updates (channel stable / pre-release, custom update URL, access token, download mirror, auto-check and Check for updates; new versions download in-app and install in place; packages are verified against the official SHA-256 checksum and mirrors must use `https://`; downloads use a private staging directory, archive extraction rejects symlink/path traversal, and access tokens are sent only to HTTPS update hosts with redirect downgrade protection).

App lock lives under General: set, change or clear the app lock password (at least 4 characters, only a salted hash is saved in `credentials.json`), choose an idle auto-lock timeout (1 / 5 / 15 / 30 / 60 minutes or off, default off, requires a password), or click Lock now. The lock anchor at the far right of the status bar locks at any time. Locking immediately closes settings and governance, disconnects all connections, clears tabs, runtime data and consumer lag snapshots, and shows only the lock screen; unlock with the password or Enter (Touch ID / Windows Hello where supported).

## 10. Backup, restore and credential security

- **Backup** saves all connection configs, SASL passwords, `sasl.jaas.config`, ksqlDB credentials, preferences and update token into one JSON backup. Use Backup now to write under `backups/` in the config directory or Save as JSON....
- **Post-quantum encryption**: once a backup key is configured in settings, backups are encrypted with ML-KEM-768 + AES-256-GCM (Argon2id derives the seed, encapsulation yields a shared secret, HKDF-SHA3-256 derives the AES-256 key, then AES-256-GCM encrypts; legacy SHAKE256 backups still decrypt). The key is stored only in the `0600` `credentials.json` and never in the backup file. Without a key the backup is plain JSON.
- **Auto backup**: on by default, every 24 hours, keeping 7 copies and rotating out older ones.
- **Restore**: paste backup JSON or pick a file, supporting encrypted backups and legacy plain exports. Restore first disconnects everything, closes tabs and clears runtime data, then replaces config, credentials and preferences; it never auto-connects afterwards. Corrupt, truncated, malformed or over-64 MiB backups are rejected while leaving the current workspace untouched. Encrypted backups need the same key (or a configured backup key).
- **Credential isolation**: SASL passwords, `sasl.jaas.config`, ksqlDB passwords, update tokens, backup keys and the app-lock hash live only in `credentials.json` (`0600` on Unix, DPAPI-encrypted on Windows). `connections.json`, exports, connection templates and default backups never contain plaintext passwords.

## 11. Debugging and troubleshooting

Turning on Debug mode in Settings, Logs records connection, refresh, fetch, live consume, send, Topic config, consumer group, offset edit, connectivity test and error logs (never passwords or tokens) to `debug.log` with a 1000-line in-memory buffer. When `debug.log` exceeds 4 MiB or a new day starts it is compressed into `debug-<time>.log.gz` (`0600`) and the active log is cleared; archives older than the retention window, beyond 200 files or above 64 MiB total are pruned automatically, and Compress & clean now triggers maintenance manually. Protocol-layer debug hooks also record:

- `bootstrap.servers` parsing and final seed list;
- ZooKeeper switch, chroot, node registration and resolved addresses;
- raw Metadata broker list;
- every dial's original address, DNS result, rewrite candidates and duration;
- raw errors for each operation.

With debug mode on, Logs also offers performance profiles: CPU profile (choose 1-60 seconds, default 10, disabled with a "sampling..." label meanwhile), Export heap profile and Export goroutine profile. Each export verifies gzip / text headers and writes to the debug log for reporting stalls or memory issues.

Troubleshooting quick reference:

| Symptom | What to check |
| --- | --- |
| `127.0.0.1:9092` connection refused / timeout | Broker metadata or ZooKeeper returned a loopback address. Ensure `bootstrap.servers` or `zk_hosts` uses reachable remote addresses or check the rewrite candidates in the debug log; for Kubernetes check named listeners (EXTERNAL) and port mapping |
| Connectivity test fails but the port is reachable | Test connectivity probes TCP only; use Test connection for handshake details (SASL mechanism, credentials, TLS, authorization) or run Connectivity check in batch governance |
| SASL authentication failure | Verify protocol and mechanism match; with JAAS confirm `PlainLoginModule` / `ScramLoginModule` match the cluster config |
| A consumer group stays Empty | It has no active members; committed offsets and lag remain viewable and editable |
| Online updates show nothing | Auto-check is off by default; check manually under Settings, About, Online updates. Custom update sources must return the documented JSON format |
| Garbled message detail | Switch the Message tab to `Auto` or JSON / Hex / Base64 / XML; Auto recognizes JSON, Protobuf, Avro, MsgPack, Base64 and Gzip, and non-UTF8 data falls back to hex |
| Fetching millions of messages stalls | Counts above 100000 use streaming scan, keeping only matches under the 200 MiB heap budget; stop any time |
| Content clipped or large blank areas | Cards and tables compute height from content and scroll inside; narrow windows below 1180px fold secondary rows. Enlarge the window or narrow results with filters |

See the [README](../README.md) for architecture, builds and directory layout, and [CHANGELOG](../CHANGELOG.md) for release history.

## 12. Partition reassignment and LogDirs analysis

### Partition reassignment

![Partition reassignment workspace with distribution matrix, change preview, progress and cancel](screenshots/en/09-reassign.png)

Partition reassignment is a standalone high-risk write tab, isolated per connection. Open it from Reassign replicas... in the Topic partitions pane, the sidebar Topic context menu, or the overview health strip / inline anomaly detail; the Topic context is filled in automatically. It is different from Add partitions (which changes the number of partitions): reassignment keeps the partition count and replication factor fixed and only moves replicas between brokers.

- **Choose a Topic and distribution matrix**: choosing a Topic loads brokers, current partition assignments and in-flight reassignments. Matrix rows are partitions and columns are brokers; `Leader` marks the target leader, `Replica` marks other target replicas, `+` marks a broker without a target replica, and a partition already being reassigned is tagged and its cells disabled. Clicking a cell toggles a target replica in a local draft only.
- **Change preview**: the replication factor must stay the same. Duplicate brokers, unknown brokers, empty targets and in-flight partitions produce inline errors without generating changes. Valid changes list per-partition `From -> To` with `+added` / `-removed`; Reset draft clears local edits and the preview.
- **Confirmation and guards**: both execute and cancel open a confirmation dialog listing the Topic and affected partitions. Read-only connections disable execute / cancel in the UI and are rejected again by the state layer and the Kafka `GuardWrite` layer. `prod` connections require typing the Topic name (`RequiresTypedConfirm` includes reassignment).
- **Progress polling and cancellation**: after submission the workspace polls in-flight reassignments every second and shows per-partition progress; Cancel reassignment... opens a confirmation and submits CancelAssign. While executing or cancelling, the Topic selector, matrix and refresh are locked; closing the tab, disconnecting or WSClock evicting idle connection caches discards late callbacks by operation generation and stops polling.

### LogDirs analysis page

![LogDirs disk directory analysis with broker filter, path search, sorting and usage tiles](screenshots/en/08-logdirs.png)

Click View all directories on the overview disk card to open the standalone LogDirs tab (isolated per connection). The top offers a Broker filter, a case-insensitive directory path search, a sort field (Usage / Log size / Partitions / Broker) and an ascending / descending toggle. Columns show Broker, directory, log size, volume capacity, usable space, usage, partitions and state (Normal / Cordoned / Error). Clicking a directory row lists the largest topics occupying it (size, directory share and partitions, with a rest-summary past eight topics).

- **Partial-failure tolerance**: when `DescribeLogDirs` fails on some brokers, a warning banner lists the failed nodes and the remaining directories can still be filtered, searched and sorted. Old clusters that do not support the API show an explicit notice instead of an empty table.
- **Unknown capacity**: Kafka versions below 3.3 or remote storage do not report volume capacity; usage and usable space show `-` with "Capacity unknown (Kafka < 3.3 or remote storage)".
- **Dynamic height**: the table shrinks with row count, caps at 12 rows (7 on narrow windows) and scrolls inside; a failed refresh shows an error above the retained old table so data stays usable for retry.
