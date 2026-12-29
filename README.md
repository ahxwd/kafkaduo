# KafkaDuo

**A fast, native cross-platform Apache Kafka desktop client, built with Go and MyGo Native UI.**

[![Version](https://img.shields.io/badge/version-0.2.2-blue)](https://github.com/ahxwd/kafkaduo/releases)
[![Go](https://img.shields.io/badge/Go-1.27-00ADD8)](https://go.dev)
[![Platform](https://img.shields.io/badge/platform-macOS%20%7C%20Windows%20%7C%20Linux-lightgrey)](#download)
[![License](https://img.shields.io/badge/license-AGPL--3.0-blue)](LICENSE)

English | [简体中文](README.zh-CN.md)

![KafkaDuo cluster overview](docs/screenshots/en/01-overview.png)

KafkaDuo brings everyday Kafka operations into one native desktop window: inspect clusters, browse and send messages, tune topics, catch up consumer groups, run ksqlDB queries and manage ACLs. It is a single self-contained binary rendered directly by the GPU — no Electron, no browser engine, no cgo.

## Why KafkaDuo

- **Native and lightweight** — Go + [MyGo](https://github.com/egoist/mygo) Native UI, GPU-rendered, pure Go without cgo; merged top chrome row with aligned icon actions and a workspace-top environment guard line, compact status bar with live RSS / CPU and one-click memory release, a Cmd/Ctrl+K command palette for connections, Topics, groups, tabs and actions, and a two-column overview grid that adapts from 1040px windows upward. Cards, tables and detail panels size to their content — empty and single-row states collapse instead of leaving blank space, long lists cap and scroll, and narrow windows fold secondary rows first — with concise action-first copy whose explanations live in tooltips.
- **Connect your way** — Broker bootstrap or ZooKeeper discovery, `PLAINTEXT` / `SASL_PLAINTEXT` / `SASL_SSL` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), JAAS import, TLS options and Kafka `0.10.0`–`3.7`; organize up to 2000 connections and 200 folders in three-level nested folders with batch connect / one-click disconnect (session data discarded without saving), inline folder creation at the sidebar bottom, progress and cancel.
- **Efficient sidebar workflows** — Ctrl/Shift multi-select connection rows and batch-drag the selection into folders, with reactive folder counts that include nested descendants; click sidebar Topics / consumer groups to open a full searchable list for that connection and jump from a row to its detail, or check Topics / consumer groups and export selected/all rows to XLSX; top tabs of each cluster are grouped together with a cluster header; clicking any tab or header switches the active cluster and tab; hover top tabs to see the owning cluster/connection details, and read expanded child rows indented clearly past their section chevron.
- **Batch governance** — a dedicated workspace page for bulk connection operations: batch environment / read-only / ZooKeeper-timeout edits with affected preview and risk confirmation, batch rename (prefix, suffix, sequence template or find-replace) with live conflict checks, bounded connectivity checks that report to the notification center, read-only Topic config comparison across two connections, invalid connection cleanup, and credential-free JSON template import / export with skip / rename / merge conflict strategies.
- **Messages without friction** — read-only preview, live consume, filtered fetch, send and duplicate; Ctrl/Shift/Ctrl+A multi-select with right-click Save selected messages or Save single message Key/Value (all message exports write raw Values one per line, like command-line redirection); smart `Auto` decoding for JSON, XML, Protobuf, MsgPack, Avro OCF, Base64, Gzip and more; tab management with close-left / close-right and an all-tabs filtered switcher.
- **Built for scale** — byte-budgeted fetching and a low-memory streaming scanner that handles up to 100,000 records without holding them all in memory; a WSClock memory scheduler hands idle connection state back and rehydrates it on demand, with isolated 90-point metric history rings; each connected profile reuses one warmed Kafka session client while active and closes it 5 seconds after the last operation so idle time produces zero background Kafka traffic (previews/scan fetches stay exclusive), and memory accounting is linear and cached per connection.
- **See what is wrong** — partition watermarks, broker × partition matrix, partition skew diagnosis, cluster health, disk usage and optional Prometheus resource metrics.
- **Health, Controller and LogDirs insights** — read-only Topic / partition health checks classify Offline, Under-replicated and Leader-skewed partitions with overview diagnostic counters, Topics filters, sidebar badges and inline anomaly details; the Brokers table marks the current Controller and posts changes to the notification center; the overview disk card drills down into a standalone LogDirs tab with broker filter, path search, usage sorting and partial-failure tolerance.
- **Partition reassignment workspace** — a dedicated high-risk tab opened from the Topic partitions pane, sidebar context menu or health strip: a Broker × partition matrix with live draft preview, confirmation dialogs, per-second progress polling and confirmed cancellation; read-only connections are blocked in UI, state and kafka layers, `prod` requires typing the Topic name, in-flight requests lock the topic context, and stale callbacks are discarded on tab close, reset or WSClock eviction.
- **Consumer groups under control** — lag / TPS trends, lag snapshots with catch-up estimates, per-partition offset reset and empty group cleanup.
- **Safe by default** — environment badges, read-only connections, confirmations for destructive actions (non-production deletes require typing 确认; production Topic / empty consumer-group deletion requires the exact resource name, shown selectable with one-click copy), per-connection isolation for every modify/delete operation so switching connections can never affect same-named resources on another cluster, credentials kept in a `0600` file on Unix and DPAPI-encrypted on Windows, optional post-quantum encrypted backups (ML-KEM-768 + AES-256-GCM with Argon2id key derivation) and app lock with Touch ID / Windows Hello. In-app updates verify every package against the official SHA-256 checksum, accept only HTTPS mirrors, download through private staging files and reject symlink/path-traversal archives; update tokens and ksqlDB Basic Auth are restricted to trusted HTTPS origins with redirect downgrade protection, and exported message/snapshot files use `0600` permissions.
- **Makes it yours** — custom window background image, themes grouped into light and dark sections (including Nord, Dracula, Tokyo Night, Catppuccin, Solarized Light and Gruvbox Dark), built-in or custom app icons, fonts, text size, zoom and window opacity with validated percent inputs and one-click reset, and full English / 中文 interface switching.
- **Diagnose deep** — debug mode adds a live log preview, log export and CPU / heap / goroutine pprof captures with file validation; debug logs are compressed into gzip archives with configurable 1–90 day retention and automatic or manual cleanup to keep disk use bounded.

## Screenshots

| Topic & partition insights | Message browser & inspector |
| --- | --- |
| ![Topic partitions and distribution](docs/screenshots/en/02-topic.png) | ![Message browser with decoded JSON detail](docs/screenshots/en/03-messages.png) |
| **Consumer groups** | **Settings center** |
| ![Consumer group lag, trends and partition table](docs/screenshots/en/04-group.png) | ![Settings: themes, icon, language and display options](docs/screenshots/en/05-settings.png) |
| **Batch connection governance** | **Connection dialog** |
| ![Batch connection governance page with attribute edits](docs/screenshots/en/06-governance.png) | ![New connection dialog with discovery, auth and extra properties](docs/screenshots/en/07-connection.png) |
| **Topic / partition health checks** | **LogDirs analysis** |
| --- | --- |
| ![Topic and partition health checks with anomaly strip, badges and counters](docs/screenshots/en/10-health.png) | ![LogDirs analysis tab with broker filter, path search, sorting and usage tiles](docs/screenshots/en/08-logdirs.png) |
| **Partition reassignment workspace** | **Bilingual docs page** |
| ![Partition reassignment workspace with distribution matrix, change preview, progress and cancel](docs/screenshots/en/09-reassign.png) | [Open the online User Guide](https://kafkaduo.pages.dev/docs) for every screen and workflow (简体中文版: [中文文档](https://kafkaduo.pages.dev/zh/docs)) |

## Download

Releases are published on the [Releases](https://github.com/ahxwd/kafkaduo/releases) page. Every platform publishes an installable package, a portable no-install package and a self-contained standalone binary.

| Platform | Installer | Portable (no install) | Standalone binary |
| --- | --- | --- | --- |
| macOS (Apple Silicon) | `kafkaduo-<version>-macos-arm64.dmg` | `kafkaduo-<version>-macos-arm64-portable.zip` (`KafkaDuo.app`) | `kafkaduo-<version>-macos-arm64` |
| macOS (Intel) | `kafkaduo-<version>-macos-amd64.dmg` | `kafkaduo-<version>-macos-amd64-portable.zip` (`KafkaDuo.app`) | `kafkaduo-<version>-macos-amd64` |
| Windows | `kafkaduo-<version>-windows-amd64-setup.exe` | `kafkaduo-<version>-windows-amd64-portable.zip` | `kafkaduo-<version>-windows-amd64.exe` |
| Linux | `kafkaduo-<version>-linux-amd64.deb` / `kafkaduo-<version>-linux-amd64.rpm` | `kafkaduo-<version>-linux-amd64-portable.tar.gz` | `kafkaduo-<version>-linux-amd64` |

Older releases and release notes remain available on [Releases](https://github.com/ahxwd/kafkaduo/releases).

## Quick start

1. Create a connection with your `bootstrap.servers` (or enable ZooKeeper discovery and fill in `zk_hosts` / `chroot`).
2. Pick the security protocol and credentials, optionally test connectivity, then save.
3. Double-click the connection in the sidebar to connect; the cluster overview opens automatically.
4. Expand the connection to browse Topics, consumer groups, ACLs and ksqlDB, or use the search boxes to filter.

Full walkthroughs and shortcuts live in the [User Guide](docs/guide.en.md) and the online [docs page](https://kafkaduo.pages.dev/docs).

## Build from source

Requires Go 1.27.3 or newer and the MyGo CLI toolchain pinned by `go.mod`.

```bash
go mod download
go run .                          # run directly
go test ./...                     # unit, protocol and headless UI tests
./scripts/build-all.sh            # build standalone, portable and installer packages for the host platform
./scripts/build-all.sh linux/amd64  # build a single target only (optional)
```

Every target produces the standalone binary, portable package and installer package under `build/<goos>-<arch>/`: macOS gets a `.dmg` installer, a portable `.zip` containing `KafkaDuo.app`, and a standalone binary; Windows gets a setup `.exe` installer, a portable `.zip`, and a standalone `.exe`; Linux gets `.deb`/`.rpm` installers, a portable `.tar.gz`, and a standalone binary. Every published filename includes its platform (`macos`, `windows`, `linux`) and architecture so release assets are unambiguous. MyGo staging files, desktop entries and standalone icon files are discarded, so an independent `kafkaduo.icon`/`icon.png` is not shipped.

## Data and security

KafkaDuo stores everything locally under `os.UserConfigDir()/KafkaDuo` (override with `KAFKADUO_HOME`):

- `connections.json` — connection settings, never passwords.
- `credentials.json` (`0600` on Unix; DPAPI-encrypted on Windows) — SASL passwords, `sasl.jaas.config`, ksqlDB credentials, app-lock hash and backup key.
- `preferences.json`, `lag_snapshots.json`, `ksqldb_history.json`, `backups/`.
- `cache/messages/` — private (`0700` directory, `0600` files) per-tab message spill cache used when Topic tabs are inactive or a live tail exceeds its in-memory hot slice. Each tab gets an AES-256-GCM key derived from an in-memory per-process secret and `(profileID, tabID)` (the secret is never persisted), and filenames are opaque hashes of the same pair so connections never share or decrypt each other's cache files. Files are deleted immediately when their tab is closed, disconnected, locked, evicted, the window closes or the app exits; any leftover cache files are removed at startup.

Backups can be encrypted with a key you hold; without that key the ciphertext cannot be recovered.

## Documentation

- [User Guide](docs/guide.en.md) — every screen and workflow in detail (also published as a standalone page at [kafkaduo.pages.dev/docs](https://kafkaduo.pages.dev/docs); Chinese guide: [docs/guide.md](docs/guide.md) and [/zh/docs](https://kafkaduo.pages.dev/zh/docs)).
- [Architecture](ARCHITECTURE.md) — project layering, per-cluster session/memory isolation, safety guards and release flow.
- [QA Test Plan](docs/qa-test-plan.md) — test matrix, 2/20/200-cluster isolation matrix, guard anti-bypass gates and release blocking rules.
- [Test Case Generation & Pre-release Testing Rules](docs/qa-test-case-rules.md) — test cases must be generated/updated before every release or update, and can also be triggered by users on demand; current cases: [v0.2.2 test cases](docs/test-cases-v0.2.2.md) and [v0.2.2 test report](docs/test-report-v0.2.2.md).
- [Changelog](CHANGELOG.md) — also available inside the app (Settings → About → Changelog).
- [Issues](https://github.com/ahxwd/kafkaduo/issues) — bug reports and feature requests. When debug mode is on, Settings → Logs can bundle logs and system info into a zip and open a prefilled issue.

## Contributing

Pull requests are welcome. For larger changes, please open an issue first. Keep the protocol layer independent of the UI, never leak credentials into logs or exports, and run `gofmt`, `go vet ./...`, `go tool mygo vet .`, `go test ./...` and `./scripts/check-licenses.sh` before submitting (`./scripts/qa-gate.sh` chains them all, including `-race`).

## Acknowledgements

- [franz-go](https://github.com/twmb/franz-go) — pure Go Kafka client.
- [MyGo](https://github.com/egoist/mygo) — native Go UI and window runtime.
- [go-zookeeper](https://github.com/go-zookeeper/zk) — ZooKeeper client.

## License

[GNU Affero General Public License v3.0](LICENSE) (AGPL-3.0-or-later).

Third-party dependency licenses and attributions are listed in
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) and can be verified with
`./scripts/check-licenses.sh`.
