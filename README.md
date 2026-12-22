# KafkaDuo

**A fast, native cross-platform Apache Kafka desktop client, built with Go and MyGo Native UI.**

[![Version](https://img.shields.io/badge/version-0.1.5-blue)](https://github.com/ahxwd/kafkaduo/releases)
[![Go](https://img.shields.io/badge/Go-1.27-00ADD8)](https://go.dev)
[![Platform](https://img.shields.io/badge/platform-macOS%20%7C%20Windows%20%7C%20Linux-lightgrey)](#download)
[![License](https://img.shields.io/badge/license-AGPL--3.0-blue)](LICENSE)

English | [简体中文](README.zh-CN.md)

![KafkaDuo cluster overview](docs/screenshots/en/01-overview.png)

KafkaDuo brings everyday Kafka operations into one native desktop window: inspect clusters, browse and send messages, tune topics, catch up consumer groups, run ksqlDB queries and manage ACLs. It is a single self-contained binary rendered directly by the GPU — no Electron, no browser engine, no cgo.

## Why KafkaDuo

- **Native and lightweight** — Go + [MyGo](https://github.com/egoist/mygo) Native UI, GPU-rendered, pure Go without cgo; merged top chrome row with aligned icon actions and a workspace-top environment guard line, compact status bar with live RSS / CPU and one-click memory release, and a two-column overview grid that adapts from 1040px windows upward.
- **Connect your way** — Broker bootstrap or ZooKeeper discovery, `PLAINTEXT` / `SASL_PLAINTEXT` / `SASL_SSL` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), JAAS import, TLS options and Kafka `0.10.0`–`3.7`; organize up to 2000 connections in three-level nested folders with batch connect / one-click disconnect (session data discarded without saving), inline folder creation at the sidebar bottom, progress and cancel.
- **Messages without friction** — read-only preview, live consume, filtered fetch, send and duplicate; smart `Auto` decoding for JSON, XML, Protobuf, MsgPack, Avro OCF, Base64, Gzip and more; tab management with close-left / close-right and an all-tabs filtered switcher.
- **Built for scale** — byte-budgeted fetching and a low-memory streaming scanner that handles up to 10,000,000 records without holding them all in memory; a WSClock memory scheduler hands idle connection state back and rehydrates it on demand, with isolated 90-point metric history rings.
- **See what is wrong** — partition watermarks, broker × partition matrix, partition skew diagnosis, cluster health, disk usage and optional Prometheus resource metrics.
- **Consumer groups under control** — lag / TPS trends, lag snapshots with catch-up estimates, per-partition offset reset and empty group cleanup.
- **Safe by default** — environment badges, read-only connections, confirmations for destructive actions, credentials kept in a `0600` file on Unix and DPAPI-encrypted on Windows, optional post-quantum encrypted backups (ML-KEM-768 + AES-256-GCM with Argon2id key derivation) and app lock with Touch ID / Windows Hello. In-app updates verify every package against the official SHA-256 checksum and only accept HTTPS mirrors.
- **Makes it yours** — themes grouped into light and dark sections, built-in or custom app icons, fonts, text size, zoom, window opacity and full English / 中文 interface switching.

## Screenshots

| Topic & partition insights | Message browser & inspector |
| --- | --- |
| ![Topic partitions and distribution](docs/screenshots/en/02-topic.png) | ![Message browser with decoded JSON detail](docs/screenshots/en/03-messages.png) |
| **Consumer groups** | **Settings center** |
| ![Consumer group lag, trends and partition table](docs/screenshots/en/04-group.png) | ![Settings: themes, icon, language and display options](docs/screenshots/en/05-settings.png) |

## Download

Prebuilt binaries are published on the [Releases](https://github.com/ahxwd/kafkaduo/releases) page:

| Platform | Installer (install required) | Portable (no install) | Notes |
| --- | --- | --- | --- |
| macOS (Apple Silicon) | `kafkaduo-0.1.5-arm64.dmg` | `kafkaduo-0.1.5-arm64-portable.zip` | `.dmg`: drag `KafkaDuo.app` to Applications; portable: unzip and run `KafkaDuo.app` |
| macOS (Intel) | `kafkaduo-0.1.5-amd64.dmg` | `kafkaduo-0.1.5-amd64-portable.zip` | `.dmg`: drag `KafkaDuo.app` to Applications; portable: unzip and run `KafkaDuo.app` |
| Windows | `kafkaduo-setup-0.1.5-amd64.exe` | `kafkaduo-0.1.5-windows-amd64-portable.zip` | NSIS installer; portable: unzip and run `KafkaDuo/KafkaDuo.exe` |
| Linux | `kafkaduo_0.1.5_amd64.deb`, `kafkaduo-0.1.5-1.x86_64.rpm` | `kafkaduo-0.1.5-linux-amd64.tar.gz` | x86_64 packages; portable: extract and run `./kafkaduo` |

Older releases and their release notes are available on the [Releases](https://github.com/ahxwd/kafkaduo/releases) page.

## Quick start

1. Create a connection with your `bootstrap.servers` (or enable ZooKeeper discovery and fill in `zk_hosts` / `chroot`).
2. Pick the security protocol and credentials, optionally test connectivity, then save.
3. Double-click the connection in the sidebar to connect; the cluster overview opens automatically.
4. Expand the connection to browse Topics, consumer groups, ACLs and ksqlDB, or use the search boxes to filter.

Full walkthroughs and shortcuts live in the [User Guide](docs/guide.md).

## Build from source

Requires Go 1.27.3 or newer and the MyGo CLI toolchain pinned by `go.mod`.

```bash
go mod download
go run .                          # run directly
go test ./...                     # unit, protocol and headless UI tests
./scripts/build-all.sh            # package installer and portable build for the current platform only
./scripts/build-all.sh linux/amd64  # build a single target only (optional)
```

On macOS, `scripts/build-all.sh` produces separate Apple Silicon and Intel `.dmg` installers and `-portable.zip` archives (containing `KafkaDuo.app`); on Windows it produces the NSIS `.exe` installer and a portable `.zip` (containing `KafkaDuo/KafkaDuo.exe` plus its resources); on Linux it produces the `.deb` / `.rpm` packages and a portable `tar.gz` (extract and run `./kafkaduo`). Only installer and portable package files are kept under `build/`.

## Data and security

KafkaDuo stores everything locally under `os.UserConfigDir()/KafkaDuo` (override with `KAFKADUO_HOME`):

- `connections.json` — connection settings, never passwords.
- `credentials.json` (`0600` on Unix; DPAPI-encrypted on Windows) — SASL passwords, `sasl.jaas.config`, ksqlDB credentials, app-lock hash and backup key.
- `preferences.json`, `lag_snapshots.json`, `ksqldb_history.json`, `backups/`.

Backups can be encrypted with a key you hold; without that key the ciphertext cannot be recovered.

## Documentation

- [User Guide](docs/guide.md) — every screen and workflow in detail.
- [Changelog](CHANGELOG.md) — also available inside the app (Settings → About → Changelog).
- [Issues](https://github.com/ahxwd/kafkaduo/issues) — bug reports and feature requests. When debug mode is on, Settings → Logs can bundle logs and system info into a zip and open a prefilled issue.

## Contributing

Pull requests are welcome. For larger changes, please open an issue first. Keep the protocol layer independent of the UI, never leak credentials into logs or exports, and run `gofmt`, `go vet ./...`, `go tool mygo vet .` and `go test ./...` before submitting.

## Acknowledgements

- [franz-go](https://github.com/twmb/franz-go) — pure Go Kafka client.
- [MyGo](https://github.com/egoist/mygo) — native Go UI and window runtime.
- [go-zookeeper](https://github.com/go-zookeeper/zk) — ZooKeeper client.

## License

[GNU Affero General Public License v3.0](LICENSE) (AGPL-3.0-or-later).

Third-party dependency licenses and attributions are listed in
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) and can be verified with
`./scripts/check-licenses.sh`.
