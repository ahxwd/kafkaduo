# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

## v0.2.2 (2026-12-29)

### English

#### Installer-first in-app updates
- **Correct update package selection**: About → Update now now chooses the installer package matching the current release artifacts instead of the portable package. On macOS it picks the architecture-matched `kafkaduo-<version>-macos-<arch>.dmg` first, falling back to the portable zip or standalone binary only when no dmg is published. Windows keeps selecting `kafkaduo-<version>-windows-<arch>-setup.exe`, and Linux keeps selecting the self-installable `kafkaduo-<version>-linux-<arch>-portable.tar.gz` because `.deb` / `.rpm` packages require a system package manager. Legacy and partial release asset names remain supported as fallbacks.

#### Native macOS window controls
- **Use AppKit traffic lights**: macOS now keeps the native close, minimize and zoom buttons over the hidden title bar instead of drawing custom red / yellow / green dots. This removes the click ghosting artifact and keeps native hover, press, full-screen and modal behavior consistent in the main window, lock screen and dialogs.

#### Quality
- Updated update-asset selection tests for current platform-named artifacts and duplicates, and macOS layout tests for the reserved native traffic-light slot. `./scripts/qa-gate.sh` passes build, vet, MyGo vet, tests, race tests and license checks.

### 中文

#### 应用内更新优先选择安装版
- **正确的更新包选择**：「关于 → 立即更新」现在按当前发布产物优先选择安装版，而不是便携版。macOS 优先选择与当前架构匹配的 `kafkaduo-<version>-macos-<arch>.dmg`，仅在缺少 dmg 时回退到便携 zip 或单文件二进制；Windows 继续优先选择 `kafkaduo-<version>-windows-<arch>-setup.exe`；Linux 继续选择可应用内自动覆盖的 `kafkaduo-<version>-linux-<arch>-portable.tar.gz`（`.deb` / `.rpm` 需由系统包管理器安装）。同时兼容旧版与不完整发布资产命名作为回退。

#### macOS 原生窗口控制按钮
- **改用 AppKit 原生交通灯**：macOS 在隐藏标题栏上保留系统原生的关闭、最小化与缩放按钮，不再自绘红 / 黄 / 绿圆点。修复点击虚影问题，并让主窗口、锁屏与弹窗中的原生悬停、按压、全屏与模态行为保持一致。

#### 质量
- 补充当前平台命名资产及重复产物的更新包选择测试，以及 macOS 原生交通灯安全区的布局测试；`./scripts/qa-gate.sh` 的 build、vet、MyGo vet、测试、竞态测试与许可证检查全部通过。
