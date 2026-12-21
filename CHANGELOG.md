# KafkaDuo Changelog

English release notes come first, followed by the Chinese version. This file only contains the current release; older release notes live on previous GitHub Releases: https://github.com/ahxwd/kafkaduo/releases
本文件仅保留本次发布的更新日志，英文在前、中文在后；历史版本说明请查看之前的 GitHub Releases：https://github.com/ahxwd/kafkaduo/releases

## License update (2026-12-22)

### English

#### License and compliance
- **License switched to AGPL-3.0**: KafkaDuo is now licensed under the GNU Affero General Public License v3.0 (AGPL-3.0-or-later). The repository root `LICENSE` contains the full AGPL v3.0 text.
- **Third-party notices**: added `THIRD_PARTY_NOTICES.md` documenting the license attribution of all upstream Go dependencies (including `github.com/twmb/franz-go` under BSD-3-Clause and `github.com/egoist/mygo` under MIT), with full license texts. Added `scripts/check-licenses.sh` to verify direct and indirect dependencies declared in `go.mod`, plus additional transitive modules in the module graph.
- **Source headers**: added a short AGPL-3.0 copyright and SPDX header to Go source files while preserving existing build tags and package comments.
- **UI and docs**: updated README badges and license sections, the in-app About page license tooltip/description, and this changelog.

### 中文

#### 开源协议与合规声明
- **开源协议切换为 AGPL-3.0**：KafkaDuo 现采用 GNU Affero General Public License v3.0（AGPL-3.0-or-later）。仓库根目录 `LICENSE` 已替换为完整的 AGPL v3.0 文本。
- **第三方依赖声明**：新增 `THIRD_PARTY_NOTICES.md`，记录全部上游 Go 依赖的许可归属（包括 BSD-3-Clause 的 `github.com/twmb/franz-go` 与 MIT 的 `github.com/egoist/mygo`），并附带完整许可证文本；新增 `scripts/check-licenses.sh`，用于核查 `go.mod` 直接 / 间接依赖及模块图中的其他传递依赖。
- **源码版权头**：为主要 Go 源码文件补充简短的 AGPL-3.0 版权与 SPDX 头，保留原有构建标签与包注释风格。
- **界面与文档**：同步更新 README 徽章与许可证章节、应用内「关于」页的协议展示文案，以及本更新日志。

## v0.1.5 (2026-12-21)

### English

#### In-app updates
- **Download and install inside the app**: the update dialog no longer opens the browser. Clicking **Update now** downloads the package for the running platform in the background (portable zip on macOS, setup installer on Windows, portable tarball on Linux), shows download progress and the install phase, and then overwrites the installed copy in place — on macOS the new `KafkaDuo.app` replaces the old bundle, on Linux the portable directory is updated file by file, and on Windows a detached helper waits for the app to exit and runs the silent installer (or unpacks the portable zip). Restart from the success banner to launch the new version.
- **Mirror acceleration**: the update card adds an optional **Download mirror** field. Enter a prefix mirror such as `https://gh-proxy.com/` (the release URL is appended) or a template such as `https://mirror.example.com/?url={url}`. Downloads try the mirror first and automatically fall back to GitHub direct when it fails; leaving the field empty downloads directly. The value is validated and stored in preferences (`update_mirror`).
- **Fixed asset links**: release assets now use `browser_download_url` instead of the GitHub API asset endpoint, so browsers and mirrors no longer receive `https://api.github.com/repos/.../releases/assets/...`. The API endpoint is kept only as a token-authenticated fallback for private repositories.
- **Update checks honor feed settings**: manual and startup checks now pass the configured custom feed URL and access token to the release lookup, in addition to the channel.
- **Tests**: mirror validation and rewriting, mirror-first download with direct fallback and progress reporting, platform package selection, browser URL preference, macOS bundle replacement through `ditto`, Linux portable tarball replacement, and the update card UI (`TestValidateMirror`, `TestApplyMirror`, `TestAssetDownloadURLs`, `TestReleasePrefersBrowserDownloadURL`, `TestPickUpdateAsset`, `TestDownloadFallsBackToDirect`, `TestDownloadMirrorFirst`, `TestSelfInstallDarwinReplacesBundle`, `TestInstallLinuxPortable`, `TestUpdateCardOffersInAppInstall`).

### 中文

#### 应用内更新
- **客户端内直接下载并覆盖安装**：更新弹窗不再跳转浏览器。点击「立即更新」后在后台下载当前平台的安装包（macOS 免安装 zip、Windows setup 安装程序、Linux 免安装 tar.gz），实时显示下载进度与安装阶段，完成后直接覆盖原有安装——macOS 将新的 `KafkaDuo.app` 替换旧应用包，Linux 逐文件更新便携目录，Windows 由独立后台脚本等待应用退出后静默运行安装程序（或解压免安装包）。完成后在成功提示处点击「立即重启」即可启动新版本。
- **下载镜像加速**：更新卡片新增「下载镜像（可选）」输入框。可填写前缀式镜像（如 `https://gh-proxy.com/`，下载地址拼在其后）或 `{url}` 模板（如 `https://mirror.example.com/?url={url}`）。下载时优先走镜像，失败自动回退 GitHub 直连；留空则直接连接 GitHub。镜像地址会校验格式并保存到偏好设置（`update_mirror`）。
- **修复资源链接**：发布资源统一改用 `browser_download_url`，不再把 `https://api.github.com/repos/.../releases/assets/...` 这类 API 地址交给浏览器或镜像；API 端点仅在私有仓库携带 Token 时作为兜底。
- **检查更新应用更新源配置**：手动与启动检查现在会把设置的自定义更新源 URL 与访问 Token 一并传给检查逻辑，而不只传更新通道。
- **测试**：镜像校验与地址改写、镜像优先且直连回退的下载与进度回调、平台安装包选择、浏览器下载地址优先、macOS 应用包替换（`ditto`）、Linux 便携 tar.gz 替换，以及更新卡片界面（`TestValidateMirror`、`TestApplyMirror`、`TestAssetDownloadURLs`、`TestReleasePrefersBrowserDownloadURL`、`TestPickUpdateAsset`、`TestDownloadFallsBackToDirect`、`TestDownloadMirrorFirst`、`TestSelfInstallDarwinReplacesBundle`、`TestInstallLinuxPortable`、`TestUpdateCardOffersInAppInstall`）。

> 说明 / Note：v0.1.5 之前的版本内置的仍是旧的「浏览器下载」逻辑，因此首次需要手动安装一次 v0.1.5；之后检查到更新即可在客户端内直接下载并覆盖安装。
