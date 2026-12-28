#!/usr/bin/env bash
# Build KafkaDuo's standalone binary, portable (no-install) package and
# installer package for the current platform or the GOOS/GOARCH targets given
# on the command line, with the pinned MyGo CLI.
#
# Usage:
#   ./scripts/build-all.sh                 # build every target of the host platform
#   ./scripts/build-all.sh darwin/arm64    # build just the given target(s)
#
# Outputs per target under build/<goos>-<arch>/ (every deliverable carries its
# platform and architecture so assets in one release are unambiguous):
#   macOS   -> kafkaduo-<version>-macos-<arch>.dmg            (installer)
#              kafkaduo-<version>-macos-<arch>-portable.zip   (portable .app)
#              kafkaduo-<version>-macos-<arch>                (standalone binary)
#   Windows -> kafkaduo-<version>-windows-<arch>-setup.exe    (installer)
#              kafkaduo-<version>-windows-<arch>-portable.zip (portable folder)
#              kafkaduo-<version>-windows-<arch>.exe          (standalone binary)
#   Linux   -> kafkaduo-<version>-linux-<arch>.deb            (installer)
#              kafkaduo-<version>-linux-<arch>.rpm            (installer)
#              kafkaduo-<version>-linux-<arch>-portable.tar.gz (portable package)
#              kafkaduo-<version>-linux-<arch>                (standalone binary)
#
# MyGo's intermediate app bundles, install scripts, update file lists, desktop
# entries and other staging files are discarded after packaging.
set -euo pipefail
cd "$(dirname "$0")/.."

VERSION="$(sed -n 's/.*"version"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' mygo.json | head -n 1)"
if [ -z "$VERSION" ]; then
  echo "error: cannot read version from mygo.json" >&2
  exit 1
fi

OUT="build"
STAGE="$OUT/.stage"
rm -rf "$OUT"
mkdir -p "$STAGE"
trap 'rm -rf "$STAGE"' EXIT

# resolve_targets prints the GOOS/GOARCH targets to build: the targets passed
# on the command line, otherwise every target of the host platform.
resolve_targets() {
  if [ "$#" -gt 0 ]; then
    local target
    for target in "$@"; do
      case "$target" in
        */*) printf '%s\n' "$target" ;;
        *)
          echo "error: target must be GOOS/GOARCH, got: $target" >&2
          exit 1
          ;;
      esac
    done
    return
  fi
  case "$(uname -s)" in
    Darwin)
      # Apple Silicon and Intel macOS builds are published separately.
      printf '%s\n' darwin/arm64 darwin/amd64
      ;;
    MINGW* | MSYS* | CYGWIN* | Windows_NT)
      printf '%s\n' windows/amd64
      ;;
    Linux)
      local machine goarch
      machine="$(uname -m)"
      case "$machine" in
        x86_64 | amd64) goarch="amd64" ;;
        aarch64 | arm64) goarch="arm64" ;;
        *)
          echo "error: unsupported Linux architecture: $machine" >&2
          exit 1
          ;;
      esac
      printf '%s\n' "linux/$goarch"
      ;;
    *)
      echo "error: unsupported host platform: $(uname -s)" >&2
      exit 1
      ;;
  esac
}

# single_binary <platform-dir> <goos> prints the compiled executable path
# produced by MyGo for one target.
single_binary() {
  local dir="$1" goos="$2" bin=""
  case "$goos" in
    darwin)
      local app
      app="$(find "$dir" -mindepth 1 -maxdepth 1 -type d -name '*.app' -print -quit)"
      if [ -n "$app" ] && [ -d "$app/Contents/MacOS" ]; then
        bin="$(find "$app/Contents/MacOS" -mindepth 1 -maxdepth 1 -type f -print -quit)"
      fi
      ;;
    windows)
      bin="$(find "$dir" -mindepth 1 -maxdepth 1 -type f -name '*.exe' ! -name '*-setup-*.exe' -print -quit)"
      ;;
    linux)
      bin="$(find "$dir" -mindepth 1 -maxdepth 1 -type f -name 'kafkaduo' -print -quit)"
      ;;
  esac
  printf '%s\n' "$bin"
}

# copy_renamed <stage-dir> <dest-dir> <pattern> <new-name>
# Copies the single staged package matching pattern to dest/new-name. Fails
# when the pattern matches nothing or more than one file, so a release can
# never silently miss a package or publish a misnamed asset.
copy_renamed() {
  local src="$1" dest="$2" pattern="$3" name="$4"
  local matches=() file
  while IFS= read -r -d '' file; do
    matches+=("$file")
  done < <(find "$src" -maxdepth 1 -type f -name "$pattern" -print0)
  if [ "${#matches[@]}" -ne 1 ]; then
    echo "error: expected exactly one package matching '$pattern' in $src, found ${#matches[@]}" >&2
    exit 1
  fi
  mkdir -p "$dest"
  cp "${matches[0]}" "$dest/$name"
}

# package_macos_portable <stage-dir> <zip-path>
# Zips the .app bundle with ditto so permissions, symlinks and the code
# signature are preserved; --keepParent keeps KafkaDuo.app at the archive root.
package_macos_portable() {
  local src="$1" zip="$2"
  local app
  app="$(find "$src" -mindepth 1 -maxdepth 1 -type d -name '*.app' | head -n 1)"
  if [ -z "$app" ] || [ ! -d "$app" ]; then
    echo "error: no .app bundle was produced in $src" >&2
    exit 1
  fi
  if ! command -v ditto >/dev/null 2>&1; then
    echo "error: ditto is required to package $zip on macOS" >&2
    exit 1
  fi
  mkdir -p "$(dirname "$zip")"
  rm -f "$zip"
  ditto -c -k --sequesterRsrc --keepParent "$app" "$zip"
}

# package_windows_portable <stage-dir> <zip-path>
# Stages the executable and the resources copied next to it into a KafkaDuo/
# folder, leaving out the NSIS installer and MyGo's update file list, then
# zips it with bsdtar or Compress-Archive.
package_windows_portable() {
  local src="$1" zip="$2"
  local tmp="$STAGE/.portable-windows"
  rm -rf "$tmp"
  mkdir -p "$tmp/KafkaDuo"

  local exe="" entry base
  while IFS= read -r -d '' entry; do
    base="$(basename "$entry")"
    case "$base" in
      *-setup-*.exe | .mygo-files) continue ;;
      *.exe) exe="$base" ;;
    esac
    cp -R "$entry" "$tmp/KafkaDuo/"
  done < <(find "$src" -mindepth 1 -maxdepth 1 -print0)

  if [ -z "$exe" ]; then
    echo "error: no portable .exe was produced in $src" >&2
    exit 1
  fi
  if ! command -v cygpath >/dev/null 2>&1; then
    echo "error: cygpath is required to package $zip on Windows" >&2
    exit 1
  fi

  mkdir -p "$(dirname "$zip")"
  rm -f "$zip"
  # Prefer Windows' bsdtar (it writes standard forward-slash zip entries);
  # fall back to PowerShell's Compress-Archive.
  local bsdtar=""
  if [ -n "${SYSTEMROOT:-}" ]; then
    bsdtar="$(cygpath -u "${SYSTEMROOT}\\System32\\tar.exe" 2>/dev/null || true)"
  fi
  if [ -z "$bsdtar" ] || [ ! -x "$bsdtar" ]; then
    bsdtar="/c/Windows/System32/tar.exe"
  fi
  if [ -x "$bsdtar" ]; then
    "$bsdtar" -a -cf "$zip" -C "$tmp" KafkaDuo
  else
    local ps=""
    local candidate
    for candidate in powershell.exe pwsh powershell; do
      if command -v "$candidate" >/dev/null 2>&1; then
        ps="$candidate"
        break
      fi
    done
    if [ -z "$ps" ]; then
      echo "error: neither bsdtar nor PowerShell is available to package $zip" >&2
      exit 1
    fi
    local src_win dst_win
    src_win="$(cygpath -w "$tmp/KafkaDuo")"
    dst_win="$(cygpath -w "$(cd "$(dirname "$zip")" && pwd)/$(basename "$zip")")"
    SRC="$src_win" DST="$dst_win" "$ps" -NoProfile -NonInteractive -ExecutionPolicy Bypass \
      -Command 'Compress-Archive -LiteralPath $env:SRC -DestinationPath $env:DST -Force'
  fi
  rm -rf "$tmp"
}

build_target() {
  local target="$1"
  local goos="${target%%/*}" goarch="${target##*/}"
  echo "==> Building ${target} (standalone, portable, installer)"
  go tool mygo build -platform "$target" -o "$STAGE"

  local platform_dir="$STAGE/$goos-$goarch"
  local dest="$OUT/$goos-$goarch"
  if [ ! -d "$platform_dir" ]; then
    echo "error: MyGo did not produce $platform_dir for $target" >&2
    exit 1
  fi
  mkdir -p "$dest"

  local platform_name
  case "$goos" in
    darwin)
      platform_name="macos"
      copy_renamed "$platform_dir" "$dest" "kafkaduo-${VERSION}-${goarch}.dmg" \
        "kafkaduo-${VERSION}-macos-${goarch}.dmg"
      package_macos_portable "$platform_dir" "$dest/kafkaduo-${VERSION}-macos-${goarch}-portable.zip"
      ;;
    windows)
      platform_name="windows"
      copy_renamed "$platform_dir" "$dest" "*-setup-${VERSION}-${goarch}.exe" \
        "kafkaduo-${VERSION}-windows-${goarch}-setup.exe"
      package_windows_portable "$platform_dir" "$dest/kafkaduo-${VERSION}-windows-${goarch}-portable.zip"
      ;;
    linux)
      platform_name="linux"
      copy_renamed "$platform_dir" "$dest" "*.deb" "kafkaduo-${VERSION}-linux-${goarch}.deb"
      copy_renamed "$platform_dir" "$dest" "*.rpm" "kafkaduo-${VERSION}-linux-${goarch}.rpm"
      copy_renamed "$platform_dir" "$dest" "kafkaduo-${VERSION}-linux-${goarch}.tar.gz" \
        "kafkaduo-${VERSION}-linux-${goarch}-portable.tar.gz"
      ;;
    *)
      echo "error: unsupported target platform: $target" >&2
      exit 1
      ;;
  esac

  local bin
  bin="$(single_binary "$platform_dir" "$goos")"
  if [ -z "$bin" ] || [ ! -f "$bin" ]; then
    echo "error: no standalone executable was produced for $target in $platform_dir" >&2
    exit 1
  fi
  local asset="kafkaduo-${VERSION}-${platform_name}-${goarch}"
  if [ "$goos" = "windows" ]; then
    asset="${asset}.exe"
  fi
  cp "$bin" "$dest/$asset"
  chmod 755 "$dest/$asset"
}

TARGETS="$(resolve_targets "$@")"
while IFS= read -r target; do
  [ -n "$target" ] || continue
  build_target "$target"
done <<EOF
$TARGETS
EOF

echo
echo "Standalone binaries, portable packages and installers under build/:"
find "$OUT" -mindepth 2 -maxdepth 2 -type f | sort | while IFS= read -r file; do
  echo "  $file ($(du -h "$file" | cut -f1))"
done
