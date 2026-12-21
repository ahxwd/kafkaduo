#!/usr/bin/env bash
# Build KafkaDuo's installers and portable packages for the current platform
# only, with the pinned MyGo CLI.
#
# Usage:
#   ./scripts/build-all.sh                 # build every target of the host platform
#   ./scripts/build-all.sh darwin/arm64    # build just the given GOOS/GOARCH target(s)
#
# Installers:
#   macOS   -> build/darwin-arm64/kafkaduo-<version>-arm64.dmg
#              build/darwin-amd64/kafkaduo-<version>-amd64.dmg
#   Windows -> build/windows-amd64/kafkaduo-setup-<version>-amd64.exe
#   Linux   -> build/linux-<arch>/kafkaduo_<version>_<arch>.deb
#              build/linux-<arch>/kafkaduo-<version>-1.<rpm-arch>.rpm
#
# Portable (no installation; unpack and run):
#   macOS   -> build/darwin-<arch>/kafkaduo-<version>-<arch>-portable.zip
#              (contains KafkaDuo.app)
#   Windows -> build/windows-amd64/kafkaduo-<version>-windows-amd64-portable.zip
#              (contains KafkaDuo/KafkaDuo.exe and its resources)
#   Linux   -> build/linux-<arch>/kafkaduo-<version>-linux-<arch>.tar.gz
#              (extract and run ./kafkaduo; also used by MyGo's install.sh)
#
# Only installers and portable packages are kept: app bundles, raw binaries,
# icons, plist files, install scripts, update file lists and PKGBUILD files are
# discarded after packaging.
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

build_target() {
  local target="$1"
  echo "==> Building ${target}"
  go tool mygo build -platform "$target" -o "$STAGE"
}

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
      # Apple Silicon and Intel macOS installers are built and published separately.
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

# copy_packages <stage-dir> <dest-dir> <pattern>...
# Copies every file matching the patterns and fails when nothing was copied.
copy_packages() {
  local src="$1" dest="$2"
  shift 2
  mkdir -p "$dest"
  local before after file
  before="$(find "$dest" -maxdepth 1 -type f | wc -l | tr -d ' ')"
  local pattern
  for pattern in "$@"; do
    while IFS= read -r -d '' file; do
      cp "$file" "$dest/"
    done < <(find "$src" -maxdepth 1 -type f -name "$pattern" -print0)
  done
  after="$(find "$dest" -maxdepth 1 -type f | wc -l | tr -d ' ')"
  if [ "$after" -le "$before" ]; then
    echo "error: no package matching '$*' was produced in $src" >&2
    exit 1
  fi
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
# zips it with Compress-Archive.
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

TARGETS="$(resolve_targets "$@")"
while IFS= read -r target; do
  [ -n "$target" ] || continue
  goos="${target%%/*}"
  goarch="${target##*/}"

  build_target "$target"

  platform_dir="$STAGE/$goos-$goarch"
  dest="$OUT/$goos-$goarch"
  case "$goos" in
    darwin)
      copy_packages "$platform_dir" "$dest" "kafkaduo-${VERSION}-${goarch}.dmg"
      package_macos_portable "$platform_dir" "$dest/kafkaduo-${VERSION}-${goarch}-portable.zip"
      ;;
    windows)
      copy_packages "$platform_dir" "$dest" "*-setup-${VERSION}-${goarch}.exe"
      package_windows_portable "$platform_dir" "$dest/kafkaduo-${VERSION}-windows-${goarch}-portable.zip"
      ;;
    linux)
      copy_packages "$platform_dir" "$dest" "*.deb" "*.rpm" "kafkaduo-${VERSION}-linux-${goarch}.tar.gz"
      ;;
    *)
      echo "error: unsupported target platform: $target" >&2
      exit 1
      ;;
  esac
done <<EOF
$TARGETS
EOF

echo
echo "Installers and portable packages under build/:"
find "$OUT" -mindepth 2 -maxdepth 2 -type f | sort | while IFS= read -r file; do
  echo "  $file"
done
