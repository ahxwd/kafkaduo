#!/usr/bin/env bash
# Build KafkaDuo standalone single-file binaries for the current platform or
# the GOOS/GOARCH targets given on the command line, with the pinned MyGo CLI.
#
# Usage:
#   ./scripts/build-all.sh                 # build every target of the host platform
#   ./scripts/build-all.sh darwin/arm64    # build just the given target(s)
#
# Output (one self-contained executable per target, nothing else):
#   macOS   -> build/darwin-<arch>/kafkaduo-<version>-darwin-<arch>
#   Windows -> build/windows-amd64/kafkaduo-<version>-windows-amd64.exe
#   Linux   -> build/linux-<arch>/kafkaduo-<version>-linux-<arch>
#
# The executable embeds the application icon and all UI assets. MyGo's
# intermediate app bundles / desktop files / icons / installers are staged in
# a temporary directory and discarded, so no extra resource files are shipped
# or left under build/.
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

build_target() {
  local target="$1"
  local goos="${target%%/*}" goarch="${target##*/}"
  echo "==> Building ${target}"
  # Keep MyGo from spending time on installers / disk images we do not ship.
  go tool mygo build -platform "$target" -o "$STAGE" -skip-dmg -skip-installer
  local platform_dir="$STAGE/$goos-$goarch"
  local bin
  bin="$(single_binary "$platform_dir" "$goos")"
  if [ -z "$bin" ] || [ ! -f "$bin" ]; then
    echo "error: no executable was produced for $target in $platform_dir" >&2
    exit 1
  fi
  local dest="$OUT/$goos-$goarch"
  mkdir -p "$dest"
  local asset="kafkaduo-${VERSION}-${goos}-${goarch}"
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
echo "Single-file binaries under build/:"
find "$OUT" -mindepth 2 -maxdepth 2 -type f | sort | while IFS= read -r file; do
  echo "  $file ($(du -h "$file" | cut -f1))"
done
