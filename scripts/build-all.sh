#!/usr/bin/env bash
# Build KafkaDuo's installers for the current platform only, with the pinned MyGo CLI.
#
#   macOS   -> build/darwin-arm64/kafkaduo-<version>-arm64.dmg
#              build/darwin-amd64/kafkaduo-<version>-amd64.dmg
#   Windows -> build/windows-amd64/kafkaduo-setup-<version>-amd64.exe
#   Linux   -> build/linux-<arch>/kafkaduo_<version>_<arch>.deb
#              build/linux-<arch>/kafkaduo-<version>-1.<rpm-arch>.rpm
#
# Only installer packages are kept: app bundles, raw binaries, icons, plist files,
# install scripts, archives and PKGBUILD files are discarded after packaging.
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

# copy_installers <stage-dir> <dest-dir> <pattern>...
copy_installers() {
  local src="$1" dest="$2"
  shift 2
  mkdir -p "$dest"
  local before after
  before="$(find "$dest" -maxdepth 1 -type f | wc -l | tr -d ' ')"
  local pattern
  for pattern in "$@"; do
    find "$src" -maxdepth 1 -type f -name "$pattern" -exec cp {} "$dest/" \;
  done
  after="$(find "$dest" -maxdepth 1 -type f | wc -l | tr -d ' ')"
  if [ "$after" -le "$before" ]; then
    echo "error: no installer matching '$*' was produced in $src" >&2
    exit 1
  fi
}

host="$(uname -s)"
case "$host" in
  Darwin)
    # Apple Silicon and Intel macOS installers are built and published separately.
    for arch in arm64 amd64; do
      build_target "darwin/$arch"
      copy_installers "$STAGE/darwin-$arch" "$OUT/darwin-$arch" "kafkaduo-${VERSION}-${arch}.dmg"
    done
    ;;
  MINGW* | MSYS* | CYGWIN* | Windows_NT)
    build_target "windows/amd64"
    copy_installers "$STAGE/windows-amd64" "$OUT/windows-amd64" "*-setup-${VERSION}-amd64.exe"
    ;;
  Linux)
    machine="$(uname -m)"
    case "$machine" in
      x86_64 | amd64) goarch="amd64" ;;
      aarch64 | arm64) goarch="arm64" ;;
      *)
        echo "error: unsupported Linux architecture: $machine" >&2
        exit 1
        ;;
    esac
    build_target "linux/$goarch"
    copy_installers "$STAGE/linux-$goarch" "$OUT/linux-$goarch" "*.deb" "*.rpm"
    ;;
  *)
    echo "error: unsupported host platform: $host" >&2
    exit 1
    ;;
esac

echo
echo "Installers under build/:"
find "$OUT" -mindepth 2 -maxdepth 2 -type f | sort | while IFS= read -r file; do
  echo "  $file"
done
