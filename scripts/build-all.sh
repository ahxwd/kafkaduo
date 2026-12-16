#!/usr/bin/env bash
# Build KafkaDuo for macOS, Windows and Linux with the pinned MyGo CLI.
# Usage: scripts/build-all.sh [platforms] [extra mygo build flags...]
#   default platforms: darwin/universal,windows/amd64,linux/amd64
set -euo pipefail
cd "$(dirname "$0")/.."

TARGETS="${1:-darwin/universal,windows/amd64,linux/amd64}"
if [ "$#" -gt 0 ]; then shift; fi

echo "==> Building KafkaDuo for: ${TARGETS}"
go tool mygo build -platform "${TARGETS}" "$@"
echo
echo "Artifacts are under build/<os>-<arch>/"
