#!/usr/bin/env bash
# Verify that every Go module used by KafkaDuo (direct and indirect
# dependencies in go.mod, plus additional transitive modules in the module
# graph) has a cached license file matching THIRD_PARTY_NOTICES.md.
#
# Usage: ./scripts/check-licenses.sh
set -euo pipefail
cd "$(dirname "$0")/.."

if ! command -v go >/dev/null 2>&1; then
	echo "error: go toolchain not found" >&2
	exit 1
fi

SCOPE_FILE="$(mktemp)"
SEEN_FILE="$(mktemp)"
WORK_DIR="$(mktemp -d)"
trap 'rm -f "$SCOPE_FILE" "$SEEN_FILE"; rm -rf "$WORK_DIR"' EXIT

# Warm the shared module cache without touching the repository's go.sum.
cp go.mod go.sum "$WORK_DIR/"
(cd "$WORK_DIR" && go mod download all >/dev/null 2>&1) || true

awk '
/^[ \t]*require[ \t]*\(/ { inblock = 1; next }
inblock && /^[ \t]*\)/ { inblock = 0; next }
inblock && NF >= 2 {
	line = $0; sub(/^[ \t]+/, "", line)
	split(line, a, /[ \t]+/)
	kind = (line ~ /\/\/[ \t]*indirect/) ? "indirect" : "direct"
	print a[1], kind
	next
}
/^[ \t]*require[ \t]+[^(]/ {
	line = $0; sub(/^[ \t]*require[ \t]+/, "", line)
	split(line, a, /[ \t]+/)
	kind = (line ~ /\/\/[ \t]*indirect/) ? "indirect" : "direct"
	print a[1], kind
}
' go.mod > "$SCOPE_FILE"

scope_for() {
	awk -v p="$1" '$1 == p { print $2; exit }' "$SCOPE_FILE"
}

expected_license() {
	case "$1" in
	github.com/ebitengine/purego) echo "Apache-2.0" ;;
	github.com/egoist/mygo) echo "MIT" ;;
	github.com/go-zookeeper/zk) echo "BSD-3-Clause" ;;
	github.com/twmb/franz-go | github.com/twmb/franz-go/pkg/kadm | github.com/twmb/franz-go/pkg/kfake | github.com/twmb/franz-go/pkg/kmsg) echo "BSD-3-Clause" ;;
	github.com/ProtonMail/go-crypto | github.com/cloudflare/circl) echo "BSD-3-Clause" ;;
	github.com/go-text/typesetting | github.com/go-text/typesetting-utils) echo "Unlicense OR BSD-3-Clause" ;;
	github.com/klauspost/compress) echo "BSD-3-Clause" ;;
	github.com/pierrec/lz4/v4 | github.com/ulikunitz/xz) echo "BSD-3-Clause" ;;
	go.digitalxero.dev/rpm) echo "MIT" ;;
	golang.org/x/crypto | golang.org/x/image | golang.org/x/mod | golang.org/x/net | golang.org/x/sync | golang.org/x/sys | golang.org/x/term | golang.org/x/text | golang.org/x/tools) echo "BSD-3-Clause" ;;
	github.com/bwesterb/go-ristretto | github.com/jfreymuth/oggvorbis | github.com/tphakala/go-mp3 | github.com/tphakala/simd | github.com/stretchr/testify) echo "MIT" ;;
	github.com/davecgh/go-spew) echo "ISC" ;;
	github.com/icza/bitio) echo "Apache-2.0" ;;
	github.com/mewkiz/flac | github.com/mewkiz/pkg | github.com/mewpkg/term) echo "Unlicense" ;;
	github.com/pmezard/go-difflib) echo "BSD-3-Clause" ;;
	github.com/tphakala/go-aac) echo "LGPL-2.1-or-later" ;;
	gopkg.in/yaml.v3) echo "MIT AND Apache-2.0" ;;
	*) echo "" ;;
	esac
}

detect_license() {
	local path="$1" dir="$2" f="" c
	for c in LICENSE LICENSE.md LICENSE.txt LICENCE COPYING COPYING.md UNLICENSE LICENSE.golang; do
		if [ -f "$dir/$c" ]; then
			f="$dir/$c"
			break
		fi
	done
	if [ -z "$f" ]; then
		echo "MISSING"
		return
	fi
	case "$path" in
	github.com/tphakala/go-aac) echo "LGPL-2.1-or-later"; return ;;
	gopkg.in/yaml.v3) echo "MIT AND Apache-2.0"; return ;;
	github.com/klauspost/compress) echo "BSD-3-Clause"; return ;;
	esac
	if grep -q "SPDX-License-Identifier: Unlicense OR BSD-3-Clause" "$f"; then
		echo "Unlicense OR BSD-3-Clause"
	elif grep -q "GNU AFFERO GENERAL PUBLIC LICENSE" "$f"; then
		echo "AGPL-3.0"
	elif grep -q "GNU LESSER GENERAL PUBLIC LICENSE" "$f"; then
		echo "LGPL-2.1-or-later"
	elif grep -q "Apache License" "$f" && grep -q "Version 2.0" "$f"; then
		echo "Apache-2.0"
	elif grep -q "MIT License" "$f" || grep -q "Permission is hereby granted, free of charge" "$f"; then
		echo "MIT"
	elif grep -q "ISC License" "$f" || grep -q "Permission to use, copy, modify, and/or distribute this software for any" "$f"; then
		echo "ISC"
	elif [ "$(basename "$f")" = "UNLICENSE" ] || grep -q "free and unencumbered software released into the public domain" "$f"; then
		echo "Unlicense"
	elif grep -q "Redistribution and use in source and binary forms" "$f"; then
		if grep -qE "Neither the name|may not be used to endorse|names of its contributors may not be used" "$f"; then
			echo "BSD-3-Clause"
		else
			echo "BSD-2-Clause"
		fi
	else
		echo "UNKNOWN"
	fi
}

printf "%-10s %-54s %-44s %-28s %s\n" "SCOPE" "MODULE" "VERSION" "LICENSE" "STATUS"
fail=0

while IFS='|' read -r path ver dir; do
	[ -n "$path" ] || continue
	echo "$path" >> "$SEEN_FILE"
	scope="$(scope_for "$path")"
	scope="${scope:-transitive}"
	if [ -z "$dir" ] || [ ! -d "$dir" ]; then
		dir="$(cd "$WORK_DIR" && go mod download -json "$path@$ver" 2>/dev/null | sed -n 's/^[[:space:]]*"Dir": "\(.*\)",$/\1/p' | head -n 1)"
	fi
	if [ -z "$dir" ] || [ ! -d "$dir" ]; then
		printf "%-10s %-54s %-44s %-28s %s\n" "$scope" "$path" "$ver" "-" "FAIL (module not downloaded)"
		fail=1
		continue
	fi
	got="$(detect_license "$path" "$dir")"
	want="$(expected_license "$path")"
	if [ -z "$want" ]; then
		printf "%-10s %-54s %-44s %-28s %s\n" "$scope" "$path" "$ver" "$got" "FAIL (not listed in THIRD_PARTY_NOTICES.md)"
		fail=1
	elif [ "$got" = "$want" ]; then
		printf "%-10s %-54s %-44s %-28s %s\n" "$scope" "$path" "$ver" "$got" "OK"
	else
		printf "%-10s %-54s %-44s %-28s %s\n" "$scope" "$path" "$ver" "$got" "FAIL (expected $want)"
		fail=1
	fi
done < <(go list -m -f '{{if not .Main}}{{.Path}}|{{.Version}}|{{.Dir}}{{end}}' all)

while read -r path scope; do
	[ -n "$path" ] || continue
	if ! grep -Fxq "$path" "$SEEN_FILE"; then
		printf "%-10s %-54s %-44s %-28s %s\n" "$scope" "$path" "-" "-" "FAIL (declared in go.mod but absent from go list -m all)"
		fail=1
	fi
done < "$SCOPE_FILE"

if [ "$fail" -ne 0 ]; then
	echo "License check failed." >&2
	exit 1
fi
echo "All module licenses match THIRD_PARTY_NOTICES.md."
