#!/usr/bin/env bash
# KafkaDuo QA gate: build, vet, mygo vet, tests, race tests, license check and
# optional CPU / memory profiles. Every test runs against kfake, localhost
# temporary ports or mock transports — no real or production cluster is used.
#
# Usage:
#   ./scripts/qa-gate.sh            # standard gate
#   QA_PROFILE=1 ./scripts/qa-gate.sh  # also dump pprof profiles to /tmp
set -euo pipefail
cd "$(dirname "$0")/.."

GO="${GO:-go}"

echo "==> go build ./..."
"$GO" build ./...

echo "==> go vet ./..."
"$GO" vet ./...

echo "==> go tool mygo vet ."
"$GO" tool mygo vet .

echo "==> go test ./..."
"$GO" test ./...

echo "==> go test -race ./..."
"$GO" test -race ./...

echo "==> license check (AGPL-3.0 compatibility / THIRD_PARTY_NOTICES.md)"
bash scripts/check-licenses.sh

if [ "${QA_PROFILE:-0}" = "1" ]; then
  CPU_OUT="${TMPDIR:-/tmp}/kafkaduo-cap-cpu.out"
  MEM_OUT="${TMPDIR:-/tmp}/kafkaduo-cap-mem.out"
  echo "==> pprof: 2000-connection sidebar render"
  "$GO" test ./ui -run TestSidebarRendersAtConnectionCap -count=1 \
    -cpuprofile "$CPU_OUT" -memprofile "$MEM_OUT"
  "$GO" tool pprof -top -nodecount=20 "$CPU_OUT"
  "$GO" tool pprof -top -alloc_space -nodecount=20 "$MEM_OUT"
  echo "==> pprof: state window/filter benchmarks"
  "$GO" test ./state -run '^$' -bench 'Benchmark' -benchmem -benchtime=200ms
fi

echo "QA gate passed."
