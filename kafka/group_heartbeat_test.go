// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"testing"
	"time"
)

func TestHeartbeatTrendsAndTPS(t *testing.T) {
	h := NewHeartbeatHistory()
	base := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)

	// Catching up: lag shrinks and committed offsets grow.
	h.Record("g1", base, 100, 1000, true)
	h.Record("g1", base.Add(10*time.Second), 40, 1600, true)
	snap := h.Snapshot("g1", 5*time.Minute)
	if snap.Trend != HeartbeatCatchingUp {
		t.Errorf("trend = %q, want catching_up", snap.Trend)
	}
	if snap.LagDelta != -60 || snap.LatestLag != 40 {
		t.Errorf("lag delta/latest = %d/%d, want -60/40", snap.LagDelta, snap.LatestLag)
	}
	if snap.TPS < 59 || snap.TPS > 61 {
		t.Errorf("TPS = %.2f, want ~60", snap.TPS)
	}
	if len(snap.Samples) != 2 {
		t.Errorf("samples = %d, want 2", len(snap.Samples))
	}

	// Slowing: lag grows.
	h.Record("g2", base, 10, 100, true)
	h.Record("g2", base.Add(10*time.Second), 50, 100, true)
	if got := h.Snapshot("g2", 5*time.Minute); got.Trend != HeartbeatSlowing {
		t.Errorf("g2 trend = %q, want slowing", got.Trend)
	}

	// Stalled: lag unchanged and no committed progress.
	h.Record("g3", base, 50, 100, true)
	h.Record("g3", base.Add(10*time.Second), 50, 100, true)
	if got := h.Snapshot("g3", 5*time.Minute); got.Trend != HeartbeatStalled {
		t.Errorf("g3 trend = %q, want stalled", got.Trend)
	}

	// Stable: caught up (lag 0) or TPS healthy.
	h.Record("g4", base, 0, 100, true)
	h.Record("g4", base.Add(10*time.Second), 0, 200, true)
	if got := h.Snapshot("g4", 5*time.Minute); got.Trend != HeartbeatStable || got.TPS < 9 {
		t.Errorf("g4 snapshot = %+v, want stable with ~10 TPS", got)
	}

	// Unknown with fewer than two samples.
	h.Record("g5", base, 10, 0, false)
	if got := h.Snapshot("g5", 5*time.Minute); got.Trend != HeartbeatUnknown || got.TPS != -1 {
		t.Errorf("g5 snapshot = %+v, want unknown/-1", got)
	}

	// Window filtering: an old sample is excluded from a 5-minute window.
	h.Record("g6", base.Add(-10*time.Minute), 500, 10, true)
	h.Record("g6", base.Add(-2*time.Minute), 100, 20, true)
	h.Record("g6", base, 50, 30, true)
	recent := h.Samples("g6", 5*time.Minute)
	if len(recent) != 2 || recent[0].TotalLag != 100 {
		t.Errorf("recent samples = %+v, want 2 starting at lag 100", recent)
	}
	if all := h.SnapshotAll(5 * time.Minute); len(all) == 0 || all["g1"].Trend == "" {
		t.Errorf("SnapshotAll = %+v", all)
	}

	h.Remove("g1")
	if got := h.Snapshot("g1", 5*time.Minute); len(got.Samples) != 0 {
		t.Errorf("removed group still has samples: %+v", got)
	}
	h.Reset()
	if got := h.Snapshot("g2", 5*time.Minute); len(got.Samples) != 0 {
		t.Errorf("reset should clear samples")
	}
}
