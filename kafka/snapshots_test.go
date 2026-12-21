// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"math"
	"testing"
	"time"
)

func almostEqual(a, b float64) bool {
	return math.Abs(a-b) < 1e-6
}

func TestAnalyzeGroupSnapshotsRatesAndCatchUpETA(t *testing.T) {
	base := int64(1_700_000_000_000)
	first := &GroupLagSnapshot{
		Group: "g1", SavedAt: base, TotalLag: 600, TotalCurrent: 400, TotalEnd: 1000,
		Partitions: []GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 400, LogEnd: 1000, Lag: 600},
		},
	}
	last := &GroupLagSnapshot{
		Group: "g1", SavedAt: base + 10_000, TotalLag: 300, TotalCurrent: 1300, TotalEnd: 1600,
		Partitions: []GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 1300, LogEnd: 1600, Lag: 300},
		},
	}
	// Nil entries and unsorted input are tolerated; the analysis sorts by
	// SavedAt before computing the deltas.
	rate := AnalyzeGroupSnapshots([]*GroupLagSnapshot{nil, last, first}, 300)
	if rate.Samples != 2 {
		t.Fatalf("samples = %d, want 2", rate.Samples)
	}
	if rate.FromMs != base || rate.ToMs != base+10_000 || rate.LatestSavedAt != base+10_000 {
		t.Errorf("time range = %d..%d (latest %d)", rate.FromMs, rate.ToMs, rate.LatestSavedAt)
	}
	if !almostEqual(rate.DurationSecs, 10) {
		t.Errorf("duration = %v, want 10", rate.DurationSecs)
	}
	if !almostEqual(rate.ProduceRate, 60) {
		t.Errorf("produce rate = %v, want 60", rate.ProduceRate)
	}
	if !almostEqual(rate.ConsumeRate, 90) {
		t.Errorf("consume rate = %v, want 90", rate.ConsumeRate)
	}
	if !almostEqual(rate.NetRate, 30) {
		t.Errorf("net rate = %v, want 30", rate.NetRate)
	}
	if !rate.CatchUpKnown || rate.ETASeconds != 10 {
		t.Errorf("catch-up = known %v eta %d, want known/10", rate.CatchUpKnown, rate.ETASeconds)
	}
	if rate.LatestLag != 300 || rate.CurrentLag != 300 {
		t.Errorf("lag = latest %d current %d, want 300/300", rate.LatestLag, rate.CurrentLag)
	}

	// Negative currentLag falls back to the latest snapshot's TotalLag.
	if got := AnalyzeGroupSnapshots([]*GroupLagSnapshot{first, last}, -1); got.CurrentLag != 300 {
		t.Errorf("fallback current lag = %d, want 300", got.CurrentLag)
	}
	// A zero current lag needs no catch-up even when net rate is positive.
	if got := AnalyzeGroupSnapshots([]*GroupLagSnapshot{first, last}, 0); got.ETASeconds != 0 {
		t.Errorf("zero lag ETA = %d, want 0", got.ETASeconds)
	}

	// Consuming slower than producing can never catch up.
	slowProduce := &GroupLagSnapshot{SavedAt: base, TotalCurrent: 0, TotalEnd: 0}
	slowProduce2 := &GroupLagSnapshot{SavedAt: base + 10_000, TotalCurrent: 500, TotalEnd: 1500}
	slow := AnalyzeGroupSnapshots([]*GroupLagSnapshot{slowProduce, slowProduce2}, 1000)
	if !slow.CatchUpKnown {
		t.Error("slow catch-up should still report known rates")
	}
	if slow.ETASeconds != -1 {
		t.Errorf("slow ETA = %d, want -1", slow.ETASeconds)
	}
	if !almostEqual(slow.NetRate, -100) {
		t.Errorf("slow net rate = %v, want -100", slow.NetRate)
	}

	// A single snapshot yields counts but no rate / ETA.
	one := AnalyzeGroupSnapshots([]*GroupLagSnapshot{first}, 500)
	if one.Samples != 1 || one.CatchUpKnown || one.ETASeconds != -1 {
		t.Errorf("single snapshot = %+v", one)
	}
	if one.LatestLag != 600 || one.CurrentLag != 500 || one.DurationSecs != 0 {
		t.Errorf("single snapshot lag/duration = %+v", one)
	}

	// No snapshots at all.
	empty := AnalyzeGroupSnapshots(nil, -1)
	if empty.Samples != 0 || empty.CurrentLag != 0 || empty.ETASeconds != -1 || empty.CatchUpKnown {
		t.Errorf("empty = %+v", empty)
	}

	// Identical timestamps cannot produce a rate.
	same := AnalyzeGroupSnapshots([]*GroupLagSnapshot{
		{SavedAt: base, TotalCurrent: 10, TotalEnd: 20},
		{SavedAt: base, TotalCurrent: 20, TotalEnd: 30},
	}, 10)
	if same.CatchUpKnown || same.ETASeconds != -1 || same.DurationSecs != 0 {
		t.Errorf("same timestamp = %+v", same)
	}
}

func TestGroupLagSnapshotTotalsFallback(t *testing.T) {
	// Older snapshots only carry per-partition rows; totals are derived.
	old := &GroupLagSnapshot{
		SavedAt: 1000,
		Partitions: []GroupPartitionLag{
			{Current: 10, LogEnd: 60},
			{Current: 5, LogEnd: 5},
			{Current: -1, LogEnd: 20}, // uncommitted partitions are skipped
		},
	}
	if got := old.CommittedTotal(); got != 15 {
		t.Errorf("CommittedTotal fallback = %d, want 15", got)
	}
	if got := old.LogEndTotal(); got != 85 {
		t.Errorf("LogEndTotal fallback = %d, want 85", got)
	}
	// Newer snapshots use the stored totals.
	newer := &GroupLagSnapshot{TotalCurrent: 40, TotalEnd: 100, Partitions: []GroupPartitionLag{{Current: 1, LogEnd: 2}}}
	if got := newer.CommittedTotal(); got != 40 {
		t.Errorf("CommittedTotal stored = %d, want 40", got)
	}
	if got := newer.LogEndTotal(); got != 100 {
		t.Errorf("LogEndTotal stored = %d, want 100", got)
	}
	var nilSnap *GroupLagSnapshot
	if nilSnap.CommittedTotal() != 0 || nilSnap.LogEndTotal() != 0 {
		t.Error("nil snapshot totals should be zero")
	}

	// Fallback snapshots still drive rate estimation.
	next := &GroupLagSnapshot{
		SavedAt: 6000,
		Partitions: []GroupPartitionLag{
			{Current: 60, LogEnd: 80},
			{Current: 0, LogEnd: 0},
		},
	}
	rate := AnalyzeGroupSnapshots([]*GroupLagSnapshot{old, next}, 20)
	// The log end total shrank (85 -> 80) and is clamped to zero growth.
	if !almostEqual(rate.ProduceRate, 0) || !almostEqual(rate.ConsumeRate, 9) || !almostEqual(rate.NetRate, 9) {
		t.Errorf("fallback rates = produce %v consume %v net %v", rate.ProduceRate, rate.ConsumeRate, rate.NetRate)
	}
	if rate.ETASeconds != 3 {
		t.Errorf("fallback ETA = %d, want 3", rate.ETASeconds)
	}
}

func TestSnapshotGroupLagCapturesTotals(t *testing.T) {
	d := &GroupDetail{
		Group: "g1", State: "Stable",
		Partitions: []GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 10, LogEnd: 100, Lag: 90},
			{Topic: "orders", Partition: 1, Current: 20, LogEnd: 50, Lag: 30},
		},
		TotalLag: 120, TotalCurrent: 30, TotalEnd: 150,
	}
	snap := SnapshotGroupLag(d, time.UnixMilli(1_700_000_000_000))
	if snap == nil {
		t.Fatal("snapshot is nil")
	}
	if snap.TotalCurrent != 30 || snap.TotalEnd != 150 || snap.TotalLag != 120 {
		t.Errorf("snapshot totals = %+v", snap)
	}
	if snap.CommittedTotal() != 30 || snap.LogEndTotal() != 150 {
		t.Errorf("snapshot helper totals = %d/%d", snap.CommittedTotal(), snap.LogEndTotal())
	}
	if snap.SavedAt != 1_700_000_000_000 {
		t.Errorf("SavedAt = %d", snap.SavedAt)
	}
	if SnapshotGroupLag(nil, time.UnixMilli(0)) != nil {
		t.Error("nil detail should yield nil snapshot")
	}
}
