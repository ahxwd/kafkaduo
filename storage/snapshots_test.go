// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package storage

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mygo-kafkatool/kafka"
)

func TestLagSnapshotsRoundTripAndPermissions(t *testing.T) {
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}

	// Missing file yields an empty map instead of an error.
	empty, err := st.LoadLagSnapshots()
	if err != nil {
		t.Fatalf("load missing snapshots: %v", err)
	}
	if len(empty) != 0 {
		t.Errorf("missing file returned %+v", empty)
	}

	snaps := map[string]map[string][]*kafka.GroupLagSnapshot{
		"conn-1": {
			"orders-group": {
				{
					Group: "orders-group", SavedAt: 1_700_000_000_000, TotalLag: 600,
					TotalCurrent: 400, TotalEnd: 1000,
					Partitions: []kafka.GroupPartitionLag{
						{Topic: "orders", Partition: 0, Current: 400, LogEnd: 1000, Lag: 600},
					},
				},
				{
					Group: "orders-group", SavedAt: 1_700_000_010_000, TotalLag: 300,
					TotalCurrent: 1300, TotalEnd: 1600,
					Partitions: []kafka.GroupPartitionLag{
						{Topic: "orders", Partition: 0, Current: 1300, LogEnd: 1600, Lag: 300},
					},
				},
			},
			"payments-group": {
				{Group: "payments-group", SavedAt: 1_700_000_000_000, TotalLag: 20, TotalCurrent: 5, TotalEnd: 25},
			},
		},
	}
	if err := st.SaveLagSnapshots(snaps); err != nil {
		t.Fatalf("save snapshots: %v", err)
	}

	path := filepath.Join(dir, lagSnapshotsName)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("lag_snapshots.json not written: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("lag_snapshots.json mode = %o, want 600", info.Mode().Perm())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"version": 1`, `"orders-group"`, `"payments-group"`, `"total_end": 1600`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("lag_snapshots.json missing %q: %s", want, raw)
		}
	}

	loaded, err := st.LoadLagSnapshots()
	if err != nil {
		t.Fatalf("load snapshots: %v", err)
	}
	orders := loaded["conn-1"]["orders-group"]
	if len(orders) != 2 {
		t.Fatalf("orders-group snapshots = %d, want 2", len(orders))
	}
	if orders[0].TotalLag != 600 || orders[1].TotalLag != 300 || orders[1].SavedAt != 1_700_000_010_000 {
		t.Errorf("round trip order/content = %+v", orders)
	}
	if orders[1].TotalCurrent != 1300 || orders[1].TotalEnd != 1600 {
		t.Errorf("round trip totals = %+v", orders[1])
	}
	if len(orders[1].Partitions) != 1 || orders[1].Partitions[0].Lag != 300 {
		t.Errorf("round trip partitions = %+v", orders[1].Partitions)
	}
	if got := loaded["conn-1"]["payments-group"]; len(got) != 1 || got[0].TotalLag != 20 {
		t.Errorf("payments-group round trip = %+v", got)
	}

	// Saving nil writes a valid empty document.
	if err := st.SaveLagSnapshots(nil); err != nil {
		t.Fatalf("save nil snapshots: %v", err)
	}
	cleared, err := st.LoadLagSnapshots()
	if err != nil {
		t.Fatalf("reload snapshots: %v", err)
	}
	if len(cleared) != 0 {
		t.Errorf("cleared snapshots = %+v", cleared)
	}

	// A corrupt file returns an error rather than silently dropping data.
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := st.LoadLagSnapshots(); err == nil {
		t.Error("corrupt lag_snapshots.json should return an error")
	}
}
