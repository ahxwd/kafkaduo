// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mygo-kafkatool/kafka"
)

func TestBatchRenameModesAndPersistence(t *testing.T) {
	p1 := governanceProfile("ren-1", "payments-dev", "生产/支付")
	p2 := governanceProfile("ren-2", "payments-test", "生产/支付")
	p3 := governanceProfile("ren-3", "orders-dev", "")
	st, store := newV016State(t, p1, p2, p3)
	for _, p := range []kafka.ClusterProfile{p1, p2, p3} {
		st.setConnState(p.ID, ConnState{Status: StatusIdle})
	}
	ids := []string{p1.ID, p2.ID, p3.ID}

	// Find/replace (case-sensitive): only matching names change, but every
	// selected connection is reported in sidebar order.
	rows, err := st.PreviewBatchRename(ids, BatchRenameRule{Mode: RenameModeReplace, Find: "payments", Replace: "pay", CaseSensitive: true})
	if err != nil {
		t.Fatalf("PreviewBatchRename: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("preview rows = %d, want 3", len(rows))
	}
	if rows[0].NewName != "pay-dev" || !rows[0].Changed || rows[1].NewName != "pay-test" || !rows[1].Changed {
		t.Fatalf("replace preview wrong: %+v", rows)
	}
	if rows[2].NewName != "orders-dev" || rows[2].Changed {
		t.Fatalf("unmatched row unexpectedly changed: %+v", rows[2])
	}

	// Case-insensitive replace preserves the untouched casing.
	rows, err = st.PreviewBatchRename([]string{p1.ID}, BatchRenameRule{Mode: RenameModeReplace, Find: "PAYMENTS", Replace: "ledger"})
	if err != nil || len(rows) != 1 || rows[0].NewName != "ledger-dev" {
		t.Fatalf("case-insensitive preview = %+v, err=%v", rows, err)
	}

	// Prefix, suffix and numbered pattern.
	rows, _ = st.PreviewBatchRename(ids, BatchRenameRule{Mode: RenameModePrefix, Prefix: "cn-"})
	if rows[0].NewName != "cn-payments-dev" || rows[2].NewName != "cn-orders-dev" {
		t.Fatalf("prefix preview = %+v", rows)
	}
	rows, _ = st.PreviewBatchRename(ids, BatchRenameRule{Mode: RenameModeSuffix, Suffix: "-01"})
	if rows[1].NewName != "payments-test-01" {
		t.Fatalf("suffix preview = %+v", rows)
	}
	rows, _ = st.PreviewBatchRename(ids, BatchRenameRule{Mode: RenameModeSequence, Pattern: "集群-{n}", Start: 1, Digits: 3})
	if rows[0].NewName != "集群-001" || rows[1].NewName != "集群-002" || rows[2].NewName != "集群-003" {
		t.Fatalf("sequence preview = %+v", rows)
	}

	// Rule validation rejects incomplete rules before any mutation.
	for _, rule := range []BatchRenameRule{
		{Mode: RenameModeReplace, Find: ""},
		{Mode: RenameModePrefix, Prefix: ""},
		{Mode: RenameModeSuffix, Suffix: ""},
		{Mode: RenameModeSequence, Pattern: "no-placeholder"},
		{Mode: "bogus"},
	} {
		if _, err := st.PreviewBatchRename(ids, rule); err == nil {
			t.Errorf("rule %+v was not rejected", rule)
		}
		if _, err := st.BatchRenameProfiles(nil, ids, rule); err == nil {
			t.Errorf("apply rule %+v was not rejected", rule)
		}
	}

	// Apply one rule and verify single-write persistence and untouched state.
	changed, err := st.BatchRenameProfiles(nil, ids, BatchRenameRule{Mode: RenameModeReplace, Find: "payments", Replace: "pay"})
	if err != nil {
		t.Fatalf("BatchRenameProfiles: %v", err)
	}
	if changed != 2 {
		t.Fatalf("changed = %d, want 2", changed)
	}
	loaded, err := store.Load()
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	got := map[string]string{}
	for _, p := range loaded.Profiles {
		got[p.ID] = p.Name
	}
	if got["ren-1"] != "pay-dev" || got["ren-2"] != "pay-test" || got["ren-3"] != "orders-dev" {
		t.Fatalf("persisted names = %+v", got)
	}
	for _, id := range ids {
		if cs := st.ConnStateOf(id); cs.Status != StatusIdle {
			t.Errorf("rename changed conn state of %s: %+v", id, cs)
		}
	}
	// Re-applying the same rule is a no-op.
	if n, err := st.BatchRenameProfiles(nil, ids, BatchRenameRule{Mode: RenameModeReplace, Find: "payments", Replace: "pay"}); err != nil || n != 0 {
		t.Fatalf("re-apply = %d, %v; want 0, nil", n, err)
	}
}

func TestBatchRenameConflictsBlockApply(t *testing.T) {
	a := governanceProfile("col-a", "alpha", "生产")
	b := governanceProfile("col-b", "beta", "生产")
	other := governanceProfile("col-c", "alpha", "测试")
	st, _ := newV016State(t, a, b, other)

	// Empty resulting name.
	rows, err := st.PreviewBatchRename([]string{a.ID}, BatchRenameRule{Mode: RenameModeReplace, Find: "alpha", Replace: ""})
	if err != nil || len(rows) != 1 || rows[0].Conflict == "" {
		t.Fatalf("empty name not flagged: rows=%+v err=%v", rows, err)
	}
	if _, err := st.BatchRenameProfiles(nil, []string{a.ID}, BatchRenameRule{Mode: RenameModeReplace, Find: "alpha", Replace: ""}); err == nil {
		t.Fatal("empty name apply must fail")
	}

	// Overlong resulting name.
	long := strings.Repeat("x", kafka.MaxProfileNameRunes+1)
	rows, _ = st.PreviewBatchRename([]string{a.ID}, BatchRenameRule{Mode: RenameModeReplace, Find: "alpha", Replace: long})
	if len(rows) != 1 || rows[0].Conflict == "" {
		t.Fatalf("overlong name not flagged: %+v", rows)
	}

	// Same-folder collision with an existing profile: renaming beta to alpha
	// conflicts in folder "生产", but renaming alpha in "测试" style is fine.
	rows, _ = st.PreviewBatchRename([]string{b.ID}, BatchRenameRule{Mode: RenameModeReplace, Find: "beta", Replace: "alpha"})
	if len(rows) != 1 || rows[0].Conflict == "" || !strings.Contains(rows[0].Conflict, "alpha") {
		t.Fatalf("same-folder collision not flagged: %+v", rows)
	}
	if _, err := st.BatchRenameProfiles(nil, []string{b.ID}, BatchRenameRule{Mode: RenameModeReplace, Find: "beta", Replace: "alpha"}); err == nil {
		t.Fatal("colliding apply must fail")
	}
	if p, _ := st.Profile(b.ID); p.Name != "beta" {
		t.Fatalf("failed apply mutated profile: %+v", p)
	}

	// Same name in a different folder is allowed.
	if got, err := st.BatchRenameProfiles(nil, []string{other.ID}, BatchRenameRule{Mode: RenameModeReplace, Find: "alpha", Replace: "gamma"}); err != nil || got != 1 {
		t.Fatalf("cross-folder rename = %d, %v", got, err)
	}
	// A batch containing any colliding row is rejected as a whole.
	before := append([]kafka.ClusterProfile(nil), st.Profiles.Peek()...)
	if _, err := st.BatchRenameProfiles(nil, []string{a.ID, b.ID}, BatchRenameRule{Mode: RenameModeReplace, Find: "beta", Replace: "alpha"}); err == nil {
		t.Fatal("batch with collision must fail")
	}
	after := st.Profiles.Peek()
	if len(after) != len(before) {
		t.Fatalf("rejected batch changed profiles: %+v", after)
	}
	for i := range before {
		if before[i].ID != after[i].ID || before[i].Name != after[i].Name {
			t.Fatalf("rejected batch mutated profile %d: %+v -> %+v", i, before[i], after[i])
		}
	}
}

func TestCleanupInvalidProfiles(t *testing.T) {
	valid := governanceProfile("cl-valid", "有效连接", "生产")
	valid.Env = kafka.EnvProd
	valid.ReadOnly = true
	valid.SASLPassword = "should-stay"
	noBoot := governanceProfile("cl-noboot", "无地址", "生产")
	noBoot.BootstrapServers = ""
	noBoot.SASLPassword = "secret-deleted"
	dup1 := governanceProfile("cl-dup1", "重名连接", "测试")
	dup2 := governanceProfile("cl-dup2", "重名连接", "测试")
	busy := governanceProfile("cl-busy", "忙碌无效", "测试")
	busy.BootstrapServers = ""
	badFolder := governanceProfile("cl-folder", "坏文件夹", "a/../b")

	st, store := newV016State(t, valid, noBoot, dup1, dup2, busy, badFolder)
	for _, p := range []kafka.ClusterProfile{valid, noBoot, dup1, dup2, busy, badFolder} {
		st.setConnState(p.ID, ConnState{Status: StatusIdle})
	}
	st.setConnState(busy.ID, ConnState{Status: StatusConnected})
	// Make the invalid no-address profile active and give it a tab so the
	// active-profile fallback and tab cleanup are exercised.
	st.ActiveProfileID.Set(noBoot.ID)
	st.Tabs.Set([]WorkspaceTab{
		{ID: "topic:" + noBoot.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: noBoot.ID},
		{ID: "brokers:" + valid.ID, Kind: TabBrokers, Title: "集群概览", ProfileID: valid.ID},
	})
	st.ActiveTabID.Set("topic:" + noBoot.ID + ":orders")

	invalid := st.ScanInvalidProfiles()
	byID := map[string]InvalidProfile{}
	for _, item := range invalid {
		byID[item.ProfileID] = item
	}
	if _, ok := byID[valid.ID]; ok {
		t.Fatalf("valid profile flagged invalid: %+v", byID[valid.ID])
	}
	if len(invalid) != 5 {
		t.Fatalf("invalid count = %d (%+v), want 5", len(invalid), invalid)
	}
	if item := byID[noBoot.ID]; len(item.Issues) == 0 || item.Busy {
		t.Errorf("noBoot issues=%+v busy=%v", item.Issues, item.Busy)
	}
	if item := byID[busy.ID]; !item.Busy {
		t.Errorf("busy profile not reported busy: %+v", item)
	}
	if item := byID[dup1.ID]; len(item.Issues) == 0 {
		t.Errorf("duplicate profile has no issue: %+v", item)
	}
	if item := byID[badFolder.ID]; len(item.Issues) == 0 {
		t.Errorf("bad folder profile has no issue: %+v", item)
	}

	// Valid connections cannot be deleted through cleanup.
	if _, err := st.CleanupInvalidProfiles(nil, []string{valid.ID}); err == nil {
		t.Fatal("cleanup accepted a valid connection")
	}
	if _, err := st.CleanupInvalidProfiles(nil, nil); err == nil {
		t.Fatal("cleanup accepted an empty selection")
	}

	// Delete invalid + busy + duplicates; busy is skipped, valid stays.
	res, err := st.CleanupInvalidProfiles(nil, []string{noBoot.ID, busy.ID, dup1.ID, dup2.ID, badFolder.ID})
	if err != nil {
		t.Fatalf("CleanupInvalidProfiles: %v", err)
	}
	if res.Deleted != 4 {
		t.Fatalf("deleted = %d, want 4 (result=%+v)", res.Deleted, res)
	}
	if len(res.Skipped) != 1 || res.Skipped[0].ProfileID != busy.ID {
		t.Fatalf("skipped = %+v, want busy only", res.Skipped)
	}
	remaining := st.Profiles.Peek()
	if len(remaining) != 2 {
		t.Fatalf("remaining profiles = %d (%+v), want 2", len(remaining), remaining)
	}
	if _, ok := st.Profile(valid.ID); !ok {
		t.Fatal("valid profile was deleted")
	}
	if p, ok := st.Profile(valid.ID); !ok || p.SASLPassword != "should-stay" {
		t.Fatalf("valid credential lost: %+v", p)
	}
	if _, ok := st.Profile(busy.ID); !ok {
		t.Fatal("busy invalid profile should remain")
	}
	// Active moved off the deleted profile and its tab was dropped.
	if st.ActiveProfileID.Peek() == noBoot.ID {
		t.Fatal("active profile still points at deleted connection")
	}
	if st.ActiveProfileID.Peek() != valid.ID {
		t.Errorf("active profile = %q, want %q", st.ActiveProfileID.Peek(), valid.ID)
	}
	for _, tab := range st.Tabs.Peek() {
		if tab.ProfileID == noBoot.ID {
			t.Errorf("deleted profile tab remained: %+v", tab)
		}
	}
	// Persisted store no longer carries deleted profiles or their credentials.
	loaded, err := store.Load()
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	for _, p := range loaded.Profiles {
		if p.ID == noBoot.ID || p.ID == dup1.ID || p.ID == dup2.ID || p.ID == badFolder.ID {
			t.Errorf("deleted profile still persisted: %+v", p)
		}
	}
	credRaw, err := os.ReadFile(filepath.Join(store.Dir, "credentials.json"))
	if err == nil {
		if strings.Contains(string(credRaw), noBoot.ID) {
			t.Errorf("deleted profile credential remained in credentials.json: %s", credRaw)
		}
		if !strings.Contains(string(credRaw), valid.ID) {
			t.Errorf("valid profile credential missing from credentials.json: %s", credRaw)
		}
	} else {
		t.Fatalf("read credentials.json: %v", err)
	}
	// No credential in memory either.
	if _, ok := st.Profile(noBoot.ID); ok {
		t.Fatal("deleted profile still in memory")
	}
}
