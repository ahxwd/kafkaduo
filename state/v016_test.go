// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

func newV016State(t *testing.T, profiles ...kafka.ClusterProfile) (*AppState, *storage.Store) {
	t.Helper()
	store, err := storage.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	st := New(store)
	if len(profiles) > 0 {
		st.Profiles.Set(profiles)
		if err := store.SaveProfiles(profiles); err != nil {
			t.Fatal(err)
		}
		st.ActiveProfileID.Set(profiles[0].ID)
		st.setConnState(profiles[0].ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	}
	return st, store
}

func v016Profile(id, name string) kafka.ClusterProfile {
	p := kafka.NewProfile()
	p.ID = id
	p.Name = name
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-" + id
	return p
}

func v016Detail(group string, lag, current, end int64) *kafka.GroupDetail {
	return &kafka.GroupDetail{
		Group: group, State: "Stable",
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: current, LogStart: 0, LogEnd: end, Lag: lag},
		},
		TotalLag: lag, TotalCurrent: current, TotalEnd: end,
	}
}

func TestLagSnapshotPersistenceRetentionAndHydration(t *testing.T) {
	p := v016Profile("snap", "快照集群")
	st, store := newV016State(t, p)
	prefs := st.Prefs.Peek()
	prefs.LagSnapshotKeep = 2
	st.UpdatePrefs(nil, prefs)

	gd := st.Groups()
	gd.SelectedGroup.Set("g1")
	for _, d := range []*kafka.GroupDetail{
		v016Detail("g1", 600, 400, 1000),
		v016Detail("g1", 450, 650, 1100),
		v016Detail("g1", 300, 1300, 1600),
	} {
		gd.Detail.Set(d)
		st.SaveGroupLagSnapshot(nil, "g1")
		// Snapshots are timestamped in milliseconds; keep successive saves in
		// different milliseconds so rate analysis has a positive interval.
		time.Sleep(2 * time.Millisecond)
	}

	// Only the newest two snapshots are kept (retention = 2).
	hist := gd.LagHistory.Peek()["g1"]
	if len(hist) != 2 {
		t.Fatalf("history len = %d, want 2: %+v", len(hist), hist)
	}
	if hist[0].TotalLag != 450 || hist[1].TotalLag != 300 {
		t.Errorf("retained snapshots = %d, %d; want 450, 300", hist[0].TotalLag, hist[1].TotalLag)
	}
	latest := gd.LagSnapshots.Peek()["g1"]
	if latest == nil || latest.TotalLag != 300 {
		t.Fatalf("latest snapshot = %+v, want TotalLag 300", latest)
	}
	if latest.TotalCurrent != 1300 || latest.TotalEnd != 1600 {
		t.Errorf("latest totals = %d/%d, want 1300/1600", latest.TotalCurrent, latest.TotalEnd)
	}
	rate := kafka.AnalyzeGroupSnapshots(hist, 300)
	dt := float64(hist[1].SavedAt-hist[0].SavedAt) / 1000.0
	if rate.Samples != 2 || !rate.CatchUpKnown || rate.DurationSecs != dt {
		t.Fatalf("rate = %+v, want 2 samples over %vs", rate, dt)
	}
	if wantProduce, wantConsume := 500/dt, 650/dt; rate.ProduceRate != wantProduce || rate.ConsumeRate != wantConsume {
		t.Errorf("rates = produce %v consume %v, want %v / %v", rate.ProduceRate, rate.ConsumeRate, wantProduce, wantConsume)
	}
	if wantETA := int64(math.Ceil(300 / rate.NetRate)); rate.ETASeconds != wantETA {
		t.Errorf("ETA = %d, want %d", rate.ETASeconds, wantETA)
	}

	// Persisted file exists with 0600 permissions and two entries.
	path := filepath.Join(store.Dir, "lag_snapshots.json")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("lag_snapshots.json missing: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("lag_snapshots.json mode = %o, want 600", info.Mode().Perm())
	}
	loaded, err := store.LoadLagSnapshots()
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded[p.ID]["g1"]; len(got) != 2 || got[1].TotalLag != 300 {
		t.Errorf("persisted snapshots = %+v", got)
	}

	// A fresh AppState (app restart) loads the file and hydrates the runtime
	// signals once the group list / detail is loaded.
	st2 := New(store)
	st2.Profiles.Set([]kafka.ClusterProfile{p})
	st2.ActiveProfileID.Set(p.ID)
	gd2 := st2.Runtime(p.ID).Groups
	if gd2.LagSnapshots.Peek() != nil {
		t.Fatalf("snapshots should stay unhydrated before loading: %+v", gd2.LagSnapshots.Peek())
	}
	st2.hydrateLagSnapshots(p.ID, gd2)
	hist2 := gd2.LagHistory.Peek()["g1"]
	if len(hist2) != 2 || hist2[1].TotalLag != 300 {
		t.Errorf("hydrated history = %+v", hist2)
	}
	if got := gd2.LagSnapshots.Peek()["g1"]; got == nil || got.TotalLag != 300 {
		t.Errorf("hydrated latest = %+v", got)
	}
	if got := st2.GroupSnapshotHistory("g1"); len(got) != 2 {
		t.Errorf("GroupSnapshotHistory = %d entries, want 2", len(got))
	}

	// Lowering the retention trims history and persists the result.
	st2.ApplySnapshotKeep(nil, 1)
	if got := gd2.LagHistory.Peek()["g1"]; len(got) != 1 || got[0].TotalLag != 300 {
		t.Errorf("trimmed history = %+v", got)
	}
	loaded, err = store.LoadLagSnapshots()
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded[p.ID]["g1"]; len(got) != 1 {
		t.Errorf("persisted trimmed history = %d entries, want 1", len(got))
	}

	// Clearing the group snapshot removes it from memory and disk.
	st2.ClearGroupLagSnapshot("g1")
	if len(gd2.LagSnapshots.Peek()) != 0 || len(gd2.LagHistory.Peek()) != 0 {
		t.Errorf("signals not cleared: latest=%+v history=%+v", gd2.LagSnapshots.Peek(), gd2.LagHistory.Peek())
	}
	loaded, err = store.LoadLagSnapshots()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded) != 0 {
		t.Errorf("persisted snapshots not cleared: %+v", loaded)
	}
}

func TestLagSnapshotsPerGroupAndDeleteProfile(t *testing.T) {
	p := v016Profile("snap2", "快照集群2")
	st, store := newV016State(t, p)
	gd := st.Groups()
	gd.SelectedGroup.Set("g1")
	gd.Detail.Set(v016Detail("g1", 100, 900, 1000))
	st.SaveGroupLagSnapshot(nil, "g1")
	gd.SelectedGroup.Set("g2")
	gd.Detail.Set(v016Detail("g2", 50, 50, 100))
	st.SaveGroupLagSnapshot(nil, "g2")

	if len(gd.LagHistory.Peek()) != 2 {
		t.Fatalf("history groups = %+v", gd.LagHistory.Peek())
	}
	st.ClearGroupLagSnapshot("g1")
	if gd.LagSnapshots.Peek()["g1"] != nil {
		t.Errorf("g1 snapshot not cleared: %+v", gd.LagSnapshots.Peek())
	}
	if gd.LagSnapshots.Peek()["g2"] == nil {
		t.Errorf("clearing g1 dropped g2: %+v", gd.LagSnapshots.Peek())
	}
	loaded, err := store.LoadLagSnapshots()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded[p.ID]) != 1 || loaded[p.ID]["g2"] == nil {
		t.Errorf("persisted after clear = %+v", loaded)
	}

	// Deleting a connection drops its persisted snapshots as well.
	st.setConnState(p.ID, ConnState{Status: StatusIdle})
	st.DeleteProfile(nil, p.ID)
	loaded, err = store.LoadLagSnapshots()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded) != 0 {
		t.Errorf("snapshots survived profile deletion: %+v", loaded)
	}
}

func TestConnectionFoldersCRUDAndAssignment(t *testing.T) {
	p1 := v016Profile("f1", "生产集群")
	p2 := v016Profile("f2", "测试集群")
	st, store := newV016State(t, p1, p2)

	if err := st.CreateFolder(nil, "  生产  "); err != nil {
		t.Fatalf("create folder: %v", err)
	}
	if got := st.FolderList(); len(got) != 1 || got[0] != "生产" {
		t.Fatalf("folders = %v, want [生产]", got)
	}
	if err := st.CreateFolder(nil, "生产"); err == nil {
		t.Error("duplicate folder name should be rejected")
	}
	if err := st.CreateFolder(nil, "   "); err == nil {
		t.Error("empty folder name should be rejected")
	}
	if err := st.CreateFolder(nil, strings.Repeat("长", 41)); err == nil {
		t.Error("overlong folder name should be rejected")
	}
	loaded, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Preferences.ConnectionFolders) != 1 || loaded.Preferences.ConnectionFolders[0] != "生产" {
		t.Errorf("persisted folders = %v", loaded.Preferences.ConnectionFolders)
	}

	// Move a connection into the folder; the assignment persists in
	// connections.json.
	st.MoveProfileToFolder(nil, p1.ID, "生产")
	if got := folderOfProfile(st, p1.ID); got != "生产" {
		t.Errorf("p1 folder = %q, want 生产", got)
	}
	loaded, err = store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := loadedProfileFolder(loaded.Profiles, p1.ID); got != "生产" {
		t.Errorf("persisted p1 folder = %q, want 生产", got)
	}
	// Unknown folders are ignored and the connection stays where it was.
	st.MoveProfileToFolder(nil, p1.ID, "不存在")
	if got := folderOfProfile(st, p1.ID); got != "生产" {
		t.Errorf("unknown folder changed p1 folder to %q", got)
	}
	// Moving to an empty folder returns the connection to the top level.
	st.MoveProfileToFolder(nil, p1.ID, "")
	if got := folderOfProfile(st, p1.ID); got != "" {
		t.Errorf("p1 folder after remove = %q, want empty", got)
	}
	st.MoveProfileToFolder(nil, p1.ID, "生产")

	// Second folder + connection.
	if err := st.CreateFolder(nil, "测试"); err != nil {
		t.Fatal(err)
	}
	st.MoveProfileToFolder(nil, p2.ID, "测试")
	if got := st.FolderList(); len(got) != 2 || got[0] != "生产" || got[1] != "测试" {
		t.Fatalf("folders = %v, want [生产 测试]", got)
	}

	// Renaming reassigns the connections inside the folder.
	if err := st.RenameFolder(nil, "生产", "Prod"); err != nil {
		t.Fatalf("rename folder: %v", err)
	}
	if got := folderOfProfile(st, p1.ID); got != "Prod" {
		t.Errorf("p1 folder after rename = %q, want Prod", got)
	}
	if got := st.FolderList(); len(got) != 2 || got[0] != "Prod" || got[1] != "测试" {
		t.Errorf("folders after rename = %v", got)
	}
	if err := st.RenameFolder(nil, "Prod", "测试"); err == nil {
		t.Error("renaming onto an existing folder should be rejected")
	}
	if err := st.RenameFolder(nil, "不存在", "X"); err == nil {
		t.Error("renaming a missing folder should fail")
	}
	if err := st.RenameFolder(nil, "Prod", ""); err == nil {
		t.Error("renaming to an empty name should fail")
	}

	// Deleting a folder keeps its connections and moves them to the top level.
	st.DeleteFolder(nil, "Prod")
	if got := folderOfProfile(st, p1.ID); got != "" {
		t.Errorf("p1 folder after folder delete = %q, want empty", got)
	}
	if len(st.Profiles.Peek()) != 2 {
		t.Errorf("deleting a folder dropped connections: %d profiles", len(st.Profiles.Peek()))
	}
	if got := st.FolderList(); len(got) != 1 || got[0] != "测试" {
		t.Errorf("folders after delete = %v, want [测试]", got)
	}
	loaded, err = store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := loadedProfileFolder(loaded.Profiles, p1.ID); got != "" {
		t.Errorf("persisted p1 folder after delete = %q, want empty", got)
	}
	if got := loadedProfileFolder(loaded.Profiles, p2.ID); got != "测试" {
		t.Errorf("persisted p2 folder = %q, want 测试", got)
	}
	if len(loaded.Profiles) != 2 {
		t.Errorf("persisted profiles = %d, want 2", len(loaded.Profiles))
	}
}

func folderOfProfile(st *AppState, id string) string {
	for _, p := range st.Profiles.Peek() {
		if p.ID == id {
			return p.Folder
		}
	}
	return ""
}

func loadedProfileFolder(profiles []kafka.ClusterProfile, id string) string {
	for _, p := range profiles {
		if p.ID == id {
			return p.Folder
		}
	}
	return ""
}

func TestEnsureSingletonTabDeduplicatesPerClusterAndKind(t *testing.T) {
	p := v016Profile("tab", "标签集群")
	other := v016Profile("other", "其它集群")
	st, _ := newV016State(t, p, other)
	st.ActiveProfileID.Set(p.ID)

	// Opening the cluster overview repeatedly never adds a second tab.
	st.OpenBrokersTab(nil)
	st.OpenBrokersTab(nil)
	st.OpenBrokersTab(nil)
	brokers := 0
	for _, tab := range st.Tabs.Peek() {
		if tab.Kind == TabBrokers && tab.ProfileID == p.ID {
			brokers++
		}
	}
	if brokers != 1 || len(st.Tabs.Peek()) != 1 {
		t.Fatalf("brokers tabs = %d, total = %d, want 1/1: %+v", brokers, len(st.Tabs.Peek()), st.Tabs.Peek())
	}

	// Stale duplicate tabs (same kind + cluster, different IDs / titles) are
	// collapsed into the first one instead of opening yet another tab.
	st.Tabs.Set([]WorkspaceTab{
		{ID: "groups-a", Kind: TabGroups, Title: "消费组", ProfileID: p.ID},
		{ID: "groups-b", Kind: TabGroups, Title: "消费组详情", ProfileID: p.ID},
		{ID: "acl-a", Kind: TabACL, Title: "ACL 权限", ProfileID: p.ID},
		{ID: "brokers-a", Kind: TabBrokers, Title: "集群概览", ProfileID: p.ID},
		{ID: "other-brokers", Kind: TabBrokers, Title: "集群概览", ProfileID: other.ID},
	})
	id, created := st.ensureSingletonTab(TabGroups, p.ID, "groups:"+p.ID, "消费组详情")
	if created {
		t.Error("existing groups tab should be reused, not created")
	}
	if id != "groups-a" {
		t.Errorf("focused tab = %q, want groups-a", id)
	}
	if st.ActiveTabID.Peek() != "groups-a" {
		t.Errorf("active tab = %q, want groups-a", st.ActiveTabID.Peek())
	}
	groups := 0
	for _, tab := range st.Tabs.Peek() {
		if tab.Kind == TabGroups && tab.ProfileID == p.ID {
			groups++
		}
	}
	if groups != 1 {
		t.Errorf("groups tabs after dedupe = %d, want 1: %+v", groups, st.Tabs.Peek())
	}
	if len(st.Tabs.Peek()) != 4 {
		t.Errorf("total tabs = %d, want 4: %+v", len(st.Tabs.Peek()), st.Tabs.Peek())
	}

	// The same kind for a different cluster is a distinct singleton.
	otherID, createdOther := st.ensureSingletonTab(TabGroups, other.ID, "groups:"+other.ID, "消费组详情")
	if !createdOther || otherID != "groups:"+other.ID {
		t.Errorf("other cluster groups tab = %q created=%v", otherID, createdOther)
	}
	if len(st.Tabs.Peek()) != 5 {
		t.Errorf("total tabs after other cluster = %d, want 5", len(st.Tabs.Peek()))
	}
	// Re-running for the first cluster focuses its tab and leaves the total.
	again, createdAgain := st.ensureSingletonTab(TabGroups, p.ID, "groups:"+p.ID, "消费组详情")
	if createdAgain || again != "groups-a" || len(st.Tabs.Peek()) != 5 {
		t.Errorf("re-focus = %q created=%v total=%d", again, createdAgain, len(st.Tabs.Peek()))
	}

	// ksqlDB and ACL also deduplicate per cluster.
	st.Tabs.Set(nil)
	ksqlID, ksqlCreated := st.ensureSingletonTab(TabKSQLDB, p.ID, "ksqldb:"+p.ID, "ksqlDB")
	if !ksqlCreated {
		t.Fatal("first ksqlDB tab should be created")
	}
	if _, created := st.ensureSingletonTab(TabKSQLDB, p.ID, "ksqldb:"+p.ID, "ksqlDB"); created {
		t.Error("second ksqlDB tab should reuse the first")
	}
	aclID, aclCreated := st.ensureSingletonTab(TabACL, p.ID, "acl:"+p.ID, "ACL 权限")
	if !aclCreated || aclID == ksqlID {
		t.Errorf("ACL tab = %q created=%v", aclID, aclCreated)
	}
	if len(st.Tabs.Peek()) != 2 {
		t.Errorf("tabs = %+v, want ksqlDB + ACL", st.Tabs.Peek())
	}
}
