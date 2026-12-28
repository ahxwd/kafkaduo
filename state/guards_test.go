// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mygo-kafkatool/kafka"
)

func newGuardState(t *testing.T) (*AppState, kafka.ClusterProfile) {
	t.Helper()
	st := newStateWithStore(t)
	p := kafka.NewProfile()
	p.ID = "guard"
	p.Name = "连接A"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-guard"
	st.Profiles.Set([]kafka.ClusterProfile{p})
	st.ActiveProfileID.Set(p.ID)
	return st, p
}

func TestProfileOperationsRequireDisconnect(t *testing.T) {
	st, p := newGuardState(t)
	st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接"})

	edited := p
	edited.Name = "改名"
	if st.UpsertProfile(nil, edited) {
		t.Fatal("editing a connected profile must be refused")
	}
	if got, _ := st.Profile(p.ID); got.Name != "连接A" {
		t.Fatalf("profile changed while connected: %+v", got)
	}
	st.DuplicateProfile(nil, p.ID)
	if len(st.Profiles.Peek()) != 1 {
		t.Fatalf("duplicating a connected profile must be refused: %+v", st.Profiles.Peek())
	}
	st.DeleteProfile(nil, p.ID)
	if len(st.Profiles.Peek()) != 1 {
		t.Fatalf("deleting a connected profile must be refused: %+v", st.Profiles.Peek())
	}

	// Connecting is also a live session and blocks configuration changes.
	st.setConnState(p.ID, ConnState{Status: StatusConnecting, Message: "正在连接…"})
	if st.UpsertProfile(nil, edited) {
		t.Fatal("editing a connecting profile must be refused")
	}
	if st.ProfileBusy(p.ID) != true {
		t.Fatal("connecting profile should be busy")
	}

	// Disconnecting unlocks edit, duplicate and delete.
	st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	st.DisconnectCluster(nil, p.ID)
	if st.ProfileBusy(p.ID) {
		t.Fatal("disconnected profile should not be busy")
	}
	if !st.UpsertProfile(nil, edited) {
		t.Fatal("editing a disconnected profile should succeed")
	}
	if got, _ := st.Profile(p.ID); got.Name != "改名" {
		t.Fatalf("profile not updated: %+v", got)
	}
	st.DuplicateProfile(nil, p.ID)
	if len(st.Profiles.Peek()) != 2 {
		t.Fatalf("duplicate after disconnect = %+v", st.Profiles.Peek())
	}
	st.DeleteProfile(nil, p.ID)
	if len(st.Profiles.Peek()) != 1 {
		t.Fatalf("delete after disconnect = %+v", st.Profiles.Peek())
	}
}

func TestDisconnectClosesTabsAndBlocksReopen(t *testing.T) {
	st, p := newGuardState(t)
	st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	st.Brokers.Set([]kafka.BrokerInfo{{ID: 1}})
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders"}})
	st.TopicsProfile.Set(p.ID)
	st.Health.Set(&kafka.ClusterHealth{ClusterID: "c1", StatusLabel: "健康"})
	gd := st.Groups()
	gd.Groups.Set([]kafka.GroupSummary{{Group: "g1"}})
	gd.GroupsProfile.Set(p.ID)
	gd.Loaded.Set(true)

	brokersTab := WorkspaceTab{ID: "brokers:" + p.ID, Kind: TabBrokers, Title: "集群概览", ProfileID: p.ID}
	topicTab := WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: p.ID}
	groupsTab := WorkspaceTab{ID: "groups:" + p.ID, Kind: TabGroups, Title: "消费组详情", ProfileID: p.ID}
	st.Tabs.Set([]WorkspaceTab{brokersTab, topicTab, groupsTab})
	st.ActiveTabID.Set(groupsTab.ID)
	_ = st.TopicDataFor(topicTab.ID, "orders")

	st.DisconnectCluster(nil, p.ID)

	if got := st.ConnStateOf(p.ID).Status; got != StatusIdle {
		t.Fatalf("status = %q", got)
	}
	if len(st.Tabs.Peek()) != 0 || st.ActiveTabID.Peek() != "" {
		t.Fatalf("tabs not closed: %+v active=%q", st.Tabs.Peek(), st.ActiveTabID.Peek())
	}
	if _, ok := st.topicData[topicTab.ID]; ok {
		t.Error("topic data not dropped")
	}
	if st.Health.Peek() != nil {
		t.Error("health snapshot not cleared")
	}
	if len(st.Brokers.Peek()) != 0 || len(st.Topics.Peek()) != 0 || st.TopicsProfile.Peek() != "" {
		t.Errorf("runtime data not cleared")
	}
	if len(st.Groups().Groups.Peek()) != 0 || st.Groups().GroupsProfile.Peek() != "" {
		t.Errorf("groups data not cleared")
	}

	// A disconnected profile cannot open any workspace tab again.
	st.OpenBrokersTab(nil)
	st.OpenTopicTab(nil, "orders")
	st.OpenGroupsTab(nil, "g1")
	if len(st.Tabs.Peek()) != 0 {
		t.Fatalf("tabs opened while disconnected: %+v", st.Tabs.Peek())
	}
}

func TestDebugLogTightensExistingFilePermissions(t *testing.T) {
	st, _ := newGuardState(t)
	path := st.Debug.Path()
	if err := os.WriteFile(path, []byte("preexisting\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	st.Debug.SetEnabled(true)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("debug.log mode = %o, want 600", got)
	}
}

func TestReleaseMemoryNilContextDoesNotPanic(t *testing.T) {
	st, _ := newGuardState(t)
	st.ReleaseMemory(nil)
	if st.MemoryReleaseBusy.Peek() {
		t.Error("ReleaseMemory(nil) should be a no-op")
	}
}

func TestDebugLogWritesFileAndPersists(t *testing.T) {
	st, _ := newGuardState(t)
	if st.Debug == nil {
		t.Fatal("debug log not initialised")
	}
	if st.Debug.Enabled.Peek() {
		t.Fatal("debug mode should start disabled")
	}

	st.SetDebugEnabled(true)
	st.Debugf("test", "hello %d", 1)
	path := st.Debug.Path()
	if path == "" {
		t.Fatal("empty debug log path")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read debug.log: %v", err)
	}
	text := string(data)
	for _, want := range []string{"调试模式已开启", "[test] hello 1", "KafkaDuo v"} {
		if !strings.Contains(text, want) {
			t.Errorf("debug.log missing %q:\n%s", want, text)
		}
	}
	if snap := st.Debug.Snapshot(); !strings.Contains(snap, "[test] hello 1") {
		t.Errorf("snapshot missing entry: %q", snap)
	}
	if len(st.Debug.Lines.Peek()) == 0 {
		t.Error("reactive preview lines empty")
	}

	// Persisting the preference re-enables logging on the next launch.
	prefs := st.Prefs.Peek()
	prefs.DebugMode = true
	st.UpdatePrefs(nil, prefs)
	st2 := New(st.Store)
	if !st2.Debug.Enabled.Peek() {
		t.Fatal("debug mode not restored from preferences")
	}
	// Clear truncates both the ring and the log file.
	st2.Debug.Clear()
	if len(st2.Debug.Lines.Peek()) != 0 || st2.Debug.Snapshot() != "" {
		t.Error("clear did not empty the ring")
	}
	if info, err := os.Stat(path); err == nil && info.Size() != 0 {
		t.Errorf("debug.log not truncated: size=%d", info.Size())
	}
	st2.SetDebugEnabled(false)
	if st2.Debug.Enabled.Peek() {
		t.Error("debug mode still enabled after disabling")
	}
}

func TestDebugLogArchivesAndPrunes(t *testing.T) {
	st := newStateWithStore(t)
	st.SetDebugEnabled(true)
	defer st.Debug.Close()
	st.Debugf("test", "before archive line")

	now := time.Now()
	archived, removed, count, totalBytes, err := st.Debug.Maintain(now)
	if err != nil {
		t.Fatalf("maintain: %v", err)
	}
	if archived != 1 || removed != 0 || count != 1 || totalBytes <= 0 {
		t.Fatalf("maintain = archived %d, removed %d, count %d, bytes %d", archived, removed, count, totalBytes)
	}
	archives, err := filepath.Glob(filepath.Join(st.Store.Dir, "debug-*.log.gz"))
	if err != nil || len(archives) != 1 {
		t.Fatalf("archives = %v, err = %v", archives, err)
	}
	info, err := os.Stat(archives[0])
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("archive mode = %o, want 600", info.Mode().Perm())
	}
	f, err := os.Open(archives[0])
	if err != nil {
		t.Fatal(err)
	}
	gz, err := gzip.NewReader(f)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	body, err := io.ReadAll(gz)
	gz.Close()
	f.Close()
	if err != nil {
		t.Fatalf("read archive: %v", err)
	}
	if !strings.Contains(string(body), "before archive line") {
		t.Errorf("archive missing log content: %q", string(body))
	}

	// The active log is reopened for new entries after rotation.
	st.Debugf("test", "after archive line")
	active, err := os.ReadFile(st.Debug.Path())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(active), "before archive line") || !strings.Contains(string(active), "after archive line") {
		t.Errorf("active log after rotation = %q", string(active))
	}

	// Archived logs older than the retention window are deleted when the
	// retention setting is applied.
	oldArchive := filepath.Join(st.Store.Dir, "debug-old.log.gz")
	if err := os.WriteFile(oldArchive, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := now.Add(-10 * 24 * time.Hour)
	if err := os.Chtimes(oldArchive, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	st.Debug.SetRetentionDays(3)
	if _, err := os.Stat(oldArchive); !os.IsNotExist(err) {
		t.Errorf("expired archive should be removed, stat err = %v", err)
	}
	count, _, err = st.Debug.ArchiveStats()
	if err != nil || count != 1 {
		t.Errorf("archive stats after prune = count %d, err %v; want 1", count, err)
	}
}
