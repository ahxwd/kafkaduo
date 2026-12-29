// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"testing"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

func TestPinnedMessageColumnsPersistPerProfileAndTopic(t *testing.T) {
	a := sampleProfileForStateTest()
	b := sampleProfileForStateTest()
	b.ID = "conn-b"
	st := newStateTest(t, a, b)
	tabA := WorkspaceTab{ID: "topic:" + a.ID + ":orders", Kind: TabTopic, Title: "orders", Topic: "orders", ProfileID: a.ID}
	tabB := WorkspaceTab{ID: "topic:" + b.ID + ":orders", Kind: TabTopic, Title: "orders", Topic: "orders", ProfileID: b.ID}
	st.Tabs.Set([]WorkspaceTab{tabA, tabB})
	dA := st.TopicDataFor(tabA.ID, "orders")
	dB := st.TopicDataFor(tabB.ID, "orders")
	cols := []kafka.MessageColumn{
		{Source: kafka.MessageColumnJSON, Key: "eventType"},
		{Source: kafka.MessageColumnHeader, Key: "trace-id"},
	}
	st.SetTopicPinnedColumns(nil, tabA.ID, cols)
	if got := dA.PinnedColumns.Peek(); len(got) != 2 || got[0].Key != "eventType" || got[1].Key != "trace-id" {
		t.Fatalf("tab A pinned columns = %+v", got)
	}
	if got := dB.PinnedColumns.Peek(); len(got) != 0 {
		t.Fatalf("tab B should stay unpinned, got %+v", got)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	key := PinnedColumnsPreferenceKey(a.ID, "orders")
	if got := loaded.Preferences.PinnedMessageColumns[key]; len(got) != 2 || got[0].Key != "eventType" {
		t.Fatalf("persisted pinned columns = %+v", got)
	}
	if _, ok := loaded.Preferences.PinnedMessageColumns[PinnedColumnsPreferenceKey(b.ID, "orders")]; ok {
		t.Fatal("profile B unexpectedly received pinned columns")
	}

	// Recreating the tab state from preferences restores the pin list.
	st2 := New(st.Store)
	st2.Tabs.Set([]WorkspaceTab{tabA})
	restored := st2.TopicDataFor(tabA.ID, "orders")
	if got := restored.PinnedColumns.Peek(); len(got) != 2 || got[0].ID() != cols[0].ID() {
		t.Fatalf("restored pinned columns = %+v", got)
	}

	st.SetTopicPinnedColumns(nil, tabA.ID, nil)
	loaded, err = st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := loaded.Preferences.PinnedMessageColumns[key]; ok {
		t.Fatalf("cleared pinned columns still persisted: %+v", loaded.Preferences.PinnedMessageColumns)
	}
}

func TestConnectivityReportPersistsAndForgets(t *testing.T) {
	p := sampleProfileForStateTest()
	st := newStateTest(t, p)
	rep := kafka.ConnectivityReport{
		Mode:      kafka.DiscoveryBootstrap,
		OK:        true,
		ElapsedMs: 12,
		Results:   []kafka.ConnectivityResult{{Address: "127.0.0.1:9092", OK: true, LatencyMs: 11}},
	}
	st.SaveConnectivityReport(nil, p.ID, rep)
	got, ok := st.ConnectivityReportFor(p.ID)
	if !ok || !got.OK || got.ElapsedMs != 12 || len(got.Results) != 1 {
		t.Fatalf("report = %+v ok=%v", got, ok)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if stored, ok := loaded.Preferences.ConnectivityReports[p.ID]; !ok || stored.ElapsedMs != 12 {
		t.Fatalf("persisted report = %+v ok=%v", stored, ok)
	}
	// Survives a restart.
	restarted := New(st.Store)
	if got, ok := restarted.ConnectivityReportFor(p.ID); !ok || got.ElapsedMs != 12 {
		t.Fatalf("restarted report = %+v ok=%v", got, ok)
	}
	restarted.ForgetConnectivityReport(nil, p.ID)
	if _, ok := restarted.ConnectivityReportFor(p.ID); ok {
		t.Fatal("forgotten report still present")
	}
}

// sampleProfileForStateTest returns a minimal valid profile backed by a
// temporary store.
func sampleProfileForStateTest() kafka.ClusterProfile {
	p := kafka.NewProfile()
	p.ID = "conn-a"
	p.Name = "A"
	p.BootstrapServers = "127.0.0.1:9092"
	return p
}

func newStateTest(t *testing.T, profiles ...kafka.ClusterProfile) *AppState {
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
	}
	return st
}
