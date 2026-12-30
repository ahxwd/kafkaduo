// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestBlackboxGroupsReadActionsStayBoundToTabProfile pins down that refresh
// and snapshot actions in a consumer-group tab never resolve the active
// connection when another connection happens to be selected.
func TestBlackboxGroupsReadActionsStayBoundToTabProfile(t *testing.T) {
	clusterA := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	clusterB := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	t.Cleanup(clusterA.Close)
	t.Cleanup(clusterB.Close)
	seedA, closeA := newSeedClient(t, clusterA)
	defer closeA()
	seedB, closeB := newSeedClient(t, clusterB)
	defer closeB()
	commitGroup(t, seedA, "shared-group", "orders")
	commitGroup(t, seedB, "shared-group", "orders")

	pA := kafka.NewProfile()
	pA.ID = "read-iso-a"
	pA.Name = "集群甲"
	pA.BootstrapServers = strings.Join(clusterA.ListenAddrs(), ",")
	pA.Env = kafka.EnvDev
	pB := kafka.NewProfile()
	pB.ID = "read-iso-b"
	pB.Name = "集群乙"
	pB.BootstrapServers = strings.Join(clusterB.ListenAddrs(), ",")
	pB.Env = kafka.EnvDev
	st := newTestState(t, pA, pB)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, pA.Name)
	waitFor(t, tt, "A connected", func() bool { return st.ConnStateOf(pA.ID).Status == state.StatusConnected })
	connectProfile(t, tt, pB.Name)
	waitFor(t, tt, "B connected", func() bool { return st.ConnStateOf(pB.ID).Status == state.StatusConnected })

	rtA := st.Runtime(pA.ID)
	rtA.Groups.Groups.Set([]kafka.GroupSummary{{Group: "shared-group", State: "Empty"}})
	rtA.Groups.GroupsProfile.Set(pA.ID)
	rtA.Groups.Loaded.Set(true)
	rtA.Groups.SelectedGroup.Set("shared-group")
	rtA.Groups.Detail.Set(&kafka.GroupDetail{Group: "shared-group", State: "Empty"})
	tab := state.WorkspaceTab{ID: "groups:" + pA.ID, Kind: state.TabGroups, Title: "消费组详情", ProfileID: pA.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	// A's tab stays visible while the active connection is B.
	st.SetActiveProfile(nil, pB.ID)
	tt.Frame()
	rtB := st.Runtime(pB.ID)
	beforeB := rtB.Groups.Detail.Peek()
	if err := tt.Click("刷新当前消费组"); err != nil {
		t.Fatalf("click refresh: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A group detail refreshed", func() bool {
		return rtA.Groups.Detail.Peek() != nil && !rtA.Groups.DetailLoading.Peek()
	})
	for i := 0; i < 50; i++ {
		tt.Frame()
		if rtB.Groups.Detail.Peek() != beforeB || rtB.Groups.DetailLoading.Peek() {
			t.Fatalf("refresh in A's group tab targeted active cluster B")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Saving and clearing snapshots must also stay on A.
	st.SaveGroupLagSnapshotFor(nil, pA.ID, "shared-group")
	if rtA.Groups.LagSnapshots.Peek()["shared-group"] == nil {
		t.Fatal("A lag snapshot missing after SaveGroupLagSnapshotFor")
	}
	if rtB.Groups.LagSnapshots.Peek()["shared-group"] != nil {
		t.Fatal("saving A's snapshot leaked into B")
	}
	st.ClearGroupLagSnapshotFor(pA.ID, "shared-group")
	if rtA.Groups.LagSnapshots.Peek()["shared-group"] != nil {
		t.Fatal("A lag snapshot not cleared by ClearGroupLagSnapshotFor")
	}
}

// TestBlackboxOverviewShowsTabProfileDataWhenAnotherIsActive verifies the
// overview tab renders its own profile's runtime topics even if another
// connection is active.
func TestBlackboxOverviewShowsTabProfileDataWhenAnotherIsActive(t *testing.T) {
	clusterA := kfake.MustCluster(kfake.SeedTopics(1, "a-only"))
	clusterB := kfake.MustCluster(kfake.SeedTopics(1, "b-only"))
	t.Cleanup(clusterA.Close)
	t.Cleanup(clusterB.Close)
	pA := kafka.NewProfile()
	pA.ID = "view-iso-a"
	pA.Name = "集群甲"
	pA.BootstrapServers = strings.Join(clusterA.ListenAddrs(), ",")
	pA.Env = kafka.EnvDev
	pB := kafka.NewProfile()
	pB.ID = "view-iso-b"
	pB.Name = "集群乙"
	pB.BootstrapServers = strings.Join(clusterB.ListenAddrs(), ",")
	pB.Env = kafka.EnvDev
	st := newTestState(t, pA, pB)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, pA.Name)
	waitFor(t, tt, "A connected", func() bool {
		return st.ConnStateOf(pA.ID).Status == state.StatusConnected && len(st.Runtime(pA.ID).Topics.Peek()) == 1
	})
	connectProfile(t, tt, pB.Name)
	waitFor(t, tt, "B connected", func() bool {
		return st.ConnStateOf(pB.ID).Status == state.StatusConnected && len(st.Runtime(pB.ID).Topics.Peek()) == 1
	})
	// Collapse the sidebar so sidebar topic rows cannot satisfy the text check.
	if err := tt.Click("收起侧边栏"); err != nil {
		t.Fatalf("collapse sidebar: %v", err)
	}
	aTab := state.WorkspaceTab{ID: "brokers:" + pA.ID, Kind: state.TabBrokers, Title: "集群概览", ProfileID: pA.ID}
	st.Tabs.Set([]state.WorkspaceTab{aTab})
	st.ActiveTabID.Set(aTab.ID)
	st.SetActiveProfile(nil, pB.ID)
	tt.Frame()
	tt.Frame()
	if !tt.HasText("a-only") {
		t.Fatalf("A overview missing A's topic; texts=%q", tt.Texts())
	}
	if tt.HasText("b-only") {
		t.Fatalf("A overview leaked active B's topic; texts=%q", tt.Texts())
	}
}
