// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"testing"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestBlackboxTabGroupsKeep3ClusterMutationsIsolated connects three real
// kfake clusters that all expose the same "orders" topic and "shared-group"
// consumer group. Tabs of all three clusters live in the same workspace and
// are shown in cluster-grouped tabs. Switching clusters through the tab group
// headers and deleting A's orders / resetting B's shared-group must never
// touch the same-named topic or group on either other cluster.
func TestBlackboxTabGroupsKeep3ClusterMutationsIsolated(t *testing.T) {
	clusters := make([]*kfake.Cluster, 3)
	profiles := make([]kafka.ClusterProfile, 3)
	msgCounts := []int{3, 5, 7}
	names := []string{"集群甲", "集群乙", "集群丙"}
	ids := []string{"tab-iso-a", "tab-iso-b", "tab-iso-c"}
	for i := 0; i < 3; i++ {
		cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders", scaleKeepTopic(i)))
		t.Cleanup(cluster.Close)
		clusters[i] = cluster
		seed, closeSeed := newSeedClient(t, cluster)
		seedMessages(t, seed, "orders", msgCounts[i])
		commitGroup(t, seed, "shared-group", "orders")
		closeSeed()
		profiles[i] = isolationProfile(t, ids[i], names[i], cluster, kafka.EnvDev)
	}

	st := newTestState(t, profiles...)
	tt := ui.NewTester(func() { Root(st) }, 1440, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	expanded := func(p kafka.ClusterProfile) bool {
		_, ok := tt.Find("打开全部 Topics · " + p.Name)
		return ok
	}
	collapseAllTrees := func() {
		t.Helper()
		if !tt.HasText("全部收起") {
			return
		}
		if err := tt.Click("全部收起"); err != nil {
			t.Fatalf("collapse all sidebar trees: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
	}
	expandTree := func(p kafka.ClusterProfile) {
		t.Helper()
		if expanded(p) {
			return
		}
		if err := tt.Click("展开或收起 " + p.Name); err != nil {
			t.Fatalf("expand %s tree: %v (texts=%q)", p.Name, err, tt.Texts())
		}
		tt.Frame()
	}
	connectAndWait := func(p kafka.ClusterProfile) {
		t.Helper()
		connectProfile(t, tt, p.Name)
		waitFor(t, tt, p.Name+" connected", func() bool {
			if st.ConnStateOf(p.ID).Status != state.StatusConnected {
				return false
			}
			rt := st.Runtime(p.ID)
			return rt.TopicsLoaded.Peek() && rt.Groups.Loaded.Peek()
		})
		tt.Frame()
	}
	openOrdersTopic := func(p kafka.ClusterProfile) {
		t.Helper()
		if err := tt.Click("orders"); err != nil {
			t.Fatalf("open %s orders topic: %v (texts=%q)", p.Name, err, tt.Texts())
		}
		waitFor(t, tt, p.Name+" orders tab", func() bool {
			tab, ok := st.TabByID(st.ActiveTabID.Peek())
			if !ok || tab.Kind != state.TabTopic || tab.Topic != "orders" || tab.ProfileID != p.ID {
				return false
			}
			return st.ActiveProfileID.Peek() == p.ID
		})
	}

	// Connect 甲 and open its orders tab.
	connectAndWait(profiles[0])
	expandTree(profiles[0])
	openOrdersTopic(profiles[0])

	// Connect 乙; collapse all trees first so the "orders" row targets 乙.
	connectAndWait(profiles[1])
	collapseAllTrees()
	expandTree(profiles[1])
	openOrdersTopic(profiles[1])

	// Connect 丙; collapse all trees first so the "orders" row targets 丙.
	connectAndWait(profiles[2])
	collapseAllTrees()
	expandTree(profiles[2])
	openOrdersTopic(profiles[2])

	// All three clusters have a tab group in the top strip. Clicking each
	// group header must switch both the active cluster and the active tab.
	for i, p := range profiles {
		if _, ok := tt.Find("标签组 " + p.Name); !ok {
			t.Fatalf("tab group for %s missing; texts=%q", p.Name, tt.Texts())
		}
		if err := tt.Click("切换到集群 " + p.Name); err != nil {
			t.Fatalf("click tab group header %s: %v (texts=%q)", p.Name, err, tt.Texts())
		}
		waitFor(t, tt, "switch to "+p.Name+" via group header", func() bool {
			if st.ActiveProfileID.Peek() != p.ID {
				return false
			}
			tab, ok := st.TabByID(st.ActiveTabID.Peek())
			return ok && tab.ProfileID == p.ID
		})
		// The newest tab of each cluster is its orders Topic tab so click the
		// header again? Already verified grouping; ensure the active tab is the
		// orders tab for the cluster where it was opened last.
		if tab, ok := st.TabByID(st.ActiveTabID.Peek()); !ok || tab.ProfileID != p.ID || tab.Kind != state.TabTopic || tab.Topic != "orders" {
			t.Fatalf("cluster %d group header selected %+v ok=%v, want its orders Topic tab", i, tab, ok)
		}
	}

	// Open 乙's consumer-group detail tab via the sidebar while only 乙's tree
	// is expanded and active. This becomes the newest tab of 乙's tab group.
	if err := tt.Click("切换到集群 " + profiles[1].Name); err != nil {
		t.Fatalf("select cluster 乙 before opening group: %v", err)
	}
	waitFor(t, tt, "cluster 乙 active", func() bool { return st.ActiveProfileID.Peek() == profiles[1].ID })
	collapseAllTrees()
	expandTree(profiles[1])
	tt.Frame()
	if err := tt.Click("shared-group"); err != nil {
		t.Fatalf("open cluster 乙 shared-group: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "cluster 乙 group detail loaded", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		if !ok || tab.Kind != state.TabGroups || tab.ProfileID != profiles[1].ID {
			return false
		}
		if st.ActiveProfileID.Peek() != profiles[1].ID {
			return false
		}
		d := st.Runtime(profiles[1].ID).Groups.Detail.Peek()
		return d != nil && d.Group == "shared-group"
	})

	// Switch back to cluster 甲 via its tab group header: its newest tab is
	// its orders Topic tab. Delete 甲's orders through the real UI.
	if err := tt.Click("切换到集群 " + profiles[0].Name); err != nil {
		t.Fatalf("click cluster 甲 group header: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "cluster 甲 orders tab active via group", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopic && tab.Topic == "orders" && tab.ProfileID == profiles[0].ID && st.ActiveProfileID.Peek() == profiles[0].ID
	})
	if err := tt.Click("删除 Topic"); err != nil {
		t.Fatalf("open cluster 甲 topic delete: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("输入确认以删除"); err != nil {
		t.Fatalf("focus cluster 甲 delete confirmation: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("确认")
	tt.Frame()
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("confirm cluster 甲 topic delete: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "cluster 甲 broker drops orders", func() bool {
		return !brokerTopics(t, clusters[0])["orders"]
	})
	// The app runtime of 甲 must refresh to only its unique topic, while 乙
	// and 丙 keep their orders topic, end offsets and open same-named Topic tabs.
	waitFor(t, tt, "cluster 甲 runtime drops orders", func() bool {
		topics := st.Runtime(profiles[0].ID).Topics.Peek()
		return len(topics) == 1 && topics[0].Name == scaleKeepTopic(0)
	})
	for i := 1; i < 3; i++ {
		topics := brokerTopics(t, clusters[i])
		if !topics["orders"] || !topics[scaleKeepTopic(i)] {
			t.Errorf("cluster %d topics changed after cluster 甲 delete: %v", i, topics)
		}
		if offs := brokerEndOffsets(t, clusters[i], "orders"); offs[0] != int64(msgCounts[i]) {
			t.Errorf("cluster %d orders end offset = %d, want %d after cluster 甲 delete", i, offs[0], msgCounts[i])
		}
		tabID := "topic:" + profiles[i].ID + ":orders"
		if _, ok := st.TabByID(tabID); !ok {
			t.Errorf("cluster %d orders Topic tab was closed by cluster 甲 delete", i)
		}
		if names := topics; len(names) == 0 {
			t.Errorf("cluster %d lost all topics", i)
		}
	}

	// Switch to cluster 乙 via its group header. Its newest tab is the groups
	// detail tab, where we reset shared-group to earliest. Cluster 丙 and 甲's
	// same-named consumer group/offsets must stay untouched.
	if err := tt.Click("切换到集群 " + profiles[1].Name); err != nil {
		t.Fatalf("click cluster 乙 group header: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "cluster 乙 group tab active via group header", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabGroups && tab.ProfileID == profiles[1].ID && st.ActiveProfileID.Peek() == profiles[1].ID
	})
	waitFor(t, tt, "cluster 乙 group detail present", func() bool {
		d := st.Runtime(profiles[1].ID).Groups.Detail.Peek()
		return d != nil && d.Group == "shared-group"
	})
	if err := tt.Click("修改消费组 Offset"); err != nil {
		t.Fatalf("open cluster 乙 reset panel: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("修改 Offset…"); err != nil {
		t.Fatalf("open cluster 乙 reset confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("确认修改消费组 Offset") {
		t.Fatalf("cluster 乙 reset dialog missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("确认修改"); err != nil {
		t.Fatalf("confirm cluster 乙 reset: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "cluster 乙 reset finishes", func() bool {
		gd := st.Runtime(profiles[1].ID).Groups
		return !gd.Resetting.Peek() && len(gd.ResetResult.Peek()) > 0
	})
	if at, ok := brokerGroupOffset(t, clusters[1], "shared-group", "orders", 0); !ok || at != 0 {
		t.Errorf("cluster 乙 shared-group offset = %d ok=%v, want 0 after earliest reset", at, ok)
	}
	// Cluster 丙 never had its group touched: it must still exist with its
	// original committed offset 2. Cluster 甲's orders topic was deleted
	// above, so only confirm its same-named group was not deleted by 乙's reset.
	if !brokerHasGroup(t, clusters[0], "shared-group") {
		t.Errorf("cluster 甲 lost shared-group after cluster 乙 reset")
	}
	if !brokerHasGroup(t, clusters[2], "shared-group") {
		t.Errorf("cluster 丙 lost shared-group after cluster 乙 reset")
	}
	if at, ok := brokerGroupOffset(t, clusters[2], "shared-group", "orders", 0); !ok || at != 2 {
		t.Errorf("cluster 丙 shared-group offset = %d ok=%v, want 2 after cluster 乙 reset", at, ok)
	}

	// Group 丙's same-named Topic tab still opens its own cluster data after
	// both mutations, proving the remaining tab group stayed bound to 丙.
	if err := tt.Click("切换到集群 " + profiles[2].Name); err != nil {
		t.Fatalf("click cluster 丙 group header: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "cluster 丙 topic tab active", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopic && tab.Topic == "orders" && tab.ProfileID == profiles[2].ID && st.ActiveProfileID.Peek() == profiles[2].ID
	})
	if !tt.HasText("orders") {
		t.Errorf("cluster 丙 orders content missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func scaleKeepTopic(i int) string {
	return "only-tab-" + []string{"a", "b", "c"}[i]
}
