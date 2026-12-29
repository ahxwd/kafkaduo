// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"fmt"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// TestMultiClusterTabBarOperationIsolation3And30 drives real warmed sessions
// for 3 and 30 simultaneously connected clusters. Every cluster has the same
// "orders" topic and "shared-group" consumer group, plus a cluster-unique topic
// and unique message counts/offsets. Tabs of all clusters are interleaved in
// the workspace exactly like the cluster-grouped top tab strip stores them,
// and each mutation runs while a tab of a different cluster is active. The
// source cluster is always selected by tab or explicit profile id, so a
// same-named resource on any other cluster must never change.
func TestMultiClusterTabBarOperationIsolation3And30(t *testing.T) {
	for _, n := range []int{3, 30} {
		t.Run(fmt.Sprintf("clusters=%d", n), func(t *testing.T) {
			runTabBarIsolationMatrix(t, n)
		})
	}
}

func runTabBarIsolationMatrix(t *testing.T, n int) {
	t.Helper()
	clusters, profiles := buildScaleClusters(t, n)
	for i := range profiles {
		// Unique per-cluster state so a cross-cluster write is always visible:
		// cluster i has (2+i) records in orders, committed offset starts at 1,
		// and resetting to latest must land on exactly (2+i).
		isoSeed(t, clusters[i], "orders", 2+i)
		isoCommit(t, clusters[i], "shared-group", "orders", 1)
	}
	st, _ := newV016State(t, profiles...)
	connectScaleClusters(t, st, profiles)

	// Interleave two tabs per cluster (topic + consumer-group detail) to model
	// the top tab strip where all tabs of one cluster form one group regardless
	// of when other clusters opened tabs.
	topicTabs := make(map[string]string, n)
	groupTabs := make(map[string]string, n)
	tabs := make([]WorkspaceTab, 0, n*2)
	for round := 0; round < 2; round++ {
		for i := range profiles {
			id := profiles[i].ID
			if round == 0 {
				tab := WorkspaceTab{
					ID: "topic:" + id + ":orders", Kind: TabTopic,
					Title: "Topic · orders", Topic: "orders", ProfileID: id,
				}
				topicTabs[id] = tab.ID
				tabs = append(tabs, tab)
				d := st.TopicDataFor(tab.ID, "orders")
				d.Fetched.Set(true)
				continue
			}
			tab := WorkspaceTab{
				ID: "groups:" + id, Kind: TabGroups,
				Title: "消费组详情", ProfileID: id,
			}
			groupTabs[id] = tab.ID
			tabs = append(tabs, tab)
		}
	}
	st.Tabs.Set(tabs)
	st.ActiveTabID.Set(tabs[0].ID)

	// otherTab returns a tab belonging to a different cluster. Selecting it
	// before each mutation simulates clicking another cluster's tab/group in
	// the grouped top bar and proves mutations never follow the active cluster.
	otherTab := func(i int) string {
		return groupTabs[profiles[(i+1)%n].ID]
	}

	// ---- Phase 1: delete records through the target cluster's Topic tab ----
	var actions []func(c *ui.Context)
	var waits []func() bool
	for i := range profiles {
		targetID := profiles[i].ID
		targetTopicTab := topicTabs[targetID]
		before := int64(i + 1)
		idx := i
		actions = append(actions, func(c *ui.Context) {
			st.SelectTab(nil, otherTab(idx))
			if got := st.ActiveProfileID.Peek(); got != profiles[(idx+1)%n].ID {
				t.Errorf("active profile before DeleteRecords(%d) = %q, want cluster %d", idx, got, (idx+1)%n)
			}
			st.DeleteRecords(c, targetTopicTab, 0, before)
		})
		waits = append(waits, func() bool {
			return isoStartOffset(t, clusters[idx], "orders", 0) == before
		})
	}
	runMutationSequence(t, actions, waits)
	for i := range profiles {
		if got := isoStartOffset(t, clusters[i], "orders", 0); got != int64(i+1) {
			t.Errorf("cluster %d orders start offset = %d, want %d (cross-cluster delete-records)", i, got, i+1)
		}
		if _, ok := isoTopics(t, clusters[i])[scaleUniqueTopic(i)]; !ok {
			t.Errorf("cluster %d lost unique topic %s after other clusters' delete-records", i, scaleUniqueTopic(i))
		}
	}

	// ---- Phase 2: reset the same-named consumer group on each cluster ----
	actions, waits = nil, nil
	for i := range profiles {
		targetID := profiles[i].ID
		idx := i
		actions = append(actions, func(c *ui.Context) {
			st.SelectTab(nil, otherTab(idx))
			st.ResetGroupOffsetsFor(c, targetID, kafka.ResetRequest{
				Group: "shared-group", Topic: "orders", Mode: kafka.ResetLatest,
			})
		})
		waits = append(waits, func() bool {
			at, ok := isoGroupOffset(t, clusters[idx], "shared-group", "orders", 0)
			return ok && at == int64(2+idx)
		})
	}
	runMutationSequence(t, actions, waits)
	for i := range profiles {
		at, ok := isoGroupOffset(t, clusters[i], "shared-group", "orders", 0)
		if !ok || at != int64(2+i) {
			t.Errorf("cluster %d shared-group offset = %d ok=%v, want unique %d (cross-cluster reset)", i, at, ok, 2+i)
		}
	}

	// ---- Phase 3: delete the same-named consumer group on each cluster ----
	actions, waits = nil, nil
	for i := range profiles {
		targetID := profiles[i].ID
		idx := i
		actions = append(actions, func(c *ui.Context) {
			st.SelectTab(nil, otherTab(idx))
			st.DeleteGroupFor(c, targetID, "shared-group")
		})
		waits = append(waits, func() bool {
			return !isoHasGroup(t, clusters[idx], "shared-group")
		})
	}
	runMutationSequence(t, actions, waits)
	for i := range profiles {
		if isoHasGroup(t, clusters[i], "shared-group") {
			t.Errorf("cluster %d still has shared-group after its turn", i)
		}
	}

	// ---- Phase 4: delete the same-named topic on each cluster ----
	// Active tab is a consumer-group tab of another cluster during each delete;
	// only the target cluster's topic tab may close, and every other cluster's
	// same-named topic tab must still exist while its turn is pending.
	actions, waits = nil, nil
	for i := range profiles {
		targetID := profiles[i].ID
		targetTab := topicTabs[targetID]
		idx := i
		actions = append(actions, func(c *ui.Context) {
			st.SelectTab(nil, otherTab(idx))
			st.DeleteTopicFor(c, targetID, "orders")
		})
		waits = append(waits, func() bool {
			if _, ok := isoTopics(t, clusters[idx])["orders"]; ok {
				return false
			}
			if _, ok := st.TabByID(targetTab); ok {
				return false
			}
			// Before the last cluster, the next cluster's same-named Topic tab
			// must still be present and untouched.
			if idx+1 < n {
				if _, ok := st.TabByID(topicTabs[profiles[idx+1].ID]); !ok {
					t.Errorf("deleting cluster %d orders closed cluster %d's same-named Topic tab", idx, idx+1)
					return true
				}
			}
			return true
		})
	}
	runMutationSequence(t, actions, waits)
	for i := range profiles {
		topics := isoTopics(t, clusters[i])
		if _, ok := topics["orders"]; ok {
			t.Errorf("cluster %d still has orders after its turn", i)
		}
		if _, ok := topics["keep"]; !ok {
			t.Errorf("cluster %d lost unrelated topic keep", i)
		}
		if _, ok := topics[scaleUniqueTopic(i)]; !ok {
			t.Errorf("cluster %d lost unique topic %s", i, scaleUniqueTopic(i))
		}
		if _, ok := st.TabByID(topicTabs[profiles[i].ID]); ok {
			t.Errorf("cluster %d orders Topic tab still open after its deletion", i)
		}
		if _, ok := st.TabByID(groupTabs[profiles[i].ID]); !ok {
			t.Errorf("cluster %d consumer-group tab was closed by another cluster's topic delete", i)
		}
	}
	// After the final mutation, explicit target operations must not have moved
	// the active cluster away from the tab the user had selected.
	wantActive := profiles[0].ID
	if got := st.ActiveProfileID.Peek(); got != wantActive {
		t.Errorf("active profile after isolated mutations = %q, want %q (other tab's cluster)", got, wantActive)
	}
	if got := st.ActiveTabID.Peek(); got != groupTabs[wantActive] {
		t.Errorf("active tab after isolated mutations = %q, want %q", got, groupTabs[wantActive])
	}
	// All warmed sessions must still be independently usable after mutations
	// on the other clusters.
	for i := range profiles {
		cl, release, ok := st.Runtime(profiles[i].ID).clientPool.borrowShared()
		if !ok || cl == nil {
			t.Errorf("cluster %d warmed session was closed by another cluster's mutation", i)
			continue
		}
		release()
	}
}
