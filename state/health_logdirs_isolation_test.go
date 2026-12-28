// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"fmt"
	"testing"
	"time"

	"mygo-kafkatool/kafka"
)

// TestHealthFilterAndLogDirsTabsIsolated3And30 verifies per-profile health
// filtering and LogDirs tab navigation across 3 and 30 profile runtimes with
// isolated local state fixtures: every profile owns its filter and singleton
// tab, and navigating/filtering one never changes another.
func TestHealthFilterAndLogDirsTabsIsolated3And30(t *testing.T) {
	for _, n := range []int{3, 30} {
		t.Run(fmt.Sprintf("clusters=%d", n), func(t *testing.T) {
			profiles := make([]kafka.ClusterProfile, n)
			for i := range profiles {
				id := fmt.Sprintf("nav-%03d", i)
				profiles[i] = v016Profile(id, fmt.Sprintf("集群%03d", i))
			}
			st, _ := newV016State(t, profiles...)
			for i := range profiles {
				id := profiles[i].ID
				st.setConnState(id, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
				rt := st.Runtime(id)
				rt.TopicsLoaded.Set(true)
				rt.Topics.Set([]kafka.TopicSummary{{Name: fmt.Sprintf("topic-%03d", i), PartitionCount: 1}})
				rt.LogDirs.Loaded.Set(true)
				rt.Health.Set(&kafka.ClusterHealth{
					TopicHealth: []kafka.TopicHealth{{
						Topic: fmt.Sprintf("topic-%03d", i), Partitions: 1, Offline: i % 2,
						UnderReplicated: (i + 1) % 2,
					}},
				})
			}

			// Give each profile a distinct health filter, then open the
			// Topics list / LogDirs tab of every profile explicitly.
			for i := range profiles {
				filter := kafka.TopicAnomalyUnderReplicated
				if i%2 == 0 {
					filter = kafka.TopicAnomalyOffline
				}
				st.TopicHealthFilterFor(profiles[i].ID).Set(filter)
			}
			for i := range profiles {
				id := profiles[i].ID
				st.OpenTopicsListFor(nil, id)
				if got := st.ActiveProfileID.Peek(); got != id {
					t.Fatalf("active after TopicsList %d = %q, want %q", i, got, id)
				}
				tab, ok := st.TabByID(st.ActiveTabID.Peek())
				if !ok || tab.Kind != TabTopicsList || tab.ProfileID != id {
					t.Fatalf("TopicsList tab %d = %+v ok=%v", i, tab, ok)
				}
				if count := countTabsOfKind(st, TabTopicsList, id); count != 1 {
					t.Fatalf("profile %d TopicsList tabs = %d, want 1", i, count)
				}
				st.OpenLogDirsTabFor(nil, id)
				tab, ok = st.TabByID(st.ActiveTabID.Peek())
				if !ok || tab.Kind != TabLogDirs || tab.ProfileID != id {
					t.Fatalf("LogDirs tab %d = %+v ok=%v", i, tab, ok)
				}
				if count := countTabsOfKind(st, TabLogDirs, id); count != 1 {
					t.Fatalf("profile %d LogDirs tabs = %d, want 1", i, count)
				}
			}
			// Every filter and runtime must still be independent after all
			// navigation and filter writes.
			for i := range profiles {
				want := kafka.TopicAnomalyUnderReplicated
				if i%2 == 0 {
					want = kafka.TopicAnomalyOffline
				}
				if got := st.TopicHealthFilterFor(profiles[i].ID).Peek(); got != want {
					t.Errorf("profile %d filter = %q, want %q", i, got, want)
				}
				rt := st.Runtime(profiles[i].ID)
				if snap := rt.Topics.Peek(); len(snap) != 1 || snap[0].Name != fmt.Sprintf("topic-%03d", i) {
					t.Errorf("profile %d topics leaked: %+v", i, snap)
				}
			}
			// Re-opening a profile's LogDirs tab must not create duplicates
			// or disturb the other profiles' tabs.
			target := profiles[n-1].ID
			st.OpenLogDirsTabFor(nil, target)
			for i := range profiles {
				want := 1
				if got := countTabsOfKind(st, TabLogDirs, profiles[i].ID); got != want {
					t.Errorf("profile %d LogDirs tabs after reopen = %d, want %d", i, got, want)
				}
			}
		})
	}
}

// TestHealthSnapshotResetClearsSharedTopicFilter verifies clearing a profile's
// health snapshot also clears its shared Topic filter, while other profiles
// keep their own filter untouched.
func TestHealthSnapshotResetClearsSharedTopicFilter(t *testing.T) {
	a := v016Profile("hf-a", "连接A")
	b := v016Profile("hf-b", "连接B")
	st, _ := newV016State(t, a, b)
	st.TopicHealthFilterFor(a.ID).Set(kafka.TopicAnomalyOffline)
	st.TopicHealthFilterFor(b.ID).Set(kafka.TopicAnomalyUnderReplicated)

	st.resetHealthFor(a.ID)
	if got := st.TopicHealthFilterFor(a.ID).Peek(); got != "" {
		t.Fatalf("A filter after health reset = %q, want empty", got)
	}
	if got := st.TopicHealthFilterFor(b.ID).Peek(); got != kafka.TopicAnomalyUnderReplicated {
		t.Fatalf("B filter changed by A health reset: %q", got)
	}
}

// TestIdleProfileEvictionClearsTopicHealthFilter verifies WSClock eviction
// clears the inactive profile's health filter because its health snapshot is
// released, while the active profile and its filter stay intact.
func TestIdleProfileEvictionClearsTopicHealthFilter(t *testing.T) {
	a := v016Profile("evict-hf-a", "连接A")
	b := v016Profile("evict-hf-b", "连接B")
	st, _ := newV016State(t, a, b)
	st.setConnState(b.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	now := time.Unix(1_700_000_000, 0)
	st.memorySched = NewMemoryScheduler(MemorySchedulerOptions{
		WarmAfter:  5 * time.Second,
		ColdAfter:  10 * time.Second,
		EvictAfter: 15 * time.Second,
		Now:        func() time.Time { return now },
	})
	st.SetActiveProfile(nil, a.ID)
	rb := st.Runtime(b.ID)
	rb.Health.Set(&kafka.ClusterHealth{TopicHealth: []kafka.TopicHealth{{Topic: "topic-b", Offline: 1}}})
	st.TopicHealthFilterFor(a.ID).Set(kafka.TopicAnomalyUnderReplicated)
	st.TopicHealthFilterFor(b.ID).Set(kafka.TopicAnomalyOffline)

	for i := 0; i < 6; i++ {
		st.TickMemoryScheduler(now.Add(20 * time.Second))
	}
	if tier := st.MemoryScheduler().Tier(b.ID); tier != MemoryEvicted {
		t.Fatalf("B tier = %v, want evicted", tier)
	}
	if rb.Health.Peek() != nil {
		t.Fatal("eviction should release B health snapshot")
	}
	if got := st.TopicHealthFilterFor(b.ID).Peek(); got != "" {
		t.Fatalf("B health filter after eviction = %q, want empty", got)
	}
	if got := st.TopicHealthFilterFor(a.ID).Peek(); got != kafka.TopicAnomalyUnderReplicated {
		t.Fatalf("A health filter changed by B eviction: %q", got)
	}
}
