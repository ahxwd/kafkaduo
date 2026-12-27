// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"fmt"
	"testing"

	"mygo-kafkatool/kafka"
)

// TestHealthFilterAndLogDirsTabsIsolated3And30 verifies per-profile health
// filtering and LogDirs tab navigation across 3 and 30 simultaneously
// connected profiles: every profile owns its filter and singleton tab, and
// navigating/filtering one never changes another.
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
