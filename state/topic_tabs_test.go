// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"fmt"
	"os"
	"testing"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

func seedFetchedTopic(st *AppState, profileID, topic string, messages int) *TopicData {
	id := "topic:" + profileID + ":" + topic
	d := st.TopicDataFor(id, topic)
	d.Fetched.Set(true)
	if messages > 0 {
		msgs := make([]kafka.MessageRecord, messages)
		for i := range msgs {
			msgs[i] = kafka.MessageRecord{Topic: topic, Partition: 0, Offset: int64(i), Value: []byte("payload")}
		}
		d.Messages.Set(msgs)
	}
	return d
}

func topicTabIDs(tabs []WorkspaceTab) []string {
	var out []string
	for _, t := range tabs {
		if t.Kind == TabTopic {
			out = append(out, t.Topic)
		}
	}
	return out
}

// TestTopicTabsPerConnectionLimitAndLRU verifies Topic tabs accumulate up to
// the configured per-connection cap, duplicate opens focus the existing tab,
// and opening past the cap evicts the least recently activated Topic tab and
// releases its data while consumer groups stay singleton.
func TestTopicTabsPerConnectionLimitAndLRU(t *testing.T) {
	p := v016Profile("tabs-lru", "多标签集群")
	st, _ := newV016State(t, p)
	if got := st.Prefs.Peek().EffectiveMaxTopicTabs(); got != storage.DefaultMaxTopicTabs {
		t.Fatalf("default max topic tabs = %d, want %d", got, storage.DefaultMaxTopicTabs)
	}
	for _, tc := range []struct{ in, want int }{{0, 5}, {-1, 5}, {1, 1}, {10, 10}, {11, 10}} {
		if got := (storage.Preferences{MaxTopicTabs: tc.in}).EffectiveMaxTopicTabs(); got != tc.want {
			t.Errorf("EffectiveMaxTopicTabs(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
	topics := []string{"t1", "t2", "t3", "t4", "t5", "t6", "t7"}
	for _, name := range topics {
		seedFetchedTopic(st, p.ID, name, 2)
	}

	for _, name := range topics[:5] {
		st.OpenTopicTab(nil, name)
	}
	if got := topicTabIDs(st.Tabs.Peek()); fmt.Sprint(got) != "[t1 t2 t3 t4 t5]" {
		t.Fatalf("topic tabs after five opens = %v", got)
	}
	if st.ActiveTabID.Peek() != "topic:"+p.ID+":t5" {
		t.Errorf("active tab = %q, want t5", st.ActiveTabID.Peek())
	}

	// Re-opening an existing Topic focuses it without adding a tab or
	// evicting anything.
	st.OpenTopicTab(nil, "t2")
	if got := topicTabIDs(st.Tabs.Peek()); len(got) != 5 || fmt.Sprint(got) != "[t1 t2 t3 t4 t5]" {
		t.Fatalf("topic tabs after focusing t2 = %v", got)
	}
	if st.ActiveTabID.Peek() != "topic:"+p.ID+":t2" {
		t.Errorf("active tab = %q, want t2", st.ActiveTabID.Peek())
	}
	// Switching tabs also refreshes recency, so t2 is not the next victim.
	st.SelectTab(nil, "topic:"+p.ID+":t3")

	// Opening t6 beyond the default cap of five evicts the oldest tab t1 and
	// releases its cached messages.
	old := st.topicData["topic:"+p.ID+":t1"]
	if old == nil || old.diskCache == nil {
		t.Fatal("t1 should have spilled its cached messages to disk before eviction")
	}
	oldCachePath := old.diskCache.Path()
	if _, err := os.Stat(oldCachePath); err != nil {
		t.Fatalf("t1 disk cache missing before eviction: %v", err)
	}
	if got := len(old.Messages.Peek()); got != 0 {
		t.Fatalf("inactive t1 still retained %d messages in memory", got)
	}
	st.OpenTopicTab(nil, "t6")
	if got := topicTabIDs(st.Tabs.Peek()); fmt.Sprint(got) != "[t2 t3 t4 t5 t6]" {
		t.Fatalf("topic tabs after opening t6 = %v", got)
	}
	if _, ok := st.topicData["topic:"+p.ID+":t1"]; ok {
		t.Error("evicted t1 tab data still cached")
	}
	if _, err := os.Stat(oldCachePath); !os.IsNotExist(err) {
		t.Errorf("evicted t1 disk cache was not cleaned up: %v", err)
	}
	if old := old.Messages.Peek(); len(old) != 0 {
		t.Errorf("evicted t1 messages not released: %d", len(old))
	}

	// Lowering the limit applies on the next open: keeping only two tabs
	// evicts all but the most recently used existing tab.
	prefs := st.Prefs.Peek()
	prefs.MaxTopicTabs = 2
	st.UpdatePrefs(nil, prefs)
	st.OpenTopicTab(nil, "t3") // focus existing -> becomes most recent
	st.OpenTopicTab(nil, "t7")
	if got := topicTabIDs(st.Tabs.Peek()); fmt.Sprint(got) != "[t3 t7]" {
		t.Fatalf("topic tabs after lowering limit to 2 = %v", got)
	}

	// Consumer groups remain one singleton tab per connection.
	gd := st.Runtime(p.ID).Groups
	gd.Loaded.Set(true)
	st.OpenGroupsTab(nil)
	st.OpenGroupsTab(nil)
	groupTabs := 0
	for _, tab := range st.Tabs.Peek() {
		if tab.Kind == TabGroups && tab.ProfileID == p.ID {
			groupTabs++
		}
	}
	if groupTabs != 1 {
		t.Errorf("consumer group tabs = %d, want 1", groupTabs)
	}
}

// TestTopicTabsAreIsolatedPerConnection verifies the Topic tab cap applies
// per connection rather than globally.
func TestTopicTabsAreIsolatedPerConnection(t *testing.T) {
	a := v016Profile("tabs-a", "集群A")
	b := v016Profile("tabs-b", "集群B")
	st, _ := newV016State(t, a)
	st.Profiles.Set([]kafka.ClusterProfile{a, b})
	st.setConnState(b.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	prefs := st.Prefs.Peek()
	prefs.MaxTopicTabs = 2
	st.UpdatePrefs(nil, prefs)
	for _, name := range []string{"a1", "a2", "a3", "b1", "b2", "b3"} {
		profileID := a.ID
		if name[0] == 'b' {
			profileID = b.ID
		}
		seedFetchedTopic(st, profileID, name, 0)
	}

	st.SetActiveProfile(nil, a.ID)
	st.OpenTopicTab(nil, "a1")
	st.OpenTopicTab(nil, "a2")
	st.OpenTopicTab(nil, "a3")
	st.SetActiveProfile(nil, b.ID)
	st.OpenTopicTab(nil, "b1")
	st.OpenTopicTab(nil, "b2")
	st.OpenTopicTab(nil, "b3")

	if got := topicTabIDs(st.Tabs.Peek()); fmt.Sprint(got) != "[a2 a3 b2 b3]" {
		t.Fatalf("topic tabs across two connections = %v, want [a2 a3 b2 b3]", got)
	}
}
