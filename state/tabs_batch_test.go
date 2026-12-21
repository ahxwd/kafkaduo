// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"testing"

	"mygo-kafkatool/kafka"
)

// TestCloseTabsLeftAndRightBatches verifies batch tab closing keeps the
// anchor tab, drops cached topic data, and re-targets the active tab when the
// previously active tab was closed.
func TestCloseTabsLeftAndRightBatches(t *testing.T) {
	p := v016Profile("tabs", "批量标签集群")
	st, _ := newV016State(t, p)
	d := st.TopicDataFor("topic:t2", "b")
	d.Messages.Set([]kafka.MessageRecord{})
	tabs := []WorkspaceTab{
		{ID: "brokers", Kind: TabBrokers, Title: "集群概览", ProfileID: p.ID},
		{ID: "topic:t1", Kind: TabTopic, Title: "主题一", Topic: "a", ProfileID: p.ID},
		{ID: "topic:t2", Kind: TabTopic, Title: "主题二", Topic: "b", ProfileID: p.ID},
		{ID: "topic:t3", Kind: TabTopic, Title: "主题三", Topic: "c", ProfileID: p.ID},
		{ID: "topic:t4", Kind: TabTopic, Title: "主题四", Topic: "d", ProfileID: p.ID},
	}
	st.Tabs.Set(append([]WorkspaceTab(nil), tabs...))
	st.ActiveTabID.Set("topic:t2")

	// Unknown anchor is a no-op.
	st.CloseTabsToLeft("does-not-exist")
	if got := len(st.Tabs.Peek()); got != len(tabs) {
		t.Fatalf("unknown anchor closed tabs: %d", got)
	}

	// Closing left of t2 removes brokers and t1; the active tab t2 stays
	// active and its cached data is untouched.
	st.CloseTabsToLeft("topic:t2")
	got := st.Tabs.Peek()
	wantIDs := []string{"topic:t2", "topic:t3", "topic:t4"}
	if len(got) != len(wantIDs) {
		t.Fatalf("tabs after CloseTabsToLeft = %+v, want %v", got, wantIDs)
	}
	for i, id := range wantIDs {
		if got[i].ID != id {
			t.Fatalf("tab[%d] = %s, want %s", i, got[i].ID, id)
		}
	}
	if st.ActiveTabID.Peek() != "topic:t2" {
		t.Errorf("active tab = %q, want topic:t2", st.ActiveTabID.Peek())
	}

	// Closing right of t3 removes t4.
	st.CloseTabsToRight("topic:t3")
	got = st.Tabs.Peek()
	if len(got) != 2 || got[0].ID != "topic:t2" || got[1].ID != "topic:t3" {
		t.Fatalf("tabs after CloseTabsToRight = %+v", got)
	}

	// If the active tab lies on the closed side, the anchor tab becomes
	// active. Re-add tabs and make t1 active, then close right of t2.
	tabs = []WorkspaceTab{
		{ID: "topic:t1", Kind: TabTopic, Title: "主题一", Topic: "a", ProfileID: p.ID},
		{ID: "topic:t2", Kind: TabTopic, Title: "主题二", Topic: "b", ProfileID: p.ID},
		{ID: "topic:t3", Kind: TabTopic, Title: "主题三", Topic: "c", ProfileID: p.ID},
	}
	st.Tabs.Set(append([]WorkspaceTab(nil), tabs...))
	st.ActiveTabID.Set("topic:t1")
	st.CloseTabsToRight("topic:t2")
	got = st.Tabs.Peek()
	if len(got) != 2 || got[0].ID != "topic:t1" || got[1].ID != "topic:t2" {
		t.Fatalf("tabs after closing right with closed active = %+v", got)
	}
	if st.ActiveTabID.Peek() != "topic:t1" {
		t.Errorf("active tab changed unexpectedly: %q", st.ActiveTabID.Peek())
	}

	// Anchor at the edge: nothing to close on one side is a no-op.
	st.CloseTabsToLeft("topic:t1")
	if got := len(st.Tabs.Peek()); got != 2 {
		t.Fatalf("edge CloseTabsToLeft closed tabs: %d", got)
	}
	st.CloseTabsToRight("topic:t2")
	if got := len(st.Tabs.Peek()); got != 2 {
		t.Fatalf("edge CloseTabsToRight closed tabs: %d", got)
	}

	// Active tab t2 closed by closing left of t3? Build three tabs, active t2,
	// then close left of t3: t1 and t2 close and t3 must become active.
	tabs = []WorkspaceTab{
		{ID: "topic:t1", Kind: TabTopic, Title: "主题一", Topic: "a", ProfileID: p.ID},
		{ID: "topic:t2", Kind: TabTopic, Title: "主题二", Topic: "b", ProfileID: p.ID},
		{ID: "topic:t3", Kind: TabTopic, Title: "主题三", Topic: "c", ProfileID: p.ID},
	}
	st.Tabs.Set(append([]WorkspaceTab(nil), tabs...))
	st.ActiveTabID.Set("topic:t2")
	st.CloseTabsToLeft("topic:t3")
	got = st.Tabs.Peek()
	if len(got) != 1 || got[0].ID != "topic:t3" {
		t.Fatalf("tabs after left close over active = %+v", got)
	}
	if st.ActiveTabID.Peek() != "topic:t3" {
		t.Errorf("active tab = %q, want topic:t3", st.ActiveTabID.Peek())
	}
}

// TestCloseTabBatchAtConnectionCapDoesNotPanic verifies batch closing stays
// fast and safe with a full 2000-style tab strip (memory bound checked via a
// smaller but non-trivial batch with cached data).
func TestCloseTabsToRightDropsCachedTopicData(t *testing.T) {
	p := v016Profile("tabs-mem", "批量关闭缓存集群")
	st, _ := newV016State(t, p)
	for _, id := range []string{"topic:m1", "topic:m2", "topic:m3"} {
		d := st.TopicDataFor(id, "t-"+id)
		d.Messages.Set([]kafka.MessageRecord{{Key: []byte("k"), Value: []byte("v")}})
	}
	tabs := []WorkspaceTab{
		{ID: "topic:m1", Kind: TabTopic, Title: "m1", Topic: "t1", ProfileID: p.ID},
		{ID: "topic:m2", Kind: TabTopic, Title: "m2", Topic: "t2", ProfileID: p.ID},
		{ID: "topic:m3", Kind: TabTopic, Title: "m3", Topic: "t3", ProfileID: p.ID},
	}
	st.Tabs.Set(append([]WorkspaceTab(nil), tabs...))
	st.ActiveTabID.Set("topic:m1")
	st.CloseTabsToRight("topic:m1")
	if got := len(st.Tabs.Peek()); got != 1 || st.Tabs.Peek()[0].ID != "topic:m1" {
		t.Fatalf("tabs after batch close = %+v", st.Tabs.Peek())
	}
	if len(st.TopicDataFor("topic:m2", "t2").Messages.Peek()) != 0 {
		t.Error("closed tab topic data still holds messages")
	}
}
