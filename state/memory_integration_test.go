// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"testing"
	"time"

	"mygo-kafkatool/kafka"
)

func TestMemorySchedulerEvictsAndRehydratesAppState(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	a := v016Profile("mem-a", "主连接")
	b := v016Profile("mem-b", "备用连接")
	st, _ := newV016State(t, a, b)
	// Configure a fast scheduler clock/thresholds for the test.
	st.memorySched = NewMemoryScheduler(MemorySchedulerOptions{
		WarmAfter:  5 * time.Second,
		ColdAfter:  10 * time.Second,
		EvictAfter: 15 * time.Second,
		Now:        func() time.Time { return now },
	})
	st.SetActiveProfile(nil, a.ID) // pins the selected connection

	// Background topic tab of the unselected connection with a message
	// window, diagnostics cache and visualization ring.
	tab := WorkspaceTab{ID: "topic:" + b.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: b.ID}
	st.Tabs.Set([]WorkspaceTab{tab})
	d := st.TopicDataFor(tab.ID, "orders")
	d.Messages.Set([]kafka.MessageRecord{{Partition: 0, Offset: 1, Value: make([]byte, 1<<20)}})
	d.ScanSummary.Set(&kafka.ScanSummary{})
	d.SkewReport.Set(&kafka.PartitionSkewReport{})
	d.Configs.Set([]kafka.TopicConfig{{Name: "retention.ms", Value: "1000"}})
	st.VizStore().Append(b.ID, TopicVizScope("orders"), kafka.SamplePoint{AtMs: 1, MsgPerSec: 2})
	d.VizSamples.Set([]kafka.SamplePoint{{AtMs: 1, MsgPerSec: 2}})

	// An export/write pin protects b from any downgrade.
	endWork := st.BeginMemoryWork(b.ID, "export")
	for i := 0; i < 6; i++ {
		st.TickMemoryScheduler(now.Add(20 * time.Second))
	}
	if st.MemoryScheduler().Tier(b.ID) != MemoryActive {
		t.Fatalf("pinned export connection tier = %v, want active", st.MemoryScheduler().Tier(b.ID))
	}
	if len(d.Messages.Peek()) != 1 || len(d.Configs.Peek()) != 1 {
		t.Fatalf("pinned connection data was released")
	}
	// The selected connection is pinned by SetActiveProfile as well.
	if st.MemoryScheduler().Tier(a.ID) != MemoryActive || !st.MemoryScheduler().Pinned(a.ID) {
		t.Fatalf("selected connection tier=%v pinned=%v, want active pinned", st.MemoryScheduler().Tier(a.ID), st.MemoryScheduler().Pinned(a.ID))
	}
	endWork()

	// Tick 1 clears the reference bit, tick 2 downgrades Active -> Warm and
	// releases the visualization rings; message window stays.
	st.TickMemoryScheduler(now.Add(20 * time.Second))
	if ev := st.TickMemoryScheduler(now.Add(20 * time.Second)); len(ev) != 1 || ev[0].ProfileID != b.ID || ev[0].To != MemoryWarm {
		t.Fatalf("warm eviction = %+v, want b active->warm", ev)
	}
	if st.VizStore().Len(b.ID, TopicVizScope("orders")) != 0 || d.VizSamples.Peek() != nil {
		t.Errorf("rings were not released on Active->Warm")
	}
	if len(d.Messages.Peek()) != 1 {
		t.Errorf("message window should survive Active->Warm")
	}

	// Warm -> Cold releases the retained message window.
	if ev := st.TickMemoryScheduler(now.Add(20 * time.Second)); len(ev) != 1 || ev[0].To != MemoryCold || ev[0].Release != MemoryReleaseMessages {
		t.Fatalf("cold eviction = %+v, want b warm->cold messages", ev)
	}
	if len(d.Messages.Peek()) != 0 {
		t.Errorf("message window was not released on Warm->Cold")
	}

	// Cold -> Evicted releases diagnostics and idle connection caches.
	if ev := st.TickMemoryScheduler(now.Add(20 * time.Second)); len(ev) != 1 || ev[0].To != MemoryEvicted || ev[0].Release != MemoryReleaseIdle {
		t.Fatalf("evict eviction = %+v, want b cold->evicted idle", ev)
	}
	if d.ScanSummary.Peek() != nil || d.SkewReport.Peek() != nil || len(d.Configs.Peek()) != 0 || d.ConfigLoaded.Peek() {
		t.Errorf("diagnostics were not released on Cold->Evicted")
	}
	if st.MemoryScheduler().Tier(b.ID) != MemoryEvicted {
		t.Fatalf("b tier = %v, want evicted", st.MemoryScheduler().Tier(b.ID))
	}

	// Switching back rehydrates the connection to Active.
	st.SetActiveProfile(nil, b.ID)
	if st.MemoryScheduler().Tier(b.ID) != MemoryActive || !st.MemoryScheduler().Pinned(b.ID) {
		t.Fatalf("switching back: b tier=%v pinned=%v, want active pinned", st.MemoryScheduler().Tier(b.ID), st.MemoryScheduler().Pinned(b.ID))
	}
	if st.MemoryScheduler().Pinned(a.ID) {
		t.Errorf("previously selected connection should be unpinned")
	}
	// b is now selected; a is no longer pinned and can be evicted when idle.
	st.MemoryScheduler().Remove("mem-a")
	if st.MemoryScheduler().Tier(a.ID) != MemoryEvicted {
		t.Errorf("removed slot should report evicted, got %v", st.MemoryScheduler().Tier(a.ID))
	}
}
