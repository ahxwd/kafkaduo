// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"testing"
	"time"
)

func schedNow() time.Time { return time.Unix(1_700_000_000, 0) }

func TestMemorySchedulerProgressiveTiersAndTimeout(t *testing.T) {
	now := schedNow()
	s := NewMemoryScheduler(MemorySchedulerOptions{
		WarmAfter:  10 * time.Second,
		ColdAfter:  20 * time.Second,
		EvictAfter: 30 * time.Second,
		Now:        func() time.Time { return now },
	})
	s.Ensure("a")
	s.SetFootprint("a", 100)

	// Active before the warm threshold.
	if ev := s.Tick(now.Add(5 * time.Second)); len(ev) != 0 {
		t.Fatalf("unexpected eviction before warm threshold: %+v", ev)
	}
	if s.Tier("a") != MemoryActive {
		t.Fatalf("tier = %v, want active", s.Tier("a"))
	}

	// First expired tick clears the reference bit (second chance).
	if ev := s.Tick(now.Add(10 * time.Second)); len(ev) != 0 {
		t.Fatalf("first referenced tick should only clear the reference bit: %+v", ev)
	}
	// Next tick downgrades one tier: Active -> Warm releasing rings.
	ev := s.Tick(now.Add(10 * time.Second))
	if len(ev) != 1 || ev[0].From != MemoryActive || ev[0].To != MemoryWarm || ev[0].Release != MemoryReleaseRings {
		t.Fatalf("warm eviction = %+v, want active->warm rings", ev)
	}
	if s.Tier("a") != MemoryWarm {
		t.Fatalf("tier = %v, want warm", s.Tier("a"))
	}

	// Warm -> Cold releases message windows (one tier per tick).
	if ev := s.Tick(now.Add(20 * time.Second)); len(ev) != 1 || ev[0].To != MemoryCold || ev[0].Release != MemoryReleaseMessages {
		t.Fatalf("cold eviction = %+v, want warm->cold messages", ev)
	}
	// Cold -> Evicted releases diagnostics and idle caches.
	if ev := s.Tick(now.Add(30 * time.Second)); len(ev) != 1 || ev[0].To != MemoryEvicted || ev[0].Release != MemoryReleaseIdle {
		t.Fatalf("evict eviction = %+v, want cold->evicted idle", ev)
	}
	if s.Tier("a") != MemoryEvicted {
		t.Fatalf("tier = %v, want evicted", s.Tier("a"))
	}
	// Already evicted slots are never downgraded again.
	if ev := s.Tick(now.Add(60 * time.Second)); len(ev) != 0 {
		t.Fatalf("evicted slot should not be evicted again: %+v", ev)
	}

	// Touching the connection rehydrates it to Active.
	if was := s.Touch("a"); was != MemoryEvicted {
		t.Fatalf("Touch returned %v, want evicted", was)
	}
	if s.Tier("a") != MemoryActive {
		t.Fatalf("touched tier = %v, want active", s.Tier("a"))
	}
	if s.Pinned("a") {
		t.Fatalf("Touch must not pin the connection")
	}
}

func TestMemorySchedulerBudgetAndPinning(t *testing.T) {
	now := schedNow()
	s := NewMemoryScheduler(MemorySchedulerOptions{
		SoftBudgetBytes: 1000,
		WarmAfter:       time.Hour,
		ColdAfter:       2 * time.Hour,
		EvictAfter:      3 * time.Hour,
		Now:             func() time.Time { return now },
	})
	s.Touch("selected")
	s.Touch("tail")
	s.Touch("export")
	s.Touch("idle")

	// Pin the selected connection, a live consumer and an export/write job.
	s.Pin("selected", MemoryPinSelected)
	s.Pin("tail", MemoryPinTailPrefix+"tab-1")
	s.Pin("export", MemoryPinWorkPrefix+"export")
	s.SetFootprint("selected", 500)
	s.SetFootprint("tail", 500)
	s.SetFootprint("export", 500)
	s.SetFootprint("idle", 500)
	if s.TotalFootprint() != 2000 {
		t.Fatalf("total footprint = %d, want 2000", s.TotalFootprint())
	}

	// Over budget: pinned connections stay put; the unpinned idle one is
	// downgraded progressively, one tier per tick.
	first := s.Tick(now)
	if len(first) != 0 {
		// The first sweep only clears reference bits.
		t.Fatalf("first tick should only clear reference bits, got %+v", first)
	}
	ev := s.Tick(now)
	if len(ev) != 1 || ev[0].ProfileID != "idle" || ev[0].To != MemoryWarm {
		t.Fatalf("budget eviction = %+v, want idle active->warm", ev)
	}
	for _, pinned := range []string{"selected", "tail", "export"} {
		if s.Tier(pinned) != MemoryActive {
			t.Errorf("pinned %s tier = %v, want active", pinned, s.Tier(pinned))
		}
	}
	// Repeated ticks keep downgrading the idle connection despite renewing
	// its reference bit after each step.
	if ev := s.Tick(now); len(ev) != 1 || ev[0].To != MemoryCold {
		t.Fatalf("second budget eviction = %+v, want idle warm->cold", ev)
	}
	if ev := s.Tick(now); len(ev) != 1 || ev[0].To != MemoryEvicted {
		t.Fatalf("third budget eviction = %+v, want idle cold->evicted", ev)
	}
	if s.Tier("idle") != MemoryEvicted {
		t.Fatalf("idle tier = %v, want evicted", s.Tier("idle"))
	}

	// Releasing a pin makes the connection eligible again after the
	// reference-bit sweep.
	s.Unpin("tail", MemoryPinTailPrefix+"tab-1")
	if s.Pinned("tail") {
		t.Fatalf("tail should be unpinned")
	}
	s.Tick(now) // clear reference bit
	if ev := s.Tick(now); len(ev) != 1 || ev[0].ProfileID != "tail" {
		t.Fatalf("released tail should be evicted over budget, got %+v", ev)
	}

	// Reference list reflects the remaining pins.
	if got := s.PinReasons("export"); len(got) != 1 || got[0] != "work:export" {
		t.Fatalf("export pin reasons = %v, want [work:export]", got)
	}
	if got := s.PinReasons("selected"); len(got) != 1 || got[0] != MemoryPinSelected {
		t.Fatalf("selected pin reasons = %v, want [selected]", got)
	}

	// Removing a connection drops it from the clock.
	s.Remove("idle")
	if s.Tier("idle") != MemoryEvicted {
		t.Fatalf("removed slot should report evicted, got %v", s.Tier("idle"))
	}
}

func TestMemorySchedulerWSClockHandOrder(t *testing.T) {
	now := schedNow()
	s := NewMemoryScheduler(MemorySchedulerOptions{
		SoftBudgetBytes: 100,
		WarmAfter:       time.Hour,
		ColdAfter:       2 * time.Hour,
		EvictAfter:      3 * time.Hour,
		Now:             func() time.Time { return now },
	})
	for _, id := range []string{"a", "b", "c"} {
		s.Touch(id)
		s.SetFootprint(id, 100)
	}
	// First tick clears reference bits of every slot.
	if ev := s.Tick(now); len(ev) != 0 {
		t.Fatalf("first tick = %+v, want none", ev)
	}
	// Next tick steps over-budget slots in clock order until the footprint
	// fits the budget again: a and b each drop to Warm, c stays Active.
	ev := s.Tick(now)
	if len(ev) != 2 {
		t.Fatalf("evictions = %d, want 2", len(ev))
	}
	for i, want := range []string{"a", "b"} {
		if ev[i].ProfileID != want {
			t.Errorf("eviction[%d] = %s, want %s", i, ev[i].ProfileID, want)
		}
		if ev[i].To != MemoryWarm {
			t.Errorf("eviction[%d] to = %v, want warm", i, ev[i].To)
		}
	}
	if s.Tier("c") != MemoryActive {
		t.Errorf("c tier = %v, want active (budget is satisfied again)", s.Tier("c"))
	}
}
