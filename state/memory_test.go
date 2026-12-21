// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"sync/atomic"
	"testing"
	"time"
)

// stopIdleTrimTimer cancels any pending delayed memory trim so tests do not
// leave a timer firing into a later test.
func stopIdleTrimTimer() {
	idleTrimMu.Lock()
	if idleTrimTimer != nil {
		idleTrimTimer.Stop()
		idleTrimTimer = nil
	}
	idleTrimMu.Unlock()
}

// isolateMemoryTrim replaces the real stop-the-world trim with fn for the
// duration of one test and restores the global state afterwards.
func isolateMemoryTrim(t *testing.T, fn func()) {
	t.Helper()
	stopIdleTrimTimer()
	prev := runMemoryTrim
	runMemoryTrim = fn
	t.Cleanup(func() {
		stopIdleTrimTimer()
		runMemoryTrim = prev
	})
}

func TestMaybeScheduleMemoryTrimThreshold(t *testing.T) {
	isolateMemoryTrim(t, func() {})
	if MemoryTrimThresholdBytes != 8<<20 {
		t.Fatalf("MemoryTrimThresholdBytes = %d, want 8 MiB", MemoryTrimThresholdBytes)
	}
	for _, released := range []int64{0, -1, 1, MemoryTrimThresholdBytes - 1} {
		MaybeScheduleMemoryTrim(released)
		idleTrimMu.Lock()
		scheduled := idleTrimTimer != nil
		idleTrimMu.Unlock()
		if scheduled {
			t.Fatalf("MaybeScheduleMemoryTrim(%d) scheduled a trim below threshold", released)
		}
	}
	MaybeScheduleMemoryTrim(MemoryTrimThresholdBytes)
	idleTrimMu.Lock()
	scheduled := idleTrimTimer != nil
	idleTrimMu.Unlock()
	if !scheduled {
		t.Fatal("MaybeScheduleMemoryTrim at threshold did not schedule a trim")
	}
	// Calling it again debounces instead of stacking timers.
	MaybeScheduleMemoryTrim(MemoryTrimThresholdBytes * 2)
	idleTrimMu.Lock()
	scheduled = idleTrimTimer != nil
	idleTrimMu.Unlock()
	if !scheduled {
		t.Fatal("second MaybeScheduleMemoryTrim cleared the timer")
	}
	stopIdleTrimTimer()
}

func TestBeginHeavyWorkReferenceCount(t *testing.T) {
	base := heavyOps.Load()
	end1 := BeginHeavyWork()
	end2 := BeginHeavyWork()
	if got := heavyOps.Load(); got != base+2 {
		t.Fatalf("heavyOps = %d, want %d", got, base+2)
	}
	end1()
	end1() // idempotent
	if got := heavyOps.Load(); got != base+1 {
		t.Fatalf("heavyOps after end1 = %d, want %d", got, base+1)
	}
	end2()
	if got := heavyOps.Load(); got != base {
		t.Fatalf("heavyOps after end2 = %d, want %d", got, base)
	}
}

func TestMemoryTrimWaitsForHeavyWork(t *testing.T) {
	var trims atomic.Int32
	isolateMemoryTrim(t, func() { trims.Add(1) })

	end := BeginHeavyWork()
	scheduleMemoryTrimAfter(15 * time.Millisecond)
	time.Sleep(80 * time.Millisecond)
	if got := trims.Load(); got != 0 {
		t.Fatalf("trim ran %d time(s) while heavy work was active", got)
	}
	idleTrimMu.Lock()
	rearmed := idleTrimTimer != nil
	idleTrimMu.Unlock()
	if !rearmed {
		t.Fatal("trim was not re-armed while heavy work was active")
	}
	end()

	scheduleMemoryTrimAfter(10 * time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for trims.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := trims.Load(); got != 1 {
		t.Fatalf("trims after heavy work ended = %d, want 1", got)
	}
	idleTrimMu.Lock()
	pending := idleTrimTimer != nil
	idleTrimMu.Unlock()
	if pending {
		t.Error("idleTrimTimer should be cleared after a trim ran")
	}
}
