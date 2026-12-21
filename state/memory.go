// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// idleMemoryTrimDelay is how long the app must stay quiet after releasing
// large buffers before unused heap pages are returned to the operating
// system. Batching multiple releases (closing several tabs, disconnecting)
// avoids repeated stop-the-world collections while the user is still active.
const idleMemoryTrimDelay = 3 * time.Second

// MemoryTrimThresholdBytes is the minimum amount of released payload memory
// that justifies a stop-the-world debug.FreeOSMemory pass. Routine small
// fetches, tab closes and detail saves skip it; only large fetches / scans /
// exports / tail windows trigger a trim.
const MemoryTrimThresholdBytes = 8 << 20

// memoryLimitSoftBytes is the soft heap ceiling applied at startup. Live data
// is already bounded per preview/tail window (48 MiB payload budget); this
// limit only makes the GC work harder before the process grows far beyond a
// desktop app's normal footprint. GOGC=50 keeps the heap close to the live
// set while GOMEMLIMIT=512MiB guards against runaway growth without forcing
// the runtime to thrash under normal workloads.
const memoryLimitSoftBytes = 512 << 20

var (
	idleTrimMu    sync.Mutex
	idleTrimTimer *time.Timer
	// heavyOps counts running fetch / scan / export / backup operations. The
	// delayed trim is postponed while any of them is active so FreeOSMemory
	// never stalls an operation in flight.
	heavyOps atomic.Int32
	// runMemoryTrim is indirected so tests can observe trim triggers without
	// forcing real stop-the-world collections.
	runMemoryTrim = debug.FreeOSMemory
)

// ApplyMemoryTuning configures the Go runtime for a long-lived desktop
// process: a lower GC target keeps heap overhead close to the live set, and a
// soft memory limit guards against runaway growth. Explicit GOGC / GOMEMLIMIT
// environment variables are respected and left untouched.
func ApplyMemoryTuning() {
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(50)
	}
	if os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(memoryLimitSoftBytes)
	}
}

// BeginHeavyWork marks a large background operation as running and returns a
// function that ends it (safe to call more than once). While heavy work is
// active, scheduled memory trims wait until the app is idle.
func BeginHeavyWork() func() {
	heavyOps.Add(1)
	var once sync.Once
	return func() { once.Do(func() { heavyOps.Add(-1) }) }
}

// ScheduleMemoryTrim debounces a garbage collection plus debug.FreeOSMemory a
// few seconds after the last call. Prefer MaybeScheduleMemoryTrim, which only
// schedules a trim for releases large enough to matter.
func ScheduleMemoryTrim() {
	scheduleMemoryTrimAfter(idleMemoryTrimDelay)
}

// MaybeScheduleMemoryTrim schedules a trim only when at least
// MemoryTrimThresholdBytes of payload memory was released. This keeps small
// operations from paying for repeated stop-the-world collections.
func MaybeScheduleMemoryTrim(releasedBytes int64) {
	if releasedBytes < MemoryTrimThresholdBytes {
		return
	}
	ScheduleMemoryTrim()
}

func scheduleMemoryTrimAfter(delay time.Duration) {
	idleTrimMu.Lock()
	defer idleTrimMu.Unlock()
	if idleTrimTimer != nil {
		idleTrimTimer.Stop()
	}
	idleTrimTimer = time.AfterFunc(delay, trimIfIdle)
}

func trimIfIdle() {
	if heavyOps.Load() > 0 {
		// A large operation started while waiting: re-arm instead of pausing
		// it with a stop-the-world collection.
		scheduleMemoryTrimAfter(idleMemoryTrimDelay)
		return
	}
	idleTrimMu.Lock()
	idleTrimTimer = nil
	idleTrimMu.Unlock()
	// FreeOSMemory runs a GC and returns free heap pages to the OS.
	runMemoryTrim()
}
