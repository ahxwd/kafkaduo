package state

import (
	"os"
	"runtime/debug"
	"sync"
	"time"
)

// idleMemoryTrimDelay is how long the app must stay quiet after releasing
// large buffers before unused heap pages are returned to the operating
// system. Batching multiple releases (closing several tabs, disconnecting)
// avoids repeated stop-the-world collections while the user is still active.
const idleMemoryTrimDelay = 3 * time.Second

// memoryLimitSoftBytes is the soft heap ceiling applied at startup. Live data
// is already bounded per preview/tail window; this limit only makes the GC
// work harder before the process grows far beyond a desktop app's normal
// footprint.
const memoryLimitSoftBytes = 512 << 20

var (
	idleTrimMu    sync.Mutex
	idleTrimTimer *time.Timer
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

// ScheduleMemoryTrim debounces a garbage collection plus debug.FreeOSMemory a
// few seconds after the last call. Main views call it after dropping large
// buffers (finishing a fetch, stopping a live tail, closing a tab,
// disconnecting) so the memory goes back to the OS instead of lingering in the
// process working set during idle periods.
func ScheduleMemoryTrim() {
	scheduleMemoryTrimAfter(idleMemoryTrimDelay)
}

func scheduleMemoryTrimAfter(delay time.Duration) {
	idleTrimMu.Lock()
	defer idleTrimMu.Unlock()
	if idleTrimTimer != nil {
		idleTrimTimer.Stop()
	}
	idleTrimTimer = time.AfterFunc(delay, func() {
		idleTrimMu.Lock()
		idleTrimTimer = nil
		idleTrimMu.Unlock()
		// FreeOSMemory runs a GC and returns free heap pages to the OS.
		debug.FreeOSMemory()
	})
}
