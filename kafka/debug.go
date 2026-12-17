package kafka

import "sync"

// The protocol package cannot depend on the state/debug log layer, so it
// exposes a tiny logging hook that the app wires to its diagnostic log.
// Messages are technical diagnostics (addresses and errors only, never
// passwords or SASL secrets).

var (
	debugLogMu sync.RWMutex
	debugLogFn func(category, format string, args ...any)
)

// SetDebugLogger installs (or clears, with nil) the diagnostic sink used by
// the kafka package. It is safe to call concurrently with logging.
func SetDebugLogger(fn func(category, format string, args ...any)) {
	debugLogMu.Lock()
	debugLogFn = fn
	debugLogMu.Unlock()
}

// debugf writes one diagnostic line when a sink is installed.
func debugf(category, format string, args ...any) {
	debugLogMu.RLock()
	fn := debugLogFn
	debugLogMu.RUnlock()
	if fn != nil {
		fn(category, format, args...)
	}
}
