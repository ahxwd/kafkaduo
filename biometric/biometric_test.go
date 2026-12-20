package biometric

import "testing"

// TestAvailableReportsKnownKind checks that probing the platform biometric
// support never panics and returns one of the defined kinds.
func TestAvailableReportsKnownKind(t *testing.T) {
	switch got := Available(); got {
	case KindNone, KindTouchID, KindWindowsHello:
	default:
		t.Fatalf("Available() = %q, want a defined kind", got)
	}
}
