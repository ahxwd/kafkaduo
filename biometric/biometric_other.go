//go:build (!darwin && !windows) || ios

package biometric

// available reports no biometric capability on platforms without a supported
// implementation.
func available() Kind { return KindNone }

// authenticate reports that biometric authentication is unsupported.
func authenticate(string) error { return ErrUnsupported }
