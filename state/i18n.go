package state

import "mygo-kafkatool/i18n"

// tr translates user-visible state messages and toast text.
func tr(s string) string { return i18n.T(s) }

// trf translates a format string before formatting.
func trf(format string, args ...any) string { return i18n.Tf(format, args...) }
