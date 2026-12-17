package uiapp

import "mygo-kafkatool/i18n"

// tr translates a UI string using the active language. With the Chinese
// default it returns the source text unchanged.
func tr(s string) string { return i18n.T(s) }

// trf translates a format string before formatting.
func trf(format string, args ...any) string { return i18n.Tf(format, args...) }
