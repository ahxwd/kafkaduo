// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

// Package i18n holds the lightweight runtime translation table for KafkaDuo.
// The Chinese source text is the lookup key; when the UI language is English
// and a translation exists, T returns it, otherwise it falls back to the
// source text. This keeps every view readable while making it impossible for
// a missing translation to blank out a label.
package i18n

import (
	"fmt"
	"strings"
	"sync/atomic"
)

// Supported UI languages.
const (
	LanguageChinese = "zh-CN"
	LanguageEnglish = "en-US"
)

var current atomic.Value

func init() {
	current.Store(LanguageChinese)
}

// Normalize maps loose language codes to the two supported UI languages.
func Normalize(lang string) string {
	switch strings.ToLower(strings.TrimSpace(lang)) {
	case "en", "en-us", "en_us", "english":
		return LanguageEnglish
	default:
		return LanguageChinese
	}
}

// Current returns the active UI language.
func Current() string {
	if v, ok := current.Load().(string); ok && v != "" {
		return v
	}
	return LanguageChinese
}

// Set changes the active UI language.
func Set(lang string) {
	current.Store(Normalize(lang))
}

// IsEnglish reports whether the UI is currently in English.
func IsEnglish() bool {
	return Current() == LanguageEnglish
}

// T translates a Chinese source string into the active language. Unknown
// strings are returned unchanged.
func T(zh string) string {
	if Current() == LanguageEnglish {
		if en, ok := Catalog[zh]; ok && en != "" {
			return en
		}
	}
	return zh
}

// Tf translates a format string then formats it with args.
func Tf(zh string, args ...any) string {
	return fmt.Sprintf(T(zh), args...)
}
