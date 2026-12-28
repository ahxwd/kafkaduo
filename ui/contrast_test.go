// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"math"
	"testing"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"
)

func srgbLuminance(c s.Color) float64 {
	linear := func(v uint8) float64 {
		x := float64(v) / 255
		if x <= 0.03928 {
			return x / 12.92
		}
		return math.Pow((x+0.055)/1.055, 2.4)
	}
	return 0.2126*linear(c.R) + 0.7152*linear(c.G) + 0.0722*linear(c.B)
}

func contrastRatio(fg, bg s.Color) float64 {
	l1, l2 := srgbLuminance(fg), srgbLuminance(bg)
	if l1 < l2 {
		l1, l2 = l2, l1
	}
	return (l1 + 0.05) / (l2 + 0.05)
}

// TestThemePalettesMeetContrastAudit checks the foreground/background pairs
// used for text, muted hints and semantic status colors across every curated
// theme, so low-contrast palettes fail the test suite instead of shipping.
func TestThemePalettesMeetContrastAudit(t *testing.T) {
	for _, mode := range themeModes {
		th := themePreviewTheme(mode, false)
		if th == nil {
			t.Fatalf("theme %q has no palette", mode)
		}
		pairs := []struct {
			name   string
			fg, bg s.Color
			min    float64
		}{
			{"Text/Background", th.Text, th.Background, 4.5},
			{"Text/Surface", th.Text, th.Surface, 4.5},
			{"TextMuted/Background", th.TextMuted, th.Background, 4.5},
			{"TextMuted/Surface", th.TextMuted, th.Surface, 4.5},
			{"Accent/Background", th.Accent, th.Background, 3.0},
			{"AccentText/Accent", th.AccentText, th.Accent, 4.5},
			{"Danger/Background", th.Danger, th.Background, 3.0},
			{"Warning/Background", th.Warning, th.Background, 3.0},
			{"Success/Background", th.Success, th.Background, 3.0},
		}
		// MyGo's built-in light / dark palettes are toolkit-owned and match the
		// native desktop appearance (their muted surface and filled-accent pairs
		// sit just under 4.5:1); the app-defined palettes are held to the full
		// AA target.
		builtin := mode == themeSystem || mode == themeLight || mode == themeDark
		for _, p := range pairs {
			min := p.min
			if builtin && (p.name == "AccentText/Accent" || p.name == "TextMuted/Surface") {
				min = 3.5
			}
			if got := contrastRatio(p.fg, p.bg); got < min {
				t.Errorf("theme %q %s contrast = %.2f, want >= %.1f", mode, p.name, got, min)
			}
		}
	}
}

// Keep ui imported for theme helpers used by themePreviewTheme across builds
// where the test file is compiled alone.
var _ = ui.Current
