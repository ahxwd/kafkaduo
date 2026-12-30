// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"runtime"
	"strings"
	"sync"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"
)

// Theme keys persisted in preferences.json. KafkaDuo keeps only three user
// choices: follow the OS appearance, a light theme, and a dark theme. Older
// named palettes migrate by brightness so existing preferences stay sensible.
const (
	themeSystem = "system"
	themeLight  = "light"
	themeDark   = "dark"

	// defaultTheme is used when no theme preference is stored yet (and for
	// unknown legacy values), so new installs open in the light theme.
	defaultTheme = themeLight
)

// legacyThemeFamily maps removed named palettes to their surviving light or
// dark theme, so saved preferences keep the same brightness after upgrade.
func legacyThemeFamily(v string) string {
	switch v {
	case "one-light-flat", "github-light", "github-light-flat", "catppuccin-latte", "solarized-light":
		return themeLight
	case "one-dark-pro-flat", "one-dark-pro-night-flat", "nord", "dracula", "tokyo-night", "catppuccin-mocha", "gruvbox-dark":
		return themeDark
	default:
		return ""
	}
}

// normalizeThemeKey maps a stored preference (including empty or legacy
// palette names) to one of the three supported theme keys.
func normalizeThemeKey(v string) string {
	for _, m := range themeModes {
		if m == v {
			return m
		}
	}
	if family := legacyThemeFamily(v); family != "" {
		return family
	}
	return defaultTheme
}

// lightThemeModes and darkThemeModes group the curated palettes by brightness
// so the settings picker can show separate Light and Dark sections.
var lightThemeModes = []string{themeLight}

var darkThemeModes = []string{themeDark}

// themeModes lists every theme in selector order: follow-system first, then
// the light group and the dark group.
var themeModes = []string{themeSystem, themeLight, themeDark}

// themeIndex returns the position of v in themeModes; empty or unknown
// values fall back to defaultTheme (light).
func themeIndex(v string) int {
	key := normalizeThemeKey(v)
	for i, m := range themeModes {
		if m == key {
			return i
		}
	}
	return 0
}

// themeLabel is the display name of a theme key.
func themeLabel(v string) string {
	switch v {
	case themeSystem:
		return tr("跟随系统")
	case themeDark:
		return tr("深色")
	default:
		return tr("浅色")
	}
}

// customThemes holds the shared light and dark palette pointers so
// Context.SetTheme stays a no-op when the same theme is applied again (for
// example after a language switch or while saving unrelated settings).
var customThemes = map[string]*ui.Theme{
	themeLight: appLightTheme(),
	themeDark:  appDarkTheme(),
}

// customTheme returns the app-defined theme for the light or dark key, and
// nil for the follow-system mode that uses both palettes.
func customTheme(key string) *ui.Theme { return customThemes[key] }

// ThemeSourceFor maps a preference value to the native appearance the app
// asks MyGo for. "system" follows the OS; light and dark pin their family so
// the title bar, window buttons and native menus match the palette.
func ThemeSourceFor(key string) mygo.ThemeSource {
	switch normalizeThemeKey(key) {
	case themeLight:
		return mygo.ThemeLight
	case themeDark:
		return mygo.ThemeDark
	default:
		return mygo.ThemeSystem
	}
}

// applyWindowTheme installs the palette for key on the window whose context
// is c. Light and dark apply the app's refined palettes; follow-system hands
// both palettes to the window so it follows the OS appearance. When a font
// family preference is given, copies of the palettes carry the mapped system
// family so every piece of text in the window uses it.
func applyWindowTheme(c *ui.Context, key string, fontFamily ...string) {
	key = normalizeThemeKey(key)
	family := ""
	if len(fontFamily) > 0 {
		family = resolveFontFamily(fontFamily[0])
	}
	themed := func(base *ui.Theme) *ui.Theme {
		if base == nil || family == "" {
			return base
		}
		t := *base
		t.Font = family
		return &t
	}
	light, dark := themed(customThemes[themeLight]), themed(customThemes[themeDark])
	switch key {
	case themeLight:
		c.SetTheme(light)
	case themeDark:
		c.SetTheme(dark)
	default:
		c.SetThemes(light, dark)
	}
}

// appLightTheme is KafkaDuo's refined light palette: a quiet cool-gray canvas
// with white surfaces, generous spacing and soft hairline tokens instead of
// heavy panel borders.
func appLightTheme() *ui.Theme {
	t := *ui.LightTheme()
	t.Background = s.Hex("#f4f5f7")
	t.Surface = s.Hex("#ffffff")
	t.SurfaceHover = s.Hex("#eef1f4")
	t.SurfacePressed = s.Hex("#e4e8ed")
	t.Border = s.Hex("#d9dde4")
	t.BorderStrong = s.Hex("#b6bdc8")
	t.Text = s.Hex("#1f2328")
	t.TextMuted = s.Hex("#5d6672")
	t.Accent = s.Hex("#2563eb")
	t.AccentHover = s.Hex("#1d4ed8")
	t.AccentPressed = s.Hex("#1e40af")
	t.AccentText = s.Hex("#ffffff")
	t.InactiveAccent = s.Hex("#8a94a3")
	t.Danger = s.Hex("#dc2626")
	t.Warning = s.Hex("#b45309")
	t.Success = s.Hex("#15803d")
	t.Selection = s.RGBA(37, 99, 235, 0.16)
	t.Focus = s.RGBA(37, 99, 235, 0.35)
	t.Scrollbar = s.RGBA(93, 102, 114, 0.35)
	t.Inverse = s.Hex("#1f2328")
	t.InverseText = s.Hex("#ffffff")
	return &t
}

// appDarkTheme is KafkaDuo's refined dark palette: a deep neutral canvas with
// softly raised surfaces, muted cool borders and a calm blue accent.
func appDarkTheme() *ui.Theme {
	t := *ui.DarkTheme()
	t.Background = s.Hex("#14161b")
	t.Surface = s.Hex("#1c1f26")
	t.SurfaceHover = s.Hex("#252a33")
	t.SurfacePressed = s.Hex("#2f3541")
	t.Border = s.Hex("#2a2f39")
	t.BorderStrong = s.Hex("#465063")
	t.Text = s.Hex("#e7eaf0")
	t.TextMuted = s.Hex("#9aa4b5")
	t.Accent = s.Hex("#5b9cf6")
	t.AccentHover = s.Hex("#74adff")
	t.AccentPressed = s.Hex("#4685df")
	t.AccentText = s.Hex("#0c1322")
	t.InactiveAccent = s.Hex("#667085")
	t.Danger = s.Hex("#f87171")
	t.Warning = s.Hex("#fbbf24")
	t.Success = s.Hex("#4ade80")
	t.Selection = s.RGBA(91, 156, 246, 0.24)
	t.Focus = s.RGBA(91, 156, 246, 0.45)
	t.Scrollbar = s.RGBA(154, 164, 181, 0.35)
	t.Inverse = s.Hex("#e7eaf0")
	t.InverseText = s.Hex("#14161b")
	return &t
}

// fontFamilyCandidates maps each preference value to the system font families
// tried in order on each OS, most native-looking first.
func fontFamilyCandidates(pref string) []string {
	switch pref {
	case "sans":
		switch runtime.GOOS {
		case "darwin":
			return []string{"Helvetica Neue", "PingFang SC", "SF Pro Text", "Arial"}
		case "windows":
			return []string{"Segoe UI", "Microsoft YaHei UI", "Arial"}
		default:
			return []string{"Noto Sans", "DejaVu Sans", "Liberation Sans", "Ubuntu"}
		}
	case "serif":
		switch runtime.GOOS {
		case "darwin":
			return []string{"Georgia", "Songti SC", "Times New Roman"}
		case "windows":
			return []string{"Georgia", "SimSun", "Times New Roman"}
		default:
			return []string{"Noto Serif", "DejaVu Serif", "Liberation Serif"}
		}
	case "mono":
		switch runtime.GOOS {
		case "darwin":
			return []string{"SF Mono", "Menlo", "Monaco", "Courier New"}
		case "windows":
			return []string{"Cascadia Mono", "Consolas", "Courier New"}
		default:
			return []string{"JetBrains Mono", "DejaVu Sans Mono", "Liberation Mono", "Noto Sans Mono"}
		}
	default:
		return nil
	}
}

var (
	fontNamesOnce sync.Once
	fontNames     map[string]bool
)

// resolveFontFamily maps a preferences font choice (system/sans/serif/mono)
// to an installed system family. Unknown choices and "system" return "" so
// the theme keeps its default system font.
func resolveFontFamily(pref string) string {
	cands := fontFamilyCandidates(pref)
	if len(cands) == 0 {
		return ""
	}
	fontNamesOnce.Do(func() {
		fontNames = make(map[string]bool)
		for _, f := range ui.FontFamilies() {
			fontNames[strings.ToLower(f.Name)] = true
		}
	})
	for _, name := range cands {
		if fontNames[strings.ToLower(name)] {
			return name
		}
	}
	if pref == "mono" {
		for _, f := range ui.FontFamilies() {
			if f.Monospaced {
				return f.Name
			}
		}
	}
	return ""
}
