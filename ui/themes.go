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

// appLightTheme is KafkaDuo's light palette based on OxideTerm's Code Light
// theme: a cool alabaster canvas, crisp white cards, graphite text and VS Code
// blue accent, with the muted token nudged slightly darker for WCAG AA.
func appLightTheme() *ui.Theme {
	t := *ui.LightTheme()
	t.Background = s.Hex("#f8f9fb")
	t.Surface = s.Hex("#ffffff")
	t.SurfaceHover = s.Hex("#eef0f4")
	t.SurfacePressed = s.Hex("#e5e8ee")
	t.Border = s.Hex("#dce0e6")
	t.BorderStrong = s.Hex("#c4cbd4")
	t.Text = s.Hex("#1f242c")
	t.TextMuted = s.Hex("#6b7382")
	t.Accent = s.Hex("#007acc")
	t.AccentHover = s.Hex("#0062a3")
	t.AccentPressed = s.Hex("#005586")
	t.AccentText = s.Hex("#ffffff")
	t.InactiveAccent = s.Hex("#6f7685")
	t.Danger = s.Hex("#cd3131")
	t.Warning = s.Hex("#7a6f00")
	t.Success = s.Hex("#107c10")
	t.Selection = s.RGBA(0, 122, 204, 0.22)
	t.Focus = s.RGBA(0, 122, 204, 0.45)
	t.Scrollbar = s.RGBA(111, 118, 133, 0.35)
	t.Inverse = s.Hex("#1f242c")
	t.InverseText = s.Hex("#ffffff")
	return &t
}

// appDarkTheme is KafkaDuo's dark palette based on OxideTerm's Magnetite
// theme: a quiet charcoal canvas, softly raised graphite cards, cool slate
// accent and muted mineral semantic colors.
func appDarkTheme() *ui.Theme {
	t := *ui.DarkTheme()
	t.Background = s.Hex("#17191a")
	t.Surface = s.Hex("#202324")
	t.SurfaceHover = s.Hex("#2e3334")
	t.SurfacePressed = s.Hex("#383d3e")
	t.Border = s.Hex("#383d3e")
	t.BorderStrong = s.Hex("#485052")
	t.Text = s.Hex("#d3d7d6")
	t.TextMuted = s.Hex("#899092")
	t.Accent = s.Hex("#789098")
	t.AccentHover = s.Hex("#8fa7af")
	t.AccentPressed = s.Hex("#688089")
	t.AccentText = s.Hex("#111314")
	t.InactiveAccent = s.Hex("#53595b")
	t.Danger = s.Hex("#b86662")
	t.Warning = s.Hex("#a58c5c")
	t.Success = s.Hex("#749176")
	t.Selection = s.RGBA(120, 144, 152, 0.27)
	t.Focus = s.RGBA(120, 144, 152, 0.45)
	t.Scrollbar = s.RGBA(137, 144, 146, 0.35)
	t.Inverse = s.Hex("#d3d7d6")
	t.InverseText = s.Hex("#17191a")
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
