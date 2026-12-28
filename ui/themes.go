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

// Theme keys persisted in preferences.json. "system", "light" and "dark"
// keep MyGo's built-in appearance; the others are app-defined palettes
// inspired by popular editor colour schemes, with flat surfaces and hairline
// borders.
const (
	themeSystem              = "system"
	themeLight               = "light"
	themeDark                = "dark"
	themeOneDarkProFlat      = "one-dark-pro-flat"
	themeOneDarkProNightFlat = "one-dark-pro-night-flat"
	themeOneLightFlat        = "one-light-flat"
	themeGitHubLight         = "github-light"
	themeGitHubLightFlat     = "github-light-flat"
	themeNord                = "nord"
	themeDracula             = "dracula"
	themeTokyoNight          = "tokyo-night"
	themeCatppuccinMocha     = "catppuccin-mocha"
	themeCatppuccinLatte     = "catppuccin-latte"
	themeSolarizedLight      = "solarized-light"
	themeGruvboxDark         = "gruvbox-dark"

	// defaultTheme is used when no theme preference is stored yet (and for
	// unknown legacy values), so new installs open in GitHub Light Flat.
	defaultTheme = themeGitHubLightFlat
)

// normalizeThemeKey maps a stored preference (including empty or stale
// values) to a supported theme key, falling back to defaultTheme.
func normalizeThemeKey(v string) string {
	for _, m := range themeModes {
		if m == v {
			return m
		}
	}
	return defaultTheme
}

// lightThemeModes and darkThemeModes group every curated palette by its
// brightness so the settings picker can show separate Light and Dark sections.
var lightThemeModes = []string{
	themeLight,
	themeOneLightFlat,
	themeGitHubLight,
	themeGitHubLightFlat,
	themeCatppuccinLatte,
	themeSolarizedLight,
}

var darkThemeModes = []string{
	themeDark,
	themeOneDarkProFlat,
	themeOneDarkProNightFlat,
	themeNord,
	themeDracula,
	themeTokyoNight,
	themeCatppuccinMocha,
	themeGruvboxDark,
}

// themeModes lists every theme in selector order: follow-system first, then
// the light group and the dark group.
var themeModes = append([]string{themeSystem}, append(append([]string{}, lightThemeModes...), darkThemeModes...)...)

// themeIndex returns the position of v in themeModes; empty or unknown
// values fall back to defaultTheme (GitHub Light Flat).
func themeIndex(v string) int {
	key := normalizeThemeKey(v)
	for i, m := range themeModes {
		if m == key {
			return i
		}
	}
	return 0
}

// themeLabel is the display name of a theme key. Editor palettes keep their
// proper names in every language; the built-in modes are translated.
func themeLabel(v string) string {
	switch v {
	case themeSystem:
		return tr("跟随系统")
	case themeLight:
		return tr("浅色")
	case themeDark:
		return tr("深色")
	case themeOneDarkProFlat:
		return "One Dark Pro Flat"
	case themeOneDarkProNightFlat:
		return "One Dark Pro Night Flat"
	case themeOneLightFlat:
		return "One Light Flat"
	case themeGitHubLight:
		return "GitHub Light"
	case themeGitHubLightFlat:
		return "GitHub Light Flat"
	case themeNord:
		return "Nord"
	case themeDracula:
		return "Dracula"
	case themeTokyoNight:
		return "Tokyo Night"
	case themeCatppuccinMocha:
		return "Catppuccin Mocha"
	case themeCatppuccinLatte:
		return "Catppuccin Latte"
	case themeSolarizedLight:
		return "Solarized Light"
	case themeGruvboxDark:
		return "Gruvbox Dark"
	default:
		return "GitHub Light Flat"
	}
}

// customThemes holds one shared *ui.Theme per custom key. Reusing the same
// pointer keeps Context.SetTheme a no-op when the same theme is applied again
// (for example when the view is rebuilt after a language switch).
var customThemes = map[string]*ui.Theme{
	themeOneDarkProFlat:      oneDarkProFlatTheme(),
	themeOneDarkProNightFlat: oneDarkProNightFlatTheme(),
	themeOneLightFlat:        oneLightFlatTheme(),
	themeGitHubLight:         githubLightTheme(),
	themeGitHubLightFlat:     githubLightFlatTheme(),
	themeNord:                nordTheme(),
	themeDracula:             draculaTheme(),
	themeTokyoNight:          tokyoNightTheme(),
	themeCatppuccinMocha:     catppuccinMochaTheme(),
	themeCatppuccinLatte:     catppuccinLatteTheme(),
	themeSolarizedLight:      solarizedLightTheme(),
	themeGruvboxDark:         gruvboxDarkTheme(),
}

// customTheme returns the app-defined theme for key, or nil for the built-in
// system / light / dark modes that MyGo's own themes handle.
func customTheme(key string) *ui.Theme { return customThemes[key] }

// ThemeSourceFor maps a preference value to the native appearance the app
// asks MyGo for. "system" follows the OS; every other theme (including the
// default GitHub Light Flat) pins light or dark so the title bar, window
// buttons and native menus match the palette.
func ThemeSourceFor(key string) mygo.ThemeSource {
	switch normalizeThemeKey(key) {
	case themeLight, themeOneLightFlat, themeGitHubLight, themeGitHubLightFlat, themeCatppuccinLatte, themeSolarizedLight:
		return mygo.ThemeLight
	case themeDark, themeOneDarkProFlat, themeOneDarkProNightFlat, themeNord, themeDracula, themeTokyoNight, themeCatppuccinMocha, themeGruvboxDark:
		return mygo.ThemeDark
	default:
		return mygo.ThemeSystem
	}
}

// applyWindowTheme installs the palette for key on the window whose context
// is c. The built-in modes hand control back to MyGo (SetTheme(nil)) so the
// window follows the appearance ThemeSourceFor selected. When a font family
// preference is given, copies of the resolved themes carry the mapped system
// family so every piece of text in the window uses it.
func applyWindowTheme(c *ui.Context, key string, fontFamily ...string) {
	key = normalizeThemeKey(key)
	family := ""
	if len(fontFamily) > 0 {
		family = resolveFontFamily(fontFamily[0])
	}
	if family == "" {
		if t := customTheme(key); t != nil {
			c.SetTheme(t)
			return
		}
		c.SetTheme(nil)
		return
	}
	themed := func(base *ui.Theme) *ui.Theme {
		if base == nil {
			return nil
		}
		t := *base
		t.Font = family
		return &t
	}
	switch key {
	case themeLight:
		c.SetTheme(themed(ui.LightTheme()))
	case themeDark:
		c.SetTheme(themed(ui.DarkTheme()))
	default:
		if t := customTheme(key); t != nil {
			c.SetTheme(themed(t))
			return
		}
		// Follow the system appearance with both palettes carrying the font.
		c.SetThemes(themed(ui.LightTheme()), themed(ui.DarkTheme()))
	}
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

// oneDarkProFlatTheme is One Dark Pro's Flat variant: the editor, sidebar
// and panels share the same #282c34 canvas, with quiet borders and the
// palette's blue accent.
func oneDarkProFlatTheme() *ui.Theme {
	t := *ui.DarkTheme()
	t.Background = s.Hex("#282c34")
	t.Surface = s.Hex("#2c313a")
	t.SurfaceHover = s.Hex("#333944")
	t.SurfacePressed = s.Hex("#3a414d")
	t.Border = s.Hex("#3b414d")
	t.BorderStrong = s.Hex("#4b5263")
	t.Text = s.Hex("#abb2bf")
	t.TextMuted = s.Hex("#969aa4")
	t.Accent = s.Hex("#61afef")
	t.AccentHover = s.Hex("#7cc0ff")
	t.AccentPressed = s.Hex("#4d9de0")
	t.AccentText = s.Hex("#1b1f27")
	t.InactiveAccent = s.Hex("#5c6370")
	t.Danger = s.Hex("#e06c75")
	t.Warning = s.Hex("#d19a66")
	t.Success = s.Hex("#98c379")
	t.Selection = s.RGBA(103, 118, 150, 0.45)
	t.Focus = s.RGBA(97, 175, 239, 0.65)
	t.Scrollbar = s.RGBA(78, 86, 102, 0.60)
	t.Inverse = s.Hex("#1e2227")
	t.InverseText = s.Hex("#d7dae0")
	return &t
}

// oneDarkProNightFlatTheme is One Dark Pro's Night Flat variant: a deeper
// #16191d canvas with #1e2227 widgets and #23272e raised elements.
func oneDarkProNightFlatTheme() *ui.Theme {
	t := *ui.DarkTheme()
	t.Background = s.Hex("#16191d")
	t.Surface = s.Hex("#1e2227")
	t.SurfaceHover = s.Hex("#262b33")
	t.SurfacePressed = s.Hex("#2c313a")
	t.Border = s.Hex("#2f343b")
	t.BorderStrong = s.Hex("#3e4452")
	t.Text = s.Hex("#abb2bf")
	t.TextMuted = s.Hex("#868e9c")
	t.Accent = s.Hex("#61afef")
	t.AccentHover = s.Hex("#7cc0ff")
	t.AccentPressed = s.Hex("#4d9de0")
	t.AccentText = s.Hex("#16191d")
	t.InactiveAccent = s.Hex("#5c6370")
	t.Danger = s.Hex("#e06c75")
	t.Warning = s.Hex("#d19a66")
	t.Success = s.Hex("#98c379")
	t.Selection = s.RGBA(103, 118, 150, 0.45)
	t.Focus = s.RGBA(97, 175, 239, 0.65)
	t.Scrollbar = s.RGBA(78, 86, 102, 0.60)
	t.Inverse = s.Hex("#23272e")
	t.InverseText = s.Hex("#d7dae0")
	return &t
}

// oneLightFlatTheme is the light counterpart of One Dark Pro Flat, built
// from Atom One Light's palette: a flat #fafafa canvas, #f2f2f3 surfaces,
// #383a42 text and the #4078f2 blue accent. The syntax reds, greens and
// oranges are darkened slightly so they stay readable as UI text.
func oneLightFlatTheme() *ui.Theme {
	t := *ui.LightTheme()
	t.Background = s.Hex("#fafafa")
	t.Surface = s.Hex("#f2f2f3")
	t.SurfaceHover = s.Hex("#e9e9eb")
	t.SurfacePressed = s.Hex("#e0e0e3")
	t.Border = s.Hex("#dcdcde")
	t.BorderStrong = s.Hex("#c2c3c6")
	t.Text = s.Hex("#383a42")
	t.TextMuted = s.Hex("#696c74")
	// Accent is darkened from Atom One Light's #4078f2 so white text on
	// filled accent controls clears WCAG AA 4.5:1.
	t.Accent = s.Hex("#2f63d9")
	t.AccentHover = s.Hex("#2554c4")
	t.AccentPressed = s.Hex("#1e48ad")
	t.AccentText = s.Hex("#ffffff")
	t.InactiveAccent = s.Hex("#a0a1a7")
	t.Danger = s.Hex("#d1382a")
	t.Warning = s.Hex("#986801")
	t.Success = s.Hex("#3a8a39")
	t.Selection = s.RGBA(64, 120, 242, 0.22)
	t.Focus = s.RGBA(64, 120, 242, 0.50)
	t.Scrollbar = s.RGBA(78, 86, 102, 0.45)
	t.Inverse = s.Hex("#383a42")
	t.InverseText = s.Hex("#fafafa")
	return &t
}

// githubLightTheme follows GitHub's Light VS Code theme: a white editor
// canvas, #f6f8fa sidebar and panels, and Primer's #0969da blue accent.
func githubLightTheme() *ui.Theme {
	t := *ui.LightTheme()
	t.Background = s.Hex("#ffffff")
	t.Surface = s.Hex("#f6f8fa")
	t.SurfaceHover = s.Hex("#eaeef2")
	t.SurfacePressed = s.Hex("#dfe3e8")
	t.Border = s.Hex("#d8dee4")
	t.BorderStrong = s.Hex("#afb8c1")
	t.Text = s.Hex("#24292e")
	t.TextMuted = s.Hex("#57606a")
	t.Accent = s.Hex("#0969da")
	t.AccentHover = s.Hex("#0860ca")
	t.AccentPressed = s.Hex("#0757ba")
	t.AccentText = s.Hex("#ffffff")
	t.InactiveAccent = s.Hex("#8c959f")
	t.Danger = s.Hex("#cf222e")
	t.Warning = s.Hex("#9a6700")
	t.Success = s.Hex("#1a7f37")
	t.Selection = s.RGBA(9, 105, 218, 0.22)
	t.Focus = s.RGBA(9, 105, 218, 0.50)
	t.Scrollbar = s.RGBA(140, 149, 159, 0.60)
	t.Inverse = s.Hex("#24292f")
	t.InverseText = s.Hex("#ffffff")
	return &t
}

// githubLightFlatTheme is the flat take on GitHub Light: the canvas, sidebar
// and cards all sit on white, separated only by Primer's #d0d7de hairline
// borders, with hover and selection tints for feedback.
func githubLightFlatTheme() *ui.Theme {
	t := *ui.LightTheme()
	t.Background = s.Hex("#ffffff")
	t.Surface = s.Hex("#ffffff")
	t.SurfaceHover = s.Hex("#f3f4f6")
	t.SurfacePressed = s.Hex("#eaeef2")
	t.Border = s.Hex("#d0d7de")
	t.BorderStrong = s.Hex("#afb8c1")
	t.Text = s.Hex("#1f2328")
	t.TextMuted = s.Hex("#59636e")
	t.Accent = s.Hex("#0969da")
	t.AccentHover = s.Hex("#0860ca")
	t.AccentPressed = s.Hex("#0757ba")
	t.AccentText = s.Hex("#ffffff")
	t.InactiveAccent = s.Hex("#8c959f")
	t.Danger = s.Hex("#cf222e")
	t.Warning = s.Hex("#9a6700")
	t.Success = s.Hex("#1a7f37")
	t.Selection = s.RGBA(9, 105, 218, 0.22)
	t.Focus = s.RGBA(9, 105, 218, 0.50)
	t.Scrollbar = s.RGBA(140, 149, 159, 0.60)
	t.Inverse = s.Hex("#24292f")
	t.InverseText = s.Hex("#ffffff")
	return &t
}

// Popular community palettes. Each palette sets every token the views paint
// with so theming never falls back to partially inherited colors.
func nordTheme() *ui.Theme {
	t := *ui.DarkTheme()
	t.Background = s.Hex("#2e3440")
	t.Surface = s.Hex("#3b4252")
	t.SurfaceHover = s.Hex("#434c5e")
	t.SurfacePressed = s.Hex("#4c566a")
	t.Border = s.Hex("#4c566a")
	t.BorderStrong = s.Hex("#5e6779")
	t.Text = s.Hex("#eceff4")
	t.TextMuted = s.Hex("#b8c1d0")
	t.Accent = s.Hex("#88c0d0")
	t.AccentHover = s.Hex("#9bd0de")
	t.AccentPressed = s.Hex("#7aaebe")
	t.AccentText = s.Hex("#1c232d")
	t.InactiveAccent = s.Hex("#62728a")
	t.Danger = s.Hex("#e06c75")
	t.Warning = s.Hex("#ebcb8b")
	t.Success = s.Hex("#a3be8c")
	t.Selection = s.RGBA(136, 192, 208, 0.32)
	t.Focus = s.RGBA(136, 192, 208, 0.65)
	t.Scrollbar = s.RGBA(160, 174, 192, 0.55)
	t.Inverse = s.Hex("#e5e9f0")
	t.InverseText = s.Hex("#2e3440")
	return &t
}

func draculaTheme() *ui.Theme {
	t := *ui.DarkTheme()
	t.Background = s.Hex("#282a36")
	t.Surface = s.Hex("#343746")
	t.SurfaceHover = s.Hex("#44475a")
	t.SurfacePressed = s.Hex("#55596e")
	t.Border = s.Hex("#44475a")
	t.BorderStrong = s.Hex("#6272a4")
	t.Text = s.Hex("#f8f8f2")
	t.TextMuted = s.Hex("#b8bdd0")
	t.Accent = s.Hex("#bd93f9")
	t.AccentHover = s.Hex("#cdb0ff")
	t.AccentPressed = s.Hex("#a87ff0")
	t.AccentText = s.Hex("#21222c")
	t.InactiveAccent = s.Hex("#6272a4")
	t.Danger = s.Hex("#ff6e7a")
	t.Warning = s.Hex("#ffb86c")
	t.Success = s.Hex("#50fa7b")
	t.Selection = s.RGBA(189, 147, 249, 0.34)
	t.Focus = s.RGBA(189, 147, 249, 0.65)
	t.Scrollbar = s.RGBA(189, 147, 249, 0.45)
	t.Inverse = s.Hex("#f8f8f2")
	t.InverseText = s.Hex("#282a36")
	return &t
}

func tokyoNightTheme() *ui.Theme {
	t := *ui.DarkTheme()
	t.Background = s.Hex("#1a1b26")
	t.Surface = s.Hex("#24283b")
	t.SurfaceHover = s.Hex("#2f3549")
	t.SurfacePressed = s.Hex("#3b4261")
	t.Border = s.Hex("#3b4261")
	t.BorderStrong = s.Hex("#565f89")
	t.Text = s.Hex("#c0caf5")
	t.TextMuted = s.Hex("#9aa5ce")
	t.Accent = s.Hex("#7aa2f7")
	t.AccentHover = s.Hex("#8fb0ff")
	t.AccentPressed = s.Hex("#6a8de0")
	t.AccentText = s.Hex("#16161e")
	t.InactiveAccent = s.Hex("#565f89")
	t.Danger = s.Hex("#f7768e")
	t.Warning = s.Hex("#e0af68")
	t.Success = s.Hex("#9ece6a")
	t.Selection = s.RGBA(122, 162, 247, 0.34)
	t.Focus = s.RGBA(122, 162, 247, 0.65)
	t.Scrollbar = s.RGBA(122, 162, 247, 0.45)
	t.Inverse = s.Hex("#c0caf5")
	t.InverseText = s.Hex("#1a1b26")
	return &t
}

func catppuccinMochaTheme() *ui.Theme {
	t := *ui.DarkTheme()
	t.Background = s.Hex("#1e1e2e")
	t.Surface = s.Hex("#313244")
	t.SurfaceHover = s.Hex("#45475a")
	t.SurfacePressed = s.Hex("#585b70")
	t.Border = s.Hex("#45475a")
	t.BorderStrong = s.Hex("#6c7086")
	t.Text = s.Hex("#cdd6f4")
	t.TextMuted = s.Hex("#a6adc8")
	t.Accent = s.Hex("#89b4fa")
	t.AccentHover = s.Hex("#a4c4ff")
	t.AccentPressed = s.Hex("#749ee8")
	t.AccentText = s.Hex("#1e1e2e")
	t.InactiveAccent = s.Hex("#6c7086")
	t.Danger = s.Hex("#f38ba8")
	t.Warning = s.Hex("#fab387")
	t.Success = s.Hex("#a6e3a1")
	t.Selection = s.RGBA(137, 180, 250, 0.34)
	t.Focus = s.RGBA(137, 180, 250, 0.65)
	t.Scrollbar = s.RGBA(137, 180, 250, 0.45)
	t.Inverse = s.Hex("#cdd6f4")
	t.InverseText = s.Hex("#1e1e2e")
	return &t
}

func catppuccinLatteTheme() *ui.Theme {
	t := *ui.LightTheme()
	t.Background = s.Hex("#eff1f5")
	t.Surface = s.Hex("#e6e9ef")
	t.SurfaceHover = s.Hex("#dce0e8")
	t.SurfacePressed = s.Hex("#ccd0da")
	t.Border = s.Hex("#ccd0da")
	t.BorderStrong = s.Hex("#acb0be")
	t.Text = s.Hex("#4c4f69")
	t.TextMuted = s.Hex("#5c5f77")
	t.Accent = s.Hex("#1d5bd6")
	t.AccentHover = s.Hex("#174fc0")
	t.AccentPressed = s.Hex("#143f9e")
	t.AccentText = s.Hex("#ffffff")
	t.InactiveAccent = s.Hex("#8c8fa1")
	t.Danger = s.Hex("#d20f39")
	t.Warning = s.Hex("#9a6400")
	t.Success = s.Hex("#2e7d32")
	t.Selection = s.RGBA(29, 91, 214, 0.22)
	t.Focus = s.RGBA(29, 91, 214, 0.55)
	t.Scrollbar = s.RGBA(108, 111, 133, 0.45)
	t.Inverse = s.Hex("#4c4f69")
	t.InverseText = s.Hex("#eff1f5")
	return &t
}

func solarizedLightTheme() *ui.Theme {
	t := *ui.LightTheme()
	t.Background = s.Hex("#fdf6e3")
	t.Surface = s.Hex("#eee8d5")
	t.SurfaceHover = s.Hex("#e6dfc9")
	t.SurfacePressed = s.Hex("#d9d2be")
	t.Border = s.Hex("#d9d2be")
	t.BorderStrong = s.Hex("#b8b09a")
	t.Text = s.Hex("#4f646b")
	t.TextMuted = s.Hex("#4b5f66")
	t.Accent = s.Hex("#1c6fb0")
	t.AccentHover = s.Hex("#165d96")
	t.AccentPressed = s.Hex("#124b7a")
	t.AccentText = s.Hex("#ffffff")
	t.InactiveAccent = s.Hex("#93a1a1")
	t.Danger = s.Hex("#c92a2a")
	t.Warning = s.Hex("#8a6500")
	t.Success = s.Hex("#5f7a00")
	t.Selection = s.RGBA(28, 111, 176, 0.22)
	t.Focus = s.RGBA(28, 111, 176, 0.55)
	t.Scrollbar = s.RGBA(88, 110, 117, 0.45)
	t.Inverse = s.Hex("#586e75")
	t.InverseText = s.Hex("#fdf6e3")
	return &t
}

func gruvboxDarkTheme() *ui.Theme {
	t := *ui.DarkTheme()
	t.Background = s.Hex("#282828")
	t.Surface = s.Hex("#3c3836")
	t.SurfaceHover = s.Hex("#504945")
	t.SurfacePressed = s.Hex("#665c54")
	t.Border = s.Hex("#504945")
	t.BorderStrong = s.Hex("#7c6f64")
	t.Text = s.Hex("#ebdbb2")
	t.TextMuted = s.Hex("#bdae93")
	t.Accent = s.Hex("#fabd2f")
	t.AccentHover = s.Hex("#ffca4a")
	t.AccentPressed = s.Hex("#d99e1f")
	t.AccentText = s.Hex("#282828")
	t.InactiveAccent = s.Hex("#928374")
	t.Danger = s.Hex("#fb4934")
	t.Warning = s.Hex("#fe8019")
	t.Success = s.Hex("#b8bb26")
	t.Selection = s.RGBA(250, 189, 47, 0.32)
	t.Focus = s.RGBA(250, 189, 47, 0.65)
	t.Scrollbar = s.RGBA(189, 174, 147, 0.5)
	t.Inverse = s.Hex("#ebdbb2")
	t.InverseText = s.Hex("#282828")
	return &t
}
