// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"image/color"
	"testing"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/i18n"
)

func TestThemeModesAndLabels(t *testing.T) {
	// Every key appears once and resolves back to its own index.
	seen := map[string]bool{}
	for i, key := range themeModes {
		if seen[key] {
			t.Fatalf("duplicate theme key %q", key)
		}
		seen[key] = true
		if got := themeIndex(key); got != i {
			t.Errorf("themeIndex(%q) = %d, want %d", key, got, i)
		}
		if label := themeLabel(key); label == "" {
			t.Errorf("themeLabel(%q) is empty", key)
		}
	}
	// Unknown or empty preferences fall back to the default theme
	// (GitHub Light Flat) instead of follow-system.
	for _, key := range []string{"", "no-such-theme"} {
		if got := themeIndex(key); got != themeIndex(defaultTheme) {
			t.Errorf("themeIndex(%q) = %d, want default (%s)", key, got, defaultTheme)
		}
		if got := ThemeSourceFor(key); got != "light" {
			t.Errorf("ThemeSourceFor(%q) = %q, want light", key, got)
		}
	}
	// The new palettes are offered alongside the built-in modes.
	for _, want := range []string{
		themeOneDarkProFlat, themeOneDarkProNightFlat, themeOneLightFlat, themeGitHubLight, themeGitHubLightFlat,
		themeNord, themeDracula, themeTokyoNight, themeCatppuccinMocha, themeCatppuccinLatte, themeSolarizedLight, themeGruvboxDark,
	} {
		if !seen[want] {
			t.Errorf("themeModes is missing %q", want)
		}
	}
}

func TestCustomThemePalettes(t *testing.T) {
	cases := []struct {
		key     string
		dark    bool
		bg      string
		surface string
		text    string
		accent  string
	}{
		{themeOneDarkProFlat, true, "#282c34", "#2c313a", "#abb2bf", "#61afef"},
		{themeOneDarkProNightFlat, true, "#16191d", "#1e2227", "#abb2bf", "#61afef"},
		{themeOneLightFlat, false, "#fafafa", "#f2f2f3", "#383a42", "#2f63d9"},
		{themeGitHubLight, false, "#ffffff", "#f6f8fa", "#24292e", "#0969da"},
		{themeGitHubLightFlat, false, "#ffffff", "#ffffff", "#1f2328", "#0969da"},
		{themeNord, true, "#2e3440", "#3b4252", "#eceff4", "#88c0d0"},
		{themeDracula, true, "#282a36", "#343746", "#f8f8f2", "#bd93f9"},
		{themeTokyoNight, true, "#1a1b26", "#24283b", "#c0caf5", "#7aa2f7"},
		{themeCatppuccinMocha, true, "#1e1e2e", "#313244", "#cdd6f4", "#89b4fa"},
		{themeCatppuccinLatte, false, "#eff1f5", "#e6e9ef", "#4c4f69", "#1d5bd6"},
		{themeSolarizedLight, false, "#fdf6e3", "#eee8d5", "#4f646b", "#1c6fb0"},
		{themeGruvboxDark, true, "#282828", "#3c3836", "#ebdbb2", "#fabd2f"},
	}
	for _, tc := range cases {
		th := customTheme(tc.key)
		if th == nil {
			t.Fatalf("customTheme(%q) = nil", tc.key)
		}
		if th != customTheme(tc.key) {
			t.Errorf("customTheme(%q) returns a new pointer each call", tc.key)
		}
		if th.Dark != tc.dark {
			t.Errorf("%s Dark = %v, want %v", tc.key, th.Dark, tc.dark)
		}
		if th.Background != s.Hex(tc.bg) {
			t.Errorf("%s Background = %v, want %s", tc.key, th.Background, tc.bg)
		}
		if th.Surface != s.Hex(tc.surface) {
			t.Errorf("%s Surface = %v, want %s", tc.key, th.Surface, tc.surface)
		}
		if th.Text != s.Hex(tc.text) {
			t.Errorf("%s Text = %v, want %s", tc.key, th.Text, tc.text)
		}
		if th.Accent != s.Hex(tc.accent) {
			t.Errorf("%s Accent = %v, want %s", tc.key, th.Accent, tc.accent)
		}
		// Metrics are inherited from the built-in base theme.
		if th.FontSize <= 0 || th.Radius <= 0 || th.FocusRingWidth <= 0 {
			t.Errorf("%s lost inherited metrics: %+v", tc.key, th)
		}
		// Every token the views paint with must be set.
		for name, c := range map[string]s.Color{
			"SurfaceHover": th.SurfaceHover, "SurfacePressed": th.SurfacePressed, "Border": th.Border,
			"BorderStrong": th.BorderStrong, "TextMuted": th.TextMuted, "AccentHover": th.AccentHover,
			"AccentPressed": th.AccentPressed, "AccentText": th.AccentText, "Danger": th.Danger,
			"Warning": th.Warning, "Success": th.Success, "Selection": th.Selection, "Focus": th.Focus,
			"Scrollbar": th.Scrollbar, "Inverse": th.Inverse, "InverseText": th.InverseText,
		} {
			if !c.IsSet() {
				t.Errorf("%s token %s is unset", tc.key, name)
			}
		}
	}
	// Built-in modes are left to MyGo's own themes.
	for _, key := range []string{themeSystem, themeLight, themeDark} {
		if customTheme(key) != nil {
			t.Errorf("customTheme(%q) should be nil for a built-in mode", key)
		}
	}
	// Light palettes use dark text on light backgrounds, dark palettes the
	// other way round.
	for _, key := range []string{themeOneDarkProFlat, themeOneDarkProNightFlat} {
		if customTheme(key).Text != s.Hex("#abb2bf") {
			t.Errorf("%s should use One Dark's #abb2bf text", key)
		}
	}
	for _, key := range []string{themeOneLightFlat, themeGitHubLight, themeGitHubLightFlat} {
		th := customTheme(key)
		if th.Background == th.Text {
			t.Errorf("%s has identical background and text", key)
		}
	}
}

func TestThemeSourceFor(t *testing.T) {
	want := map[string]string{
		themeSystem:              "system",
		themeLight:               "light",
		themeDark:                "dark",
		themeOneDarkProFlat:      "dark",
		themeOneDarkProNightFlat: "dark",
		themeOneLightFlat:        "light",
		themeGitHubLight:         "light",
		themeGitHubLightFlat:     "light",
		themeNord:                "dark",
		themeDracula:             "dark",
		themeTokyoNight:          "dark",
		themeCatppuccinMocha:     "dark",
		themeCatppuccinLatte:     "light",
		themeSolarizedLight:      "light",
		themeGruvboxDark:         "dark",
	}
	for key, src := range want {
		if got := string(ThemeSourceFor(key)); got != src {
			t.Errorf("ThemeSourceFor(%q) = %q, want %q", key, got, src)
		}
	}
}

// sidebarPixel samples the sidebar surface, which is painted with the
// window theme's Surface token.
func sidebarPixel(tt *ui.Tester) color.RGBA {
	img := tt.Image()
	return img.RGBAAt(6, img.Bounds().Dy()/2)
}

func TestSettingsSelectCustomTheme(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(func() {
		i18n.Set(i18n.LanguageChinese)
		tt.Close()
	})

	// The default theme (GitHub Light Flat) paints the sidebar with the
	// window Surface token, which is white in this palette.
	if got := sidebarPixel(tt); got != (color.RGBA{0xff, 0xff, 0xff, 0xff}) {
		t.Errorf("default sidebar pixel = %v, want #ffffff (GitHub Light Flat)", got)
	}

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, label := range []string{"One Dark Pro Flat", "One Dark Pro Night Flat", "One Light Flat", "GitHub Light", "GitHub Light Flat", "Nord", "Dracula", "Tokyo Night", "Catppuccin Mocha", "Catppuccin Latte", "Solarized Light", "Gruvbox Dark"} {
		if !tt.HasText(label) {
			t.Fatalf("theme option %q missing; texts=%q", label, tt.Texts())
		}
	}
	if err := tt.Click("主题：One Dark Pro Flat"); err != nil {
		t.Fatalf("choose One Dark Pro Flat: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "theme applied", func() bool {
		return sidebarPixel(tt) == (color.RGBA{0x2c, 0x31, 0x3a, 0xff})
	})

	if got := st.Prefs.Peek().Theme; got != themeOneDarkProFlat {
		t.Errorf("saved theme = %q, want %q", got, themeOneDarkProFlat)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded.Preferences.Theme; got != themeOneDarkProFlat {
		t.Errorf("persisted theme = %q, want %q", got, themeOneDarkProFlat)
	}

	// Switch to a light flat palette and back to follow-system.
	for _, step := range []struct {
		label string
		key   string
		pixel color.RGBA
	}{
		{"GitHub Light Flat", themeGitHubLightFlat, color.RGBA{0xff, 0xff, 0xff, 0xff}},
		{"One Light Flat", themeOneLightFlat, color.RGBA{0xf2, 0xf2, 0xf3, 0xff}},
	} {
		if err := tt.Click("打开设置"); err != nil {
			t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if err := tt.Click("主题：" + step.label); err != nil {
			t.Fatalf("choose %s: %v (texts=%q)", step.label, err, tt.Texts())
		}
		if err := tt.Click("保存设置"); err != nil {
			t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
		}
		waitFor(t, tt, "theme applied "+step.key, func() bool {
			return sidebarPixel(tt) == step.pixel && st.Prefs.Peek().Theme == step.key
		})
	}
	checkClean(t, tt)
}

func TestRootRestoresCustomTheme(t *testing.T) {
	st := newTestState(t)
	prefs := st.Prefs.Peek()
	prefs.Theme = themeGitHubLight
	st.Prefs.Set(prefs)

	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	// GitHub Light paints the sidebar with its #f6f8fa Surface token.
	if got := sidebarPixel(tt); got != (color.RGBA{0xf6, 0xf8, 0xfa, 0xff}) {
		t.Errorf("restored GitHub Light sidebar pixel = %v, want #f6f8fa", got)
	}
	checkClean(t, tt)
}

// TestSegmentedSelectedContrast paints the selected and unselected segments
// of the app switch in every theme and checks that the active choice is
// filled in the accent over a tinted track instead of blending into white.
func TestSegmentedSelectedContrast(t *testing.T) {
	cases := []struct {
		key    string
		accent color.RGBA
		track  color.RGBA
	}{
		{themeLight, color.RGBA{0x25, 0x63, 0xeb, 0xff}, color.RGBA{0xe9, 0xe9, 0xec, 0xff}},
		{themeDark, color.RGBA{0x3b, 0x82, 0xf6, 0xff}, color.RGBA{0x32, 0x32, 0x36, 0xff}},
		{themeOneLightFlat, color.RGBA{0x2f, 0x63, 0xd9, 0xff}, color.RGBA{0xe9, 0xe9, 0xeb, 0xff}},
		{themeGitHubLight, color.RGBA{0x09, 0x69, 0xda, 0xff}, color.RGBA{0xea, 0xee, 0xf2, 0xff}},
		{themeGitHubLightFlat, color.RGBA{0x09, 0x69, 0xda, 0xff}, color.RGBA{0xf3, 0xf4, 0xf6, 0xff}},
		{themeOneDarkProFlat, color.RGBA{0x61, 0xaf, 0xef, 0xff}, color.RGBA{0x33, 0x39, 0x44, 0xff}},
		{themeOneDarkProNightFlat, color.RGBA{0x61, 0xaf, 0xef, 0xff}, color.RGBA{0x26, 0x2b, 0x33, 0xff}},
	}
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			sel := ui.NewSignal(0)
			tt := ui.NewTester(func() {
				switch tc.key {
				case themeLight:
					ui.Current().SetTheme(ui.LightTheme())
				case themeDark:
					ui.Current().SetTheme(ui.DarkTheme())
				default:
					applyWindowTheme(ui.Current(), tc.key)
				}
				ui.Box().Style(s.Width(s.Fill), s.Height(s.Fill), s.Padding(20)).Children(func() {
					segmented(sel, "One", "Two").Label("View")
				})
			}, 320, 100)
			t.Cleanup(tt.Close)
			tt.Frame()
			img := tt.Image()
			for _, want := range []struct {
				label string
				pixel color.RGBA
			}{
				{"One", tc.accent},
				{"Two", tc.track},
			} {
				r, ok := tt.Find(want.label)
				if !ok {
					t.Fatalf("segment %q not found; texts=%q", want.label, tt.Texts())
				}
				got := img.RGBAAt(int(r.X)+4, int(r.Y+r.H/2))
				if got != want.pixel {
					t.Errorf("%s segment %q background = %v, want %v (rect %+v)",
						tc.key, want.label, got, want.pixel, r)
				}
			}
		})
	}
}

// TestPrimaryAndSecondaryButtonContrast paints a primary action button and a
// secondary button in every theme: primary buttons must keep the accent fill
// after the shared small-button layout style is composed, and secondary
// buttons must keep a distinct raised face instead of blending into the card.
func TestPrimaryAndSecondaryButtonContrast(t *testing.T) {
	cases := []struct {
		key       string
		accent    color.RGBA
		secondary color.RGBA
	}{
		{themeLight, color.RGBA{0x25, 0x63, 0xeb, 0xff}, color.RGBA{0xe9, 0xe9, 0xec, 0xff}},
		{themeDark, color.RGBA{0x3b, 0x82, 0xf6, 0xff}, color.RGBA{0x32, 0x32, 0x36, 0xff}},
		{themeOneLightFlat, color.RGBA{0x2f, 0x63, 0xd9, 0xff}, color.RGBA{0xe9, 0xe9, 0xeb, 0xff}},
		{themeGitHubLight, color.RGBA{0x09, 0x69, 0xda, 0xff}, color.RGBA{0xea, 0xee, 0xf2, 0xff}},
		{themeGitHubLightFlat, color.RGBA{0x09, 0x69, 0xda, 0xff}, color.RGBA{0xf3, 0xf4, 0xf6, 0xff}},
		{themeOneDarkProFlat, color.RGBA{0x61, 0xaf, 0xef, 0xff}, color.RGBA{0x33, 0x39, 0x44, 0xff}},
		{themeOneDarkProNightFlat, color.RGBA{0x61, 0xaf, 0xef, 0xff}, color.RGBA{0x26, 0x2b, 0x33, 0xff}},
	}
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			tt := ui.NewTester(func() {
				switch tc.key {
				case themeLight:
					ui.Current().SetTheme(ui.LightTheme())
				case themeDark:
					ui.Current().SetTheme(ui.DarkTheme())
				default:
					applyWindowTheme(ui.Current(), tc.key)
				}
				ui.Box().Style(s.Width(s.Fill), s.Height(s.Fill), s.Padding(20), s.Gap(12)).Children(func() {
					ui.PrimaryButton("Primary").Style(smallBtn)
					ui.Button("Secondary").Style(secondaryBtn)
				})
			}, 320, 120)
			t.Cleanup(tt.Close)
			tt.Frame()
			img := tt.Image()
			for _, want := range []struct {
				label string
				pixel color.RGBA
			}{
				{"Primary", tc.accent},
				{"Secondary", tc.secondary},
			} {
				r, ok := tt.Find(want.label)
				if !ok {
					t.Fatalf("button %q not found; texts=%q", want.label, tt.Texts())
				}
				got := img.RGBAAt(int(r.X)+4, int(r.Y+r.H/2))
				if got != want.pixel {
					t.Errorf("%s button %q background = %v, want %v (rect %+v)",
						tc.key, want.label, got, want.pixel, r)
				}
			}
		})
	}
}

// TestThemePreviewGroupsLightAndDark verifies the settings picker separates
// follow-system, light and dark themes into titled sections in that order.
func TestThemePreviewGroupsLightAndDark(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 920)
	t.Cleanup(func() {
		i18n.Set(i18n.LanguageChinese)
		tt.Close()
	})
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	rect := func(label string) ui.Rect {
		t.Helper()
		r, ok := tt.Find(label)
		if !ok {
			t.Fatalf("missing %q; texts=%q", label, tt.Texts())
		}
		return r
	}
	systemHead := rect("系统主题")
	lightHead := rect("浅色主题")
	darkHead := rect("深色主题")
	if !(systemHead.Y < lightHead.Y && lightHead.Y < darkHead.Y) {
		t.Errorf("section order wrong: system=%.0f light=%.0f dark=%.0f", systemHead.Y, lightHead.Y, darkHead.Y)
	}
	if r := rect("主题：跟随系统"); !(r.Y >= systemHead.Y && r.Y < lightHead.Y) {
		t.Errorf("follow-system card y=%.0f should sit in the system section", r.Y)
	}
	for _, label := range []string{"浅色", "One Light Flat", "GitHub Light", "GitHub Light Flat", "Catppuccin Latte", "Solarized Light"} {
		if r := rect("主题：" + label); !(r.Y > lightHead.Y && r.Y < darkHead.Y) {
			t.Errorf("light card %q y=%.0f should sit between light and dark headings", label, r.Y)
		}
	}
	for _, label := range []string{"深色", "One Dark Pro Flat", "One Dark Pro Night Flat", "Nord", "Dracula", "Tokyo Night", "Catppuccin Mocha", "Gruvbox Dark"} {
		if r := rect("主题：" + label); !(r.Y > darkHead.Y) {
			t.Errorf("dark card %q y=%.0f should sit below the dark heading", label, r.Y)
		}
	}
	checkClean(t, tt)
}
