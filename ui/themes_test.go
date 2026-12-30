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
	want := []string{themeSystem, themeLight, themeDark}
	if len(themeModes) != len(want) {
		t.Fatalf("themeModes = %v, want only %v", themeModes, want)
	}
	seen := map[string]bool{}
	for i, key := range themeModes {
		if key != want[i] {
			t.Fatalf("themeModes[%d] = %q, want %q", i, key, want[i])
		}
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
	// Unknown or empty preferences fall back to the light theme.
	for _, key := range []string{"", "no-such-theme"} {
		if got := themeIndex(key); got != themeIndex(defaultTheme) {
			t.Errorf("themeIndex(%q) = %d, want default (%s)", key, got, defaultTheme)
		}
		if got := ThemeSourceFor(key); got != "light" {
			t.Errorf("ThemeSourceFor(%q) = %q, want light", key, got)
		}
	}
	// Removed named palettes migrate to the matching brightness instead of
	// breaking saved preferences.
	for legacy, wantKey := range map[string]string{
		"one-light-flat": "light", "github-light": "light", "github-light-flat": "light",
		"catppuccin-latte": "light", "solarized-light": "light",
		"one-dark-pro-flat": "dark", "one-dark-pro-night-flat": "dark", "nord": "dark",
		"dracula": "dark", "tokyo-night": "dark", "catppuccin-mocha": "dark", "gruvbox-dark": "dark",
	} {
		if got := normalizeThemeKey(legacy); got != wantKey {
			t.Errorf("normalizeThemeKey(%q) = %q, want %q", legacy, got, wantKey)
		}
	}
}

func TestAppThemePalettes(t *testing.T) {
	cases := []struct {
		key     string
		dark    bool
		bg      string
		surface string
		text    string
		accent  string
	}{
		{themeLight, false, "#f8f9fb", "#f8f9fb", "#1f242c", "#007acc"},
		{themeDark, true, "#17191a", "#17191a", "#d3d7d6", "#789098"},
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
		if th.FontSize <= 0 || th.Radius <= 0 || th.FocusRingWidth <= 0 {
			t.Errorf("%s lost inherited metrics: %+v", tc.key, th)
		}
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
	if customTheme(themeSystem) != nil {
		t.Errorf("follow-system mode should use both light and dark palettes")
	}
	for _, key := range []string{themeLight, themeDark} {
		th := customThemes[key]
		if th.Background != th.Surface {
			t.Errorf("%s panes should share one background color: Background=%v Surface=%v", key, th.Background, th.Surface)
		}
		if th.Background == th.Text {
			t.Errorf("%s has identical background and text", key)
		}
	}
}

func TestThemeSourceFor(t *testing.T) {
	want := map[string]string{
		themeSystem:         "system",
		themeLight:          "light",
		themeDark:           "dark",
		"github-light-flat": "light",
		"one-dark-pro-flat": "dark",
		"catppuccin-latte":  "light",
		"catppuccin-mocha":  "dark",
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

func TestSettingsSelectOneOfThreeThemes(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(func() {
		i18n.Set(i18n.LanguageChinese)
		tt.Close()
	})

	// The default theme is light: its white Surface paints the sidebar.
	if got := sidebarPixel(tt); got != (color.RGBA{0xf8, 0xf9, 0xfb, 0xff}) {
		t.Errorf("default sidebar pixel = %v, want #f8f9fb (light)", got)
	}
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "主题：跟随系统")
	tt.Frame()
	for _, label := range []string{"主题：跟随系统", "主题：浅色", "主题：深色"} {
		if !tt.HasText(label) {
			t.Fatalf("theme option %q missing; texts=%q", label, tt.Texts())
		}
	}
	for _, removed := range []string{"One Dark Pro Flat", "GitHub Light Flat", "Catppuccin Latte", "Nord", "Dracula", "Solarized Light"} {
		if tt.HasText(removed) {
			t.Errorf("removed theme %q should not be offered; texts=%q", removed, tt.Texts())
		}
	}
	if err := tt.Click("主题：深色"); err != nil {
		t.Fatalf("choose dark theme: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "dark theme applied", func() bool {
		return sidebarPixel(tt) == (color.RGBA{0x17, 0x19, 0x1a, 0xff})
	})
	if got := st.Prefs.Peek().Theme; got != themeDark {
		t.Errorf("saved theme = %q, want %q", got, themeDark)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded.Preferences.Theme; got != themeDark {
		t.Errorf("persisted theme = %q, want %q", got, themeDark)
	}

	// Switch back to light and then follow-system.
	for _, step := range []struct {
		label string
		key   string
		pixel color.RGBA
	}{
		{"浅色", themeLight, color.RGBA{0xf8, 0xf9, 0xfb, 0xff}},
	} {
		if err := tt.Click("打开设置"); err != nil {
			t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		scrollSettingsTo(t, tt, "主题："+step.label)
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
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "主题：跟随系统")
	tt.Frame()
	if err := tt.Click("主题：跟随系统"); err != nil {
		t.Fatalf("choose follow-system: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "follow-system saved", func() bool {
		return st.Prefs.Peek().Theme == themeSystem
	})
	checkClean(t, tt)
}

func TestRootRestoresDarkTheme(t *testing.T) {
	st := newTestState(t)
	prefs := st.Prefs.Peek()
	prefs.Theme = themeDark
	st.Prefs.Set(prefs)

	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	if got := sidebarPixel(tt); got != (color.RGBA{0x17, 0x19, 0x1a, 0xff}) {
		t.Errorf("restored dark sidebar pixel = %v, want #17191a", got)
	}
	checkClean(t, tt)
}

// TestSegmentedSelectedContrast paints the selected and unselected segments
// of the app switch in the light and dark themes and checks that the active
// choice is filled in the accent over a tinted track instead of blending into
// the surface.
func TestSegmentedSelectedContrast(t *testing.T) {
	cases := []struct {
		key    string
		accent color.RGBA
		track  color.RGBA
	}{
		{themeLight, color.RGBA{0x00, 0x7a, 0xcc, 0xff}, color.RGBA{0xee, 0xf0, 0xf4, 0xff}},
		{themeDark, color.RGBA{0x78, 0x90, 0x98, 0xff}, color.RGBA{0x2e, 0x33, 0x34, 0xff}},
	}
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			sel := ui.NewSignal(0)
			tt := ui.NewTester(func() {
				applyWindowTheme(ui.Current(), tc.key)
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
// secondary button in the light and dark themes: primary buttons must keep
// the accent fill after the shared small-button layout style is composed, and
// secondary buttons must keep a distinct raised face instead of blending into
// the card.
func TestPrimaryAndSecondaryButtonContrast(t *testing.T) {
	cases := []struct {
		key       string
		accent    color.RGBA
		secondary color.RGBA
	}{
		{themeLight, color.RGBA{0x00, 0x7a, 0xcc, 0xff}, color.RGBA{0xee, 0xf0, 0xf4, 0xff}},
		{themeDark, color.RGBA{0x78, 0x90, 0x98, 0xff}, color.RGBA{0x2e, 0x33, 0x34, 0xff}},
	}
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			tt := ui.NewTester(func() {
				applyWindowTheme(ui.Current(), tc.key)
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

// TestThemePreviewShowsOnlyThreeModes verifies the settings picker offers
// exactly follow-system, light and dark in that order.
func TestThemePreviewShowsOnlyThreeModes(t *testing.T) {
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
	scrollSettingsTo(t, tt, "主题：跟随系统")
	tt.Frame()
	rect := func(label string) ui.Rect {
		t.Helper()
		r, ok := tt.Find(label)
		if !ok {
			t.Fatalf("missing %q; texts=%q", label, tt.Texts())
		}
		return r
	}
	system := rect("主题：跟随系统")
	light := rect("主题：浅色")
	dark := rect("主题：深色")
	if abs32(system.Y-light.Y) > 1 || abs32(light.Y-dark.Y) > 1 {
		t.Errorf("three theme cards should share one row: system=%+v light=%+v dark=%+v", system, light, dark)
	}
	if !(system.X < light.X && light.X < dark.X) {
		t.Errorf("theme card order wrong: system=%+v light=%+v dark=%+v", system, light, dark)
	}
	for _, gone := range []string{"系统主题", "浅色主题", "深色主题"} {
		if _, ok := tt.Find(gone); ok {
			t.Errorf("theme section heading %q should be removed", gone)
		}
	}
	count := 0
	for _, a := range tt.AccessAll() {
		if len(a.Name) > len("主题：") && a.Name[:len("主题：")] == "主题：" {
			count++
		}
	}
	if count != 3 {
		t.Errorf("theme cards = %d, want exactly 3", count)
	}
	checkClean(t, tt)
}

// TestUnifiedBorderlessSurfacesAndSidebarDivider guards the visual cleanup:
// the merged top row and bottom status bar meet the workspace without border
// lines, content cards have no outer hairline, and only the sidebar/workspace
// divider remains — a light vertical gradient that fades at its ends.
func TestUnifiedBorderlessSurfacesAndSidebarDivider(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1440, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	img := tt.Image()

	unified := color.RGBA{0xf8, 0xf9, 0xfb, 0xff}
	// No top-chrome bottom border and no color seam: every pane shares the
	// same unified light background.
	if got := img.RGBAAt(700, int(chromeRowHeight)-1); got != unified {
		t.Errorf("top chrome edge pixel = %v, want unified pane %v (no border line)", got, unified)
	}
	if got := img.RGBAAt(700, int(chromeRowHeight)); got != unified {
		t.Errorf("workspace top pixel = %v, want unified pane %v (no border line)", got, unified)
	}
	// No status-bar top border or color seam.
	statusTop := int(900 - statusBarHeight)
	if got := img.RGBAAt(700, statusTop-1); got != unified {
		t.Errorf("pixel above status bar = %v, want unified pane %v (no border line)", got, unified)
	}
	if got := img.RGBAAt(700, statusTop); got != unified {
		t.Errorf("status bar top pixel = %v, want unified pane %v (no border line)", got, unified)
	}

	// The single sidebar/workspace divider fades in from the top, stays a
	// light hairline around the middle and fades out at the bottom.
	border := color.RGBA{0xdc, 0xe0, 0xe6, 0xff}
	top := img.RGBAAt(311, 52)
	mid := img.RGBAAt(311, 450)
	end := img.RGBAAt(311, 860)
	if !(mid.R < top.R && mid.G < top.G && mid.B < top.B) {
		t.Errorf("sidebar divider should be strongest at mid-height: top=%v mid=%v", top, mid)
	}
	if !(mid.R < end.R || top.R < end.R) || end.R < 245 {
		t.Errorf("sidebar divider should fade out at its ends: top=%v mid=%v end=%v", top, mid, end)
	}
	if mid.R <= border.R || mid.G <= border.G || mid.B <= border.B {
		t.Errorf("sidebar divider midpoint = %v should be lighter than raw border %v", mid, border)
	}

	// Content cards no longer draw an outer border line: the top-center edge
	// of the health card paints its Surface fill.
	st2 := screenshotState(t, "zh-CN", "01-overview")
	tt2 := ui.NewTester(func() { Root(st2) }, 1440, 900)
	t.Cleanup(tt2.Close)
	tt2.Frame()
	card, ok := tt2.Find("card:health")
	if !ok {
		t.Fatalf("health card missing; texts=%q", tt2.Texts())
	}
	cardImg := tt2.Image()
	got := cardImg.RGBAAt(int(card.X+card.W/2), int(card.Y))
	if got != unified {
		t.Errorf("health card top edge pixel = %v, want unified pane %v (rect %+v)", got, unified, card)
	}
}

// TestStatusBarOneClickThemeToggle verifies the bottom status bar can flip
// directly between light and dark and persists the choice.
func TestStatusBarOneClickThemeToggle(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()
	if got := sidebarPixel(tt); got != (color.RGBA{0xf8, 0xf9, 0xfb, 0xff}) {
		t.Fatalf("initial sidebar pixel = %v, want light surface", got)
	}
	if err := tt.Click("切换浅色或深色模式"); err != nil {
		t.Fatalf("toggle to dark: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "dark theme applied", func() bool {
		return sidebarPixel(tt) == (color.RGBA{0x17, 0x19, 0x1a, 0xff}) && st.Prefs.Peek().Theme == themeDark
	})
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Preferences.Theme != themeDark {
		t.Errorf("persisted theme = %q, want dark", loaded.Preferences.Theme)
	}
	if err := tt.Click("切换浅色或深色模式"); err != nil {
		t.Fatalf("toggle to light: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "light theme applied", func() bool {
		return sidebarPixel(tt) == (color.RGBA{0xf8, 0xf9, 0xfb, 0xff}) && st.Prefs.Peek().Theme == themeLight
	})
	checkClean(t, tt)
}
