// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"bytes"
	"image"
	"image/color"
	"image/png"
	"os"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/i18n"
	"mygo-kafkatool/storage"
)

func testIconPNG(t *testing.T, w, h int, c color.NRGBA) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.SetNRGBA(x, y, c)
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode test icon: %v", err)
	}
	return buf.Bytes()
}

// TestCustomAppIconStorage verifies user-supplied icons are validated,
// center-cropped to a square 512px PNG, stored with 0600 permissions and
// resolved by the icon helpers.
func TestCustomAppIconStorage(t *testing.T) {
	i18n.Set(i18n.LanguageChinese)
	dir := t.TempDir()
	if hasCustomIcon(dir) {
		t.Fatal("fresh directory should not have a custom icon")
	}
	if _, err := appIconPNG(appIconCustom, dir); err == nil {
		t.Error("missing custom icon should return an error")
	}
	if err := saveCustomIcon(dir, nil); err == nil {
		t.Error("empty custom icon should be rejected")
	}
	if err := saveCustomIcon(dir, []byte("not an image")); err == nil {
		t.Error("non-image custom icon should be rejected")
	}

	// A tall 24x48 red image must be center-cropped and scaled to 512x512.
	if err := saveCustomIcon(dir, testIconPNG(t, 24, 48, color.NRGBA{R: 220, G: 40, B: 40, A: 255})); err != nil {
		t.Fatalf("saveCustomIcon: %v", err)
	}
	if !hasCustomIcon(dir) {
		t.Error("custom icon should exist after saving")
	}
	info, err := os.Stat(customIconPath(dir))
	if err != nil {
		t.Fatalf("stat custom icon: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("custom icon permissions = %o, want 600", perm)
	}
	data, err := appIconPNG(appIconCustom, dir)
	if err != nil {
		t.Fatalf("appIconPNG(custom): %v", err)
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("decode custom icon: %v", err)
	}
	if format != "png" || cfg.Width != customIconSize || cfg.Height != customIconSize {
		t.Errorf("custom icon = %s %dx%d, want png %dx%d", format, cfg.Width, cfg.Height, customIconSize, customIconSize)
	}
	src, err := png.Decode(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("decode saved icon: %v", err)
	}
	if r, g, b, _ := src.At(customIconSize/2, customIconSize/2).RGBA(); r>>8 < 180 || g>>8 > 80 || b>>8 > 80 {
		t.Errorf("center pixel = %d,%d,%d, want reddish", r>>8, g>>8, b>>8)
	}

	// The preference accepts the custom key and the lock/preview bitmap exists.
	if got := (storage.Preferences{AppIcon: "custom"}).EffectiveAppIcon(); got != "custom" {
		t.Errorf("EffectiveAppIcon(custom) = %q", got)
	}
	if bmp := appIconBitmap(appIconCustom, dir); bmp == nil {
		t.Error("appIconBitmap(custom) = nil")
	}
	applyAppIcon(appIconCustom, dir)
	applyAppIcon(appIconCustom, dir)

	// Re-picking an image replaces the file and produces different PNG bytes.
	if err := saveCustomIcon(dir, testIconPNG(t, 40, 40, color.NRGBA{R: 30, G: 110, B: 230, A: 255})); err != nil {
		t.Fatalf("replace custom icon: %v", err)
	}
	replaced, err := appIconPNG(appIconCustom, dir)
	if err != nil {
		t.Fatalf("appIconPNG(custom) after replace: %v", err)
	}
	if bytes.Equal(replaced, data) {
		t.Error("replacing the custom icon should change the stored PNG")
	}
}

// TestSettingsCustomAppIconFlow verifies the appearance picker offers the
// custom icon option, shows the pick button, rejects saving without an image
// and persists the selection once an image exists.
func TestSettingsCustomAppIconFlow(t *testing.T) {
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
	chooseSettingSelect(t, tt, "应用图标", "自定义")
	tt.Frame()
	if !tt.HasText("选择自定义图标…") {
		t.Fatalf("custom icon picker button missing; texts=%q", tt.Texts())
	}
	if !tt.HasText("尚未选择自定义图标图片") {
		t.Errorf("missing empty custom icon hint; texts=%q", tt.Texts())
	}
	// Saving without picking an image keeps the dialog open with an error.
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("click save: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.SettingsOpen.Peek() {
		t.Fatal("settings should stay open when custom icon image is missing")
	}
	if !tt.HasText("请选择自定义图标图片") {
		t.Errorf("missing validation message; texts=%q", tt.Texts())
	}

	// Once an image exists the picker reports it and Apply persists "custom".
	if err := saveCustomIcon(st.Store.Dir, testIconPNG(t, 32, 32, color.NRGBA{R: 20, G: 150, B: 90, A: 255})); err != nil {
		t.Fatalf("saveCustomIcon: %v", err)
	}
	chooseSettingSelect(t, tt, "应用图标", "自定义")
	tt.Frame()
	if err := tt.Click("应用"); err != nil {
		t.Fatalf("click apply: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "custom icon applied", func() bool {
		return st.Prefs.Peek().AppIcon == appIconCustom && st.Prefs.Peek().EffectiveAppIcon() == appIconCustom
	})
	checkClean(t, tt)
}
