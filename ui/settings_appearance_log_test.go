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
	"path/filepath"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/storage"
)

func makeTestBackgroundPNG(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 8, 8))
	for y := 0; y < 8; y++ {
		for x := 0; x < 8; x++ {
			img.Set(x, y, color.RGBA{R: 210, G: 40, B: 160, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestBackgroundImageStorage(t *testing.T) {
	st := newTestState(t)
	if err := saveBackgroundImage(st.Store.Dir, makeTestBackgroundPNG(t)); err != nil {
		t.Fatalf("save background: %v", err)
	}
	if !hasBackgroundImage(st.Store.Dir) {
		t.Fatal("background image not detected after save")
	}
	if bmp := backgroundImageBitmap(st.Store.Dir); bmp == nil {
		t.Fatal("background image bitmap failed to decode")
	}
	info, err := os.Stat(backgroundImagePath(st.Store.Dir))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("background image mode = %o, want 600", info.Mode().Perm())
	}
	if err := saveBackgroundImage(st.Store.Dir, []byte("not an image")); err == nil {
		t.Error("invalid image data should be rejected")
	}
	if err := removeBackgroundImage(st.Store.Dir); err != nil {
		t.Fatalf("remove background: %v", err)
	}
	if hasBackgroundImage(st.Store.Dir) {
		t.Error("background image still detected after removal")
	}
}

func TestBackgroundImageSettingsAndRender(t *testing.T) {
	st := newTestState(t)
	if err := saveBackgroundImage(st.Store.Dir, makeTestBackgroundPNG(t)); err != nil {
		t.Fatal(err)
	}
	prefs := st.Prefs.Peek()
	prefs.BackgroundImage = true
	prefs.Theme = themeDark
	st.UpdatePrefs(nil, prefs)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if _, ok := tt.Find("搜索连接"); !ok {
		t.Fatalf("shell did not render with background image; texts=%q", tt.Texts())
	}
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("已启用自定义背景图") {
		t.Errorf("enabled background preview missing; texts=%q", tt.Texts())
	}
	scrollSettingsTo(t, tt, "清除背景图")
	if err := tt.Click("清除背景图"); err != nil {
		t.Fatalf("clear background: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v", err)
	}
	waitFor(t, tt, "background image disabled", func() bool {
		return !st.Prefs.Peek().BackgroundImage
	})
	if hasBackgroundImage(st.Store.Dir) {
		t.Error("background image file should be removed after clear")
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Preferences.BackgroundImage {
		t.Error("cleared background image should be persisted as disabled")
	}
}

func TestBackgroundImageEnabledWithoutFileIsRejected(t *testing.T) {
	st := newTestState(t)
	prefs := st.Prefs.Peek()
	prefs.BackgroundImage = true
	st.UpdatePrefs(nil, prefs)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v", err)
	}
	tt.Frame()
	if !tt.HasText("请先选择背景图图片") {
		t.Errorf("missing missing-background validation message; texts=%q", tt.Texts())
	}
	if !tt.HasText("背景图") {
		t.Error("settings dialog closed on validation failure")
	}
}

func TestSettingsDisplayInputsValidateAndReset(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	setSettingText(t, tt, "字体大小", "150")
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v", err)
	}
	tt.Frame()
	if !tt.HasText("字体大小需为 80–140 的百分比") {
		t.Errorf("missing font scale range error; texts=%q", tt.Texts())
	}
	if st.Prefs.Peek().FontScale != 0 {
		t.Errorf("out-of-range font scale must not be saved: %+v", st.Prefs.Peek())
	}

	setSettingText(t, tt, "字体大小", "abc")
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v", err)
	}
	tt.Frame()
	if !tt.HasText("字体大小需为 80–140 的百分比") {
		t.Errorf("missing font scale syntax error; texts=%q", tt.Texts())
	}

	setSettingText(t, tt, "字体大小", "120%")
	setSettingText(t, tt, "界面缩放", "170")
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v", err)
	}
	tt.Frame()
	if !tt.HasText("界面缩放需为 70–160 的百分比") {
		t.Errorf("missing zoom range error; texts=%q", tt.Texts())
	}

	setSettingText(t, tt, "界面缩放", "125")
	setSettingText(t, tt, "窗口透明度", "49")
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v", err)
	}
	tt.Frame()
	if !tt.HasText("窗口透明度需为 50–100 的百分比") {
		t.Errorf("missing opacity range error; texts=%q", tt.Texts())
	}

	setSettingText(t, tt, "窗口透明度", "90")
	scrollSettingsTo(t, tt, "字体大小")
	if err := tt.Click("重置字体大小为默认"); err != nil {
		t.Fatalf("reset font scale: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v", err)
	}
	waitFor(t, tt, "display prefs saved", func() bool {
		p := st.Prefs.Peek()
		return p.Zoom == 1.25 && p.WindowOpacity == 0.9
	})
	p := st.Prefs.Peek()
	if p.FontScale != 0 && p.EffectiveFontScale() != storage.DefaultFontScale {
		t.Errorf("font scale reset failed: %+v", p)
	}
	if p.EffectiveZoom() != 1.25 || p.EffectiveWindowOpacity() != 0.9 {
		t.Errorf("other display settings changed: %+v", p)
	}
	checkClean(t, tt)
}

func TestSettingsLogRetentionAndManualMaintain(t *testing.T) {
	st := newTestState(t)
	st.SetDebugEnabled(true)
	st.Debugf("test", "seed line")
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("日志"); err != nil {
		t.Fatalf("open logs settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "日志保留周期")
	if !tt.HasText("日志保留周期") {
		t.Fatal("log retention setting missing")
	}

	setSettingText(t, tt, "日志保留周期", "0")
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v", err)
	}
	tt.Frame()
	if !tt.HasText("日志保留周期需为 1–90 天的整数") {
		t.Errorf("missing log retention range error; texts=%q", tt.Texts())
	}
	if st.Prefs.Peek().LogRetentionDays != 0 {
		t.Errorf("invalid log retention was saved: %+v", st.Prefs.Peek())
	}

	setSettingText(t, tt, "日志保留周期", "14")
	scrollSettingsTo(t, tt, "日志保留周期")
	if err := tt.Click("立即压缩并清理日志"); err != nil {
		t.Fatalf("manual maintain: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	archives, err := filepath.Glob(filepath.Join(st.Store.Dir, "debug-*.log.gz"))
	if err != nil || len(archives) == 0 {
		t.Errorf("manual maintain did not create an archive: files=%v err=%v", archives, err)
	}

	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v", err)
	}
	waitFor(t, tt, "log retention saved", func() bool {
		return st.Prefs.Peek().LogRetentionDays == 14
	})
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Preferences.LogRetentionDays != 14 {
		t.Errorf("log retention not persisted: %+v", loaded.Preferences)
	}
}
