// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"math"
	"runtime"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// TestTitleBarIconOnlyButtonsAtFarLeft verifies the merged top row hosts the
// sidebar actions right after the window-control slot (macOS traffic lights)
// while the settings anchor lives in the fixed bottom-right status bar group.
func TestTitleBarIconOnlyButtonsAtFarLeft(t *testing.T) {
	st := newTestState(t, sampleProfile())
	st.ActiveProfileID.Set("conn-test")
	markConnected(st, "conn-test")

	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()

	if brand, ok := tt.Find("KafkaDuo"); ok && brand.Y < windowTitleBarHeight {
		t.Errorf("title bar still shows the KafkaDuo brand: %+v", brand)
	}
	settings, ok := tt.Find("打开设置")
	if !ok {
		t.Fatalf("settings anchor not found; texts=%q", tt.Texts())
	}
	if settings.Y < 780 {
		t.Errorf("settings anchor should live in the bottom status bar: %+v", settings)
	}
	toggle, ok := tt.Find("收起侧边栏")
	if !ok {
		t.Fatalf("sidebar toggle not found; texts=%q", tt.Texts())
	}
	if toggle.Y > 42 {
		t.Errorf("sidebar toggle should live in the top merged row: %+v", toggle)
	}
	for _, label := range []string{"新建连接"} {
		r, ok := tt.Find(label)
		if !ok {
			t.Errorf("top row sidebar action %q missing; texts=%q", label, tt.Texts())
			continue
		}
		if r.Y > 42 {
			t.Errorf("sidebar action %q should live in the top merged row: %+v", label, r)
		}
	}
	if runtime.GOOS == "darwin" {
		for _, dot := range []string{"关闭窗口", "最小化窗口", "最大化窗口"} {
			r, ok := tt.Find(dot)
			if !ok {
				t.Errorf("macOS %s button missing; texts=%q", dot, tt.Texts())
			} else if r.X >= toggle.X {
				t.Errorf("macOS %s button should sit left of the sidebar actions: %+v toggle=%+v", dot, r, toggle)
			}
		}
		if toggle.X < 64 {
			t.Errorf("macOS sidebar actions should clear the 64px traffic-light reserve: %+v", toggle)
		}
	}
	checkClean(t, tt)
}

// TestSettingsDisplayAndSidebarPositionPersist exercises the display &
// layout settings: font size, interface zoom, window opacity and the
// left/right sidebar position. Saving persists them, applies the font scale
// and flips the sidebar to the right side of the workspace.
func TestSettingsDisplayAndSidebarPositionPersist(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 1}})
	st.TopicsProfile.Set(p.ID)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(func() {
		setFontScale(1)
		tt.Close()
	})
	tt.Frame()

	search, ok := tt.Find("搜索连接")
	if !ok {
		t.Fatalf("sidebar search not found; texts=%q", tt.Texts())
	}
	if search.X > 690 {
		t.Fatalf("sidebar should start on the left: %+v", search)
	}

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"显示与布局", "字体大小", "界面缩放", "窗口透明度", "侧边栏位置"} {
		if !tt.HasText(want) {
			t.Fatalf("settings missing %q; texts=%q", want, tt.Texts())
		}
	}

	// 字体大小 120%
	setSettingText(t, tt, "字体大小", "120")
	// 界面缩放 125%
	setSettingText(t, tt, "界面缩放", "125")
	// 窗口透明度 90%
	setSettingText(t, tt, "窗口透明度", "90")
	// 侧边栏位置 右侧
	chooseSettingSelect(t, tt, "侧边栏位置", "右侧")

	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "display prefs saved", func() bool {
		prefs := st.Prefs.Peek()
		return prefs.SidebarPosition == "right"
	})

	prefs := st.Prefs.Peek()
	if prefs.FontScale != 1.2 || prefs.Zoom != 1.25 || prefs.WindowOpacity != 0.9 || prefs.SidebarPosition != "right" {
		t.Fatalf("display prefs not updated: %+v", prefs)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	lp := loaded.Preferences
	if lp.FontScale != 1.2 || lp.Zoom != 1.25 || lp.WindowOpacity != 0.9 || lp.EffectiveSidebarPosition() != "right" {
		t.Errorf("display prefs not persisted: %+v", lp)
	}
	if got := fs(10); math.Abs(float64(got)-12) > 0.05 {
		t.Errorf("font scale not applied: fs(10)=%.3f, want 12", got)
	}

	// The sidebar now lives on the right side of the workspace while the
	// bottom-right status anchor group and the top-left merged row stay fixed.
	waitFor(t, tt, "sidebar moved to the right", func() bool {
		r, ok := tt.Find("搜索连接")
		return ok && r.X > 690
	})
	if settings, ok := tt.Find("打开设置"); !ok || settings.Y < 780 || settings.X < 1040 {
		t.Errorf("settings anchor should stay pinned bottom-right after sidebar flip: %+v (ok=%v)", settings, ok)
	}
	if toggle, ok := tt.Find("收起侧边栏"); !ok || toggle.Y > 42 {
		t.Errorf("sidebar toggle should stay in the top merged row after sidebar flip: %+v (ok=%v)", toggle, ok)
	}
	checkClean(t, tt)
}

// TestSidebarFooterMovedIntoSettings verifies the sidebar no longer shows the
// app version or the backup / restore buttons, and the settings dialog keeps
// the version out of its header and sidebar footer; backup & restore live
// under 备份与恢复 in 通用 and the version remains on the About page.
func TestSidebarFooterMovedIntoSettings(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)

	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()

	version := "v" + st.CurrentVersion()
	if tt.HasText(version) {
		t.Errorf("sidebar still shows the version %q; texts=%q", version, tt.Texts())
	}
	if tt.HasText("备份") || tt.HasText("恢复") {
		t.Errorf("sidebar still shows 备份/恢复 entry; texts=%q", tt.Texts())
	}

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText(version) {
		t.Errorf("settings header / sidebar footer should not show the version %q; texts=%q", version, tt.Texts())
	}
	scrollSettingsTo(t, tt, "立即备份")
	for _, want := range []string{"立即备份", "备份", "恢复", "打开备份目录"} {
		if !tt.HasText(want) {
			t.Errorf("settings backup section missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}

// setSettingText focuses a settings text input by its label, replaces its
// content and types value.
func setSettingText(t *testing.T, tt *ui.Tester, label, value string) {
	t.Helper()
	scrollSettingsTo(t, tt, label)
	if err := tt.Click(label); err != nil {
		t.Fatalf("focus setting %q: %v (texts=%q)", label, err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type(value)
	tt.Frame()
}
