// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"runtime"
	"testing"

	"github.com/egoist/mygo/ui"
)

// TestMacOSDialogWindowControls verifies that modal dialogs built with
// appDialog keep the custom macOS traffic-light buttons at the top left,
// above the dimmed backdrop and clickable without dismissing the dialog.
func TestMacOSDialogWindowControls(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS traffic-light buttons")
	}
	st := newTestState(t)
	st.SettingsOpen.Set(true)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	for _, label := range []string{"关闭窗口", "最小化窗口", "最大化窗口"} {
		r, ok := tt.Find(label)
		if !ok {
			t.Fatalf("settings dialog missing macOS control %q; texts=%q", label, tt.Texts())
		}
		if r.X < 6 || r.X > 62 || r.Y < 6 || r.Y > 28 {
			t.Errorf("macOS control %q mispositioned in dialog: %+v", label, r)
		}
	}
	// Clicking a control must hit the button rather than fall through to the
	// backdrop (which would dismiss the settings dialog).
	if err := tt.Click("关闭窗口"); err != nil {
		t.Fatalf("click close in settings dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.SettingsOpen.Peek() {
		t.Error("clicking a window control should not dismiss the settings dialog")
	}
	if err := tt.Click("最小化窗口"); err != nil {
		t.Fatalf("click minimize in settings dialog: %v", err)
	}
	checkClean(t, tt)
}

// TestMacOSDialogForWindowControls verifies the DialogFor-style path (used by
// connection, create-topic and confirmation dialogs) also pins the macOS
// traffic-light buttons above its overlay and keeps them clickable.
func TestMacOSDialogForWindowControls(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS traffic-light buttons")
	}
	st := newTestState(t)
	item := ui.NewSignal("sample")
	tt := ui.NewTester(func() {
		appDialogFor(item, st, func(v string, panel ui.Element) {
			ui.Text("测试对话框：" + v)
		})
	}, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()

	for _, label := range []string{"关闭窗口", "最小化窗口", "最大化窗口"} {
		r, ok := tt.Find(label)
		if !ok {
			t.Fatalf("dialog missing macOS control %q; texts=%q", label, tt.Texts())
		}
		if r.X < 6 || r.X > 62 || r.Y < 6 || r.Y > 28 {
			t.Errorf("macOS control %q mispositioned in dialog: %+v", label, r)
		}
	}
	if err := tt.Click("关闭窗口"); err != nil {
		t.Fatalf("click close in dialog: %v", err)
	}
	tt.Frame()
	if item.Peek() != "sample" {
		t.Error("clicking a window control should not dismiss the dialog")
	}
	if !tt.HasText("测试对话框：sample") {
		t.Errorf("dialog content disappeared; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}
