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

// TestMacOSDialogNativeWindowControls verifies that modal dialogs built with
// appDialog rely on the native macOS traffic lights instead of drawing a
// duplicate set of window buttons over the dimmed backdrop.
func TestMacOSDialogNativeWindowControls(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS native traffic lights")
	}
	st := newTestState(t)
	st.SettingsOpen.Set(true)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	for _, label := range []string{"关闭窗口", "最小化窗口", "最大化窗口"} {
		if r, ok := tt.Find(label); ok {
			t.Errorf("settings dialog should use native traffic lights, found app-drawn %q at %+v", label, r)
		}
	}
	if !st.SettingsOpen.Peek() {
		t.Error("settings dialog should stay open")
	}
	checkClean(t, tt)
}

// TestMacOSDialogForNativeWindowControls verifies the DialogFor-style path
// (used by connection, create-topic and confirmation dialogs) also leaves the
// window controls to macOS instead of drawing app-side copies above its
// overlay.
func TestMacOSDialogForNativeWindowControls(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS native traffic lights")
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
		if r, ok := tt.Find(label); ok {
			t.Errorf("dialog should use native traffic lights, found app-drawn %q at %+v", label, r)
		}
	}
	if !tt.HasText("测试对话框：sample") {
		t.Errorf("dialog content disappeared; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}
