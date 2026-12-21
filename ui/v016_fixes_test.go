// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"math"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/state"
)

// TestStatusBarLockFixedAcrossPagesAndDialogs verifies the bottom status bar
// (and its one-click app lock) stays pinned at the bottom of the window on
// every workspace page and stays clickable while modal dialogs are open.
func TestStatusBarLockFixedAcrossPagesAndDialogs(t *testing.T) {
	st, tab := lockTestState(t, "abcd", 0)
	groupsTab := state.WorkspaceTab{
		ID:        "groups:" + tab.ProfileID + ":orders-group",
		Kind:      state.TabGroups,
		Title:     "消费组详情",
		ProfileID: tab.ProfileID,
	}
	st.Tabs.Set([]state.WorkspaceTab{tab, groupsTab})
	st.ActiveTabID.Set(tab.ID)

	const winW, winH float32 = 1100, 700
	tt := ui.NewTester(func() { Root(st) }, winW, winH)
	t.Cleanup(tt.Close)
	tt.Frame()

	lockRect := func() ui.Rect {
		t.Helper()
		r, ok := tt.Find("锁定")
		if !ok {
			t.Fatalf("status bar lock button missing; texts=%q", tt.Texts())
		}
		return r
	}
	base := lockRect()
	// Pinned to the bottom-right corner of the window.
	if bottom := base.Y + base.H; bottom < winH-32 || bottom > winH+1 {
		t.Fatalf("lock button is not pinned to the bottom: rect=%+v", base)
	}
	if right := base.X + base.W; right < winW-40 || right > winW+1 {
		t.Fatalf("lock button is not pinned to the right edge: rect=%+v", base)
	}
	assertSame := func(where string, got ui.Rect) {
		t.Helper()
		if math.Abs(float64(got.X-base.X)) > 0.5 || math.Abs(float64(got.Y-base.Y)) > 0.5 ||
			math.Abs(float64(got.W-base.W)) > 0.5 || math.Abs(float64(got.H-base.H)) > 0.5 {
			t.Errorf("status bar lock moved on %s: base=%+v got=%+v", where, base, got)
		}
	}

	// Switching workspace tabs keeps the status bar in place.
	st.ActiveTabID.Set(groupsTab.ID)
	tt.Frame()
	assertSame("groups tab", lockRect())
	st.ActiveTabID.Set("")
	tt.Frame()
	assertSame("no active tab", lockRect())
	st.ActiveTabID.Set(tab.ID)
	tt.Frame()
	assertSame("topic tab", lockRect())

	// Opening the settings dialog keeps the status bar visible and clickable
	// above the dimmed backdrop; clicking it locks the app.
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("保存设置") {
		t.Fatalf("settings dialog did not open; texts=%q", tt.Texts())
	}
	assertSame("settings dialog", lockRect())
	if err := tt.Click("锁定"); err != nil {
		t.Fatalf("click lock button with settings open: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.Locked.Peek() {
		t.Fatal("clicking the status bar lock button while settings is open should lock the app")
	}
	if !tt.HasText("KafkaDuo已锁定") {
		t.Errorf("lock screen missing after locking from settings dialog; texts=%q", tt.Texts())
	}
	for _, gone := range []string{"保存设置", "搜索连接", "打开设置"} {
		if tt.HasText(gone) {
			t.Errorf("workspace text %q still visible while locked; texts=%q", gone, tt.Texts())
		}
	}
	checkClean(t, tt)
}

// TestStatusBarLockAboveDialogFor verifies dialogs driven by a value signal
// (the DialogFor path, e.g. the connection editor) also keep the pinned status
// bar clickable so the app can be locked from anywhere.
func TestStatusBarLockAboveDialogFor(t *testing.T) {
	st, _ := lockTestState(t, "abcd", 0)
	const winW, winH float32 = 1100, 700
	tt := ui.NewTester(func() { Root(st) }, winW, winH)
	t.Cleanup(tt.Close)
	tt.Frame()

	base, ok := tt.Find("锁定")
	if !ok {
		t.Fatalf("status bar lock button missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("open connection dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("保存连接") {
		t.Fatalf("connection dialog did not open; texts=%q", tt.Texts())
	}
	got, ok := tt.Find("锁定")
	if !ok {
		t.Fatalf("status bar lock button hidden by connection dialog; texts=%q", tt.Texts())
	}
	if math.Abs(float64(got.X-base.X)) > 0.5 || math.Abs(float64(got.Y-base.Y)) > 0.5 {
		t.Errorf("status bar lock moved under connection dialog: base=%+v got=%+v", base, got)
	}
	if err := tt.Click("锁定"); err != nil {
		t.Fatalf("click lock button with connection dialog open: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.Locked.Peek() || !tt.HasText("KafkaDuo已锁定") {
		t.Fatalf("app should be locked from connection dialog; locked=%v texts=%q", st.Locked.Peek(), tt.Texts())
	}
	if tt.HasText("保存连接") {
		t.Errorf("connection dialog still visible while locked; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestSettingsDialogScrollsFromTopAndReachesBottomItems verifies the settings
// content pane starts at the top of the dialog and scrolls all the way to the
// bottom items, which stay above the footer and the status bar so they can be
// clicked.
func TestSettingsDialogScrollsFromTopAndReachesBottomItems(t *testing.T) {
	st := newTestState(t)
	const winW, winH float32 = 1100, 700
	tt := ui.NewTester(func() { Root(st) }, winW, winH)
	t.Cleanup(tt.Close)
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	panel, ok := tt.Find("设置")
	if !ok {
		t.Fatalf("settings panel missing; texts=%q", tt.Texts())
	}
	save, ok := tt.Find("保存设置")
	if !ok {
		t.Fatalf("settings footer missing; texts=%q", tt.Texts())
	}
	// The first card of the default category starts at the top of the content
	// pane instead of being vertically centered or clipped.
	topItem, ok := tt.Find("外观")
	if !ok {
		t.Fatalf("top settings card missing; texts=%q", tt.Texts())
	}
	if topItem.Y < panel.Y || topItem.Y > panel.Y+200 {
		t.Fatalf("settings content should start from the top: panel=%+v topItem=%+v", panel, topItem)
	}
	if topItem.Y >= save.Y {
		t.Fatalf("top settings card overlaps the footer: topItem=%+v save=%+v", topItem, save)
	}

	// The last switch of the general category is out of view initially and
	// becomes reachable after scrolling.
	const bottomLabel = "启动时自动连接上次活跃连接（默认关闭）"
	scrollSettingsTo(t, tt, bottomLabel)
	scrolledTop, ok := tt.Find("外观")
	if !ok {
		t.Fatalf("top settings card disappeared after scrolling; texts=%q", tt.Texts())
	}
	if scrolledTop.Y >= topItem.Y-20 {
		t.Fatalf("settings content did not scroll: before=%+v after=%+v", topItem, scrolledTop)
	}
	bottom, ok := tt.Find(bottomLabel)
	if !ok {
		t.Fatalf("bottom settings item missing; texts=%q", tt.Texts())
	}
	if bottom.Y+bottom.H > save.Y+1 {
		t.Fatalf("bottom settings item is covered by the footer: item=%+v save=%+v", bottom, save)
	}
	if bottom.Y+bottom.H > winH-26 {
		t.Fatalf("bottom settings item slides under the status bar: item=%+v", bottom)
	}
	if err := tt.Click(bottomLabel); err != nil {
		t.Fatalf("click bottom settings item: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.Prefs.Peek().AutoConnect {
		t.Fatalf("bottom setting did not persist: AutoConnect=false")
	}
	checkClean(t, tt)
}

// countText counts how many times a text or label is listed by the tester.
func countText(tt *ui.Tester, s string) int {
	n := 0
	for _, txt := range tt.Texts() {
		if txt == s {
			n++
		}
	}
	return n
}

// TestSidebarBlankAreaCreateMenuAndDragFolder verifies clicking the blank area
// of the sidebar opens the create menu (new connection / new folder), and
// dragging a connection onto a folder row moves it into the folder while
// dropping it on the blank area moves it back out.
func TestSidebarBlankAreaCreateMenuAndDragFolder(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	const winW, winH float32 = 1380, 880
	tt := ui.NewTester(func() { Root(st) }, winW, winH)
	t.Cleanup(tt.Close)
	tt.Frame()

	row, ok := tt.Find("展开或收起 " + p.Name)
	if !ok {
		t.Fatalf("connection row missing; texts=%q", tt.Texts())
	}
	blank := ui.Point{X: row.Center().X, Y: row.Y + 300}
	if blank.Y > winH-80 {
		blank.Y = winH - 80
	}
	beforeNewConn := countText(tt, "新建连接")
	beforeNewFolder := countText(tt, "新建文件夹")

	// A left click on the blank area does nothing; the create menu opens on
	// right click (secondary button, a two-finger press on a macOS trackpad).
	tt.ClickAt(blank)
	tt.Frame()
	if got := countText(tt, "新建连接"); got != beforeNewConn {
		t.Fatalf("left click on blank area should not open the create menu: before=%d after=%d texts=%q", beforeNewConn, got, tt.Texts())
	}
	if got := countText(tt, "新建文件夹"); got != beforeNewFolder {
		t.Fatalf("left click on blank area should not add 新建文件夹: before=%d after=%d texts=%q", beforeNewFolder, got, tt.Texts())
	}
	tt.RightClickAt(blank)
	tt.Frame()
	if got := countText(tt, "新建连接"); got != beforeNewConn+1 {
		t.Fatalf("blank-area menu should add 新建连接: before=%d after=%d texts=%q", beforeNewConn, got, tt.Texts())
	}
	if got := countText(tt, "新建文件夹"); got != beforeNewFolder+1 {
		t.Fatalf("blank-area menu should add 新建文件夹: before=%d after=%d texts=%q", beforeNewFolder, got, tt.Texts())
	}

	// Picking 新建连接 opens the connection dialog.
	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("click blank menu 新建连接: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("连接配置") || !tt.HasText("保存连接") {
		t.Fatalf("connection dialog did not open from blank menu; texts=%q", tt.Texts())
	}
	if err := tt.Click("取消"); err != nil {
		t.Fatalf("close connection dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := countText(tt, "新建连接"); got != beforeNewConn {
		t.Fatalf("create menu should close with the dialog: count=%d want=%d", got, beforeNewConn)
	}

	// Picking 新建文件夹 from the blank-area menu opens the inline editor at
	// the bottom of the sidebar instead of a modal dialog.
	tt.RightClickAt(blank)
	tt.Frame()
	if err := tt.Click("新建文件夹"); err != nil {
		t.Fatalf("click blank menu 新建文件夹: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("最多支持 3 层嵌套，用 / 分隔") || !tt.HasText("文件夹名称") {
		t.Fatalf("inline folder editor did not open from blank menu; texts=%q", tt.Texts())
	}
	if err := tt.Click("文件夹名称"); err != nil {
		t.Fatalf("focus folder name: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("生产")
	tt.Frame()
	if err := tt.Click("保存"); err != nil {
		t.Fatalf("save folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := st.FolderList(); len(got) != 1 || got[0] != "生产" {
		t.Fatalf("folders = %v, want [生产]", got)
	}
	folder, ok := tt.Find("展开或收起文件夹 生产")
	if !ok {
		t.Fatalf("folder row missing; texts=%q", tt.Texts())
	}
	// The folder row is inserted above the connection, so re-read its box.
	row, ok = tt.Find("展开或收起 " + p.Name)
	if !ok {
		t.Fatalf("connection row missing after creating folder; texts=%q", tt.Texts())
	}

	// Dragging the connection onto the folder row moves it into the folder.
	tt.Drag(row.Center(), folder.Center())
	tt.Frame()
	if got := st.Profiles.Peek()[0].Folder; got != "生产" {
		t.Fatalf("dragging connection onto folder did not move it: Folder=%q texts=%q", got, tt.Texts())
	}

	// Dragging it out to the blank area moves it back to the top level.
	moved, ok := tt.Find("展开或收起 " + p.Name)
	if !ok {
		t.Fatalf("connection row missing inside folder; texts=%q", tt.Texts())
	}
	out := ui.Point{X: moved.Center().X, Y: moved.Y + 260}
	if out.Y > winH-80 {
		out.Y = winH - 80
	}
	tt.Drag(moved.Center(), out)
	tt.Frame()
	if got := st.Profiles.Peek()[0].Folder; got != "" {
		t.Fatalf("dragging connection to blank area did not remove it from the folder: Folder=%q texts=%q", got, tt.Texts())
	}
	if !tt.HasText("展开或收起 " + p.Name) {
		t.Errorf("connection row missing after moving out of folder; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}
