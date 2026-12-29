// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"strings"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

func listSelectionTestState(t *testing.T) (*state.AppState, kafka.ClusterProfile) {
	t.Helper()
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{
		{Name: "orders", PartitionCount: 1},
		{Name: "payments", PartitionCount: 1},
		{Name: "users", PartitionCount: 1},
		{Name: "events", PartitionCount: 1},
	})
	st.TopicsProfile.Set(p.ID)
	rt := st.Runtime(p.ID)
	rt.Groups.Loaded.Set(true)
	rt.Groups.GroupsProfile.Set(p.ID)
	rt.Groups.Groups.Set([]kafka.GroupSummary{
		{Group: "orders-group", State: "Stable", Members: 1},
		{Group: "payments-group", State: "Empty"},
		{Group: "users-group", State: "Empty"},
		{Group: "events-group", State: "Empty"},
	})
	return st, p
}

func openListTabForTest(t *testing.T, st *state.AppState, p kafka.ClusterProfile, tab state.WorkspaceTab, tt *ui.Tester) {
	t.Helper()
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	tt.Frame()
}

func TestTopicsListSelectAllShiftCtrlAndContextMenu(t *testing.T) {
	st, p := listSelectionTestState(t)
	tab := state.WorkspaceTab{ID: "topics-list:" + p.ID, Kind: state.TabTopicsList, Title: "Topics 列表", ProfileID: p.ID}
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	openListTabForTest(t, st, p, tab, tt)
	sel := st.Runtime(p.ID).SelectedTopics

	// Header checkbox selects all visible Topics, then clears them.
	if err := tt.Click("全选当前列表"); err != nil {
		t.Fatalf("click select-all checkbox: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if sel.PeekLen() != 4 || !tt.HasText("已选 4 个") {
		t.Fatalf("select-all = %d selected, texts=%q", sel.PeekLen(), tt.Texts())
	}
	if err := tt.Click("全选当前列表"); err != nil {
		t.Fatalf("click clear-all checkbox: %v", err)
	}
	tt.Frame()
	if sel.PeekLen() != 0 || !tt.HasText("已选 0 个") {
		t.Fatalf("toggle-all clear = %v texts=%q", sel.PeekKeys(), tt.Texts())
	}

	// Cmd/Ctrl+A selects all.
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Frame()
	if sel.PeekLen() != 4 {
		t.Fatalf("Cmd/Ctrl+A selected %d, want 4 (%v)", sel.PeekLen(), sel.PeekKeys())
	}

	// Right-click a row opens the list context menu (also reachable by
	// macOS two-finger press) with selection/export actions and copy.
	if err := tt.RightClick("打开 Topic orders"); err != nil {
		t.Fatalf("right-click Topic row: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"打开 Topic 详情", "复制 Topic 名称", "全选", "清空选择", "导出已选中数据到XLSX", "导出全部数据到XLSX"} {
		if !hasMenuItem(testMenu(tt), want) {
			t.Errorf("Topic row context menu missing %q; menu=%q", want, testMenu(tt))
		}
	}
	if err := chooseTestMenu(t, tt, "复制 Topic 名称"); err != nil {
		t.Fatalf("choose copy Topic name: %v", err)
	}
	if got := tt.Clipboard(); got != "orders" {
		t.Errorf("clipboard = %q, want orders", got)
	}
	if err := tt.RightClick("打开 Topic orders"); err != nil {
		t.Fatalf("reopen Topic row menu: %v", err)
	}
	if err := chooseTestMenu(t, tt, "清空选择"); err != nil {
		t.Fatalf("choose clear selection: %v", err)
	}
	if sel.PeekLen() != 0 {
		t.Fatalf("clear selection left %v", sel.PeekKeys())
	}

	// Shift-click selects a contiguous range from the anchor.
	if err := tt.Click("选择 Topic orders"); err != nil {
		t.Fatalf("select first checkbox: %v", err)
	}
	tt.HoldModifiers(ui.Shift)
	if err := tt.Click("选择 Topic users"); err != nil {
		tt.HoldModifiers(0)
		t.Fatalf("shift-click third checkbox: %v", err)
	}
	tt.HoldModifiers(0)
	tt.Frame()
	if sel.PeekLen() != 3 || !sel.PeekHas("orders") || !sel.PeekHas("payments") || !sel.PeekHas("users") || sel.PeekHas("events") {
		t.Fatalf("shift range = %v, want orders..users", sel.PeekKeys())
	}

	// Ctrl/Cmd-click toggles an individual row without leaving the list.
	tt.HoldModifiers(ui.Cmd)
	if err := tt.Click("选择 Topic payments"); err != nil {
		tt.HoldModifiers(0)
		t.Fatalf("ctrl-click checkbox: %v", err)
	}
	tt.HoldModifiers(0)
	tt.Frame()
	if sel.PeekLen() != 2 || sel.PeekHas("payments") {
		t.Fatalf("primary-modifier toggle = %v, want orders+users", sel.PeekKeys())
	}
	if got, ok := st.TabByID(st.ActiveTabID.Peek()); !ok || got.Kind != state.TabTopicsList {
		t.Fatalf("checkbox selection navigated away: %+v ok=%v", got, ok)
	}

	// Ctrl/Cmd-click and Shift-click on the row itself select without opening.
	if err := tt.RightClick("打开 Topic orders"); err != nil {
		t.Fatalf("menu for clear: %v", err)
	}
	if err := chooseTestMenu(t, tt, "清空选择"); err != nil {
		t.Fatalf("clear before row selection: %v", err)
	}
	tt.HoldModifiers(ui.Cmd)
	if err := tt.Click("打开 Topic payments"); err != nil {
		tt.HoldModifiers(0)
		t.Fatalf("primary-modifier click row: %v", err)
	}
	tt.HoldModifiers(0)
	tt.Frame()
	if sel.PeekLen() != 1 || !sel.PeekHas("payments") {
		t.Fatalf("row ctrl-click = %v", sel.PeekKeys())
	}
	tt.HoldModifiers(ui.Shift)
	if err := tt.Click("打开 Topic events"); err != nil {
		tt.HoldModifiers(0)
		t.Fatalf("shift-click row: %v", err)
	}
	tt.HoldModifiers(0)
	tt.Frame()
	if sel.PeekLen() != 3 || !sel.PeekHas("payments") || !sel.PeekHas("users") || !sel.PeekHas("events") {
		t.Fatalf("row shift range = %v, want payments..events", sel.PeekKeys())
	}
	if got, ok := st.TabByID(st.ActiveTabID.Peek()); !ok || got.Kind != state.TabTopicsList {
		t.Fatalf("row modifier selection navigated away: %+v ok=%v", got, ok)
	}
	checkClean(t, tt)
}

func TestGroupsListSelectAllShiftCtrlAndContextMenu(t *testing.T) {
	st, p := listSelectionTestState(t)
	tab := state.WorkspaceTab{ID: "groups-list:" + p.ID, Kind: state.TabGroupsList, Title: "消费组列表", ProfileID: p.ID}
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	openListTabForTest(t, st, p, tab, tt)
	sel := st.Runtime(p.ID).SelectedGroups

	if err := tt.Click("全选当前列表"); err != nil {
		t.Fatalf("click select-all groups: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if sel.PeekLen() != 4 || !tt.HasText("已选 4 个") {
		t.Fatalf("group select-all = %v texts=%q", sel.PeekKeys(), tt.Texts())
	}
	if err := tt.Click("全选当前列表"); err != nil {
		t.Fatalf("click clear-all groups: %v", err)
	}
	tt.Frame()
	if sel.PeekLen() != 0 {
		t.Fatalf("group toggle-all clear = %v", sel.PeekKeys())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Frame()
	if sel.PeekLen() != 4 {
		t.Fatalf("group Cmd/Ctrl+A = %v", sel.PeekKeys())
	}

	if err := tt.RightClick("打开消费组 orders-group"); err != nil {
		t.Fatalf("right-click group row: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"打开消费组详情", "复制消费组 ID", "全选", "清空选择", "导出已选中数据到XLSX", "导出全部数据到XLSX"} {
		if !hasMenuItem(testMenu(tt), want) {
			t.Errorf("group row context menu missing %q; menu=%q", want, testMenu(tt))
		}
	}
	if err := chooseTestMenu(t, tt, "复制消费组 ID"); err != nil {
		t.Fatalf("choose copy group ID: %v", err)
	}
	if got := tt.Clipboard(); got != "orders-group" {
		t.Errorf("clipboard = %q, want orders-group", got)
	}
	if err := tt.RightClick("打开消费组 orders-group"); err != nil {
		t.Fatalf("reopen group row menu: %v", err)
	}
	if err := chooseTestMenu(t, tt, "清空选择"); err != nil {
		t.Fatalf("clear group selection: %v", err)
	}
	if sel.PeekLen() != 0 {
		t.Fatalf("group clear left %v", sel.PeekKeys())
	}

	if err := tt.Click("选择消费组 orders-group"); err != nil {
		t.Fatalf("select first group checkbox: %v", err)
	}
	tt.HoldModifiers(ui.Shift)
	if err := tt.Click("选择消费组 users-group"); err != nil {
		tt.HoldModifiers(0)
		t.Fatalf("shift-click group checkbox: %v", err)
	}
	tt.HoldModifiers(0)
	tt.Frame()
	if sel.PeekLen() != 3 || !sel.PeekHas("orders-group") || !sel.PeekHas("payments-group") || !sel.PeekHas("users-group") || sel.PeekHas("events-group") {
		t.Fatalf("group shift range = %v", sel.PeekKeys())
	}
	tt.HoldModifiers(ui.Cmd)
	if err := tt.Click("选择消费组 payments-group"); err != nil {
		tt.HoldModifiers(0)
		t.Fatalf("ctrl-click group checkbox: %v", err)
	}
	tt.HoldModifiers(0)
	tt.Frame()
	if sel.PeekLen() != 2 || sel.PeekHas("payments-group") {
		t.Fatalf("group ctrl toggle = %v", sel.PeekKeys())
	}
	if got, ok := st.TabByID(st.ActiveTabID.Peek()); !ok || got.Kind != state.TabGroupsList {
		t.Fatalf("group selection navigated away: %+v ok=%v", got, ok)
	}
	checkClean(t, tt)
}

func TestSidebarFolderMoveContextMenuIsSingleSubmenu(t *testing.T) {
	p1 := sampleProfile()
	p1.ID, p1.Name = "move-a", "连接甲"
	p2 := sampleProfile()
	p2.ID, p2.Name = "move-b", "连接乙"
	st := newTestState(t, p1, p2)
	if err := st.CreateFolder(nil, "生产"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateFolder(nil, "测试"); err != nil {
		t.Fatal(err)
	}
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.RightClick("展开或收起 " + p1.Name); err != nil {
		t.Fatalf("right-click connection: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	menu := testMenu(tt)
	if !hasMenuItem(menu, "移动到文件夹") {
		t.Fatalf("connection menu missing 移动到文件夹 submenu: %q", menu)
	}
	if hasMenuItem(menu, "移动到文件夹：生产") || hasMenuItem(menu, "移动到文件夹：测试") {
		t.Fatalf("folder targets should be merged into one submenu: %q", menu)
	}
	for _, m := range menu {
		if strings.HasPrefix(m, "移动到文件夹：") {
			t.Fatalf("flat folder entry %q remained in menu: %q", m, menu)
		}
	}
	if err := chooseTestMenu(t, tt, "移动到文件夹", "生产"); err != nil {
		t.Fatalf("choose folder submenu item: %v (menu=%q)", err, testMenu(tt))
	}
	if got := profileFolder(st, p1.ID); got != "生产" {
		t.Fatalf("profile folder = %q, want 生产", got)
	}
	// Once inside a folder, the same submenu carries Move out plus remaining
	// folders.
	if err := tt.RightClick("展开或收起 " + p1.Name); err != nil {
		t.Fatalf("right-click filed connection: %v", err)
	}
	if err := chooseTestMenu(t, tt, "移动到文件夹", "移出文件夹"); err != nil {
		t.Fatalf("choose move out of folder: %v (menu=%q)", err, testMenu(tt))
	}
	if got := profileFolder(st, p1.ID); got != "" {
		t.Fatalf("profile folder after move out = %q, want top level", got)
	}
	checkClean(t, tt)
}

func TestSidebarShortListScrollbarMenuReachableOnHover(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()
	if _, ok := tt.Find("侧边栏快捷菜单"); !ok {
		t.Fatalf("sidebar scrollbar hover target missing; texts=%q", tt.Texts())
	}
	if err := tt.Hover("侧边栏快捷菜单"); err != nil {
		t.Fatalf("hover sidebar scrollbar rail: %v", err)
	}
	tt.Frame()
	tt.RightClickAt(sidebarScrollbarPoint(tt, 260))
	tt.Frame()
	if !hasMenuItem(testMenu(tt), "回到顶部") || !hasMenuItem(testMenu(tt), "回到底部") {
		t.Fatalf("short-list sidebar scrollbar menu missing: %q", testMenu(tt))
	}
	closeTestMenu(tt)
	checkClean(t, tt)
}
