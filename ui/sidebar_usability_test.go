// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestSidebarFolderCountUpdatesReactively verifies the top-right folder count
// includes nested descendant connections and re-renders immediately after a
// connection is moved in or out of a folder.
func TestSidebarFolderCountUpdatesReactively(t *testing.T) {
	p1 := sampleProfile()
	p2 := kafka.NewProfile()
	p2.ID = "count-b"
	p2.Name = "连接乙"
	p3 := kafka.NewProfile()
	p3.ID = "count-c"
	p3.Name = "连接丙"
	st := newTestState(t, p1, p2, p3)
	if err := st.CreateFolder(nil, "生产"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateFolder(nil, "生产/支付"); err != nil {
		t.Fatal(err)
	}
	st.MoveProfileToFolder(nil, p1.ID, "生产")
	st.MoveProfileToFolder(nil, p2.ID, "生产/支付")

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("(2)") || countText(tt, "(1)") != 1 {
		t.Fatalf("initial folder counts wrong: texts=%q", tt.Texts())
	}

	st.MoveProfileToFolder(nil, p3.ID, "生产")
	tt.Frame()
	if !tt.HasText("(3)") || tt.HasText("(2)") {
		t.Fatalf("folder count did not update after adding a connection: texts=%q", tt.Texts())
	}
	if countText(tt, "(1)") != 1 {
		t.Fatalf("nested folder count changed unexpectedly: texts=%q", tt.Texts())
	}

	st.MoveProfileToFolder(nil, p1.ID, "")
	tt.Frame()
	if tt.HasText("(3)") || !tt.HasText("(2)") || countText(tt, "(1)") != 1 {
		t.Fatalf("folder count did not update after removing a connection: texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestSidebarCtrlShiftMultiSelectAndBatchDrag verifies the platform primary
// modifier (Cmd on macOS, Ctrl on Windows/Linux) toggle and
// Shift range selection, the selected count indicator, dragging the whole
// selection into a folder in one batch, and that the move only updates folder
// fields without disturbing live cluster data.
func TestSidebarCtrlShiftMultiSelectAndBatchDrag(t *testing.T) {
	profiles := make([]kafka.ClusterProfile, 5)
	names := []string{"连接一", "连接二", "连接三", "连接四", "连接五"}
	for i := range profiles {
		p := kafka.NewProfile()
		p.ID = "sel-" + names[i]
		p.Name = names[i]
		p.BootstrapServers = "10.0.0.1:9092"
		profiles[i] = p
	}
	st := newTestState(t, profiles...)
	if err := st.CreateFolder(nil, "目标"); err != nil {
		t.Fatalf("create folder: %v", err)
	}
	// Keep one selected connection live with runtime data: folder selection
	// must never clear the session or touch cluster data.
	st.ConnStates.Set(map[string]state.ConnState{
		profiles[0].ID: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: 1},
	})
	rt := st.Runtime(profiles[0].ID)
	rt.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 1}})
	rt.TopicsLoaded.Set(true)
	rt.Groups.Groups.Set([]kafka.GroupSummary{{Group: "shared-group"}})
	rt.Groups.GroupsProfile.Set(profiles[0].ID)
	rt.Groups.Loaded.Set(true)
	st.ActiveProfileID.Set(profiles[1].ID)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	rowLabel := func(i int) string { return "展开或收起 " + profiles[i].Name }
	primaryClick := func(label string) {
		t.Helper()
		tt.HoldModifiers(ui.Cmd)
		if err := tt.Click(label); err != nil {
			tt.HoldModifiers(0)
			t.Fatalf("primary-modifier click %q: %v (texts=%q)", label, err, tt.Texts())
		}
		tt.HoldModifiers(0)
		tt.Frame()
	}
	shiftClick := func(label string) {
		t.Helper()
		tt.HoldModifiers(ui.Shift)
		if err := tt.Click(label); err != nil {
			tt.HoldModifiers(0)
			t.Fatalf("shift-click %q: %v (texts=%q)", label, err, tt.Texts())
		}
		tt.HoldModifiers(0)
		tt.Frame()
	}

	// Primary-modifier click toggles individual rows.
	primaryClick(rowLabel(0))
	if !tt.HasText("已选 1 个连接") {
		t.Fatalf("missing selected count after primary-modifier click: texts=%q", tt.Texts())
	}
	primaryClick(rowLabel(1))
	if !tt.HasText("已选 2 个连接") {
		t.Fatalf("missing selected count after second primary-modifier click: texts=%q", tt.Texts())
	}
	primaryClick(rowLabel(1))
	if !tt.HasText("已选 1 个连接") {
		t.Fatalf("primary-modifier click did not deselect toggle: texts=%q", tt.Texts())
	}
	// Plain click clears the selection, then primary-modifier #1 + Shift #4 selects the
	// contiguous range 1..4 from the anchor.
	if err := tt.Click(rowLabel(4)); err != nil {
		t.Fatalf("plain click clear selection: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("已选 1 个连接") || !tt.HasText("5 个连接") {
		t.Fatalf("plain click did not clear the previous selection: texts=%q", tt.Texts())
	}
	primaryClick(rowLabel(0))
	shiftClick(rowLabel(3))
	if !tt.HasText("已选 4 个连接") {
		t.Fatalf("shift range should select 4 connections: texts=%q", tt.Texts())
	}

	folder, ok := tt.Find("展开或收起文件夹 目标")
	if !ok {
		t.Fatalf("folder row missing; texts=%q", tt.Texts())
	}
	dragRow, ok := tt.Find(rowLabel(1))
	if !ok {
		t.Fatalf("second connection row missing; texts=%q", tt.Texts())
	}
	// Drag from a selected row (not the first one) moves all four selected
	// profiles in one drop.
	tt.Drag(dragRow.Center(), folder.Center())
	tt.Frame()
	for i := 0; i < 4; i++ {
		if got := profileFolder(st, profiles[i].ID); got != "目标" {
			t.Errorf("profile %d folder = %q, want 目标 (texts=%q)", i, got, tt.Texts())
		}
	}
	if got := profileFolder(st, profiles[4].ID); got != "" {
		t.Errorf("unselected profile folder = %q, want empty", got)
	}
	if !tt.HasText("(4)") {
		t.Fatalf("folder count after batch drag = missing (4); texts=%q", tt.Texts())
	}
	if st.ConnStateOf(profiles[0].ID).Status != state.StatusConnected {
		t.Errorf("batch drag change connection state: %+v", st.ConnStates.Peek())
	}
	if topics := st.Runtime(profiles[0].ID).Topics.Peek(); len(topics) != 1 || topics[0].Name != "orders" {
		t.Errorf("batch drag touched runtime topics: %+v", topics)
	}
	if groups := st.Runtime(profiles[0].ID).Groups.Groups.Peek(); len(groups) != 1 || groups[0].Group != "shared-group" {
		t.Errorf("batch drag touched runtime groups: %+v", groups)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if got := profileFolderIn(loaded.Profiles, profiles[i].ID); got != "目标" {
			t.Errorf("persisted profile %d folder = %q, want 目标", i, got)
		}
	}

	// Plain click clears the selection and restores the normal status line.
	if err := tt.Click(rowLabel(4)); err != nil {
		t.Fatalf("plain click unselected row: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("已选 4 个连接") || !tt.HasText("5 个连接") {
		t.Fatalf("plain click did not clear selection: texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func profileFolder(st *state.AppState, id string) string {
	return profileFolderIn(st.Profiles.Peek(), id)
}

func profileFolderIn(list []kafka.ClusterProfile, id string) string {
	for _, p := range list {
		if p.ID == id {
			return p.Folder
		}
	}
	return ""
}

// TestSidebarSectionIndentResourceListsAndTopTabTooltip covers the expanded
// child indentation, clicking sidebar Topics / consumer groups to open their
// full right-hand lists, jumping from a list row to the matching detail tab,
// and the top tab hover tooltip with connection/cluster identity.
func TestSidebarSectionIndentResourceListsAndTopTabTooltip(t *testing.T) {
	p := sampleProfile()
	p.Name = "同名集群"
	p.BootstrapServers = "10.0.0.1:9092"
	p.ClientID = "cid-alpha"
	other := kafka.NewProfile()
	other.ID = "other-conn"
	other.Name = "同名集群"
	other.BootstrapServers = "10.0.0.2:9092"
	other.ClientID = "cid-bravo"
	st := newTestState(t, p, other)
	st.ActiveProfileID.Set(p.ID)
	st.ConnStates.Set(map[string]state.ConnState{
		p.ID: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: 2},
	})
	st.TopicsProfile.Set(p.ID)
	st.Topics.Set([]kafka.TopicSummary{
		{Name: "orders", PartitionCount: 1, MessageCount: 3},
		{Name: "payments", PartitionCount: 2, MessageCount: 5},
	})
	rt := st.Runtime(p.ID)
	rt.Topics.Set(st.Topics.Peek())
	rt.TopicsLoaded.Set(true)
	gd := rt.Groups
	gd.GroupsProfile.Set(p.ID)
	gd.Groups.Set([]kafka.GroupSummary{
		{Group: "order-group", State: "Stable", Members: 2, TotalLag: 42},
		{Group: "empty-group", State: "Empty"},
	})
	gd.Loaded.Set(true)
	st.TopicDataFor("topic:"+p.ID+":payments", "payments").Fetched.Set(true)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	// Expanded section rows are indented past the section chevron.
	topicsArrow, ok := tt.Find("收起或展开 Topics")
	if !ok {
		t.Fatalf("Topics chevron missing; texts=%q", tt.Texts())
	}
	orderRow, ok := tt.Find("orders")
	if !ok {
		t.Fatalf("topic row missing; texts=%q", tt.Texts())
	}
	if orderRow.X <= topicsArrow.X+topicsArrow.W {
		t.Errorf("topic row aligns with/left of Topics chevron: topic.X=%.1f chevron=[%.1f, %.1f]", orderRow.X, topicsArrow.X, topicsArrow.X+topicsArrow.W)
	}
	groupsArrow, ok := tt.Find("收起或展开消费组")
	if !ok {
		t.Fatalf("groups chevron missing; texts=%q", tt.Texts())
	}
	groupRow, ok := tt.Find("order-group")
	if !ok {
		t.Fatalf("group row missing; texts=%q", tt.Texts())
	}
	if groupRow.X <= groupsArrow.X+groupsArrow.W {
		t.Errorf("group row aligns with/left of groups chevron: group.X=%.1f chevron=[%.1f, %.1f]", groupRow.X, groupsArrow.X, groupsArrow.X+groupsArrow.W)
	}

	// Clicking sidebar Topics opens the all-Topics list in the right pane.
	if err := tt.Click("打开全部 Topics · " + p.Name); err != nil {
		t.Fatalf("click sidebar Topics: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	tab, ok := st.TabByID(st.ActiveTabID.Peek())
	if !ok || tab.Kind != state.TabTopicsList || tab.ProfileID != p.ID {
		t.Fatalf("Topics list tab = %+v ok=%v", tab, ok)
	}
	if !tt.HasText("全部 Topics") || !tt.HasText("payments") || !tt.HasText("共 2 个 Topic") {
		t.Fatalf("all-Topics list missing content: texts=%q", tt.Texts())
	}
	// Clicking a list row jumps to that Topic's detail tab.
	if err := tt.Click("打开 Topic payments"); err != nil {
		t.Fatalf("open topic from list: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	tab, ok = st.TabByID(st.ActiveTabID.Peek())
	if !ok || tab.Kind != state.TabTopic || tab.Topic != "payments" || tab.ProfileID != p.ID {
		t.Fatalf("Topic tab after list jump = %+v ok=%v", tab, ok)
	}

	// Clicking sidebar consumer groups opens the all-groups list.
	if err := tt.Click("打开全部消费组 · " + p.Name); err != nil {
		t.Fatalf("click sidebar groups: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	tab, ok = st.TabByID(st.ActiveTabID.Peek())
	if !ok || tab.Kind != state.TabGroupsList || tab.ProfileID != p.ID {
		t.Fatalf("Groups list tab = %+v ok=%v", tab, ok)
	}
	if !tt.HasText("全部消费组") || !tt.HasText("order-group") || !tt.HasText("共 2 个消费组") {
		t.Fatalf("all-groups list missing content: texts=%q", tt.Texts())
	}
	// Clicking a group list row jumps to the consumer-group detail tab and
	// selects the exact group.
	if err := tt.Click("打开消费组 order-group"); err != nil {
		t.Fatalf("open group from list: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	tab, ok = st.TabByID(st.ActiveTabID.Peek())
	if !ok || tab.Kind != state.TabGroups || tab.ProfileID != p.ID {
		t.Fatalf("Groups detail tab after list jump = %+v ok=%v", tab, ok)
	}
	if got := gd.SelectedGroup.Peek(); got != "order-group" {
		t.Fatalf("selected group after list jump = %q, want order-group", got)
	}

	// Hovering a top tab shows the owning connection / cluster information,
	// including disambiguation, address, client.id, status and profile ID.
	st.SelectTab(nil, "topic:"+p.ID+":payments")
	tt.Frame()
	_ = tt.Hover("标签 Topic · payments")
	tt.Advance(750 * time.Millisecond)
	all := strings.Join(tt.Texts(), "\n")
	for _, want := range []string{
		"所属连接：同名集群 · 10.0.0.1:9092",
		"10.0.0.1:9092",
		"client.id: cid-alpha",
		"连接状态：已连接",
		"连接 ID：" + p.ID,
	} {
		if !strings.Contains(all, want) {
			t.Errorf("top tab tooltip missing %q; texts=%q", want, tt.Texts())
		}
	}
	if strings.Contains(all, "cid-bravo") {
		t.Errorf("tab tooltip leaked the other cluster's client.id: %q", all)
	}
	checkClean(t, tt)
}

// TestResourceListLoadingState verifies the all-Topics and all-groups lists
// show a loading hint instead of a blank pane while their first fetch runs.
func TestResourceListLoadingState(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.TopicsProfile.Set(p.ID)
	rt := st.Runtime(p.ID)
	rt.TopicsLoading.Set(true)
	rt.Groups.Loading.Set(true)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("打开全部 Topics · " + p.Name); err != nil {
		t.Fatalf("open Topics list: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("全部 Topics") || !tt.HasText("加载中…") {
		t.Fatalf("Topics list loading state missing: texts=%q", tt.Texts())
	}
	if err := tt.Click("打开全部消费组 · " + p.Name); err != nil {
		t.Fatalf("open groups list: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("全部消费组") || !tt.HasText("加载中…") {
		t.Fatalf("groups list loading state missing: texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}
