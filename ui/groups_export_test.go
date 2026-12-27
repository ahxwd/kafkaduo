// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

func TestGroupsListSelectionAndXLSXExport(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	rt := st.Runtime(p.ID)
	rt.Groups.Loaded.Set(true)
	rt.Groups.GroupsProfile.Set(p.ID)
	rt.Groups.Groups.Set([]kafka.GroupSummary{
		{Group: "order-group", State: "Stable", Members: 2, Topics: 2, TotalLag: 42, ProtocolType: "consumer", Protocol: "range", CoordinatorID: 1, CoordinatorHost: "broker-1:9092"},
		{Group: "payments-group", State: "Empty", Members: 0, Topics: 1, TotalLag: 0, ProtocolType: "consumer"},
	})
	tab := state.WorkspaceTab{ID: "groups-list:" + p.ID, Kind: state.TabGroupsList, Title: "消费组列表", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)

	dir := t.TempDir()
	selectedPath := filepath.Join(dir, "groups-selected.xlsx")
	allPath := filepath.Join(dir, "groups-all.xlsx")
	setTestSaveDialog(t, selectedPath, allPath)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("共 2 个消费组") || !tt.HasText("已选 0 个") {
		t.Fatalf("groups list counts missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("选择消费组 order-group"); err != nil {
		t.Fatalf("check order-group: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !rt.SelectedGroups.PeekHas("order-group") {
		t.Fatalf("order-group not checked: %v", rt.SelectedGroups.PeekKeys())
	}
	if got, ok := st.TabByID(st.ActiveTabID.Peek()); !ok || got.Kind != state.TabGroupsList {
		t.Fatalf("checkbox click navigated away: %+v ok=%v", got, ok)
	}
	if !tt.HasText("已选 1 个") || !tt.Checked("选择消费组 order-group") {
		t.Fatalf("selection UI not updated; texts=%q", tt.Texts())
	}
	if err := tt.Click("导出"); err != nil {
		t.Fatalf("open export menu: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("导出已选中数据到XLSX") || !tt.HasText("导出全部数据到XLSX") {
		t.Fatalf("export menu entries missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("导出已选中数据到XLSX"); err != nil {
		t.Fatalf("click selected export: %v", err)
	}
	selectedSheet := waitXLSXSheetHeader(t, tt, selectedPath, "消费组 ID")
	for _, want := range []string{
		"消费组 ID", "状态", "成员数", "Topic 数", "总积压 (Lag)",
		"协议类型", "协议", "组类型", "Coordinator", "错误信息",
		"order-group", "Stable", "broker-1:9092 (#1)",
	} {
		if !strings.Contains(selectedSheet, want) {
			t.Errorf("selected group XLSX missing %q: %s", want, selectedSheet)
		}
	}
	if strings.Contains(selectedSheet, "payments-group") {
		t.Errorf("selected group XLSX contains unchecked group: %s", selectedSheet)
	}
	if err := tt.Click("导出"); err != nil {
		t.Fatalf("reopen export menu: %v", err)
	}
	tt.Frame()
	if err := tt.Click("导出全部数据到XLSX"); err != nil {
		t.Fatalf("click all export: %v", err)
	}
	allSheet := waitXLSXSheetHeader(t, tt, allPath, "消费组 ID")
	for _, want := range []string{"order-group", "payments-group"} {
		if !strings.Contains(allSheet, want) {
			t.Errorf("all group XLSX missing %q: %s", want, allSheet)
		}
	}
	other := st.Runtime("groups-xlsx-other")
	if other.SelectedGroups.PeekLen() != 0 {
		t.Errorf("other profile inherited group selection: %v", other.SelectedGroups.PeekKeys())
	}
	checkClean(t, tt)
}
