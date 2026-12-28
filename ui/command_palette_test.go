// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

func commandPaletteState(t *testing.T) (*state.AppState, kafka.ClusterProfile) {
	t.Helper()
	p := sampleProfile()
	p.Name = "Order Platform"
	p.BootstrapServers = "127.0.0.1:19092"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.TopicsProfile.Set(p.ID)
	st.Topics.Set([]kafka.TopicSummary{
		{Name: "orders", PartitionCount: 2},
		{Name: "payments", PartitionCount: 1},
	})
	rt := st.Runtime(p.ID)
	rt.TopicsLoaded.Set(true)
	rt.Topics.Set(st.Topics.Peek())
	rt.Groups.Loaded.Set(true)
	rt.Groups.GroupsProfile.Set(p.ID)
	rt.Groups.Groups.Set([]kafka.GroupSummary{{Group: "order-workers", State: "Stable", Members: 1}})
	tab := state.WorkspaceTab{ID: "brokers:" + p.ID, Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	return st, p
}

func TestCommandPaletteOpensNavigatesAndRunsActions(t *testing.T) {
	st, p := commandPaletteState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	// Platform primary modifier + K opens the palette.
	tt.Key(ui.Cmd, ui.KeyK)
	tt.Frame()
	if !tt.HasText("命令面板") || !tt.HasText("命令面板搜索") {
		t.Fatalf("command palette did not open; texts=%q", tt.Texts())
	}

	// Search a topic and run it with Enter.
	tt.Type("payments")
	tt.Frame()
	if !tt.HasText("执行 payments") {
		t.Fatalf("palette missing matching topic; texts=%q", tt.Texts())
	}
	tt.Key(0, ui.KeyEnter)
	tt.Frame()
	if got := st.ActiveTabID.Peek(); got != "topic:"+p.ID+":payments" {
		t.Fatalf("active tab after palette topic = %q, want topic payments", got)
	}
	if tt.HasText("命令面板搜索") {
		t.Fatal("palette should close after running an item")
	}

	// Reopen and navigate by text click to a group, then to a global action.
	tt.Key(ui.Cmd, ui.KeyK)
	tt.Frame()
	tt.Type("order-workers")
	tt.Frame()
	if err := tt.Click("执行 order-workers"); err != nil {
		t.Fatalf("click group result: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	tab, ok := st.TabByID(st.ActiveTabID.Peek())
	if !ok || tab.Kind != state.TabGroups || tab.ProfileID != p.ID {
		t.Fatalf("active tab after palette group = %+v ok=%v", tab, ok)
	}

	tt.Key(ui.Cmd, ui.KeyK)
	tt.Frame()
	tt.Type("设置")
	tt.Frame()
	if err := tt.Click("执行 打开设置"); err != nil {
		t.Fatalf("click settings action: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.SettingsOpen.Peek() {
		t.Fatal("settings action did not open settings")
	}
	if tt.HasText("命令面板搜索") {
		t.Fatal("palette should close after opening settings")
	}
	checkClean(t, tt)
}

func TestCommandPaletteEscapeAndNoResult(t *testing.T) {
	st, _ := commandPaletteState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	tt.Key(ui.Cmd, ui.KeyK)
	tt.Frame()
	tt.Type("no-such-command-xyz")
	tt.Frame()
	if !tt.HasText("没有匹配的结果") {
		t.Fatalf("empty palette state missing; texts=%q", tt.Texts())
	}
	tt.Key(0, ui.KeyEscape)
	tt.Frame()
	if tt.HasText("命令面板搜索") {
		t.Fatal("Escape did not close command palette")
	}
	checkClean(t, tt)
}
