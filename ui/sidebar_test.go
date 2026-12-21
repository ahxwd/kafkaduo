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
)

// TestSidebarCollapseSearchAndBulkExpand covers the sidebar tools for many
// connections: free-text connection search, bulk expand/collapse and the
// persisted whole-sidebar collapse with an expand button in the workspace.
func TestSidebarCollapseSearchAndBulkExpand(t *testing.T) {
	a := kafka.NewProfile()
	a.ID = "conn-a"
	a.Name = "生产集群A"
	a.BootstrapServers = "10.0.0.1:9092"
	b := kafka.NewProfile()
	b.ID = "conn-b"
	b.Name = "测试集群B"
	b.BootstrapServers = "10.0.1.1:9092"
	c := kafka.NewProfile()
	c.ID = "conn-c"
	c.Name = "预发集群C"
	c.BootstrapServers = "10.0.2.1:9092"
	st := newTestState(t, a, b, c)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()

	if !tt.HasText("3 个连接 · 0 个在线") {
		t.Fatalf("connection summary missing; texts=%q", tt.Texts())
	}

	// Search narrows the connection list.
	if err := tt.Click("搜索连接"); err != nil {
		t.Fatalf("focus search: %v", err)
	}
	tt.Type("预发")
	tt.Frame()
	if !tt.HasText("预发集群C") || !tt.HasText("匹配 1 / 3 个连接") {
		t.Fatalf("search did not filter connections; texts=%q", tt.Texts())
	}
	if tt.HasText("生产集群A") || tt.HasText("测试集群B") {
		t.Errorf("non-matching connections still shown; texts=%q", tt.Texts())
	}

	// A query without matches shows the empty hint.
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("不存在")
	tt.Frame()
	if !tt.HasText("没有匹配的连接，试试其它关键词或清空搜索框。") {
		t.Errorf("missing no-match hint; texts=%q", tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyBackspace)
	tt.Frame()
	if !tt.HasText("生产集群A") || !tt.HasText("测试集群B") || !tt.HasText("预发集群C") {
		t.Fatalf("clearing search did not restore connections; texts=%q", tt.Texts())
	}

	// Bulk expand / collapse of every connection tree.
	if err := tt.Click("全部展开"); err != nil {
		t.Fatalf("expand all: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("全部收起") {
		t.Errorf("bulk toggle did not switch to collapse; texts=%q", tt.Texts())
	}
	if tt.HasText("连接后加载 Topics 与消费组") {
		t.Errorf("placeholder text should be removed from the sidebar; texts=%q", tt.Texts())
	}
	// A connected profile renders its tree children (overview / ACL / topics / groups).
	markConnected(st, a.ID)
	tt.Frame()
	if !tt.HasText("集群概览") || !tt.HasText("ACL 权限") {
		t.Errorf("expanded connection children missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("全部收起"); err != nil {
		t.Fatalf("collapse all: %v", err)
	}
	tt.Frame()
	if tt.HasText("集群概览") || tt.HasText("ACL 权限") {
		t.Errorf("expanded children still visible after collapse all; texts=%q", tt.Texts())
	}

	// Collapsing the whole sidebar hides it and persists the preference; the
	// workspace top bar offers the expand button.
	if err := tt.Click("收起侧边栏"); err != nil {
		t.Fatalf("collapse sidebar: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.Prefs.Peek().SidebarCollapsed {
		t.Error("sidebar collapsed state not saved to preferences")
	}
	if err := tt.Click("展开侧边栏"); err != nil {
		t.Fatalf("expand sidebar: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if st.Prefs.Peek().SidebarCollapsed {
		t.Error("sidebar collapsed state not cleared on expand")
	}
	if !tt.HasText("新建连接") {
		t.Errorf("sidebar did not come back; texts=%q", tt.Texts())
	}
}
