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

func healthActionState(t *testing.T) (*state.AppState, kafka.ClusterProfile, state.WorkspaceTab) {
	t.Helper()
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Brokers.Set([]kafka.BrokerInfo{
		{ID: 1, Host: "10.0.0.1", Port: 9092, IsController: true, Source: "bootstrap"},
		{ID: 2, Host: "10.0.0.2", Port: 9092, Source: "bootstrap"},
	})
	topics := []kafka.TopicSummary{
		{Name: "orders", PartitionCount: 2},
		{Name: "payments", PartitionCount: 1},
		{Name: "skewed", PartitionCount: 4},
		{Name: "healthy", PartitionCount: 1},
	}
	st.Topics.Set(topics)
	st.TopicsProfile.Set(p.ID)
	rt := st.Runtime(p.ID)
	rt.Topics.Set(topics)
	rt.TopicsLoaded.Set(true)
	rt.LogDirs.Loaded.Set(true)
	st.Health.Set(v019AnomalyHealth())
	tab := state.WorkspaceTab{ID: "brokers:" + p.ID, Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID}
	// Keep a LogDirs singleton tab available without triggering a network
	// collection when the health tile focuses it.
	logTab := state.WorkspaceTab{ID: "logdirs:" + p.ID, Kind: state.TabLogDirs, Title: "日志目录分析", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab, logTab})
	st.ActiveTabID.Set(tab.ID)
	return st, p, tab
}

func TestClusterHealthTilesNavigateAndFilterTopics(t *testing.T) {
	st, p, overviewTab := healthActionState(t)
	tt := ui.NewTester(func() { Root(st) }, 1440, 1000)
	t.Cleanup(tt.Close)
	tt.Frame()
	filter := st.TopicHealthFilterFor(p.ID)

	// Under-replicated tile -> filtered all-Topics list.
	if err := tt.Click("查看 副本不足"); err != nil {
		t.Fatalf("click under-replicated health tile: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := st.ActiveTabID.Peek(); got != "topics-list:"+p.ID {
		t.Fatalf("active tab after under-replicated tile = %q, want topics list", got)
	}
	if got := filter.Peek(); got != kafka.TopicAnomalyUnderReplicated {
		t.Fatalf("health filter = %q, want under_replicated", got)
	}
	if !tt.HasText("共 2 个 Topic") || tt.HasText("skewed") || tt.HasText("healthy") {
		t.Fatalf("filtered Topics list wrong; texts=%q", tt.Texts())
	}
	if err := tt.Click("清除异常筛选"); err != nil {
		t.Fatalf("clear health filter chip: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if filter.Peek() != "" || !tt.HasText("共 4 个 Topic") {
		t.Fatalf("filter not cleared: filter=%q texts=%q", filter.Peek(), tt.Texts())
	}

	// Offline tile -> offline filter and only the offline topic.
	st.SelectTab(nil, overviewTab.ID)
	tt.Frame()
	if err := tt.Click("查看 离线分区"); err != nil {
		t.Fatalf("click offline partitions tile: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if filter.Peek() != kafka.TopicAnomalyOffline {
		t.Fatalf("health filter = %q, want offline", filter.Peek())
	}
	if !tt.HasText("共 1 个 Topic") || !tt.HasText("orders") || tt.HasText("payments") {
		t.Fatalf("offline filtered Topics list wrong; texts=%q", tt.Texts())
	}

	// Topics tile clears a stale health filter and opens all Topics.
	st.SelectTab(nil, overviewTab.ID)
	tt.Frame()
	if err := tt.Click("查看 Topics"); err != nil {
		t.Fatalf("click Topics tile: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if filter.Peek() != "" || !tt.HasText("共 4 个 Topic") {
		t.Fatalf("Topics tile did not clear filter: filter=%q texts=%q", filter.Peek(), tt.Texts())
	}

	// Disk usage tile focuses the LogDirs tab.
	st.SelectTab(nil, overviewTab.ID)
	tt.Frame()
	if err := tt.Click("查看 磁盘使用率"); err != nil {
		t.Fatalf("click disk usage tile: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	tab, ok := st.TabByID(st.ActiveTabID.Peek())
	if !ok || tab.Kind != state.TabLogDirs || tab.ProfileID != p.ID {
		t.Fatalf("disk usage tile active tab = %+v ok=%v", tab, ok)
	}

	// Brokers tile scrolls to the overview Brokers card without changing tabs.
	st.SelectTab(nil, overviewTab.ID)
	tt.Frame()
	before, ok := tt.Find("Bootstrap")
	if !ok {
		t.Fatalf("Brokers table marker missing before scroll; texts=%q", tt.Texts())
	}
	if err := tt.Click("查看 Brokers"); err != nil {
		t.Fatalf("click Brokers tile: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	after, ok := tt.Find("Bootstrap")
	if !ok {
		t.Fatalf("Brokers table marker missing after scroll; texts=%q", tt.Texts())
	}
	if after.Y >= before.Y-20 {
		t.Fatalf("Brokers tile did not scroll to the Brokers card: marker Y %.1f -> %.1f", before.Y, after.Y)
	}
	if got, ok := st.TabByID(st.ActiveTabID.Peek()); !ok || got.ID != overviewTab.ID {
		t.Fatalf("Brokers tile changed active tab to %+v ok=%v", got, ok)
	}
	checkClean(t, tt)
}

// TestTopicsListHealthFilterFailsClosedWithoutSnapshot verifies an active
// health filter never leaks unfiltered Topics when the health snapshot is
// missing, and the clearable filter chip still restores the full list.
func TestTopicsListHealthFilterFailsClosedWithoutSnapshot(t *testing.T) {
	st, p, _ := healthActionState(t)
	filter := st.TopicHealthFilterFor(p.ID)
	filter.Set(kafka.TopicAnomalyOffline)
	st.Health.Set(nil)
	st.OpenTopicsListFor(nil, p.ID)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("共 0 个 Topic") {
		t.Fatalf("filter without health snapshot should fail closed; texts=%q", tt.Texts())
	}
	if tt.HasText("healthy") || tt.HasText("payments") {
		t.Fatalf("unfiltered Topics leaked under active health filter; texts=%q", tt.Texts())
	}
	if err := tt.Click("清除异常筛选"); err != nil {
		t.Fatalf("clear health filter chip: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if filter.Peek() != "" || !tt.HasText("共 4 个 Topic") {
		t.Fatalf("clear did not restore all Topics: filter=%q texts=%q", filter.Peek(), tt.Texts())
	}
	checkClean(t, tt)
}

// TestOverviewStaleHealthFilterCanBeCleared verifies the Topics card exposes a
// clear action when a stale health filter survives without health data instead
// of showing an empty table with no way out.
func TestOverviewStaleHealthFilterCanBeCleared(t *testing.T) {
	st, p, overviewTab := healthActionState(t)
	filter := st.TopicHealthFilterFor(p.ID)
	filter.Set(kafka.TopicAnomalyOffline)
	st.Health.Set(nil)
	tt := ui.NewTester(func() { BrokersView(st, overviewTab) }, 1440, 1000)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("暂无健康数据") {
		t.Fatalf("stale health filter hint missing; texts=%q", tt.Texts())
	}
	if tt.HasText("healthy") {
		t.Fatalf("Topics card leaked unfiltered Topics under stale filter; texts=%q", tt.Texts())
	}
	if err := tt.Click("清除 Topics 异常筛选"); err != nil {
		t.Fatalf("clear stale Topics filter: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if filter.Peek() != "" || !tt.HasText("healthy") {
		t.Fatalf("stale filter clear failed: filter=%q texts=%q", filter.Peek(), tt.Texts())
	}
	checkClean(t, tt)
}

func TestSidebarLogDirsEntryLocateAndClusterTools(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	rt := st.Runtime(p.ID)
	rt.LogDirs.Loaded.Set(true)
	rt.LogDirs.Snapshot.Set(&kafka.LogDirSnapshot{
		Dirs:    []kafka.DiskDir{{Broker: 1, Dir: "/var/log/kafka", LogBytes: 2048}},
		Brokers: []int32{1},
		Disk:    kafka.DiskSummary{LogBytes: 2048},
	})
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("日志目录分析") {
		// Ensure the active connection tree is expanded in this fixture.
		if err := tt.Click("展开或收起 " + p.Name); err != nil {
			t.Fatalf("expand sidebar connection: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
	}
	if err := tt.Click("日志目录分析 · " + p.Name); err != nil {
		t.Fatalf("click sidebar LogDirs entry: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	tab, ok := st.TabByID(st.ActiveTabID.Peek())
	if !ok || tab.Kind != state.TabLogDirs || tab.ProfileID != p.ID {
		t.Fatalf("sidebar LogDirs entry opened %+v ok=%v", tab, ok)
	}

	// Selecting the tab sends the sidebar locate request to the new entry.
	locateSidebarForTab(st, tab)
	if req := shellFor(st).locate.Peek(); req.Kind != sidebarLocateLogDirs || req.ProfileID != p.ID || req.Seq == 0 {
		t.Fatalf("LogDirs locate request = %+v, want sidebarLogDirs for %s", req, p.ID)
	}

	// Connection right-click menu has one Cluster tools submenu with LogDirs.
	if err := tt.RightClick("展开或收起 " + p.Name); err != nil {
		t.Fatalf("right-click connection: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !hasMenuItem(testMenu(tt), "集群工具") {
		t.Fatalf("connection menu missing 集群工具: %q", testMenu(tt))
	}
	if err := chooseTestMenu(t, tt, "集群工具", "日志目录分析"); err != nil {
		t.Fatalf("choose LogDirs from cluster tools: %v (menu=%q)", err, testMenu(tt))
	}
	tt.Frame()
	if got, ok := st.TabByID(st.ActiveTabID.Peek()); !ok || got.Kind != state.TabLogDirs {
		t.Fatalf("cluster tools LogDirs opened %+v ok=%v", got, ok)
	}

	// The scrollbar shortcut menu exposes the same LogDirs entry and locates
	// the sidebar row just like the Cluster Overview shortcut.
	prevLocateSeq := shellFor(st).locate.Peek().Seq
	tt.RightClickAt(sidebarScrollbarPoint(tt, 260))
	tt.Frame()
	if err := chooseTestMenu(t, tt, "当前连接", "日志目录分析"); err != nil {
		t.Fatalf("choose LogDirs from scrollbar current-connection menu: %v (menu=%q)", err, testMenu(tt))
	}
	tt.Frame()
	if got, ok := st.TabByID(st.ActiveTabID.Peek()); !ok || got.Kind != state.TabLogDirs || got.ProfileID != p.ID {
		t.Fatalf("scrollbar LogDirs shortcut opened %+v ok=%v", got, ok)
	}
	if req := shellFor(st).locate.Peek(); req.Kind != sidebarLocateLogDirs || req.ProfileID != p.ID || req.Seq <= prevLocateSeq {
		t.Fatalf("scrollbar LogDirs locate request = %+v, want sidebarLogDirs after seq %d", req, prevLocateSeq)
	}
	checkClean(t, tt)
}
