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

func TestSettingsCategoriesAndSnapshotKeep(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, cat := range []string{"通用", "消息浏览", "消费者与 Topics", "可视化", "日志", "关于"} {
		if !tt.HasText(cat) {
			t.Errorf("settings category %q missing; texts=%q", cat, tt.Texts())
		}
	}
	// Consumer settings host the lag threshold, heartbeat window and the
	// persisted snapshot retention.
	if err := tt.Click("消费者与 Topics"); err != nil {
		t.Fatalf("open consumer category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "Lag 快照保留份数")
	for _, want := range []string{"消费者与消费组", "Lag 高亮阈值", "Lag 心跳窗口", "Lag 快照保留份数", "每个消费组保留 5 份"} {
		if !tt.HasText(want) {
			t.Errorf("consumer settings missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("Lag 快照保留份数"); err != nil {
		t.Fatalf("open snapshot keep select: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("每个消费组保留 10 份") {
		t.Fatalf("snapshot keep options missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("每个消费组保留 10 份"); err != nil {
		t.Fatalf("choose snapshot keep 10: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := st.Prefs.Peek().LagSnapshotKeep; got != 10 {
		t.Fatalf("LagSnapshotKeep = %d, want 10", got)
	}
	if got := st.Prefs.Peek().EffectiveLagSnapshotKeep(); got != 10 {
		t.Errorf("EffectiveLagSnapshotKeep = %d, want 10", got)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Preferences.LagSnapshotKeep != 10 {
		t.Errorf("persisted LagSnapshotKeep = %d, want 10", loaded.Preferences.LagSnapshotKeep)
	}
	checkClean(t, tt)
}

func TestSidebarFoldersAndIndependentGroups(t *testing.T) {
	p := sampleProfile()
	p.KSQLDBURL = "http://127.0.0.1:8088"
	other := kafka.NewProfile()
	other.ID = "conn-other"
	other.Name = "预发集群"
	other.BootstrapServers = "10.0.0.2:9092"

	st := newTestState(t, p, other)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 3}})
	st.TopicsProfile.Set(p.ID)

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	tt.Frame()

	// Cluster overview, ksqlDB and ACL are independent collapsible groups.
	for _, want := range []string{"收起或展开集群", "集群", "集群概览", "收起或展开 ksqlDB", "ksqlDB", "对象浏览", "收起或展开 ACL", "ACL", "ACL 权限"} {
		if !tt.HasText(want) {
			t.Errorf("sidebar independent group missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Topic partition counts are kept in the tooltip only (no row noise).
	if tt.HasText("3 分区") {
		t.Errorf("topic row should not render the partition count inline; texts=%q", tt.Texts())
	}

	// Create a folder inline at the bottom of the sidebar (no modal dialog).
	if err := tt.Click("侧栏底部新建文件夹"); err != nil {
		t.Fatalf("open inline folder editor: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("最多支持 3 层嵌套，用 / 分隔") {
		t.Fatalf("inline folder hint missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("文件夹名称"); err != nil {
		t.Fatalf("focus folder name: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("生产环境")
	tt.Frame()
	if err := tt.Click("保存"); err != nil {
		t.Fatalf("save folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := st.FolderList(); len(got) != 1 || got[0] != "生产环境" {
		t.Fatalf("folders = %v, want [生产环境]", got)
	}
	if !tt.HasText("生产环境") || !tt.HasText("展开或收起文件夹 生产环境") {
		t.Errorf("folder row missing in sidebar; texts=%q", tt.Texts())
	}

	// Assign the connection to the folder: the folder header is rendered
	// before its connection and the row is indented under it.
	st.MoveProfileToFolder(nil, p.ID, "生产环境")
	tt.Frame()
	texts := tt.Texts()
	folderIdx, profileIdx := -1, -1
	for i, txt := range texts {
		if txt == "生产环境" && folderIdx < 0 {
			folderIdx = i
		}
		if txt == "本地测试" && profileIdx < 0 {
			profileIdx = i
		}
	}
	if folderIdx < 0 || profileIdx < 0 || folderIdx > profileIdx {
		t.Errorf("folder should render before its connection (folder=%d profile=%d); texts=%q", folderIdx, profileIdx, texts)
	}
	if !tt.HasText("展开或收起 本地测试") {
		t.Errorf("connection row missing inside folder; texts=%q", tt.Texts())
	}

	// Collapsing the folder hides its connections.
	if err := tt.Click("展开或收起文件夹 生产环境"); err != nil {
		t.Fatalf("collapse folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("展开或收起 本地测试") {
		t.Errorf("connection row still visible inside collapsed folder; texts=%q", tt.Texts())
	}
	if err := tt.Click("展开或收起文件夹 生产环境"); err != nil {
		t.Fatalf("expand folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("展开或收起 本地测试") {
		t.Errorf("connection row missing after expanding folder; texts=%q", tt.Texts())
	}

	// Renaming the folder keeps the connection inside it.
	if err := st.RenameFolder(nil, "生产环境", "Prod"); err != nil {
		t.Fatalf("rename folder: %v", err)
	}
	tt.Frame()
	if !tt.HasText("Prod") || tt.HasText("生产环境") {
		t.Errorf("renamed folder not reflected; texts=%q", tt.Texts())
	}
	if !tt.HasText("展开或收起 本地测试") {
		t.Errorf("connection lost after folder rename; texts=%q", tt.Texts())
	}

	// Deleting the folder moves the connection back to the top level.
	st.DeleteFolder(nil, "Prod")
	tt.Frame()
	if tt.HasText("Prod") {
		t.Errorf("deleted folder still shown; texts=%q", tt.Texts())
	}
	if !tt.HasText("展开或收起 本地测试") || !tt.HasText("展开或收起 预发集群") {
		t.Errorf("connections missing after folder delete; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestSnapshotDialogRateEstimateUI(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	prefs := st.Prefs.Peek()
	prefs.LagSnapshotKeep = 5
	st.UpdatePrefs(nil, prefs)
	gd := st.Groups()
	gd.SelectedGroup.Set("orders-group")
	detail := &kafka.GroupDetail{
		Group: "orders-group", State: "Stable",
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 1300, LogStart: 0, LogEnd: 1600, Lag: 300},
		},
		TotalLag: 300, TotalCurrent: 1300, TotalEnd: 1600,
	}
	gd.Detail.Set(detail)
	// Persist two snapshots ten seconds apart directly into the state's
	// history so the dialog can derive rates and an ETA.
	snap1 := &kafka.GroupLagSnapshot{
		Group: "orders-group", SavedAt: 1_700_000_000_000, TotalLag: 600,
		TotalCurrent: 400, TotalEnd: 1000,
		Partitions: []kafka.GroupPartitionLag{{Topic: "orders", Partition: 0, Current: 400, LogEnd: 1000, Lag: 600}},
	}
	snap2 := &kafka.GroupLagSnapshot{
		Group: "orders-group", SavedAt: 1_700_000_010_000, TotalLag: 300,
		TotalCurrent: 1300, TotalEnd: 1600,
		Partitions: []kafka.GroupPartitionLag{{Topic: "orders", Partition: 0, Current: 1300, LogEnd: 1600, Lag: 300}},
	}
	gd.LagHistory.Set(map[string][]*kafka.GroupLagSnapshot{"orders-group": {snap1, snap2}})
	gd.LagSnapshots.Set(map[string]*kafka.GroupLagSnapshot{"orders-group": snap2})
	gd.SnapshotOpen.Set(true)

	tt := ui.NewTester(func() { snapshotDialog(st, gd) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	for _, want := range []string{
		"写入 / 消费速率与追平估算", "快照 2 / 5 份",
		"写入 60.0 条/秒 · 消费 90.0 条/秒 · 净追赶 +30.0 条/秒",
		"预计追平时间：10 秒（当前 Lag 300）",
		"快照历史（最早 → 最新）", "总 Lag 600 · 已提交 400 · Log End 1000",
	} {
		if !tt.HasText(want) {
			t.Errorf("snapshot rate UI missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}

func TestFormatDurationSeconds(t *testing.T) {
	cases := map[int64]string{
		-1:    "—",
		0:     "0 秒",
		45:    "45 秒",
		60:    "1 分钟",
		95:    "1 分 35 秒",
		3600:  "1 小时",
		3660:  "1 小时 1 分钟",
		86400: "1 天",
		90000: "1 天 1 小时",
	}
	for in, want := range cases {
		if got := formatDurationSeconds(in); got != want {
			t.Errorf("formatDurationSeconds(%d) = %q, want %q", in, got, want)
		}
	}
}
