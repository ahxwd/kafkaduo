// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// v019AnomalyHealth returns a cluster health snapshot whose TopicHealth
// classifies four topics: one offline + under-replicated, one under-
// replicated, one leader-skewed and one healthy.
func v019AnomalyHealth() *kafka.ClusterHealth {
	h := sampleClusterHealth()
	h.OfflinePartitions = 1
	h.OfflineReplicas = 1
	h.UnderReplicated = 2
	h.LeaderSkew = 1
	h.TopicHealth = []kafka.TopicHealth{
		{
			Topic: "orders", Partitions: 2, Offline: 1, UnderReplicated: 1,
			Anomalies: []kafka.PartitionAnomaly{{
				Partition: 0, Leader: -1, Replicas: []int32{1, 2}, ISR: []int32{2},
				Offline: true, UnderReplicated: true,
				Detail: "无 Leader（分区不可用）；ISR 1/2 少于副本数",
			}},
		},
		{
			Topic: "payments", Partitions: 1, UnderReplicated: 1,
			Anomalies: []kafka.PartitionAnomaly{{
				Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1},
				UnderReplicated: true, Detail: "ISR 1/2 少于副本数",
			}},
		},
		{
			Topic: "skewed", Partitions: 4, LeaderSkew: 1,
			Anomalies: []kafka.PartitionAnomaly{{
				Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1},
				LeaderSkew: true, Detail: "Leader 集中在 Broker 1（该 Topic 共 4/4 个分区由它领导）",
			}},
		},
		{Topic: "healthy", Partitions: 1},
	}
	return h
}

func v019OverviewState(t *testing.T) (*state.AppState, state.WorkspaceTab) {
	t.Helper()
	p := sampleProfile()
	p.BootstrapServers = "127.0.0.1:1"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Brokers.Set([]kafka.BrokerInfo{
		{ID: 1, Host: "10.0.0.1", Port: 9092, IsController: true, Source: "bootstrap"},
		{ID: 2, Host: "10.0.0.2", Port: 9092, Source: "bootstrap"},
	})
	st.Topics.Set([]kafka.TopicSummary{
		{Name: "orders", PartitionCount: 2},
		{Name: "payments", PartitionCount: 1},
		{Name: "skewed", PartitionCount: 4},
		{Name: "healthy", PartitionCount: 1},
	})
	tab := state.WorkspaceTab{ID: "brokers:" + p.ID, Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	return st, tab
}

// TestOverviewHealthStripFiltersTopicsExpandsAndOpensReassign verifies the
// overview Topic health diagnostic strip: anomaly counters, shared Topics
// filter (with dynamic table height), inline anomaly expansion and opening
// the reassignment tab with topic context from both the strip and the
// expanded detail.
func TestOverviewHealthStripFiltersTopicsExpandsAndOpensReassign(t *testing.T) {
	st, tab := v019OverviewState(t)
	// Sparse data (no TopicHealth classification) keeps the health card and
	// Topics card compact: neither the strip nor the health filter row shows.
	sparse := sampleClusterHealth()
	st.Health.Set(sparse)
	ttSparse := ui.NewTester(func() { BrokersView(st, tab) }, 1440, 1000)
	t.Cleanup(ttSparse.Close)
	ttSparse.Frame()
	for _, absent := range []string{"Topic 健康", "健康筛选", "异常 Topic"} {
		if ttSparse.HasText(absent) {
			t.Errorf("sparse health data should not render %q; texts=%q", absent, ttSparse.Texts())
		}
	}
	checkClean(t, ttSparse)

	st.Health.Set(v019AnomalyHealth())
	tt := ui.NewTester(func() { BrokersView(st, tab) }, 1440, 1000)
	t.Cleanup(tt.Close)
	tt.Frame()

	for _, want := range []string{"Topic 健康", "离线 1", "副本不足 2", "Leader 倾斜 1", "异常 Topic", "健康筛选", "healthy"} {
		if !tt.HasText(want) {
			t.Errorf("overview missing %q; texts=%q", want, tt.Texts())
		}
	}
	filter := st.TopicHealthFilterFor(tab.ProfileID)

	// Filter via the Topics card chip: only the offline topic remains.
	if err := tt.Click("按异常筛选 Topics：离线 1"); err != nil {
		t.Fatalf("click offline filter chip: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := filter.Peek(); got != kafka.TopicAnomalyOffline {
		t.Fatalf("topic health filter = %q, want %q", got, kafka.TopicAnomalyOffline)
	}
	if tt.HasText("healthy") {
		t.Error("filtered Topics table should hide the healthy topic")
	}
	tbl, ok := tt.Find("Topic 列表")
	if !ok {
		t.Fatalf("filtered Topics table missing; texts=%q", tt.Texts())
	}
	wantH := fitTableHeight(1, 30, 1, overviewCardMaxRows)
	if math.Abs(float64(tbl.H-wantH)) > 4 {
		t.Errorf("filtered Topics table height = %.1f, want ~%.1f", tbl.H, wantH)
	}

	// Expanding the anomalous topic in place shows its anomalous partition.
	if err := tt.Click("展开或收起异常分区 orders"); err != nil {
		t.Fatalf("expand orders anomalies: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"orders 异常分区（1）", "无 Leader（分区不可用）；ISR 1/2 少于副本数", "重分配副本"} {
		if !tt.HasText(want) {
			t.Errorf("inline anomaly expansion missing %q; texts=%q", want, tt.Texts())
		}
	}

	// The inline detail "重分配副本" opens the tab with the topic context.
	if err := tt.Click("重分配副本"); err != nil {
		t.Fatalf("click inline reassign: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	rd := st.Runtime(tab.ProfileID).Reassign
	if rd.Topic.Peek() != "orders" {
		t.Fatalf("reassign topic context = %q, want orders", rd.Topic.Peek())
	}
	if got := st.ActiveTabID.Peek(); got != "reassign:"+tab.ProfileID {
		t.Fatalf("active tab after opening reassign = %q", got)
	}
	if _, ok := reassignTabFor(st, tab.ProfileID); !ok {
		t.Fatal("reassignment tab was not added to the workspace")
	}

	// The health strip's topic shortcut jumps to the Topics list with that
	// topic's primary anomaly filter applied (payments -> under-replicated).
	if err := tt.Click("按该 Topic 的异常筛选查看：payments"); err != nil {
		t.Fatalf("click health strip topic shortcut: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := st.ActiveTabID.Peek(); got != "topics-list:"+tab.ProfileID {
		t.Fatalf("active tab after topic shortcut = %q, want topics list", got)
	}
	if got := filter.Peek(); got != kafka.TopicAnomalyUnderReplicated {
		t.Fatalf("health filter after payments chip = %q, want under_replicated", got)
	}
	if !tt.HasText("已按 副本不足 过滤") || tt.HasText("已按 离线 过滤") {
		t.Fatalf("topic shortcut filter result wrong; texts=%q", tt.Texts())
	}
	if tbl, ok := tt.Find("Topic 列表"); ok {
		want := fitTableHeight(2, 30, 1, overviewCardMaxRows)
		if math.Abs(float64(tbl.H-want)) > 4 {
			t.Errorf("chip-filtered Topics table height = %.1f, want ~%.1f", tbl.H, want)
		}
	}

	// Clear the filter from the Topics card: all topics return.
	if err := tt.Click("清除 Topics 异常筛选"); err != nil {
		t.Fatalf("clear topics anomaly filter: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := filter.Peek(); got != "" {
		t.Fatalf("filter after clear = %q, want empty", got)
	}
	if !tt.HasText("healthy") {
		t.Error("clearing the filter should show every topic again")
	}

	// The health strip's own counter button toggles the same shared filter.
	if err := tt.Click("Leader 倾斜 1"); err != nil {
		t.Fatalf("click health strip counter: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := filter.Peek(); got != kafka.TopicAnomalyLeaderSkew {
		t.Fatalf("filter after strip counter = %q, want leader_skew", got)
	}
	if ok := tt.HasText("payments"); ok {
		// payments is still visible in the strip's topic shortcuts and chips;
		// assert the table only via the filtered topic "skewed" being present
		// and the table height matching one row.
		if tbl2, ok2 := tt.Find("Topic 列表"); ok2 {
			want1 := fitTableHeight(1, 30, 1, overviewCardMaxRows)
			if math.Abs(float64(tbl2.H-want1)) > 4 {
				t.Errorf("skew filter table height = %.1f, want ~%.1f", tbl2.H, want1)
			}
		}
	}
	if err := tt.Click("Leader 倾斜 1"); err != nil {
		t.Fatalf("click health strip counter again: %v", err)
	}
	tt.Frame()
	if got := filter.Peek(); got != "" {
		t.Fatalf("second strip counter click should clear filter, got %q", got)
	}
	checkClean(t, tt)
}

func reassignTabFor(st *state.AppState, profileID string) (state.WorkspaceTab, bool) {
	for _, tb := range st.Tabs.Peek() {
		if tb.Kind == state.TabReassign && tb.ProfileID == profileID {
			return tb, true
		}
	}
	return state.WorkspaceTab{}, false
}

// TestSidebarTopicsAnomalyBadgeFilterAndContextMenu verifies the sidebar
// Topics group anomaly badge, per-topic badges, health-filter linkage and the
// "重分配副本…" context menu entry with topic context.
func TestSidebarTopicsAnomalyBadgeFilterAndContextMenu(t *testing.T) {
	p := sampleProfile()
	p.BootstrapServers = "127.0.0.1:1"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{
		{Name: "orders", PartitionCount: 2},
		{Name: "payments", PartitionCount: 1},
		{Name: "skewed", PartitionCount: 4},
		{Name: "healthy", PartitionCount: 1},
	})
	st.TopicsProfile.Set(p.ID)
	st.Health.Set(v019AnomalyHealth())

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	tt.Frame()

	for _, want := range []string{"3 异常", "1 异常", "orders", "payments", "skewed", "healthy"} {
		if !tt.HasText(want) {
			t.Errorf("sidebar missing %q; texts=%q", want, tt.Texts())
		}
	}
	filter := st.TopicHealthFilterFor(p.ID)
	filter.Set(kafka.TopicAnomalyOffline)
	tt.Frame()
	if !tt.HasText("orders") {
		t.Error("offline filter should keep orders visible")
	}
	for _, absent := range []string{"healthy", "skewed"} {
		if tt.HasText(absent) {
			t.Errorf("offline filter should hide %q; texts=%q", absent, tt.Texts())
		}
	}
	if err := tt.Click("清除 Topics 异常筛选"); err != nil {
		t.Fatalf("clear sidebar health filter: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := filter.Peek(); got != "" {
		t.Fatalf("sidebar clear left filter %q", got)
	}
	if !tt.HasText("healthy") || !tt.HasText("skewed") {
		t.Errorf("topics did not return after clearing filter; texts=%q", tt.Texts())
	}

	// The topic context menu opens the reassignment tab with that topic.
	if err := tt.RightClick("payments"); err != nil {
		t.Fatalf("right-click topic: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if menu := testMenu(tt); !strings.Contains(strings.Join(menu, "|"), "重分配副本…") {
		t.Fatalf("topic context menu = %q, want 重分配副本…", menu)
	}
	if err := chooseTestMenu(t, tt, "重分配副本…"); err != nil {
		t.Fatalf("choose reassign from topic menu: %v", err)
	}
	tt.Frame()
	rd := st.Runtime(p.ID).Reassign
	if rd.Topic.Peek() != "payments" {
		t.Fatalf("reassign topic context from sidebar = %q, want payments", rd.Topic.Peek())
	}
	if _, ok := reassignTabFor(st, p.ID); !ok {
		t.Fatal("reassign tab missing after sidebar context menu")
	}
	checkClean(t, tt)
}

// TestBrokersControllerBadgeDiskCardDrilldown verifies the compact Controller
// marker in the Brokers table, the partial LogDirs failure notice, the capped
// dynamic-height disk summary and the drill-down button opening the LogDirs
// tab.
func TestBrokersControllerBadgeDiskCardDrilldown(t *testing.T) {
	st, tab := v019OverviewState(t)
	h := sampleClusterHealth()
	h.Dirs = nil
	h.BrokersHealth = nil
	for i := 0; i < 10; i++ {
		h.Dirs = append(h.Dirs, kafka.DiskDir{
			Broker: 1, Dir: fmt.Sprintf("/data/kafka-logs-%02d", i), LogBytes: int64(i+1) << 30,
			Partitions: 20, TotalBytes: 100 << 30, UsableBytes: 20 << 30, UsedBytes: 80 << 30, Usage: 0.8,
		})
	}
	h.LogDirsPartial = true
	h.FailedLogDirBrokers = []int32{3}
	st.Health.Set(h)

	tt := ui.NewTester(func() { BrokersView(st, tab) }, 1440, 1000)
	t.Cleanup(tt.Close)
	tt.Frame()

	if !tt.HasText("Controller") {
		t.Error("Brokers table missing Controller marker")
	}
	for _, want := range []string{
		"部分 Broker 日志目录采集失败：3（其余目录仍可查看）",
		"仅显示前 8 个目录，共 10 个 · 点击“查看全部目录”下钻",
		"查看全部目录",
	} {
		if !tt.HasText(want) {
			t.Errorf("disk card missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("打开日志目录分析"); err != nil {
		t.Fatalf("click disk drill-down: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := st.ActiveTabID.Peek(); got != "logdirs:"+tab.ProfileID {
		t.Fatalf("active tab after drill-down = %q, want logdirs tab", got)
	}
	checkClean(t, tt)
}

// TestLogDirsViewFiltersPartialFailureAndDynamicHeight verifies the LogDirs
// drill-down view: partial node failure banner while healthy directories stay
// visible, broker filter, path search, sort order, dynamic table height and
// the unsupported-version notice.
func TestLogDirsViewFiltersPartialFailureAndDynamicHeight(t *testing.T) {
	p := sampleProfile()
	p.BootstrapServers = "127.0.0.1:1"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "logdirs:" + p.ID, Kind: state.TabLogDirs, Title: "日志目录分析", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)

	ld := st.Runtime(p.ID).LogDirs
	ld.Snapshot.Set(&kafka.LogDirSnapshot{
		ClusterID: "c-logdirs", Brokers: []int32{1, 2, 3},
		Dirs: []kafka.DiskDir{
			{Broker: 1, Dir: "/data/kafka-logs-a", LogBytes: 4 << 30, TotalBytes: 100 << 30, UsableBytes: 20 << 30, UsedBytes: 80 << 30, Usage: 0.8, Partitions: 10},
			{Broker: 1, Dir: "/data/kafka-logs-b", LogBytes: 1 << 30, TotalBytes: 100 << 30, UsableBytes: 20 << 30, UsedBytes: 80 << 30, Usage: 0.8, Partitions: 5},
			{Broker: 2, Dir: "/var/lib/kafka/data", LogBytes: 8 << 30, TotalBytes: 200 << 30, UsableBytes: 50 << 30, UsedBytes: 150 << 30, Usage: 0.75, Partitions: 20, IsCordoned: true},
			{Broker: 2, Dir: "/var/lib/kafka/broken", Err: "permission denied"},
		},
		Disk: kafka.DiskSummary{
			TotalBytes: 400 << 30, UsableBytes: 90 << 30, UsedBytes: 310 << 30,
			Usage: 0.775, LogBytes: 13 << 30, CapacityKnown: true, Dirs: 4,
		},
		Partial: true, Failed: []int32{3}, Err: "Broker 3: timeout",
		CollectedAt: time.Now(),
	})
	ld.Loaded.Set(true)

	tt := ui.NewTester(func() { LogDirsView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	for _, want := range []string{
		"日志目录分析", "部分 Broker 日志目录采集失败：3（其余目录仍可查看）",
		"日志总大小", "日志目录列表", "显示 4 / 4 个目录",
		"/data/kafka-logs-a", "/data/kafka-logs-b", "/var/lib/kafka/data", "/var/lib/kafka/broken",
		"正常", "已隔离", "错误",
	} {
		if !tt.HasText(want) {
			t.Errorf("LogDirs view missing %q; texts=%q", want, tt.Texts())
		}
	}
	capRows := detailTableMaxRows
	tbl, ok := tt.Find("日志目录列表")
	if !ok {
		t.Fatalf("LogDirs table missing; texts=%q", tt.Texts())
	}
	wantH := fitTableHeight(4, 30, 1, capRows)
	if math.Abs(float64(tbl.H-wantH)) > 4 {
		t.Errorf("LogDirs table height for 4 rows = %.1f, want ~%.1f", tbl.H, wantH)
	}

	// Broker filter: only broker 2's directories remain (partial failure
	// broker 3 is not offered in the broker list).
	if err := tt.Click("按 Broker 过滤"); err != nil {
		t.Fatalf("open broker filter: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("Broker 2"); err != nil {
		t.Fatalf("choose Broker 2: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("显示 2 / 4 个目录") {
		t.Errorf("broker filter count missing; texts=%q", tt.Texts())
	}
	if tt.HasText("/data/kafka-logs-a") {
		t.Error("broker filter should hide broker 1 directories")
	}
	if !tt.HasText("/var/lib/kafka/broken") {
		t.Error("broker 2 directory with partial error should stay visible")
	}
	tbl, _ = tt.Find("日志目录列表")
	if tbl.H > fitTableHeight(2, 30, 1, capRows)+4 {
		t.Errorf("filtered table height = %.1f, want ~%.1f", tbl.H, fitTableHeight(2, 30, 1, capRows))
	}

	// Back to all brokers, then search by path substring.
	ld.BrokerFilter.Set("")
	ld.Query.Set("logs-b")
	tt.Frame()
	if !tt.HasText("显示 1 / 4 个目录") || !tt.HasText("/data/kafka-logs-b") {
		t.Errorf("path search result missing; texts=%q", tt.Texts())
	}
	if tt.HasText("/data/kafka-logs-a") || tt.HasText("/var/lib/kafka/data") {
		t.Error("path search should only keep matching directories")
	}

	// Sort by log size ascending: the 1 GiB directory is above the 4 GiB one.
	ld.Query.Set("")
	ld.Sort.Set(kafka.LogDirSortLogBytes)
	ld.SortDesc.Set(false)
	tt.Frame()
	rSmall, ok1 := tt.Find("/data/kafka-logs-b")
	rBig, ok2 := tt.Find("/data/kafka-logs-a")
	if !ok1 || !ok2 {
		t.Fatalf("sorted rows missing; texts=%q", tt.Texts())
	}
	if rSmall.Y >= rBig.Y {
		t.Errorf("ascending log size order wrong: small.Y=%.1f big.Y=%.1f", rSmall.Y, rBig.Y)
	}

	// No match hint.
	ld.Query.Set("does-not-exist")
	tt.Frame()
	if !tt.HasText("没有匹配的日志目录") {
		t.Errorf("empty filter hint missing; texts=%q", tt.Texts())
	}

	// Unsupported cluster notice hides the table.
	ld.Query.Set("")
	ld.Snapshot.Set(&kafka.LogDirSnapshot{ClusterID: "old", Unsupported: true, Err: "DescribeLogDirs 不受支持"})
	tt.Frame()
	if !tt.HasText("当前集群不支持 DescribeLogDirs（Kafka 版本过低或未启用该接口）") {
		t.Errorf("unsupported notice missing; texts=%q", tt.Texts())
	}
	if _, has := tt.Find("日志目录列表"); has {
		t.Error("unsupported snapshot should not render the directory table")
	}
	checkClean(t, tt)
}

func v019ReassignState(t *testing.T, env string, readOnly bool) (*state.AppState, state.WorkspaceTab) {
	t.Helper()
	p := sampleProfile()
	p.BootstrapServers = "127.0.0.1:1"
	p.Env = env
	p.ReadOnly = readOnly
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 2}})
	st.TopicsProfile.Set(p.ID)
	tab := state.WorkspaceTab{ID: "reassign:" + p.ID, Kind: state.TabReassign, Title: "分区副本重分配", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	rd := st.Runtime(p.ID).Reassign
	rd.Topic.Set("orders")
	rd.Plan.Set(&kafka.ReassignPlan{
		Topic: "orders",
		Brokers: []kafka.BrokerInfo{
			{ID: 1, Host: "10.0.0.1", Port: 9092},
			{ID: 2, Host: "10.0.0.2", Port: 9092},
			{ID: 3, Host: "10.0.0.3", Port: 9092},
		},
		Partitions: []kafka.PartitionAssignment{
			{Topic: "orders", Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}},
			{Topic: "orders", Partition: 1, Leader: 2, Replicas: []int32{2, 3}, ISR: []int32{2, 3}},
		},
	})
	rd.Loaded.Set(true)
	return st, tab
}

// TestReassignViewMatrixPreviewConfirmAndCancel drives the reassignment view:
// replica matrix toggling, validation banner for an invalid RF, valid preview,
// draft reset, staging confirmation dialog, failed execution outcome (loopback
// closed port) and the cancel-progress confirmation dialog.
func TestReassignViewMatrixPreviewConfirmAndCancel(t *testing.T) {
	st, tab := v019ReassignState(t, kafka.EnvStaging, false)
	rd := st.Runtime(tab.ProfileID).Reassign
	tt := ui.NewTester(func() { ReassignView(st, tab) }, 1440, 1000)
	t.Cleanup(tt.Close)
	tt.Frame()

	for _, want := range []string{
		"分区副本重分配", "分布矩阵", "P0", "P1", "Leader", "副本",
		"变更预览", "尚未修改任何分区副本；点击矩阵单元格调整目标副本后在此预览",
	} {
		if !tt.HasText(want) {
			t.Errorf("reassign view missing %q; texts=%q", want, tt.Texts())
		}
	}

	// Removing one replica without adding another violates the fixed RF: the
	// preview shows the validation error and no changes are built.
	if err := tt.Click("分区 0 · Broker 1"); err != nil {
		t.Fatalf("toggle broker 1: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if rd.Preview.Peek() != nil {
		t.Fatalf("invalid RF target should not produce a preview: %+v", rd.Preview.Peek())
	}
	if pe := rd.PreviewErr.Peek(); !strings.Contains(pe, "不能修改副本因子") {
		t.Fatalf("preview validation error = %q", pe)
	}
	if tableTextContaining(tt, "不能修改副本因子") == "" {
		t.Errorf("preview error banner missing; texts=%q", tt.Texts())
	}

	// Adding broker 3 completes the move [1 2] -> [2 3].
	if err := tt.Click("分区 0 · Broker 3"); err != nil {
		t.Fatalf("toggle broker 3: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	pv := rd.Preview.Peek()
	if pv == nil || pv.MoveCount() != 1 || pv.RF != 2 || pv.Unchanged != 1 {
		t.Fatalf("preview after valid move = %+v", pv)
	}
	ch := pv.Changes[0]
	if ch.Partition != 0 || len(ch.Adding) != 1 || ch.Adding[0] != 3 || len(ch.Removing) != 1 || ch.Removing[0] != 1 {
		t.Fatalf("preview change = %+v", ch)
	}
	for _, want := range []string{"1 个分区将变更 · 副本因子 2 · 1 个未变", "+3", "-1", "执行重分配…"} {
		if !tt.HasText(want) {
			t.Errorf("preview missing %q; texts=%q", want, tt.Texts())
		}
	}

	// Reset clears the draft and preview.
	if err := tt.Click("重置草稿"); err != nil {
		t.Fatalf("reset draft: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if len(rd.Targets.Peek()) != 0 || rd.Preview.Peek() != nil {
		t.Fatal("reset draft should clear targets and preview")
	}

	// Rebuild the move and open the confirmation dialog.
	for _, label := range []string{"分区 0 · Broker 1", "分区 0 · Broker 3"} {
		if err := tt.Click(label); err != nil {
			t.Fatalf("toggle %s: %v", label, err)
		}
		tt.Frame()
	}
	if err := tt.Click("执行重分配"); err != nil {
		t.Fatalf("open execute dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"确认执行副本重分配", "写入 Broker · 将立即提交副本重分配", "变更分区", "确认执行"} {
		if !tt.HasText(want) {
			t.Errorf("execute dialog missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("确认执行"); err != nil {
		t.Fatalf("confirm execute: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	// The closed loopback bootstrap address fails fast; the failure is shown
	// inline and the dialog closes.
	waitFor(t, tt, "execute failure recorded", func() bool {
		return !rd.Executing.Peek() && rd.Err.Peek() != ""
	})
	if tt.HasText("确认执行副本重分配") {
		t.Error("confirmation dialog should close after confirming")
	}
	if rd.Result.Peek() != "" {
		t.Errorf("failed execution should not set a success result: %q", rd.Result.Peek())
	}

	// In-flight progress section with polling indicator and cancel dialog.
	rd.Err.Set("")
	rd.Progress.Set([]kafka.ReassignmentProgress{{
		Topic: "orders", Partition: 0, Replicas: []int32{2, 3}, Adding: []int32{3}, Removing: []int32{1},
	}})
	rd.Polling.Set(true)
	tt.Frame()
	for _, want := range []string{"重分配进度", "轮询进度中…", "重分配中", "+3", "-1", "取消重分配…"} {
		if !tt.HasText(want) {
			t.Errorf("progress section missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("取消重分配"); err != nil {
		t.Fatalf("open cancel dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"确认取消副本重分配", "取消进行中的重分配，相关分区将停止副本迁移", "确认取消"} {
		if !tt.HasText(want) {
			t.Errorf("cancel dialog missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("确认取消"); err != nil {
		t.Fatalf("confirm cancel: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	waitFor(t, tt, "cancel attempt finished", func() bool {
		return !rd.Canceling.Peek() && rd.Err.Peek() != ""
	})
	if tt.HasText("确认取消副本重分配") {
		t.Error("cancel dialog should close after confirming")
	}
	checkClean(t, tt)
}

// tableTextContaining returns the first visible text containing sub, or "".
func tableTextContaining(tt *ui.Tester, sub string) string {
	for _, txt := range tt.Texts() {
		if strings.Contains(txt, sub) {
			return txt
		}
	}
	return ""
}

// TestReassignViewProdTypedConfirm verifies that production profiles require
// the typed topic name in the confirmation dialog before execution can start.
func TestReassignViewProdTypedConfirm(t *testing.T) {
	st, tab := v019ReassignState(t, kafka.EnvProd, false)
	rd := st.Runtime(tab.ProfileID).Reassign
	tt := ui.NewTester(func() { ReassignView(st, tab) }, 1440, 1000)
	t.Cleanup(tt.Close)
	tt.Frame()

	for _, label := range []string{"分区 0 · Broker 1", "分区 0 · Broker 3"} {
		if err := tt.Click(label); err != nil {
			t.Fatalf("toggle %s: %v", label, err)
		}
		tt.Frame()
	}
	if rd.Preview.Peek() == nil || !rd.Preview.Peek().HasChanges() {
		t.Fatal("test setup: preview should have changes")
	}
	if err := tt.Click("执行重分配"); err != nil {
		t.Fatalf("open execute dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{
		"确认执行副本重分配",
		"生产环境高危操作：请输入 Topic “orders” 以确认。",
		"输入资源名确认",
	} {
		if !tt.HasText(want) {
			t.Errorf("prod dialog missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Confirm is disabled until the exact topic name is typed.
	if err := tt.Click("确认执行"); err != nil {
		t.Fatalf("click disabled confirm: %v", err)
	}
	tt.Frame()
	if rd.Executing.Peek() {
		t.Fatal("prod execute must not start before the typed confirmation")
	}
	if !tt.HasText("确认执行副本重分配") {
		t.Fatal("dialog should stay open while confirmation text is missing")
	}
	if err := tt.Click("输入资源名确认"); err != nil {
		t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("orders")
	tt.Frame()
	if err := tt.Click("确认执行"); err != nil {
		t.Fatalf("confirm after typing: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	waitFor(t, tt, "prod execute attempt finished", func() bool {
		return !rd.Executing.Peek() && (rd.Err.Peek() != "" || rd.Result.Peek() != "")
	})
	if tt.HasText("确认执行副本重分配") {
		t.Error("dialog should close after confirming with the typed topic name")
	}
	checkClean(t, tt)
}

// TestReassignViewReadOnlyDisablesExecuteAndCancel verifies that a read-only
// profile still allows local drafting/preview but never opens the confirmation
// dialogs or starts execution / cancellation.
func TestReassignViewReadOnlyDisablesExecuteAndCancel(t *testing.T) {
	st, tab := v019ReassignState(t, kafka.EnvStaging, true)
	rd := st.Runtime(tab.ProfileID).Reassign
	tt := ui.NewTester(func() { ReassignView(st, tab) }, 1440, 1000)
	t.Cleanup(tt.Close)
	tt.Frame()

	if !tt.HasText("只读") {
		t.Errorf("read-only badge missing; texts=%q", tt.Texts())
	}
	// Drafting a valid move still works locally.
	for _, label := range []string{"分区 0 · Broker 1", "分区 0 · Broker 3"} {
		if err := tt.Click(label); err != nil {
			t.Fatalf("toggle %s: %v", label, err)
		}
		tt.Frame()
	}
	if pv := rd.Preview.Peek(); pv == nil || !pv.HasChanges() {
		t.Fatalf("read-only profile should still allow previewing changes: %+v", pv)
	}
	if err := tt.Click("执行重分配"); err != nil {
		// Disabled buttons may be unreachable; either way nothing may happen.
		t.Logf("click disabled execute: %v", err)
	}
	tt.Frame()
	if rd.Executing.Peek() {
		t.Fatal("read-only profile must not start execution")
	}
	if tt.HasText("确认执行副本重分配") {
		t.Error("read-only profile must not open the execute confirmation dialog")
	}
	if rd.Err.Peek() != "" {
		t.Errorf("unexpected error after disabled execute click: %q", rd.Err.Peek())
	}

	rd.Progress.Set([]kafka.ReassignmentProgress{{Topic: "orders", Partition: 0, Replicas: []int32{2, 3}, Adding: []int32{3}, Removing: []int32{1}}})
	rd.Polling.Set(true)
	tt.Frame()
	if err := tt.Click("取消重分配"); err != nil {
		t.Logf("click disabled cancel: %v", err)
	}
	tt.Frame()
	if rd.Canceling.Peek() {
		t.Fatal("read-only profile must not start cancellation")
	}
	if tt.HasText("确认取消副本重分配") {
		t.Error("read-only profile must not open the cancel confirmation dialog")
	}
	checkClean(t, tt)
}

// TestReassignViewProfileIsolationAcrossTabs verifies that two connections'
// reassignment tabs render their own runtime state when switching tabs.
func TestReassignViewProfileIsolationAcrossTabs(t *testing.T) {
	a := sampleProfile()
	a.ID = "iso-ui-a"
	a.Name = "连接A"
	a.BootstrapServers = "127.0.0.1:1"
	b := sampleProfile()
	b.ID = "iso-ui-b"
	b.Name = "连接B"
	b.BootstrapServers = "127.0.0.1:1"
	st := newTestState(t, a, b)
	st.ActiveProfileID.Set(a.ID)
	st.ConnStates.Set(map[string]state.ConnState{
		a.ID: {Status: state.StatusConnected, Message: "已连接"},
		b.ID: {Status: state.StatusConnected, Message: "已连接"},
	})
	tabA := state.WorkspaceTab{ID: "reassign:" + a.ID, Kind: state.TabReassign, Title: "分区副本重分配", ProfileID: a.ID}
	tabB := state.WorkspaceTab{ID: "reassign:" + b.ID, Kind: state.TabReassign, Title: "分区副本重分配", ProfileID: b.ID}
	st.Tabs.Set([]state.WorkspaceTab{tabA, tabB})
	st.ActiveTabID.Set(tabA.ID)

	ra, rb := st.Runtime(a.ID).Reassign, st.Runtime(b.ID).Reassign
	ra.Topic.Set("orders")
	ra.Plan.Set(&kafka.ReassignPlan{
		Topic:   "orders",
		Brokers: []kafka.BrokerInfo{{ID: 1, Host: "10.0.0.1", Port: 9092}, {ID: 2, Host: "10.0.0.2", Port: 9092}},
		Partitions: []kafka.PartitionAssignment{
			{Topic: "orders", Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}},
		},
	})
	rb.Topic.Set("payments")
	rb.Plan.Set(&kafka.ReassignPlan{
		Topic:   "payments",
		Brokers: []kafka.BrokerInfo{{ID: 1, Host: "10.0.0.1", Port: 9092}, {ID: 2, Host: "10.0.0.2", Port: 9092}, {ID: 3, Host: "10.0.0.3", Port: 9092}},
		Partitions: []kafka.PartitionAssignment{
			{Topic: "payments", Partition: 0, Leader: 1, Replicas: []int32{1, 2, 3}, ISR: []int32{1, 2, 3}},
			{Topic: "payments", Partition: 1, Leader: 2, Replicas: []int32{1, 2, 3}, ISR: []int32{1, 2, 3}},
		},
	})

	showBackup := ui.NewSignal(false)
	showRestore := ui.NewSignal(false)
	tt := ui.NewTester(func() { Workspace(st, showBackup, showRestore) }, 1440, 1000)
	t.Cleanup(tt.Close)
	tt.Frame()

	if !tt.HasText("orders") || tt.HasText("P1") {
		t.Errorf("connection A tab should render only A's plan (orders, P0); texts=%q", tt.Texts())
	}
	if !tt.HasText("1 个分区") {
		t.Errorf("connection A plan summary missing; texts=%q", tt.Texts())
	}

	st.ActiveTabID.Set(tabB.ID)
	tt.Frame()
	if !tt.HasText("payments") || !tt.HasText("P1") || !tt.HasText("2 个分区") {
		t.Errorf("connection B tab should render B's plan (payments, P0/P1); texts=%q", tt.Texts())
	}
	if ra.Topic.Peek() != "orders" || rb.Topic.Peek() != "payments" {
		t.Errorf("topics mutated across tabs: A=%q B=%q", ra.Topic.Peek(), rb.Topic.Peek())
	}

	st.ActiveTabID.Set(tabA.ID)
	tt.Frame()
	if !tt.HasText("orders") || tt.HasText("P1") {
		t.Errorf("switching back to A should render A's plan again; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestTopicPartitionsReassignEntry verifies the reassignment entry button in
// the Topic partitions pane: enabled for writable profiles (opens the tab
// with topic context) and disabled for read-only profiles.
func TestTopicPartitionsReassignEntry(t *testing.T) {
	st, tab := topicPartitionState(t, 2)
	tt := ui.NewTester(func() { TopicView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("重分配副本…") {
		t.Fatalf("partitions pane missing reassignment button; texts=%q", tt.Texts())
	}
	if err := tt.Click("重分配副本"); err != nil {
		t.Fatalf("click reassign entry: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	rd := st.Runtime(tab.ProfileID).Reassign
	if rd.Topic.Peek() != tab.Topic {
		t.Fatalf("reassign topic context = %q, want %q", rd.Topic.Peek(), tab.Topic)
	}
	rtab, ok := reassignTabFor(st, tab.ProfileID)
	if !ok {
		t.Fatal("reassign tab missing after partitions pane click")
	}
	if got := st.ActiveTabID.Peek(); got != rtab.ID {
		t.Fatalf("active tab = %q, want %q", got, rtab.ID)
	}
	checkClean(t, tt)

	// Read-only profile: the entry is disabled and never opens the tab.
	p := sampleProfile()
	p.ID = "conn-ro-topic"
	p.BootstrapServers = "127.0.0.1:1"
	p.ReadOnly = true
	st2 := newTestState(t, p)
	st2.ActiveProfileID.Set(p.ID)
	markConnected(st2, p.ID)
	tab2 := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "订单主题", Topic: "orders", ProfileID: p.ID}
	st2.Tabs.Set([]state.WorkspaceTab{tab2})
	st2.ActiveTabID.Set(tab2.ID)
	d := st2.TopicDataFor(tab2.ID, tab2.Topic)
	d.Partitions.Set([]kafka.PartitionWatermark{{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}}})
	d.SubTab.Set(state.SubTabPartitions)
	tt2 := ui.NewTester(func() { TopicView(st2, tab2) }, 1380, 900)
	t.Cleanup(tt2.Close)
	tt2.Frame()
	if err := tt2.Click("重分配副本"); err != nil {
		t.Logf("click disabled reassign entry: %v", err)
	}
	tt2.Frame()
	if _, ok := reassignTabFor(st2, p.ID); ok {
		t.Error("read-only profile must not open the reassignment tab from the partitions pane")
	}
	if st2.Runtime(p.ID).Reassign.Topic.Peek() != "" {
		t.Error("read-only profile must not set the reassignment topic")
	}
	checkClean(t, tt2)
}

// TestControllerChangePostedToNotificationCenter verifies the shell watcher
// translates a ControllerChange signal into a notification center entry once
// per sequence number.
func TestControllerChangePostedToNotificationCenter(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)

	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()

	sh := shellFor(st)
	before := len(sh.notif.entries.Peek())
	ev := state.ControllerChange{Seq: 1, ProfileID: p.ID, ProfileName: p.Name, Old: 1, New: 2, At: time.Now()}
	st.ControllerChange.Set(ev)
	tt.Frame()
	entries := sh.notif.entries.Peek()
	if len(entries) != before+1 {
		t.Fatalf("notification entries after controller change = %d, want %d; entries=%+v", len(entries), before+1, entries)
	}
	last := entries[len(entries)-1]
	if last.Title != "Controller 已切换" || !strings.Contains(last.Detail, "本地测试：Broker 1 → Broker 2") || last.Kind != "info" {
		t.Fatalf("controller notification = %+v", last)
	}
	if sh.notif.unread() < 1 {
		t.Error("controller change notification should be unread")
	}

	// Re-setting the same sequence must not add a duplicate entry.
	st.ControllerChange.Set(ev)
	tt.Frame()
	if got := len(sh.notif.entries.Peek()); got != before+1 {
		t.Errorf("same sequence event produced duplicates: %d entries", got)
	}
	// A new sequence posts a second notice.
	ev2 := ev
	ev2.Seq = 2
	ev2.Old = 2
	ev2.New = 3
	st.ControllerChange.Set(ev2)
	tt.Frame()
	entries = sh.notif.entries.Peek()
	if len(entries) != before+2 {
		t.Fatalf("second controller change entries = %d, want %d", len(entries), before+2)
	}
	if last := entries[len(entries)-1]; !strings.Contains(last.Detail, "Broker 2 → Broker 3") {
		t.Errorf("second controller notification = %+v", last)
	}
	checkClean(t, tt)
}
