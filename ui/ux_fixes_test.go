// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"math"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

func uxMessagesState(t *testing.T) (*state.AppState, state.WorkspaceTab, *state.TopicData) {
	t.Helper()
	p := sampleProfile()
	p.BootstrapServers = "127.0.0.1:1"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.SubTab.Set(state.SubTabMessages)
	d.DetailVisible.Set(false)
	d.Loading.Set(false)
	d.Fetched.Set(true)
	records := []kafka.MessageRecord{
		{
			Topic: "orders", Partition: 0, Offset: 10, Timestamp: 1700000000000,
			Key: []byte("ORD-1"), Value: []byte(`{"eventType":"order.created","orderId":"ORD-1","amount":10}`),
			Headers: []kafka.MessageHeader{{Key: "trace-id", Value: []byte("trace-1")}},
			KeySize: 5, ValueSize: 60, KeyPreview: "ORD-1", ValPreview: `{"eventType":"order.created","orderId":"ORD-1","amount":10}`,
		},
		{
			Topic: "orders", Partition: 0, Offset: 11, Timestamp: 1700000001000,
			Key: []byte("ORD-2"), Value: []byte(`{"eventType":"order.paid","orderId":"ORD-2","amount":20}`),
			Headers: []kafka.MessageHeader{{Key: "trace-id", Value: []byte("trace-2")}},
			KeySize: 5, ValueSize: 55, KeyPreview: "ORD-2", ValPreview: `{"eventType":"order.paid","orderId":"ORD-2","amount":20}`,
		},
	}
	d.Messages.Set(records)
	d.SelectedKey.Set(state.MessageKey(records[0]))
	return st, tab, d
}

func TestMessagesToolbarSingleFetchLimitPresetsAndPlaceholder(t *testing.T) {
	st, tab, d := uxMessagesState(t)
	tt := ui.NewTester(func() { TopicView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if tt.HasText("条数预设") {
		t.Errorf("duplicate preset dropdown label should be gone; texts=%q", tt.Texts())
	}
	// Placeholder copy fits and lives on the single message filter input.
	foundPlaceholder := false
	for _, a := range tt.AccessAll() {
		if a.Placeholder == "过滤 key、value、headers、正则…" || a.Placeholder == "Filter key, value, headers, regex..." {
			foundPlaceholder = true
			if a.Bounds.W < 220 {
				t.Errorf("filter placeholder input too narrow: %+v", a.Bounds)
			}
		}
	}
	if !foundPlaceholder {
		t.Errorf("short filter placeholder missing; access=%+v", tt.AccessAll())
	}

	// Clicking the merged count control shows the presets and chooses one.
	if err := tt.Click("拉取条数"); err != nil {
		t.Fatalf("open fetch limit options: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, preset := range []string{"500", "1000", "5000", "100000"} {
		if !tt.HasText(preset) {
			t.Errorf("fetch limit option %s missing; texts=%q", preset, tt.Texts())
		}
	}
	if err := tt.Click("500"); err != nil {
		t.Fatalf("choose fetch limit preset: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := d.FetchLimit.Peek(); got != "500" {
		t.Fatalf("fetch limit after preset = %q, want 500", got)
	}
	// Custom values still work in the same single field.
	if err := tt.Click("拉取条数"); err != nil {
		t.Fatalf("focus fetch limit: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Type("50")
	tt.Frame()
	if got := d.FetchLimit.Peek(); got != "50" {
		t.Fatalf("custom fetch limit = %q, want 50", got)
	}
	checkClean(t, tt)
}

func TestMessageDetailJSONFormatPreviewOnly(t *testing.T) {
	st, tab, d := uxMessagesState(t)
	d.DetailVisible.Set(true)
	d.DetailTab.Set(state.DetailTabMessage)
	d.DecodeMode.Set(state.DecodeModeIndex(string(kafka.DecodeText)))
	records := d.Messages.Peek()
	rawBefore := append([]byte(nil), records[0].Value...)

	tt := ui.NewTester(func() { TopicView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("格式化 JSON") {
		t.Fatalf("format JSON button missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("格式化 JSON"); err != nil {
		t.Fatalf("format JSON preview: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	pretty, err := kafka.FormatJSONInput(string(rawBefore))
	if err != nil {
		t.Fatal(err)
	}
	if !tt.HasExactText(pretty) {
		t.Errorf("formatted JSON preview missing; texts=%q", tt.Texts())
	}
	if !tt.HasText("还原 JSON") {
		t.Errorf("restore JSON action missing; texts=%q", tt.Texts())
	}
	if got := d.Messages.Peek()[0].Value; string(got) != string(rawBefore) {
		t.Errorf("formatting mutated raw bytes: %q", got)
	}
	if err := tt.Click("还原 JSON"); err != nil {
		t.Fatalf("restore JSON preview: %v", err)
	}
	tt.Frame()
	if tt.HasExactText(pretty) || tt.HasText("还原 JSON") {
		t.Errorf("JSON formatting was not restored; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestMessageTablePinnedColumnsFromHeadersAndJSON(t *testing.T) {
	st, tab, d := uxMessagesState(t)
	before := append([]byte(nil), d.Messages.Peek()[0].Value...)
	tt := ui.NewTester(func() { TopicView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("固定列"); err != nil {
		t.Fatalf("open pin column menu: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"Headers · trace-id", "JSON · eventType", "JSON · orderId"} {
		if !tt.HasText(want) {
			t.Fatalf("pin option %q missing; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("JSON · eventType"); err != nil {
		t.Fatalf("pin JSON eventType: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !hasColumnHeader(tt, "eventType") {
		t.Fatalf("pinned eventType column missing; headers=%v", columnHeaders(tt))
	}
	if !tt.HasText("order.created") || !tt.HasText("order.paid") {
		t.Errorf("pinned JSON field values missing; texts=%q", tt.Texts())
	}

	// Pin a header column as well; both live in the same table.
	if err := tt.Click("固定列 1"); err != nil {
		t.Fatalf("open pin column menu again: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("Headers · trace-id"); err != nil {
		t.Fatalf("pin header trace-id: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !hasColumnHeader(tt, "trace-id") || !tt.HasText("trace-1") || !tt.HasText("trace-2") {
		t.Errorf("pinned header values missing; headers=%v texts=%q", columnHeaders(tt), tt.Texts())
	}
	if got := d.PinnedColumns.Peek(); len(got) != 2 {
		t.Fatalf("pinned columns = %+v", got)
	}
	if got := st.Prefs.Peek().PinnedMessageColumns[state.PinnedColumnsPreferenceKey(tab.ProfileID, tab.Topic)]; len(got) != 2 {
		t.Errorf("pinned columns not persisted: %+v", got)
	}
	if got := d.Messages.Peek()[0].Value; string(got) != string(before) {
		t.Errorf("pinning columns mutated raw message: %q", got)
	}

	// Clear pinned columns from the menu.
	if err := tt.Click("固定列 2"); err != nil {
		t.Fatalf("open pin column menu to clear: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("清除固定列"); err != nil {
		t.Fatalf("clear pinned columns: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := d.PinnedColumns.Peek(); len(got) != 0 {
		t.Fatalf("pinned columns after clear = %+v", got)
	}
	if hasColumnHeader(tt, "eventType") || hasColumnHeader(tt, "trace-id") {
		t.Errorf("pinned column headers still present after clear: %v", columnHeaders(tt))
	}
	checkClean(t, tt)
}

func columnHeaders(tt *ui.Tester) []string {
	var out []string
	for _, a := range tt.AccessAll() {
		if a.Role == ui.RoleColumnHeader && a.Name != "" {
			out = append(out, a.Name)
		}
	}
	return out
}

func hasColumnHeader(tt *ui.Tester, name string) bool {
	for _, h := range columnHeaders(tt) {
		if h == name {
			return true
		}
	}
	return false
}

func TestGroupHeaderProtocolLagBaselineAndLaggingTopicShortcut(t *testing.T) {
	p := sampleProfile()
	p.BootstrapServers = "127.0.0.1:1"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	groupTab := state.WorkspaceTab{ID: "groups:" + p.ID, Kind: state.TabGroups, Title: "消费组", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{groupTab})
	st.ActiveTabID.Set(groupTab.ID)
	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.GroupsProfile.Set(p.ID)
	gd.SelectedGroup.Set("empty-consumer")
	gd.Detail.Set(&kafka.GroupDetail{
		Group: "empty-consumer", State: "Empty", ProtocolType: "consumer", Protocol: "",
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 10, LogEnd: 40, Lag: 30},
			{Topic: "orders", Partition: 1, Current: 5, LogEnd: 20, Lag: 15},
			{Topic: "payments", Partition: 0, Current: 10, LogEnd: 10, Lag: 0},
		},
		TotalLag: 45, TotalCurrent: 25, TotalEnd: 70,
	})
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if !tt.HasText("State: Empty") || !tt.HasText("consumer") {
		t.Errorf("group header state/protocol missing; texts=%q", tt.Texts())
	}
	if tt.HasText("consumer /") {
		t.Errorf("group header left dangling protocol slash; texts=%q", tt.Texts())
	}
	if !tt.HasText("基线：未设置") || !tt.HasText("保存 Lag 快照后可对比 Lag Δ") {
		t.Errorf("baseline-none hint missing; texts=%q", tt.Texts())
	}
	// Only orders has nonzero lag, so it gets a one-click shortcut that opens
	// the Topic's message browsing tab.
	markConnected(st, p.ID)
	if err := tt.Click("查看滞后 Topic orders"); err != nil {
		t.Fatalf("click lagging topic shortcut: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	active, ok := st.TabByID(st.ActiveTabID.Peek())
	if !ok || active.Kind != state.TabTopic || active.Topic != "orders" || active.ProfileID != p.ID {
		t.Fatalf("active tab after lagging topic shortcut = %+v ok=%v", active, ok)
	}
	d := st.TopicDataFor(active.ID, active.Topic)
	if d.SubTab.Peek() != state.SubTabMessages {
		t.Errorf("topic sub-tab after shortcut = %d, want messages", d.SubTab.Peek())
	}
	checkClean(t, tt)
}

func TestSettingsThemeGridBalancedCenteredAndSpelling(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1440, 1050)
	t.Cleanup(func() {
		tt.Close()
	})
	tt.Frame()
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v", err)
	}
	tt.Frame()
	if !tt.HasText("Catppuccin Latte") || tt.HasText("Catppp") {
		t.Fatalf("theme spelling wrong; texts=%q", tt.Texts())
	}
	scrollSettingsTo(t, tt, "深色主题")
	tt.Frame()
	dark := []string{"主题：深色", "主题：One Dark Pro Flat", "主题：One Dark Pro Night Flat", "主题：Nord", "主题：Dracula", "主题：Tokyo Night", "主题：Catppuccin Mocha", "主题：Gruvbox Dark"}
	rects := make([]ui.Rect, len(dark))
	for i, label := range dark {
		r, ok := tt.Find(label)
		if !ok {
			t.Fatalf("dark theme card %q missing; texts=%q", label, tt.Texts())
		}
		rects[i] = r
	}
	// 8 cards use a balanced 4+4 grid instead of 5+3 with an orphan row.
	row1Y := rects[0].Y
	row2Y := rects[4].Y
	if math.Abs(float64(rects[3].Y-row1Y)) > 2 || math.Abs(float64(row2Y-row1Y)) < 10 {
		t.Fatalf("dark theme grid not 4+4: rects=%+v", rects)
	}
	for i := 4; i < 8; i++ {
		if math.Abs(float64(rects[i].Y-row2Y)) > 2 {
			t.Fatalf("dark theme second row misaligned: %+v", rects)
		}
	}
	// The second row aligns to the same four columns as the first.
	for i := 0; i < 4; i++ {
		if math.Abs(float64(rects[i].X-rects[i+4].X)) > 1.5 {
			t.Errorf("row 2 card %d not aligned with row 1: %.1f vs %.1f", i, rects[i+4].X, rects[i].X)
		}
	}
	// Both rows are centered inside the settings content pane. With a 1440px
	// window, the default 312px sidebar and the 196px settings category
	// navigation, the content pane center is (1440 + 312 + 196) / 2 = 974.
	center := (rects[0].X + rects[3].X + rects[3].W) / 2
	if math.Abs(float64(center-974)) > 12 {
		t.Errorf("dark theme grid is not centered in the settings pane: grid center=%.1f", center)
	}
	checkClean(t, tt)
}

func TestOverviewBrokersTileWrapsControllerStatus(t *testing.T) {
	st, p, _ := healthActionState(t)
	tt := ui.NewTester(func() { Root(st) }, 1440, 1000)
	t.Cleanup(tt.Close)
	tt.Frame()
	sub := "期望 2 · Controller 在线"
	subRect, ok := tt.Find(sub)
	if !ok {
		t.Fatalf("Brokers tile subtext %q missing; texts=%q", sub, tt.Texts())
	}
	var tile ui.Rect
	for _, a := range tt.AccessAll() {
		if a.Role == ui.RoleButton && a.Name == "查看 Brokers" {
			tile = a.Bounds
			break
		}
	}
	if tile.W <= 0 {
		t.Fatalf("Brokers tile bounds missing")
	}
	if subRect.X+subRect.W > tile.X+tile.W+1 {
		t.Errorf("Brokers subtext overflows/clips outside tile: sub=%+v tile=%+v", subRect, tile)
	}
	if st.TopicHealthFilterFor(p.ID).Peek() != "" {
		t.Fatal("unexpected health filter before chip click")
	}
	// Clicking the anomalous topic chip jumps directly to the Topics list
	// with that topic's primary anomaly filter applied (orders -> offline).
	if err := tt.Click("按该 Topic 的异常筛选查看：orders"); err != nil {
		t.Fatalf("click anomalous topic chip: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := st.ActiveTabID.Peek(); got != "topics-list:"+p.ID {
		t.Fatalf("active tab after chip click = %q, want topics list", got)
	}
	if got := st.TopicHealthFilterFor(p.ID).Peek(); got != kafka.TopicAnomalyOffline {
		t.Fatalf("health filter after orders chip = %q, want offline", got)
	}
	if !tt.HasText("共 1 个 Topic") || !tt.HasText("orders") || tt.HasText("payments") {
		t.Errorf("chip filter result wrong; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestConnectivitySummaryPersistsAcrossReopenWithoutDetail(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	p := sampleProfile()
	p.BootstrapServers = ln.Addr().String()
	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	profileMenu(t, tt, p.Name, "编辑连接")
	if err := tt.Click("测试连通性"); err != nil {
		t.Fatalf("test connectivity: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "connectivity summary", func() bool {
		return tt.HasText("TCP OK ·")
	})
	if !tt.HasText("1/1 个可连通") {
		t.Errorf("fresh test detail should be expanded; texts=%q", tt.Texts())
	}
	// Close and reopen the connection editor: the single-line summary is
	// restored while the address detail starts collapsed.
	if err := tt.Click("关闭连接配置"); err != nil {
		t.Fatalf("close connection editor: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	profileMenu(t, tt, p.Name, "编辑连接")
	tt.Frame()
	if !tt.HasText("TCP OK ·") {
		t.Fatalf("persisted TCP summary missing after reopen; texts=%q", tt.Texts())
	}
	if tt.HasText("1/1 个可连通") {
		t.Errorf("persisted detail should stay collapsed; texts=%q", tt.Texts())
	}
	if !tt.HasText("查看详情") {
		t.Errorf("detail toggle missing after reopen; texts=%q", tt.Texts())
	}
	if err := tt.Click("查看详情"); err != nil {
		t.Fatalf("expand persisted connectivity details: %v", err)
	}
	tt.Frame()
	if !tt.HasText("1/1 个可连通") || !tt.HasText(ln.Addr().String()) {
		t.Errorf("expanded persisted detail missing; texts=%q", tt.Texts())
	}
	if got := tt.Texts(); len(got) == 0 {
		t.Fatal("unexpected empty texts")
	}
	checkClean(t, tt)
}

func TestLogDirsRowClickListsTopTopicsBySize(t *testing.T) {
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
		ClusterID: "c-logdirs", Brokers: []int32{1, 2},
		Dirs: []kafka.DiskDir{
			{
				Broker: 1, Dir: "/data/kafka-logs-a", LogBytes: 100, Partitions: 4,
				Topics: []kafka.DiskDirTopic{
					{Topic: "orders", Bytes: 70, Partitions: 2},
					{Topic: "payments", Bytes: 20, Partitions: 1},
					{Topic: "audit", Bytes: 10, Partitions: 1},
				},
				Usage: 0.5,
			},
			{
				Broker: 2, Dir: "/data/kafka-logs-b", LogBytes: 50, Partitions: 2,
				Topics: []kafka.DiskDirTopic{{Topic: "events", Bytes: 50, Partitions: 2}},
				Usage:  0.25,
			},
		},
		Disk:        kafka.DiskSummary{LogBytes: 150, Dirs: 2, Usage: 0.4},
		CollectedAt: time.Now(),
	})
	ld.Loaded.Set(true)

	tt := ui.NewTester(func() { LogDirsView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if err := tt.Click("/data/kafka-logs-a"); err != nil {
		t.Fatalf("click directory row: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := ld.SelectedDir.Peek(); got != "1|/data/kafka-logs-a" {
		t.Fatalf("selected dir = %q", got)
	}
	for _, want := range []string{"目录 Topic 占用", "Broker 1", "orders", "payments", "audit", "70.0%", "20.0%", "10.0%"} {
		if !tt.HasText(want) {
			t.Errorf("directory topic panel missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Sorted by size descending in the topic breakdown table.
	orders, ok1 := tt.Find("orders")
	payments, ok2 := tt.Find("payments")
	audit, ok3 := tt.Find("audit")
	if !ok1 || !ok2 || !ok3 || !(orders.Y < payments.Y && payments.Y < audit.Y) {
		t.Errorf("directory topics not sorted by size descending: orders=%+v payments=%+v audit=%+v", orders, payments, audit)
	}

	// Clicking another directory row switches the drill-down.
	if err := tt.Click("/data/kafka-logs-b"); err != nil {
		t.Fatalf("click second directory row: %v", err)
	}
	tt.Frame()
	if !tt.HasText("events") || !tt.HasText("Broker 2") {
		t.Errorf("second directory breakdown missing; texts=%q", tt.Texts())
	}
	if tt.HasText("payments") && tt.HasText("目录 Topic 占用") {
		// payments only appears in the directory list? It's not in the main
		// table at all: the directory list shows paths, so this must be stale.
		t.Errorf("previous directory topics leaked into new selection; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestConnectivitySummaryTextFormats(t *testing.T) {
	cases := []struct {
		name string
		rep  kafka.ConnectivityReport
		want string
	}{
		{"ok", kafka.ConnectivityReport{OK: true, ElapsedMs: 12, Results: []kafka.ConnectivityResult{{Address: "a", OK: true}}}, "TCP OK · 12ms"},
		{"partial", kafka.ConnectivityReport{OK: false, ElapsedMs: 15, Results: []kafka.ConnectivityResult{{Address: "a", OK: true}, {Address: "b"}}}, "TCP 1/2 · 15ms"},
		{"fail", kafka.ConnectivityReport{OK: false, ElapsedMs: 20, Results: []kafka.ConnectivityResult{{Address: "a"}}}, "TCP FAIL · 20ms"},
		{"error", kafka.ConnectivityReport{Error: "bad address"}, "TCP 失败"},
	}
	for _, tc := range cases {
		if got := connectivitySummaryText(tc.rep); got != tc.want {
			t.Errorf("%s summary = %q, want %q", tc.name, got, tc.want)
		}
	}
	if got := connectivitySummaryText(kafka.ConnectivityReport{OK: true, ElapsedMs: 12}); !strings.Contains(got, "12ms") {
		t.Errorf("ok summary = %q", got)
	}
	// Keep fmt linked for diagnostic messages in this file.
	_ = fmt.Sprintf
}

// TestMessageStatusStripSingleLineAndStableDuringScan guards the browse
// toolbar status line: the fetched/matched count never wraps or stacks into
// the filter controls below, and live scan progress keeps a single-line
// fixed-height strip so repeated progress updates do not reflow or shift the
// toolbar, stop button or message table.
func TestMessageStatusStripSingleLineAndStableDuringScan(t *testing.T) {
	st, tab, d := uxMessagesState(t)
	tt := ui.NewTester(func() { TopicView(st, tab) }, 760, 800)
	t.Cleanup(tt.Close)
	tt.Frame()

	statusName := "已拉取 2 条消息（只读预览，不提交 Offset）"
	statusRect, ok := tt.Find(statusName)
	if !ok {
		t.Fatalf("status strip missing; texts=%q", tt.Texts())
	}
	if statusRect.H > 22 {
		t.Errorf("status strip wrapped/stacked: bounds=%+v", statusRect)
	}
	tableBefore, ok := tt.Find("消息列表")
	if !ok {
		t.Fatalf("message table missing; texts=%q", tt.Texts())
	}
	filterRowY := statusRect.Y
	if b, ok := tt.Find("过滤与导出"); !ok || b.Y <= filterRowY {
		t.Errorf("filter toolbar should sit below the status strip: status=%+v filter=%+v", statusRect, b)
	}
	if geomRectsOverlap(statusRect, tableBefore) {
		t.Errorf("status strip overlaps message table: status=%+v table=%+v", statusRect, tableBefore)
	}

	// Scanning swaps the status text for live progress in the same fixed
	// strip: the table and filter toolbar must not move, and progress digits
	// changing width must not move the stop button.
	d.ScanRunning.Set(true)
	d.Loading.Set(true)
	d.ScanProgress.Set(kafka.ScanProgress{Scanned: 10, Matched: 5, Kept: 5, ScannedBytes: 1024, ElapsedMs: 100})
	tt.Frame()
	tableScan, ok := tt.Find("消息列表")
	if !ok {
		t.Fatalf("message table missing while scanning; texts=%q", tt.Texts())
	}
	if tableScan.Y != tableBefore.Y {
		t.Errorf("table shifted while scanning: before=%+v scan=%+v", tableBefore, tableScan)
	}
	progressName := "扫描中：已扫描 10 条 · 匹配 5 条 · 保留 5 条 · 读取 1.0 KiB"
	progressRect, ok := tt.Find(progressName)
	if !ok {
		t.Fatalf("scan progress text missing; texts=%q", tt.Texts())
	}
	if progressRect.H > 22 {
		t.Errorf("scan progress wrapped/stacked: bounds=%+v", progressRect)
	}
	stopBefore, ok := tt.Find("停止扫描")
	if !ok {
		t.Fatalf("stop scan button missing; texts=%q", tt.Texts())
	}
	if geomRectsOverlap(progressRect, stopBefore) {
		t.Errorf("scan progress overlaps stop button: progress=%+v stop=%+v", progressRect, stopBefore)
	}
	d.ScanProgress.Set(kafka.ScanProgress{Scanned: 123456, Matched: 99999, Kept: 88888, ScannedBytes: 123 << 20, ElapsedMs: 200})
	tt.Frame()
	stopAfter, ok := tt.Find("停止扫描")
	if !ok {
		t.Fatalf("stop scan button missing after progress update; texts=%q", tt.Texts())
	}
	if stopAfter.X != stopBefore.X || stopAfter.Y != stopBefore.Y {
		t.Errorf("stop scan button shifted on progress update: before=%+v after=%+v", stopBefore, stopAfter)
	}
	tableAfter, _ := tt.Find("消息列表")
	if tableAfter.Y != tableBefore.Y {
		t.Errorf("table shifted after progress update: before=%+v after=%+v", tableBefore, tableAfter)
	}
	checkClean(t, tt)
}
