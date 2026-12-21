// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"math"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

func vizRectOverlap(a, b ui.Rect) bool {
	return a.X < b.X+b.W && b.X < a.X+a.W && a.Y < b.Y+b.H && b.Y < a.Y+a.H
}

// newTopicVizState builds a connected topic workspace with a skewed,
// partially under-replicated partition layout for visualization tests.
func newTopicVizState(t *testing.T) (*state.AppState, state.WorkspaceTab, *state.TopicData) {
	t.Helper()
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.SubTab.Set(state.SubTabPartitions)
	d.VizPrevTotal.Set(900)
	d.Partitions.Set([]kafka.PartitionWatermark{
		{Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}, Start: 0, End: 800, Count: 800},
		{Partition: 1, Leader: 2, Replicas: []int32{2, 1}, ISR: []int32{2, 1}, Start: 0, End: 100, Count: 100},
		{Partition: 2, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}, Start: 0, End: 100, Count: 100},
	})
	return st, tab, d
}

// TestTopicVizEmptySamplesAndNoOverlap verifies the Topic visualization
// renders its KPI strip and diagnosis, shows the single-line sampling hint
// (never a blank chart frame) when fewer than two samples exist, and keeps
// KPI labels from overlapping each other.
func TestTopicVizEmptySamplesAndNoOverlap(t *testing.T) {
	st, tab, d := newTopicVizState(t)
	d.VizSamples.Set([]kafka.SamplePoint{{AtMs: 1000, MsgPerSec: 5}})

	tt := ui.NewTester(func() { TopicView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	for _, want := range []string{
		"分区分布可视化", "明显倾斜", "估算总量", "均衡度", "ISR 健康", "水位跨度",
		"分区 0 消息占比 80.0%，存在明显倾斜",
		"Broker × Partition 分布", "Leader / ISR 副本 / 落后副本 / 缺失",
		"分区消息量", "吞吐（实时消费）",
		"采样中：实时消费或刷新后积累 2 个以上采样点自动绘制吞吐曲线",
	} {
		if !tt.HasText(want) {
			t.Errorf("topic viz missing %q; texts=%q", want, tt.Texts())
		}
	}
	// A single sample still renders the empty state, not a chart.
	if tt.HasText("最新 5.0 条/秒") || tt.HasText("样本 1 个") {
		t.Errorf("single sample should not draw the throughput chart; texts=%q", tt.Texts())
	}
	// KPI labels sit side by side without overlapping.
	labels := []string{"估算总量", "均衡度", "ISR 健康", "水位跨度"}
	rects := make([]ui.Rect, len(labels))
	for i, label := range labels {
		r, ok := tt.Find(label)
		if !ok {
			t.Fatalf("KPI label %q missing; texts=%q", label, tt.Texts())
		}
		rects[i] = r
		if math.Abs(float64(r.Y-rects[0].Y)) > 2 && i > 0 {
			// Wrapping is allowed at narrow widths, but at 1380px the four
			// KPIs share one row.
			t.Errorf("KPI label %q wrapped to y=%v (first y=%v)", label, r.Y, rects[0].Y)
		}
	}
	for i := 0; i < len(rects); i++ {
		for j := i + 1; j < len(rects); j++ {
			if vizRectOverlap(rects[i], rects[j]) {
				t.Errorf("KPI labels %q and %q overlap: %+v vs %+v", labels[i], labels[j], rects[i], rects[j])
			}
		}
	}
	// The title and hint of the empty throughput state share one line.
	title, ok := tt.Find("吞吐（实时消费）")
	if !ok {
		t.Fatalf("throughput title missing")
	}
	hint, ok := tt.Find("采样中：实时消费或刷新后积累 2 个以上采样点自动绘制吞吐曲线")
	if !ok {
		t.Fatalf("throughput empty hint missing")
	}
	if vizRectOverlap(title, hint) {
		t.Errorf("throughput title and hint overlap: %+v vs %+v", title, hint)
	}

	// Under-replicated partitions take diagnosis priority over skew and show
	// the lagging replica role in the matrix.
	d.Partitions.Set([]kafka.PartitionWatermark{
		{Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}, Start: 0, End: 800, Count: 800},
		{Partition: 1, Leader: 2, Replicas: []int32{2, 1}, ISR: []int32{2, 1}, Start: 0, End: 100, Count: 100},
		{Partition: 2, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1}, Start: 0, End: 100, Count: 100},
	})
	tt.Frame()
	for _, want := range []string{"有 1 个分区 ISR 不足（副本未同步）", "2/3", "Broker 2 · 分区 2 · 落后副本"} {
		if !tt.HasText(want) {
			t.Errorf("under-replicated viz missing %q; texts=%q", want, tt.Texts())
		}
	}

	// With fewer than two samples no chart frame is reserved, so the
	// partition volume section sits right under the compact row.
	barsEmpty, ok := tt.Find("分区消息量")
	if !ok {
		t.Fatalf("partition volume title missing")
	}
	// Two samples switch to the drawn curve with latest rate and sample count.
	d.VizSamples.Set([]kafka.SamplePoint{
		{AtMs: 1000, MsgPerSec: 5},
		{AtMs: 2000, MsgPerSec: 12},
	})
	tt.Frame()
	if tt.HasText("采样中：实时消费或刷新后积累 2 个以上采样点自动绘制吞吐曲线") {
		t.Errorf("sampling hint should disappear with 2+ samples; texts=%q", tt.Texts())
	}
	if !tt.HasText("最新 12.0 条/秒") || !tt.HasText("样本 2 个") {
		t.Errorf("throughput curve stats missing; texts=%q", tt.Texts())
	}
	barsChart, ok := tt.Find("分区消息量")
	if !ok {
		t.Fatalf("partition volume title missing after chart appeared")
	}
	if barsChart.Y <= barsEmpty.Y {
		t.Errorf("empty sampling state reserved a chart frame: before=%v after=%v", barsEmpty.Y, barsChart.Y)
	}
	checkClean(t, tt)
}

// TestTopicVizPartitionJumpPreselectsMessages verifies clicking a matrix cell
// or a partition bar jumps to the message browse sub-tab with that partition
// preselected.
func TestTopicVizPartitionJumpPreselectsMessages(t *testing.T) {
	st, tab, d := newTopicVizState(t)
	d.VizSamples.Set(nil)

	tt := ui.NewTester(func() { TopicView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("Broker 1 · 分区 2 · Leader"); err != nil {
		t.Fatalf("click matrix cell: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := d.SubTab.Peek(); got != state.SubTabMessages {
		t.Errorf("sub-tab after matrix click = %d, want messages (%d)", got, state.SubTabMessages)
	}
	if got := d.FetchPartition.Peek(); got != "2" {
		t.Errorf("preselected partition after matrix click = %q, want 2", got)
	}
	if !tt.HasText("拉取消息") {
		t.Errorf("message browse pane did not render after jump; texts=%q", tt.Texts())
	}

	// Go back to the partitions page and click a partition bar row.
	d.SubTab.Set(state.SubTabPartitions)
	tt.Frame()
	if err := tt.Click("查看分区 1 消息"); err != nil {
		t.Fatalf("click partition bar: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := d.SubTab.Peek(); got != state.SubTabMessages {
		t.Errorf("sub-tab after bar click = %d, want messages (%d)", got, state.SubTabMessages)
	}
	if got := d.FetchPartition.Peek(); got != "1" {
		t.Errorf("preselected partition after bar click = %q, want 1", got)
	}
	checkClean(t, tt)
}

// newGroupVizState builds a connected consumer group detail with five
// partitions, two busy members and one idle member.
func newGroupVizState(t *testing.T) (*state.AppState, state.WorkspaceTab, *state.GroupsData) {
	t.Helper()
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	prefs := st.Prefs.Peek()
	prefs.LagWarnThreshold = 80
	st.Prefs.Set(prefs)

	tab := state.WorkspaceTab{ID: "groups:" + p.ID, Kind: state.TabGroups, Title: "消费组", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.GroupsProfile.Set(p.ID)
	gd.Groups.Set([]kafka.GroupSummary{{Group: "orders-group", State: "Stable", TotalLag: 300}})
	detail := &kafka.GroupDetail{
		Group: "orders-group", State: "Stable", CoordinatorID: 0, CoordinatorHost: "10.0.0.1",
		Members: []kafka.GroupMember{
			{MemberID: "m-1", ClientID: "client-a", ClientHost: "10.0.0.1", Assignments: []kafka.MemberAssignment{{Topic: "orders", Partitions: []int32{0, 1}}}},
			{MemberID: "m-2", ClientID: "client-b", ClientHost: "10.0.0.2", Assignments: []kafka.MemberAssignment{{Topic: "orders", Partitions: []int32{2}}}},
			{MemberID: "m-3", ClientID: "client-c", ClientHost: "10.0.0.3"},
		},
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 100, LogStart: 0, LogEnd: 200, Lag: 100, MemberID: "m-1", ClientID: "client-a", ClientHost: "10.0.0.1"},
			{Topic: "orders", Partition: 1, Current: 20, LogStart: 0, LogEnd: 100, Lag: 80, MemberID: "m-1", ClientID: "client-a", ClientHost: "10.0.0.1"},
			{Topic: "orders", Partition: 2, Current: 40, LogStart: 0, LogEnd: 100, Lag: 60, MemberID: "m-2", ClientID: "client-b", ClientHost: "10.0.0.2"},
			{Topic: "orders", Partition: 3, Current: 10, LogStart: 0, LogEnd: 50, Lag: 40},
			{Topic: "orders", Partition: 4, Current: 5, LogStart: 0, LogEnd: 25, Lag: 20},
		},
		TotalLag: 300, TotalCurrent: 175, TotalEnd: 475,
	}
	gd.SelectedGroup.Set("orders-group")
	gd.Detail.Set(detail)
	return st, tab, gd
}

// TestGroupVizOverviewRankingAndLanes verifies the collapsible consumer group
// visualization: overview KPIs, baseline delta, lag ranking with show-more,
// member assignment lanes, collapse toggle and click-to-locate.
func TestGroupVizOverviewRankingAndLanes(t *testing.T) {
	st, _, gd := newGroupVizState(t)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	// The visualization and member list start collapsed; the group header
	// (name + Lag / TPS heartbeat) and the partition lag table are always
	// visible.
	for _, want := range []string{"orders-group", "Lag / TPS 心跳", "分区积压（5）"} {
		if !tt.HasText(want) {
			t.Errorf("always-visible group detail missing %q; texts=%q", want, tt.Texts())
		}
	}
	for _, hidden := range []string{"分区 Lag 排行", "成员分配泳道", "Client ID", "client-c"} {
		if tt.HasText(hidden) {
			t.Errorf("collapsed group module should be hidden by default: %q; texts=%q", hidden, tt.Texts())
		}
	}
	// Expand the visualization.
	if err := tt.Click("收起或展开消费组可视化"); err != nil {
		t.Fatalf("expand group viz: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	for _, want := range []string{
		"消费组可视化", "总积压 Lag", "已提交 / Log End", "成员覆盖率",
		"3 / 5 分区已覆盖", "Lag Δ", "分区 Lag 排行", "成员分配泳道",
		"总积压超过告警阈值，消费速度可能跟不上生产",
		"1 个空闲成员", "未分配",
	} {
		if !tt.HasText(want) {
			t.Errorf("group viz missing %q; texts=%q", want, tt.Texts())
		}
	}
	// No baseline snapshot yet: the Lag Δ KPI renders an em dash.
	if _, ok := tt.Find("—"); !ok {
		t.Errorf("expected em dash for Lag Δ without a snapshot; texts=%q", tt.Texts())
	}
	// Assignment capsules for the busy members.
	for _, want := range []string{"P0", "P1", "P2"} {
		if !tt.HasText(want) {
			t.Errorf("member lane capsule %q missing; texts=%q", want, tt.Texts())
		}
	}
	// Ranking shows top 3 initially; the remaining two are behind the toggle.
	if !tt.HasText("展开其余 2 个") {
		t.Errorf("show-more toggle missing; texts=%q", tt.Texts())
	}
	if tt.HasText("定位积压 orders 分区 3") {
		t.Errorf("partition 3 ranking row should be hidden before expanding; texts=%q", tt.Texts())
	}
	if err := tt.Click("展开其余 2 个"); err != nil {
		t.Fatalf("expand ranking: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("收起排行") || !tt.HasText("定位积压 orders 分区 3") || !tt.HasText("定位积压 orders 分区 4") {
		t.Errorf("expanded ranking missing rows; texts=%q", tt.Texts())
	}
	if err := tt.Click("收起排行"); err != nil {
		t.Fatalf("collapse ranking: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("定位积压 orders 分区 3") {
		t.Errorf("ranking should collapse back to top 3; texts=%q", tt.Texts())
	}

	// The member list starts collapsed and expands on demand.
	if err := tt.Click("展开或收起成员"); err != nil {
		t.Fatalf("expand members: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"Client ID", "client-a", "client-b", "client-c", "orders[0,1]"} {
		if !tt.HasText(want) {
			t.Errorf("expanded member list missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("展开或收起成员"); err != nil {
		t.Fatalf("collapse members: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("Client ID") {
		t.Errorf("collapsed member list should hide the table; texts=%q", tt.Texts())
	}

	// Clicking a ranking row selects the matching partition for the lag table.
	if err := tt.Click("定位积压 orders 分区 2"); err != nil {
		t.Fatalf("click ranking row: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := gd.LagSelected.Peek(); got != "orders-2" {
		t.Errorf("LagSelected after ranking click = %q, want orders-2", got)
	}

	// With a baseline snapshot the Lag Δ KPI shows the signed delta.
	gd.LagSnapshots.Set(map[string]*kafka.GroupLagSnapshot{
		"orders-group": {Group: "orders-group", TotalLag: 250},
	})
	tt.Frame()
	if !tt.HasText("+50") {
		t.Errorf("Lag Δ with baseline missing +50; texts=%q", tt.Texts())
	}

	// Collapsing hides the body but keeps the card header.
	if err := tt.Click("收起或展开消费组可视化"); err != nil {
		t.Fatalf("collapse group viz: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("分区 Lag 排行") || tt.HasText("成员分配泳道") {
		t.Errorf("collapsed group viz should hide its body; texts=%q", tt.Texts())
	}
	if !tt.HasText("消费组可视化") {
		t.Errorf("group viz header disappeared after collapse; texts=%q", tt.Texts())
	}
	if err := tt.Click("收起或展开消费组可视化"); err != nil {
		t.Fatalf("expand group viz: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("分区 Lag 排行") {
		t.Errorf("group viz body did not come back; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestVizRendersAcrossThemes verifies both Topic and Consumer visualizations
// render under light and dark themes without untracked reads.
func TestVizRendersAcrossThemes(t *testing.T) {
	for _, theme := range []string{themeLight, themeDark, themeGitHubLight, themeOneDarkProFlat} {
		t.Run(theme, func(t *testing.T) {
			st, _, _ := newTopicVizState(t)
			prefs := st.Prefs.Peek()
			prefs.Theme = theme
			st.Prefs.Set(prefs)

			tt := ui.NewTester(func() { Root(st) }, 1380, 900)
			tt.Frame()
			if !tt.HasText("分区分布可视化") || !tt.HasText("分区消息量") {
				t.Errorf("theme %s: topic viz missing; texts=%q", theme, tt.Texts())
			}
			checkClean(t, tt)
			tt.Close()

			st2, _, _ := newGroupVizState(t)
			prefs2 := st2.Prefs.Peek()
			prefs2.Theme = theme
			st2.Prefs.Set(prefs2)
			tt2 := ui.NewTester(func() { Root(st2) }, 1380, 900)
			tt2.Frame()
			if err := tt2.Click("收起或展开消费组可视化"); err != nil {
				t.Errorf("theme %s: expand group viz: %v", theme, err)
			}
			tt2.Frame()
			if !tt2.HasText("消费组可视化") || !tt2.HasText("成员分配泳道") {
				t.Errorf("theme %s: group viz missing; texts=%q", theme, tt2.Texts())
			}
			checkClean(t, tt2)
			tt2.Close()
		})
	}
}

// TestTopicVizGridFillsWidth guards the layout consolidation of the Topic
// visualization: the KPI top bar spreads across the full card width, the
// Broker matrix and skew summary share an equal-height two-column grid, and
// the partition volume bars stretch across the full width.
func TestTopicVizGridFillsWidth(t *testing.T) {
	st, tab, _ := newTopicVizState(t)
	tt := ui.NewTester(func() { TopicView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	broker, ok := tt.Find("Broker 矩阵面板")
	if !ok {
		t.Fatalf("broker matrix panel missing; texts=%q", tt.Texts())
	}
	skew, ok := tt.Find("倾斜摘要面板")
	if !ok {
		t.Fatalf("skew summary panel missing; texts=%q", tt.Texts())
	}
	bars, ok := tt.Find("分区消息量面板")
	if !ok {
		t.Fatalf("partition bars panel missing; texts=%q", tt.Texts())
	}
	if math.Abs(float64(broker.Y-skew.Y)) > 2 {
		t.Errorf("grid panels not aligned on one row: broker=%+v skew=%+v", broker, skew)
	}
	if broker.X >= skew.X {
		t.Errorf("skew summary should sit right of broker matrix: broker=%+v skew=%+v", broker, skew)
	}
	if math.Abs(float64(broker.W-skew.W)) > 2 {
		t.Errorf("grid columns should share the width equally: broker.W=%v skew.W=%v", broker.W, skew.W)
	}
	if math.Abs(float64(broker.H-skew.H)) > 2 {
		t.Errorf("grid columns should be equal height: broker.H=%v skew.H=%v", broker.H, skew.H)
	}
	if broker.W < 400 || skew.W < 400 {
		t.Errorf("grid columns too narrow (right side left empty?): broker.W=%v skew.W=%v", broker.W, skew.W)
	}
	if math.Abs(float64(broker.X-bars.X)) > 2 || math.Abs(float64((skew.X+skew.W)-(bars.X+bars.W))) > 2 {
		t.Errorf("grid and bar panels do not share the same full-width edges: broker=%+v skew=%+v bars=%+v", broker, skew, bars)
	}
	if bars.W < broker.W*1.8 {
		t.Errorf("partition bars panel should span the full width: bars.W=%v broker.W=%v", bars.W, broker.W)
	}

	// KPI top bar spreads from the left edge to the right half.
	first, ok := tt.Find("估算总量")
	if !ok {
		t.Fatalf("first KPI missing")
	}
	last, ok := tt.Find("水位跨度")
	if !ok {
		t.Fatalf("last KPI missing")
	}
	if math.Abs(float64(first.Y-last.Y)) > 2 {
		t.Errorf("KPI top bar wrapped: first=%+v last=%+v", first, last)
	}
	if first.X > broker.X+24 {
		t.Errorf("first KPI not aligned with the left edge: %+v vs panel %+v", first, broker)
	}
	if last.X < bars.X+bars.W*0.6 {
		t.Errorf("last KPI not spread to the right side: %+v vs panel %+v", last, bars)
	}

	// Partition bar rows stretch across the panel.
	row, ok := tt.Find("查看分区 0 消息")
	if !ok {
		t.Fatalf("partition bar row missing")
	}
	if row.W < bars.W-40 {
		t.Errorf("partition bar row does not fill the panel: row.W=%v panel.W=%v", row.W, bars.W)
	}

	// Skew diagnosis and facts live inside the skew summary panel.
	diag, ok := tt.Find("分区 0 消息占比 80.0%，存在明显倾斜")
	if !ok {
		t.Fatalf("skew diagnosis missing")
	}
	if diag.X < skew.X || diag.X+diag.W > skew.X+skew.W+1 || diag.Y < skew.Y || diag.Y+diag.H > skew.Y+skew.H+1 {
		t.Errorf("skew diagnosis outside its panel: diag=%+v panel=%+v", diag, skew)
	}
	for _, fact := range []string{"最高分区", "平均占比", "倾斜分区"} {
		r, ok := tt.Find(fact)
		if !ok {
			t.Fatalf("skew fact %q missing; texts=%q", fact, tt.Texts())
		}
		if r.X < skew.X || r.X+r.W > skew.X+skew.W+1 {
			t.Errorf("skew fact %q outside its panel: %+v panel=%+v", fact, r, skew)
		}
	}
	checkClean(t, tt)
}

// TestTopicSkewReportTableHeaderAndLastRow guards the skew diagnosis table:
// the first column keeps a minimum width so "Partition" is not truncated, the
// table fills the card width and the last row is not clipped.
func TestTopicSkewReportTableHeaderAndLastRow(t *testing.T) {
	st, tab, d := newTopicVizState(t)
	d.SkewReport.Set(&kafka.PartitionSkewReport{
		Topic: "orders", TotalCount: 110, TotalBytes: 11000, BytesKnown: true,
		Skewed: []int32{0}, Severity: kafka.SkewCritical, Hint: kafka.SkewHintKey,
		Threshold: kafka.SkewRatioThreshold, DiagnosisBasis: "count+bytes",
		CheckedAt: time.Now(),
		Partitions: []kafka.PartitionSkewItem{
			{Partition: 0, Count: 100, Bytes: 10000, HasBytes: true, CountShare: 100.0 / 110, BytesShare: 10000.0 / 11000, CountRatio: 2.7, Skewed: true, SkewCount: true},
			{Partition: 1, Count: 10, Bytes: 1000, HasBytes: true, CountShare: 10.0 / 110, BytesShare: 1000.0 / 11000, CountRatio: 0.27},
			{Partition: 2, Count: 10, Bytes: 1000, HasBytes: true, CountShare: 10.0 / 110, BytesShare: 1000.0 / 11000, CountRatio: 0.27},
		},
	})
	tt := ui.NewTester(func() { TopicView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	// The first "Partition" header belongs to the skew diagnosis table.
	header, ok := tt.Find("Partition")
	if !ok {
		t.Fatalf("Partition header missing; texts=%q", tt.Texts())
	}
	if header.W < 88 {
		t.Errorf("Partition column too narrow (truncated header?): %+v", header)
	}
	tbl, ok := tt.Find("分区倾斜明细")
	if !ok {
		t.Fatalf("skew detail table missing; texts=%q", tt.Texts())
	}
	if tbl.W < 1200 {
		t.Errorf("skew detail table does not fill the card width: %+v", tbl)
	}
	// 32px header + 1px divider + 3 rows of 26px must fit inside the table
	// rect, otherwise the bottom row is clipped.
	if minH := float32(32 + 1 + 3*26); tbl.H < minH {
		t.Errorf("skew detail table clips its last row: table.H=%v want >= %v", tbl.H, minH)
	}
	checkClean(t, tt)
}

// TestGroupVizGridAndHeartbeatSplit guards the Consumer visualization layout:
// the lag ranking and member lanes form an equal-height two-column grid that
// fills the card width, and the heartbeat header splits the window hint and
// the metrics into two columns with an explicit gap (no overlap).
func TestGroupVizGridAndHeartbeatSplit(t *testing.T) {
	st, _, gd := newGroupVizState(t)
	now := time.Now()
	gd.Heartbeat.Record("orders-group", now.Add(-10*time.Second), 100, 1000, true)
	gd.Heartbeat.Record("orders-group", now, 40, 1600, true)
	gd.HeartbeatTick.Set(1)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	// The visualization starts collapsed; expand it to inspect the grid.
	if err := tt.Click("收起或展开消费组可视化"); err != nil {
		t.Fatalf("expand group viz: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	rank, ok := tt.Find("分区 Lag 排行面板")
	if !ok {
		t.Fatalf("lag ranking panel missing; texts=%q", tt.Texts())
	}
	lanes, ok := tt.Find("成员分配泳道面板")
	if !ok {
		t.Fatalf("member lanes panel missing; texts=%q", tt.Texts())
	}
	if math.Abs(float64(rank.Y-lanes.Y)) > 2 {
		t.Errorf("grid panels not aligned on one row: rank=%+v lanes=%+v", rank, lanes)
	}
	if rank.X >= lanes.X {
		t.Errorf("member lanes should sit in the right column: rank=%+v lanes=%+v", rank, lanes)
	}
	if math.Abs(float64(rank.W-lanes.W)) > 2 {
		t.Errorf("grid columns should share the width equally: rank.W=%v lanes.W=%v", rank.W, lanes.W)
	}
	if math.Abs(float64(rank.H-lanes.H)) > 2 {
		t.Errorf("grid columns should be equal height: rank.H=%v lanes.H=%v", rank.H, lanes.H)
	}
	if lanes.W < 400 {
		t.Errorf("member lanes column too narrow (island?): %+v", lanes)
	}
	if gap := lanes.X - (rank.X + rank.W); gap < 0 || gap > 20 {
		t.Errorf("grid columns should be adjacent with the shared gap: gap=%v rank=%+v lanes=%+v", gap, rank, lanes)
	}

	// Heartbeat header: hint on the left, metrics on the right, no overlap.
	hint, ok := tt.Find("窗口：最近 5 分钟 · 样本 2 个（本地内存缓存，无需 Prometheus）")
	if !ok {
		t.Fatalf("heartbeat window hint missing; texts=%q", tt.Texts())
	}
	metrics, ok := tt.Find("TPS 60.0 条/秒 · Lag Δ -60 · 当前 Lag 40")
	if !ok {
		t.Fatalf("heartbeat metrics missing; texts=%q", tt.Texts())
	}
	if vizRectOverlap(hint, metrics) {
		t.Errorf("heartbeat hint and metrics overlap: hint=%+v metrics=%+v", hint, metrics)
	}
	if metrics.X < hint.X+hint.W {
		t.Errorf("heartbeat metrics should sit in the right column after the hint: hint=%+v metrics=%+v", hint, metrics)
	}
	if math.Abs(float64((metrics.X+metrics.W)-lanes.X-lanes.W)) > 2 {
		t.Errorf("heartbeat metrics not aligned with the card's right edge: metrics=%+v lanes=%+v", metrics, lanes)
	}
	title, _ := tt.Find("Lag / TPS 心跳")
	if hint.Y < title.Y+title.H-1 {
		t.Errorf("heartbeat hint overlaps the title row: title=%+v hint=%+v", title, hint)
	}

	// The two trend charts grow to fill the full width (each roughly half).
	lagTitle, ok := tt.Find("积压趋势（Lag）")
	if !ok {
		t.Fatalf("lag chart missing")
	}
	tpsTitle, ok := tt.Find("消费速率（TPS）")
	if !ok {
		t.Fatalf("tps chart missing")
	}
	if math.Abs(float64(lagTitle.Y-tpsTitle.Y)) > 2 {
		t.Errorf("heartbeat charts not aligned: lag=%+v tps=%+v", lagTitle, tpsTitle)
	}
	if tpsTitle.X-lagTitle.X < 400 {
		t.Errorf("heartbeat charts kept their fixed narrow widths: lag.X=%v tps.X=%v", lagTitle.X, tpsTitle.X)
	}
	checkClean(t, tt)
}

// TestHeartbeatEmptyStateCentered guards the sampling empty state: a single
// centered line (title, pill, hint) with no overlapping or stacked text.
func TestHeartbeatEmptyStateCentered(t *testing.T) {
	st, _, _ := newGroupVizState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	title, ok := tt.Find("Lag / TPS 心跳")
	if !ok {
		t.Fatalf("heartbeat title missing; texts=%q", tt.Texts())
	}
	pillRect, ok := tt.Find("采样中：等待更多数据")
	if !ok {
		t.Fatalf("heartbeat empty pill missing; texts=%q", tt.Texts())
	}
	hint, ok := tt.Find("已记录 0 个样本 · 刷新消费组列表或详情后积累 2 个以上样本自动绘制趋势折线（窗口最近 5 分钟）")
	if !ok {
		t.Fatalf("heartbeat empty hint missing; texts=%q", tt.Texts())
	}
	if math.Abs(float64(title.Y-pillRect.Y)) > 2 || math.Abs(float64(title.Y-hint.Y)) > 2 {
		t.Errorf("empty state should be a single line: title=%+v pill=%+v hint=%+v", title, pillRect, hint)
	}
	if vizRectOverlap(title, pillRect) || vizRectOverlap(pillRect, hint) || vizRectOverlap(title, hint) {
		t.Errorf("empty state texts overlap: title=%+v pill=%+v hint=%+v", title, pillRect, hint)
	}
	if title.X+title.W > pillRect.X || pillRect.X+pillRect.W > hint.X {
		t.Errorf("empty state items not laid out left to right: title=%+v pill=%+v hint=%+v", title, pillRect, hint)
	}
	// Centered inside the card content box.
	cardLeft, ok := tt.Find("orders-group")
	if !ok {
		t.Fatalf("group title missing")
	}
	cardRight, ok := tt.Find("Coordinator: #0 10.0.0.1")
	if !ok {
		t.Fatalf("coordinator missing")
	}
	leftMargin := title.X - cardLeft.X
	rightMargin := (cardRight.X + cardRight.W) - (hint.X + hint.W)
	if math.Abs(float64(leftMargin-rightMargin)) > 4 {
		t.Errorf("empty state not centered: leftMargin=%v rightMargin=%v title=%+v hint=%+v", leftMargin, rightMargin, title, hint)
	}
	checkClean(t, tt)
}

// TestSidebarSparklineGapFromLag guards the sidebar consumer group row: the
// mini sparkline keeps clear spacing from the lag number next to it.
func TestSidebarSparklineGapFromLag(t *testing.T) {
	st, _, gd := newGroupVizState(t)
	p := sampleProfile()
	markConnected(st, p.ID)
	gd.GroupsProfile.Set(p.ID)
	gd.Loaded.Set(true)
	gd.Groups.Set([]kafka.GroupSummary{{Group: "orders-group", State: "Stable", TotalLag: 777}})
	gd.SelectedGroup.Set("orders-group")
	gd.Detail.Set(&kafka.GroupDetail{
		Group: "orders-group", State: "Stable", CoordinatorID: 0, CoordinatorHost: "10.0.0.1",
		Partitions: []kafka.GroupPartitionLag{{Topic: "orders", Partition: 0, Current: 100, LogStart: 0, LogEnd: 200, Lag: 100}},
		TotalLag:   300, TotalCurrent: 175, TotalEnd: 475,
	})
	now := time.Now()
	gd.Heartbeat.Record("orders-group", now.Add(-10*time.Second), 100, 1000, true)
	gd.Heartbeat.Record("orders-group", now, 40, 1600, true)
	gd.HeartbeatTick.Set(1)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	spark, ok := tt.Find("Lag 迷你趋势")
	if !ok {
		t.Fatalf("sidebar sparkline missing; texts=%q", tt.Texts())
	}
	lag, ok := tt.Find("777")
	if !ok {
		t.Fatalf("sidebar lag number missing; texts=%q", tt.Texts())
	}
	if gap := lag.X - (spark.X + spark.W); gap < 8 {
		t.Errorf("sidebar sparkline too close to lag number: gap=%v spark=%+v lag=%+v", gap, spark, lag)
	}
	name, ok := tt.Find("orders-group")
	if !ok {
		t.Fatalf("sidebar group name missing")
	}
	if gap := spark.X - (name.X + name.W); gap < 4 {
		t.Errorf("sidebar sparkline too close to group name: gap=%v name=%+v spark=%+v", gap, name, spark)
	}
	checkClean(t, tt)
}

// TestTopicSkewReportKeepsPartitionTableIntact guards the squeeze defect:
// once the skew diagnosis report is shown above the partition table, the
// table still lays out every partition at full row height on the flat page
// instead of being compressed into a tiny clipped area.
func TestTopicSkewReportKeepsPartitionTableIntact(t *testing.T) {
	st, _, d := newTopicVizState(t)
	const partCount = 12
	parts := make([]kafka.PartitionWatermark, 0, partCount)
	for i := int32(0); i < partCount; i++ {
		parts = append(parts, kafka.PartitionWatermark{
			Partition: i, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2},
			Start: 0, End: int64(100 + i), Count: int64(1000 + i),
		})
	}
	d.Partitions.Set(parts)
	d.SkewReport.Set(&kafka.PartitionSkewReport{
		Topic: "orders", TotalCount: 2000, TotalBytes: 20000, BytesKnown: true,
		Skewed: []int32{0}, Severity: kafka.SkewWarning, Hint: kafka.SkewHintKey,
		Threshold: kafka.SkewRatioThreshold, DiagnosisBasis: "count+bytes",
		CheckedAt: time.Now(),
		Partitions: []kafka.PartitionSkewItem{
			{Partition: 0, Count: 1000, Bytes: 10000, HasBytes: true, CountShare: 50, BytesShare: 50, Skewed: true, SkewCount: true},
			{Partition: 1, Count: 100, Bytes: 1000, HasBytes: true, CountShare: 5, BytesShare: 5},
		},
	})

	tt := ui.NewTester(func() { Root(st) }, 1280, 800)
	t.Cleanup(tt.Close)
	tt.Frame()

	if !tt.HasText("分区倾斜诊断") {
		t.Fatalf("skew report missing; texts=%q", tt.Texts())
	}
	tbl, ok := tt.Find("分区水位")
	if !ok {
		t.Fatalf("partition table missing after skew report; texts=%q", tt.Texts())
	}
	wantMin := float32(49 + partCount*30 - 2)
	if tbl.H < wantMin {
		t.Errorf("partition table squeezed by skew report: rect=%+v want H>=%v", tbl, wantMin)
	}
	if !tt.HasText("111") {
		t.Errorf("last partition row missing after skew report; texts=%q", tt.Texts())
	}
	// The partition rows stay below the skew report without overlapping it.
	skew, ok := tt.Find("分区倾斜诊断")
	if !ok {
		t.Fatalf("skew report title disappeared")
	}
	if tbl.Y < skew.Y+skew.H-1 {
		t.Errorf("partition table overlaps skew report: table=%+v skew=%+v", tbl, skew)
	}
	checkClean(t, tt)
}
