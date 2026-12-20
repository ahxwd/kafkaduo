package uiapp

import (
	"math"
	"testing"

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
			if !tt2.HasText("消费组可视化") || !tt2.HasText("成员分配泳道") {
				t.Errorf("theme %s: group viz missing; texts=%q", theme, tt2.Texts())
			}
			checkClean(t, tt2)
			tt2.Close()
		})
	}
}
