package uiapp

import (
	"fmt"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestTopicPartitionsTableScrollsToLastPartition renders a topic with 50
// partitions (like __consumer_offsets) and verifies that the partition table
// takes the remaining height and can be scrolled to the last partition instead
// of being clipped after the first visible rows.
func TestTopicPartitionsTableScrollsToLastPartition(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "tab-topic", Kind: state.TabTopic, Title: "__consumer_offsets", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, tab.Topic)
	parts := make([]kafka.PartitionWatermark, 50)
	for i := range parts {
		parts[i] = kafka.PartitionWatermark{
			Partition: int32(i), Leader: 1, Replicas: []int32{1}, ISR: []int32{1},
			Start: 0, End: int64(100 + i), Count: int64(100 + i),
		}
	}
	d.Partitions.Set(parts)
	d.SubTab.Set(state.SubTabPartitions)

	tt := ui.NewTester(func() { TopicView(st, tab) }, 1280, 720)
	t.Cleanup(tt.Close)

	if !tt.HasText("共 50 个分区") {
		t.Fatalf("partition summary missing; texts=%q", tt.Texts())
	}
	if r, ok := tt.Find("49"); ok && r.Y+r.H <= 720 {
		t.Fatalf("partition 49 should not be visible before scrolling; rect=%+v", r)
	}
	// Scroll the partition table body down; the table sits right below its
	// header row.
	head, ok := tt.Find("Partition")
	if !ok {
		t.Fatalf("table header missing; texts=%q", tt.Texts())
	}
	bodyPoint := ui.Point{X: head.Center().X, Y: head.Y + head.H + 80}
	for i := 0; i < 6; i++ {
		tt.Scroll(bodyPoint, 0, 400)
	}
	r, ok := tt.Find("49")
	if !ok {
		t.Fatalf("partition 49 not reachable after scrolling; texts=%q", tt.Texts())
	}
	if r.Y < 0 || r.Y+r.H > 720 {
		t.Fatalf("partition 49 row is outside the window after scrolling: %+v", r)
	}
	// The last row's End Offset (149) confirms it is the right row.
	if !tt.HasText("149") {
		t.Errorf("last partition end offset missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestConfigPaneLastRowNotCoveredByStatusBar renders the whole root with a
// topic config tab containing many rows and verifies that scrolling to the end
// keeps the last config entry above the status bar.
func TestConfigPaneLastRowNotCoveredByStatusBar(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "tab-topic", Kind: state.TabTopic, Title: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, tab.Topic)
	d.SubTab.Set(state.SubTabConfigs)
	cfgs := make([]kafka.TopicConfig, 60)
	for i := range cfgs {
		name := fmt.Sprintf("config.%02d", i)
		cfgs[i] = kafka.TopicConfig{
			Name: name, Value: fmt.Sprintf("value-%02d", i), HasValue: true,
			Source: "DEFAULT_CONFIG", SourceLabel: "Default",
		}
		d.ConfigInputs[name] = ui.NewSignal(cfgs[i].Value)
	}
	d.Configs.Set(cfgs)
	d.ConfigLoaded.Set(true)

	tt := ui.NewTester(func() { Root(st) }, 1280, 800)
	t.Cleanup(tt.Close)

	first, ok := tt.Find("config.00")
	if !ok {
		t.Fatalf("first config row missing; texts=%q", tt.Texts())
	}
	pt := first.Center()
	for i := 0; i < 12; i++ {
		tt.Scroll(pt, 0, 500)
	}
	last, ok := tt.Find("config.59")
	if !ok {
		t.Fatalf("last config row missing; texts=%q", tt.Texts())
	}
	status, ok := tt.Find("Topics 0")
	if !ok {
		t.Fatalf("status bar anchor missing; texts=%q", tt.Texts())
	}
	if last.Y+last.H > status.Y {
		t.Fatalf("last config row overlaps the status bar: row=%+v status=%+v", last, status)
	}
	if last.Y < 0 {
		t.Fatalf("last config row above the window: %+v", last)
	}
	checkClean(t, tt)
}
