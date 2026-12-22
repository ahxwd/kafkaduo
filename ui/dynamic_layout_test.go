// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"math"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// Dynamic-height regression suite: cards and tables size themselves from the
// row count they actually hold, clamp long lists at the configured row caps
// and fold earlier in narrow windows, while merged chrome / guard line /
// status anchors keep their geometry.

func TestFitRowsHeightClampsAndFloors(t *testing.T) {
	cases := []struct {
		name                string
		rows, minR, maxR    int
		rowH, chrome, floor float32
		want                float32
	}{
		{"empty uses floor", 0, 1, 8, 30, 49, 82, 82},
		{"one row uses floor", 1, 1, 8, 30, 49, 82, 82},
		{"two rows grow", 2, 1, 8, 30, 49, 82, 109},
		{"exact cap", 8, 1, 8, 30, 49, 82, 289},
		{"beyond cap clamps", 50, 1, 8, 30, 49, 82, 289},
		{"max below min normalises", 3, 5, 2, 30, 49, 82, 199},
		{"min below one normalises", 0, 0, 0, 20, 10, 5, 30},
		{"explicit floor wins", 2, 1, 4, 10, 5, 80, 80},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := fitRowsHeight(tc.rows, tc.minR, tc.maxR, tc.rowH, tc.chrome, tc.floor)
			if math.Abs(float64(got-tc.want)) > 0.001 {
				t.Fatalf("fitRowsHeight(%d,%d,%d,%.0f,%.0f,%.0f) = %.1f, want %.1f",
					tc.rows, tc.minR, tc.maxR, tc.rowH, tc.chrome, tc.floor, got, tc.want)
			}
		})
	}
}

func TestFitTableHeightUsesChromeCapAndFloor(t *testing.T) {
	cases := []struct {
		name    string
		rows    int
		maxRows int
		want    float32
	}{
		{"empty collapses to floor", 0, detailTableMaxRows, tableFitMin},
		{"one row stays at floor", 1, detailTableMaxRows, tableFitMin},
		{"three rows grow", 3, detailTableMaxRows, tableFitChrome + 3*30},
		{"wide detail cap", 40, detailTableMaxRows, tableFitChrome + float32(detailTableMaxRows)*30},
		{"narrow detail cap", 40, detailTableMaxRowsNarrow, tableFitChrome + float32(detailTableMaxRowsNarrow)*30},
		{"overview wide cap", 40, overviewCardMaxRows, tableFitChrome + float32(overviewCardMaxRows)*30},
		{"overview narrow cap", 40, overviewCardMaxRowsNarrow, tableFitChrome + float32(overviewCardMaxRowsNarrow)*30},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := fitTableHeight(tc.rows, 30, 1, tc.maxRows)
			if math.Abs(float64(got-tc.want)) > 0.001 {
				t.Fatalf("fitTableHeight(%d,30,1,%d) = %.1f, want %.1f", tc.rows, tc.maxRows, got, tc.want)
			}
		})
	}
}

// overviewState builds an overview tab with the given broker and topic counts.
func overviewState(t *testing.T, brokers, topics int) (*state.AppState, state.WorkspaceTab) {
	t.Helper()
	p := sampleProfile()
	// Closed loopback port: any stray background fetch fails fast locally and
	// can never reach a real broker listening on the default Kafka port.
	p.BootstrapServers = "127.0.0.1:1"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)

	bs := make([]kafka.BrokerInfo, brokers)
	for i := range bs {
		bs[i] = kafka.BrokerInfo{
			ID: int32(i + 1), Host: fmt.Sprintf("10.0.0.%d", i+1), Port: 9092,
			IsController: i == 0, Source: "bootstrap",
		}
	}
	st.Brokers.Set(bs)

	ts := make([]kafka.TopicSummary, topics)
	for i := range ts {
		ts[i] = kafka.TopicSummary{
			Name: fmt.Sprintf("topic-%02d", i), PartitionCount: 3, MessageCount: int64(1000 + i),
		}
	}
	st.Topics.Set(ts)

	tab := state.WorkspaceTab{ID: "brokers:" + p.ID, Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	return st, tab
}

// TestOverviewCardHeightsFollowContent verifies the overview tables shrink to
// their actual row count (an empty card collapses to its hint, one row stops
// near the table floor instead of reserving the old fixed 190px box), grow
// with rows, cap at the overview row limit and step the cap down in narrow
// windows.
func TestOverviewCardHeightsFollowContent(t *testing.T) {
	windows := []struct {
		name string
		w, h float32
		cap  int
	}{
		{"wide", 1440, 900, overviewCardMaxRows},
		{"narrow", 1100, 800, overviewCardMaxRowsNarrow},
	}
	counts := []int{0, 1, 2, 6, 30}
	for _, win := range windows {
		for _, n := range counts {
			t.Run(fmt.Sprintf("%s-%d", win.name, n), func(t *testing.T) {
				st, tab := overviewState(t, n, n)
				tt := ui.NewTester(func() { BrokersView(st, tab) }, win.w, win.h)
				t.Cleanup(tt.Close)
				tt.Frame()

				cards := []struct {
					card, table, empty string
				}{
					{"card:brokers", "Broker 列表", "暂无 Broker"},
					{"card:topics", "Topic 列表", "暂无 Topic"},
				}
				for _, c := range cards {
					cardRect, ok := tt.Find(c.card)
					if !ok {
						t.Fatalf("%s card missing; texts=%q", c.card, tt.Texts())
					}
					tbl, hasTbl := tt.Find(c.table)
					if n == 0 {
						if hasTbl {
							t.Errorf("%s: empty state must not render %q: %+v", c.card, c.table, tbl)
						}
						if !tt.HasText(c.empty) {
							t.Errorf("%s: empty hint %q missing; texts=%q", c.card, c.empty, tt.Texts())
						}
						if cardRect.H > 120 {
							t.Errorf("%s: empty card should collapse, height=%.1f", c.card, cardRect.H)
						}
						continue
					}
					if !hasTbl {
						t.Fatalf("%s: table %q missing for %d rows; texts=%q", c.card, c.table, n, tt.Texts())
					}
					want := fitTableHeight(n, 30, 1, win.cap)
					if math.Abs(float64(tbl.H-want)) > 4 {
						t.Errorf("%s: %q height = %.1f for %d rows (%s), want ~%.1f",
							c.card, c.table, tbl.H, n, win.name, want)
					}
					// The card bottom hugs the table: only card padding remains.
					gapBelow := (cardRect.Y + cardRect.H) - (tbl.Y + tbl.H)
					if gapBelow < -1 || gapBelow > 40 {
						t.Errorf("%s: %.1fpx blank space below table (card=%+v table=%+v)", c.card, gapBelow, cardRect, tbl)
					}
					if n == 1 && cardRect.H >= 190 {
						t.Errorf("%s: single-row card still reserves old fixed height: %+v", c.card, cardRect)
					}
					if n == 30 && tbl.H > want+4 {
						t.Errorf("%s: long list not capped at %d rows: %.1f > %.1f", c.card, win.cap, tbl.H, want)
					}
				}
				checkClean(t, tt)
			})
		}
	}
}

// TestOverviewCardsTopAlignedAndSpacingUniform verifies that in the wide
// two-column grid the Brokers card keeps its content height instead of being
// stretched to the tall disk card, both cards start on the same row, and the
// Topics card follows the grid with the same section gap.
func TestOverviewCardsTopAlignedAndSpacingUniform(t *testing.T) {
	st, tab := overviewState(t, 1, 1)
	health := sampleClusterHealth()
	// Make the disk card tall with many log directories.
	health.Dirs = nil
	health.BrokersHealth = nil
	for i := 0; i < 10; i++ {
		dir := fmt.Sprintf("/data/kafka-logs-%02d", i)
		health.Dirs = append(health.Dirs, kafka.DiskDir{
			Broker: 1, Dir: dir, LogBytes: int64(i+1) << 30, Partitions: 20,
			TotalBytes: 100 << 30, UsableBytes: 20 << 30, UsedBytes: 80 << 30, Usage: 0.8,
		})
	}
	health.Disk = kafka.DiskSummary{
		TotalBytes: 100 << 30, UsableBytes: 20 << 30, UsedBytes: 80 << 30,
		Usage: 0.8, LogBytes: 55 << 30, CapacityKnown: true, Dirs: len(health.Dirs),
	}
	st.Health.Set(health)

	tt := ui.NewTester(func() { BrokersView(st, tab) }, 1440, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	disk, ok := tt.Find("card:disk")
	if !ok {
		t.Fatalf("disk card missing; texts=%q", tt.Texts())
	}
	brokers, ok := tt.Find("card:brokers")
	if !ok {
		t.Fatalf("brokers card missing; texts=%q", tt.Texts())
	}
	topics, ok := tt.Find("card:topics")
	if !ok {
		t.Fatalf("topics card missing; texts=%q", tt.Texts())
	}
	if math.Abs(float64(disk.Y-brokers.Y)) > 1.5 {
		t.Errorf("disk and brokers cards should start on the same row: disk=%+v brokers=%+v", disk, brokers)
	}
	if geomRectsOverlap(disk, brokers) {
		t.Errorf("disk and brokers cards overlap: disk=%+v brokers=%+v", disk, brokers)
	}
	if disk.H < brokers.H+80 {
		t.Fatalf("test setup should make disk card much taller: disk=%.1f brokers=%.1f", disk.H, brokers.H)
	}
	rowBottom := disk.Y + disk.H
	gap := topics.Y - rowBottom
	if math.Abs(float64(gap-space3)) > 2 {
		t.Errorf("gap between overview grid and topics card = %.1f, want %.1f (space3)", gap, space3)
	}
	if brokers.Y+brokers.H > topics.Y+0.5 {
		t.Errorf("brokers card should not stretch into the topics card: brokers=%+v topics=%+v", brokers, topics)
	}
	checkClean(t, tt)
}

// topicPartitionState builds a topic tab showing the partitions sub-tab with
// n partition rows.
func topicPartitionState(t *testing.T, n int) (*state.AppState, state.WorkspaceTab) {
	t.Helper()
	p := sampleProfile()
	p.BootstrapServers = "127.0.0.1:1"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "订单主题", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, tab.Topic)
	parts := make([]kafka.PartitionWatermark, n)
	for i := range parts {
		parts[i] = kafka.PartitionWatermark{
			Partition: int32(i), Leader: 1, Replicas: []int32{1}, ISR: []int32{1},
			Start: 0, End: int64(100 + i), Count: int64(100 + i),
		}
	}
	d.Partitions.Set(parts)
	d.SubTab.Set(state.SubTabPartitions)
	return st, tab
}

// TestTopicPartitionTableDynamicHeight verifies the partition table collapses
// when there are no partitions, sizes exactly to a few rows, and caps at the
// detail row limit (folding to a lower cap on narrow windows) with internal
// scrolling instead of stretching the page.
func TestTopicPartitionTableDynamicHeight(t *testing.T) {
	windows := []struct {
		name string
		w, h float32
		cap  int
	}{
		{"wide", 1440, 900, detailTableMaxRows},
		{"narrow", 1100, 760, detailTableMaxRowsNarrow},
	}
	for _, win := range windows {
		for _, n := range []int{0, 1, 4, 50} {
			t.Run(fmt.Sprintf("%s-%d", win.name, n), func(t *testing.T) {
				st, tab := topicPartitionState(t, n)
				tt := ui.NewTester(func() { TopicView(st, tab) }, win.w, win.h)
				t.Cleanup(tt.Close)
				tt.Frame()

				tbl, hasTbl := tt.Find("分区水位")
				if n == 0 {
					if hasTbl {
						t.Errorf("empty partitions must not render the table: %+v", tbl)
					}
					if !tt.HasText("暂无分区") {
						t.Errorf("missing empty partitions hint; texts=%q", tt.Texts())
					}
					return
				}
				if !hasTbl {
					t.Fatalf("partition table missing for %d partitions; texts=%q", n, tt.Texts())
				}
				want := fitTableHeight(n, 30, 1, win.cap)
				upper := want + 4
				if tbl.H > upper || tbl.H < want-4 {
					t.Errorf("partition table height for %d rows (%s) = %.1f, want ~%.1f", n, win.name, tbl.H, want)
				}
				if !tt.HasText(fmt.Sprintf("共 %d 个分区", n)) {
					t.Errorf("partition summary for %d rows missing; texts=%q", n, tt.Texts())
				}
				if n == 50 && tbl.H > tableFitChrome+float32(win.cap)*30+4 {
					t.Errorf("long partition list not capped at %d rows: %.1f", win.cap, tbl.H)
				}
				checkClean(t, tt)
			})
		}
	}
}

// groupDynamicState builds a group detail tab with memberCount members and
// partitionCount lag rows.
func groupDynamicState(t *testing.T, memberCount, partitionCount int) (*state.AppState, state.WorkspaceTab) {
	t.Helper()
	p := sampleProfile()
	p.BootstrapServers = "127.0.0.1:1"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	// Keep the profile idle (not StatusConnected) so mounting the groups view
	// uses the seeded detail instead of dialing the bootstrap address; tests
	// must never reach a real broker.
	tab := state.WorkspaceTab{ID: "groups:" + p.ID, Kind: state.TabGroups, Title: "消费组", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.GroupsProfile.Set(p.ID)
	gd.Groups.Set([]kafka.GroupSummary{{Group: "orders-group", State: "Stable", TotalLag: int64(partitionCount * 90)}})

	members := make([]kafka.GroupMember, memberCount)
	for i := range members {
		members[i] = kafka.GroupMember{
			MemberID: fmt.Sprintf("m-%d", i), ClientID: fmt.Sprintf("client-%d", i),
			ClientHost: fmt.Sprintf("10.0.0.%d", i%250+1),
		}
	}
	parts := make([]kafka.GroupPartitionLag, partitionCount)
	for i := range parts {
		parts[i] = kafka.GroupPartitionLag{
			Topic: "orders", Partition: int32(i), Current: 10, LogStart: 0, LogEnd: 100, Lag: 90,
		}
	}
	gd.SelectedGroup.Set("orders-group")
	gd.Detail.Set(&kafka.GroupDetail{
		Group: "orders-group", State: "Stable", Members: members, Partitions: parts,
		TotalLag: int64(partitionCount * 90), TotalCurrent: int64(partitionCount * 10), TotalEnd: int64(partitionCount * 100),
	})
	return st, tab
}

// TestGroupDetailTablesDynamicHeight verifies the consumer group lag table
// and member table size by row count, cap at the detail row limit, and the
// member section shows its collapsed hint / empty hint cleanly.
func TestGroupDetailTablesDynamicHeight(t *testing.T) {
	// Empty member list shows the single-line empty hint.
	st, _ := groupDynamicState(t, 0, 3)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("无活跃成员") {
		t.Errorf("empty group members hint missing; texts=%q", tt.Texts())
	}
	lag, ok := tt.Find("分区积压")
	if !ok {
		t.Fatalf("lag table missing for 3 rows; texts=%q", tt.Texts())
	}
	want := fitTableHeight(3, 30, 1, detailTableMaxRows)
	if math.Abs(float64(lag.H-want)) > 4 {
		t.Errorf("lag table height for 3 rows = %.1f, want ~%.1f", lag.H, want)
	}
	checkClean(t, tt)

	// Members expand: table height follows member count and caps.
	for _, win := range []struct {
		name string
		w, h float32
		cap  int
	}{
		{"wide", 1380, 900, detailTableMaxRows},
		{"narrow", 1100, 800, detailTableMaxRowsNarrow},
	} {
		for _, n := range []int{1, 3, 30} {
			t.Run(fmt.Sprintf("%s-members-%d", win.name, n), func(t *testing.T) {
				st, _ := groupDynamicState(t, n, 2)
				tt := ui.NewTester(func() { Root(st) }, win.w, win.h)
				t.Cleanup(tt.Close)
				tt.Frame()
				if err := tt.Click("展开或收起成员"); err != nil {
					t.Fatalf("expand members: %v (texts=%q)", err, tt.Texts())
				}
				tt.Frame()
				tbl, ok := tt.Find("消费组成员")
				if !ok {
					t.Fatalf("member table missing for %d members; texts=%q", n, tt.Texts())
				}
				want := fitTableHeight(n, 30, 1, win.cap)
				if math.Abs(float64(tbl.H-want)) > 4 {
					t.Errorf("member table height for %d rows (%s) = %.1f, want ~%.1f", n, win.name, tbl.H, want)
				}
				checkClean(t, tt)
			})
		}
	}

	// Long lag list caps at the detail row limit per window width.
	for _, win := range []struct {
		name string
		w, h float32
		cap  int
	}{
		{"wide", 1380, 900, detailTableMaxRows},
		{"narrow", 1100, 800, detailTableMaxRowsNarrow},
	} {
		t.Run(fmt.Sprintf("%s-lag-40", win.name), func(t *testing.T) {
			st, _ := groupDynamicState(t, 0, 40)
			tt := ui.NewTester(func() { Root(st) }, win.w, win.h)
			t.Cleanup(tt.Close)
			tt.Frame()
			tbl, ok := tt.Find("分区积压")
			if !ok {
				t.Fatalf("lag table missing for 40 rows; texts=%q", tt.Texts())
			}
			want := fitTableHeight(40, 30, 1, win.cap)
			if math.Abs(float64(tbl.H-want)) > 4 {
				t.Errorf("lag table height for 40 rows (%s) = %.1f, want ~%.1f", win.name, tbl.H, want)
			}
			checkClean(t, tt)
		})
	}
}

// TestNarrowWindowFourAnchorsReachableWithDynamicContent checks that even in
// a narrow window with dynamic tables active, the merged top row, 4px guard
// line and the four bottom-right status anchors stay inside the viewport,
// ordered and free of overlap.
func TestNarrowWindowFourAnchorsReachableWithDynamicContent(t *testing.T) {
	for _, platform := range []struct {
		name string
		bar  ui.TitleBar
	}{
		{"darwin", ui.TitleBar{Height: 32, Left: 72, Bottom: 32, ControlsLeft: 12}},
		{"windows", ui.TitleBar{Height: 32, Right: 138, Bottom: 32}},
	} {
		t.Run(platform.name, func(t *testing.T) {
			withChromeGOOS(t, platform.name)
			st, tab := overviewState(t, 30, 30)
			st.Health.Set(sampleClusterHealth())
			st.AppLockSet.Set(true)
			st.ProcessCPU.Set(12.0)
			st.ProcessMem.Set(88 << 20)
			st.ActiveTabID.Set(tab.ID)

			const winW, winH float32 = 1100, 760
			tt := ui.NewTester(func() { Root(st) }, winW, winH)
			t.Cleanup(tt.Close)
			tt.SetTitleBar(platform.bar)
			tt.Frame()

			slots := chromeLayoutSlotsFor(platform.name, platform.bar)
			guard := geomMustRect(t, tt, "环境警戒边框")
			if !geomRectValid(guard) || !geomRectWithin(guard, winW, winH) {
				t.Errorf("guard border invalid/outside: %+v", guard)
			}
			if math.Abs(float64(guard.H-guardBorderHeight)) > 0.6 {
				t.Errorf("guard border height = %.1f, want %.1f", guard.H, guardBorderHeight)
			}
			slot := geomControlSlot(platform.name, slots, winW, winH, 0)
			if geomRectsOverlap(guard, slot) {
				t.Errorf("guard border overlaps control slot: guard=%+v slot=%+v", guard, slot)
			}

			// Key controls stay inside the viewport.
			controls := []string{"新建连接", "收起侧边栏", "全部标签", "通知中心", "打开设置", "锁定", "一键释放内存"}
			rects := map[string]ui.Rect{}
			for _, l := range controls {
				r := geomMustRect(t, tt, l)
				rects[l] = r
				if !geomRectValid(r) || !geomRectWithin(r, winW, winH) {
					t.Errorf("control %q invalid/outside narrow viewport: %+v", l, r)
				}
				if geomRectsOverlap(r, slot) {
					t.Errorf("control %q enters the control slot: %q=%+v slot=%+v", l, l, r, slot)
				}
			}
			// Four anchors ordered left-to-right at the far right of the bar,
			// zero overlap, and none covered by the other controls.
			order := []string{"全部标签", "通知中心", "打开设置", "锁定"}
			for i, l := range order {
				if i > 0 && rects[l].X < rects[order[i-1]].X+rects[order[i-1]].W-0.5 {
					t.Errorf("status anchors out of order: %q=%+v after %q=%+v", l, rects[l], order[i-1], rects[order[i-1]])
				}
				if geomRectsOverlap(rects["一键释放内存"], rects[l]) {
					t.Errorf("release button overlaps status anchor %q: %+v vs %+v", l, rects["一键释放内存"], rects[l])
				}
			}
			// Dynamic overview cards still fit horizontally.
			for _, label := range []string{"card:health", "card:disk", "card:brokers", "card:topics"} {
				r := geomMustRect(t, tt, label)
				if r.X < -0.5 || r.X+r.W > winW+1 {
					t.Errorf("card %q overflows narrow viewport: %+v", label, r)
				}
			}
			checkClean(t, tt)
		})
	}
}
