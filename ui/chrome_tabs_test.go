// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestChromeTabStripShrinksWithoutScroll verifies the top tab strip has no
// horizontal scrollbar: long titles cap at 220 DIP with few tabs, shrink as
// more tabs open, stay inside the window with visible close buttons, and can
// be closed manually to give the remaining tabs more room.
func TestChromeTabStripShrinksWithoutScroll(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)

	titles := make([]string, 0, 8)
	tabs := make([]state.WorkspaceTab, 0, 8)
	for i := 0; i < 8; i++ {
		title := fmt.Sprintf("Topic · 很长的主题名称用来测试标签宽度收缩 %c", 'A'+i)
		titles = append(titles, title)
		id := fmt.Sprintf("topic:%s:shrink-%d", p.ID, i)
		tabs = append(tabs, state.WorkspaceTab{ID: id, Kind: state.TabTopic, Title: title, Topic: fmt.Sprintf("shrink-%d", i), ProfileID: p.ID})
		d := st.TopicDataFor(id, fmt.Sprintf("shrink-%d", i))
		d.Fetched.Set(true)
	}
	st.Tabs.Set(tabs[:2])
	st.ActiveTabID.Set(tabs[0].ID)

	const winW, winH float32 = 1100, 760
	tt := ui.NewTester(func() { Root(st) }, winW, winH)
	t.Cleanup(tt.Close)
	tt.Frame()

	twoWidths := make([]float32, 2)
	for i := 0; i < 2; i++ {
		r, ok := tt.Find("标签 " + titles[i])
		if !ok {
			t.Fatalf("tab %d missing with two tabs; texts=%q", i, tt.Texts())
		}
		if r.W > 221 {
			t.Errorf("two-tab width %d = %.1f, want <= 220", i, r.W)
		}
		twoWidths[i] = r.W
	}

	// Opening eight long tabs must shrink them instead of producing a
	// horizontal scrollbar or pushing tabs off the window.
	st.Tabs.Set(tabs)
	tt.Frame()
	shrunk := make([]ui.Rect, 0, len(tabs))
	for i, title := range titles {
		r, ok := tt.Find("标签 " + title)
		if !ok {
			t.Fatalf("tab %d missing after opening eight tabs; texts=%q", i, tt.Texts())
		}
		shrunk = append(shrunk, r)
		if r.W >= twoWidths[0]-1 {
			t.Errorf("tab %d width = %.1f, should shrink below two-tab width %.1f", i, r.W, twoWidths[0])
		}
		if r.W < 55.5 {
			t.Errorf("tab %d width = %.1f, below readable minimum", i, r.W)
		}
		if r.X < -0.5 || r.X+r.W > winW+0.5 {
			t.Errorf("tab %d outside window: %+v (window %.0f wide)", i, r, winW)
		}
		closeRect, ok := tt.Find("关闭 " + title)
		if !ok {
			t.Fatalf("close button for tab %d missing", i)
		}
		if closeRect.X < r.X-0.5 || closeRect.X+closeRect.W > r.X+r.W+0.5 {
			t.Errorf("close button for tab %d clipped: tab=%+v close=%+v", i, r, closeRect)
		}
	}
	// All tabs share the same title width, so shrinking should distribute
	// fairly rather than starving the last tab.
	if minW, maxW := shrunk[0].W, shrunk[0].W; true {
		for _, r := range shrunk[1:] {
			if r.W < minW {
				minW = r.W
			}
			if r.W > maxW {
				maxW = r.W
			}
		}
		if maxW-minW > 8 {
			t.Errorf("tab widths after shrink uneven: min=%.1f max=%.1f", minW, maxW)
		}
	}

	// Closing one tab manually removes it and gives the rest more width.
	if err := tt.Click("关闭 " + titles[0]); err != nil {
		t.Fatalf("close first tab: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if len(st.Tabs.Peek()) != 7 {
		t.Fatalf("tabs after manual close = %d, want 7", len(st.Tabs.Peek()))
	}
	r, ok := tt.Find("标签 " + titles[len(titles)-1])
	if !ok {
		t.Fatalf("last tab missing after close; texts=%q", tt.Texts())
	}
	if r.W <= shrunk[len(shrunk)-1].W+0.5 {
		t.Errorf("remaining tabs should grow after closing one: before=%.1f after=%.1f", shrunk[len(shrunk)-1].W, r.W)
	}
	checkClean(t, tt)
}

// TestTabStripGroupsByClusterAndSwitchesCluster verifies the top tab strip
// places every open tab of one cluster in a single visual group, keeps groups
// in first-open order, and switches the active cluster when any tab of another
// group (or the group header) is clicked.
func TestTabStripGroupsByClusterAndSwitchesCluster(t *testing.T) {
	a := sampleProfile()
	a.ID = "cluster-a"
	a.Name = "Alpha 集群"
	a.Env = kafka.EnvProd
	b := sampleProfile()
	b.ID = "cluster-b"
	b.Name = "Beta 集群"
	b.Env = kafka.EnvStaging
	st := newTestState(t, a, b)
	st.ConnStates.Set(map[string]state.ConnState{
		a.ID: {Status: state.StatusConnected, Message: "已连接"},
		b.ID: {Status: state.StatusConnected, Message: "已连接"},
	})
	st.ActiveProfileID.Set(a.ID)

	tabA1 := state.WorkspaceTab{ID: "topic:" + a.ID + ":a1", Kind: state.TabTopic, Title: "A1", Topic: "a1", ProfileID: a.ID}
	tabB1 := state.WorkspaceTab{ID: "topic:" + b.ID + ":b1", Kind: state.TabTopic, Title: "B1", Topic: "b1", ProfileID: b.ID}
	tabA2 := state.WorkspaceTab{ID: "topic:" + a.ID + ":a2", Kind: state.TabTopic, Title: "A2", Topic: "a2", ProfileID: a.ID}
	tabB2 := state.WorkspaceTab{ID: "topic:" + b.ID + ":b2", Kind: state.TabTopic, Title: "B2", Topic: "b2", ProfileID: b.ID}
	st.Tabs.Set([]state.WorkspaceTab{tabA1, tabB1, tabA2, tabB2})
	st.ActiveTabID.Set(tabA1.ID)

	tt := ui.NewTester(func() { Root(st) }, 1280, 760)
	t.Cleanup(tt.Close)
	tt.Frame()

	groupA, ok := tt.Find("标签组 " + a.Name)
	if !ok {
		t.Fatalf("cluster A group missing; texts=%q", tt.Texts())
	}
	groupB, ok := tt.Find("标签组 " + b.Name)
	if !ok {
		t.Fatalf("cluster B group missing; texts=%q", tt.Texts())
	}
	if groupA.X+groupA.W > groupB.X+0.5 {
		t.Errorf("groups out of first-open order: A=%+v B=%+v", groupA, groupB)
	}

	inside := func(tabLabel string, group ui.Rect) {
		t.Helper()
		r, ok := tt.Find(tabLabel)
		if !ok {
			t.Fatalf("%s missing; texts=%q", tabLabel, tt.Texts())
		}
		if r.X < group.X-0.5 || r.X+r.W > group.X+group.W+0.5 {
			t.Errorf("%s outside its group: tab=%+v group=%+v", tabLabel, r, group)
		}
	}
	inside("标签 A1", groupA)
	inside("标签 A2", groupA)
	inside("标签 B1", groupB)
	inside("标签 B2", groupB)
	rA1, _ := tt.Find("标签 A1")
	rA2, _ := tt.Find("标签 A2")
	rB1, _ := tt.Find("标签 B1")
	if rA1.X >= rA2.X || rA2.X >= rB1.X {
		t.Errorf("tabs of one cluster are not kept together: A1=%+v A2=%+v B1=%+v", rA1, rA2, rB1)
	}

	// Clicking a tab of another cluster switches both the active tab and the
	// active cluster.
	if err := tt.Click("标签 B2"); err != nil {
		t.Fatalf("click B2 tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "switch to cluster B via tab", func() bool {
		return st.ActiveProfileID.Peek() == b.ID && st.ActiveTabID.Peek() == tabB2.ID
	})
	if err := tt.Click("标签 A2"); err != nil {
		t.Fatalf("click A2 tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "switch back to cluster A via tab", func() bool {
		return st.ActiveProfileID.Peek() == a.ID && st.ActiveTabID.Peek() == tabA2.ID
	})

	// Clicking the group header focuses the newest tab of that cluster and
	// activates its cluster as well.
	if err := tt.Click("切换到集群 " + b.Name); err != nil {
		t.Fatalf("click B group header: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "switch to cluster B via group header", func() bool {
		return st.ActiveProfileID.Peek() == b.ID && st.ActiveTabID.Peek() == tabB2.ID
	})
	checkClean(t, tt)
}

// TestAllTabsOverlayScrollsWithManyTabs verifies the All tabs dialog stays
// within the window when dozens of tabs are open and its list scrolls so the
// last entry is reachable and clickable.
func TestAllTabsOverlayScrollsWithManyTabs(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)

	const tabCount = 50
	tabs := make([]state.WorkspaceTab, 0, tabCount)
	for i := 1; i <= tabCount; i++ {
		title := fmt.Sprintf("批量标签任务 %02d", i)
		id := fmt.Sprintf("topic:%s:all-%d", p.ID, i)
		topic := fmt.Sprintf("all-%d", i)
		tabs = append(tabs, state.WorkspaceTab{ID: id, Kind: state.TabTopic, Title: title, Topic: topic, ProfileID: p.ID})
		d := st.TopicDataFor(id, topic)
		d.Fetched.Set(true)
	}
	st.Tabs.Set(tabs)
	st.ActiveTabID.Set(tabs[0].ID)

	const winW, winH float32 = 1100, 620
	tt := ui.NewTester(func() { Root(st) }, winW, winH)
	t.Cleanup(tt.Close)
	tt.Frame()
	if err := tt.Click("全部标签"); err != nil {
		t.Fatalf("open All tabs overlay: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	panel, ok := tt.Find("全部标签面板")
	if !ok {
		t.Fatalf("All tabs panel missing; texts=%q", tt.Texts())
	}
	if panel.Y < 0 || panel.Y+panel.H > winH-statusBarHeight+0.5 {
		t.Fatalf("All tabs panel does not fit above status bar: panel=%+v winH=%.0f", panel, winH)
	}
	if !tt.HasText("共 50 个") {
		t.Errorf("tab count missing; texts=%q", tt.Texts())
	}
	lastLabel := "切换到标签 " + tabs[len(tabs)-1].Title
	if r, ok := tt.Find(lastLabel); ok && r.Y+r.H <= panel.Y+panel.H && r.Y >= panel.Y {
		t.Fatalf("last tab unexpectedly visible before scrolling: %+v panel=%+v", r, panel)
	}
	// Scroll inside the dialog list to reach the last tab.
	tt.Scroll(ui.Point{X: panel.Center().X, Y: panel.Y + panel.H - 40}, 0, 4000)
	tt.Frame()
	last, ok := tt.Find(lastLabel)
	if !ok {
		t.Fatalf("last tab row missing after scrolling; texts=%q", tt.Texts())
	}
	if last.Y < panel.Y-0.5 || last.Y+last.H > panel.Y+panel.H+0.5 || last.Y+last.H > winH-statusBarHeight+0.5 {
		t.Fatalf("last tab row not visible after scrolling: last=%+v panel=%+v winH=%.0f", last, panel, winH)
	}
	if err := tt.Click(lastLabel); err != nil {
		t.Fatalf("click last tab row: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "last tab selected", func() bool {
		return st.ActiveTabID.Peek() == tabs[len(tabs)-1].ID && !tt.HasText("搜索全部标签")
	})
	checkClean(t, tt)
}

// TestTabGroupsKeep30InterleavedClustersSeparate guards the tab-group model
// with 30 clusters that all open tabs with identical titles (orders /
// consumer-group detail): grouping must be keyed by ProfileID only, keep
// first-open group order, and select each cluster's newest tab without
// crossing clusters.
func TestTabGroupsKeep30InterleavedClustersSeparate(t *testing.T) {
	const n = 30
	profiles := make([]kafka.ClusterProfile, n)
	connStates := make(map[string]state.ConnState, n)
	for i := 0; i < n; i++ {
		p := sampleProfile()
		p.ID = fmt.Sprintf("group-%02d", i)
		p.Name = fmt.Sprintf("集群%02d", i)
		profiles[i] = p
		connStates[p.ID] = state.ConnState{Status: state.StatusConnected, Message: "已连接"}
	}
	st := newTestState(t, profiles...)
	st.ConnStates.Set(connStates)
	st.ActiveProfileID.Set(profiles[0].ID)

	var tabs []state.WorkspaceTab
	topicTabs := make(map[string]string, n)
	groupTabs := make(map[string]string, n)
	for round := 0; round < 2; round++ {
		for i := 0; i < n; i++ {
			p := profiles[i]
			if round == 0 {
				id := "topic:" + p.ID + ":orders"
				topicTabs[p.ID] = id
				tabs = append(tabs, state.WorkspaceTab{
					ID: id, Kind: state.TabTopic, Title: "Topic · orders",
					Topic: "orders", ProfileID: p.ID,
				})
				continue
			}
			id := "groups:" + p.ID
			groupTabs[p.ID] = id
			tabs = append(tabs, state.WorkspaceTab{
				ID: id, Kind: state.TabGroups, Title: "消费组详情", ProfileID: p.ID,
			})
		}
	}
	st.Tabs.Set(tabs)
	st.ActiveTabID.Set(tabs[0].ID)

	groups := groupWorkspaceTabs(tabs)
	if len(groups) != n {
		t.Fatalf("tab groups = %d, want %d", len(groups), n)
	}
	for i, g := range groups {
		if g.ProfileID != profiles[i].ID {
			t.Errorf("group %d profile = %q, want %q", i, g.ProfileID, profiles[i].ID)
		}
		count := 0
		for _, tab := range tabs {
			if tab.ProfileID == g.ProfileID {
				count++
				if tab.Title == "Topic · orders" && tab.ID != topicTabs[g.ProfileID] {
					t.Errorf("group %s mixed foreign topic tab %q", g.ProfileID, tab.ID)
				}
				if tab.Title == "消费组详情" && tab.ID != groupTabs[g.ProfileID] {
					t.Errorf("group %s mixed foreign group tab %q", g.ProfileID, tab.ID)
				}
			}
		}
		if count != 2 {
			t.Errorf("group %s has %d tabs, want 2", g.ProfileID, count)
		}
	}

	// Selecting each group header focuses the newest tab of that profile and
	// switches the active cluster; the same-titled tabs of other clusters are
	// never involved.
	collapsed := ui.NewSignal(false)
	targetProfile := ""
	tt := ui.NewTester(func() {
		ui.Button("select").OnClick(func() {
			selectWorkspaceTabGroup(st, collapsed, targetProfile)
		})
	}, 200, 80)
	t.Cleanup(tt.Close)
	for i := n - 1; i >= 0; i-- {
		p := profiles[i]
		targetProfile = p.ID
		if err := tt.Click("select"); err != nil {
			t.Fatalf("select group %s: %v", p.ID, err)
		}
		if got := st.ActiveProfileID.Peek(); got != p.ID {
			t.Fatalf("active profile after selecting group %s = %q", p.ID, got)
		}
		if got := st.ActiveTabID.Peek(); got != groupTabs[p.ID] {
			t.Errorf("active tab after selecting group %s = %q, want newest %q", p.ID, got, groupTabs[p.ID])
		}
		for j := 0; j < n; j++ {
			if profiles[j].ID == p.ID {
				continue
			}
			if _, ok := st.TabByID(topicTabs[profiles[j].ID]); !ok {
				t.Errorf("selecting group %s removed cluster %d's topic tab", p.ID, j)
			}
			if _, ok := st.TabByID(groupTabs[profiles[j].ID]); !ok {
				t.Errorf("selecting group %s removed cluster %d's group tab", p.ID, j)
			}
		}
	}
}
