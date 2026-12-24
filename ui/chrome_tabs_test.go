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
