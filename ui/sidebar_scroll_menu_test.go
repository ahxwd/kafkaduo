// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"testing"

	"github.com/egoist/mygo/ui"
)

func sidebarScrollbarPoint(tt *ui.Tester, y float32) ui.Point {
	field, ok := tt.Find("搜索连接")
	if !ok {
		// Fallback to the fixed default sidebar width's scrollbar strip.
		return ui.Point{X: 283, Y: y}
	}
	// The search field is inset by the sidebar padding from both edges; the
	// scrollbar track occupies the rightmost 14 DIPs of the sidebar.
	return ui.Point{X: field.X + field.W + 4, Y: y}
}

func visibleInSidebar(tt *ui.Tester, label string, winH float32) bool {
	r, ok := tt.Find(label)
	return ok && r.X < 300 && r.Y > 38 && r.Y+r.H < winH-28
}

// TestSidebarScrollbarContextMenu drives the right-click menu on the sidebar
// scrollbar: top/bottom scrolling, active-tab reveal, current-connection
// section jumps, cluster overview tab opening and expand/collapse all.
func TestSidebarScrollbarContextMenu(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	seedSidebarTopicsAndGroups(t, st, p)

	st.OpenTopicTab(nil, "topic-01")
	st.OpenTopicTab(nil, "topic-30")
	st.SelectTab(nil, "topic:"+p.ID+":topic-30")

	const winH float32 = 760
	tt := ui.NewTester(func() { Root(st) }, 1380, winH)
	t.Cleanup(tt.Close)
	tt.Frame()

	openMenu := func() {
		t.Helper()
		tt.RightClickAt(sidebarScrollbarPoint(tt, 300))
		tt.Frame()
		if !hasMenuItem(testMenu(tt), "回到顶部") {
			t.Fatalf("scrollbar menu did not open; menu=%q", testMenu(tt))
		}
	}

	// Right-click on the scrollbar strip over a row opens the shortcut menu
	// with every planned top-level action.
	row, ok := tt.Find("topic-01")
	if !ok {
		t.Fatalf("topic-01 row missing; texts=%q", tt.Texts())
	}
	tt.RightClickAt(sidebarScrollbarPoint(tt, row.Center().Y))
	tt.Frame()
	for _, want := range []string{"回到顶部", "回到底部", "定位当前标签", "当前连接", "全部展开", "全部收起"} {
		if !hasMenuItem(testMenu(tt), want) {
			t.Errorf("scrollbar menu missing %q; menu=%q", want, testMenu(tt))
		}
	}
	closeTestMenu(tt)

	// Bottom then top.
	openMenu()
	if err := chooseTestMenu(t, tt, "回到底部"); err != nil {
		t.Fatalf("choose scroll to bottom: %v (menu=%q)", err, testMenu(tt))
	}
	waitFor(t, tt, "sidebar scrolled to bottom", func() bool {
		return visibleInSidebar(tt, "group-30", winH)
	})
	openMenu()
	if err := chooseTestMenu(t, tt, "回到顶部"); err != nil {
		t.Fatalf("choose scroll to top: %v (menu=%q)", err, testMenu(tt))
	}
	waitFor(t, tt, "sidebar scrolled to top", func() bool {
		return visibleInSidebar(tt, "topic-01", winH)
	})

	// Collapse Topics and use the menu to reveal the active Topic tab.
	if err := tt.Click("收起或展开 Topics"); err != nil {
		t.Fatalf("collapse Topics: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if r, ok := tt.Find("topic-30"); ok && r.X < 300 {
		t.Fatalf("topic-30 should be hidden from the sidebar while Topics is collapsed: %+v", r)
	}
	openMenu()
	if err := chooseTestMenu(t, tt, "定位当前标签"); err != nil {
		t.Fatalf("choose reveal active tab: %v (menu=%q)", err, testMenu(tt))
	}
	waitFor(t, tt, "active Topic revealed in sidebar", func() bool {
		return visibleInSidebar(tt, "topic-30", winH)
	})

	// Collapse the cluster section, then use the menu to open and focus the
	// cluster overview tab while revealing its sidebar row.
	openMenu()
	if err := chooseTestMenu(t, tt, "回到顶部"); err != nil {
		t.Fatalf("scroll to top before cluster test: %v (menu=%q)", err, testMenu(tt))
	}
	tt.Frame()
	if err := tt.Click("收起或展开集群"); err != nil {
		t.Fatalf("collapse cluster section: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	openMenu()
	if err := chooseTestMenu(t, tt, "当前连接", "集群概览"); err != nil {
		t.Fatalf("choose cluster overview: %v (menu=%q)", err, testMenu(tt))
	}
	waitFor(t, tt, "cluster overview opened and located", func() bool {
		req := shellFor(st).locate.Peek()
		return st.ActiveTabID.Peek() == "brokers:"+p.ID &&
			req.Kind == sidebarLocateCluster && req.ProfileID == p.ID
	})

	// Topics quick jump expands a collapsed Topics section and scrolls to it.
	if err := tt.Click("收起或展开 Topics"); err != nil {
		t.Fatalf("collapse Topics again: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	openMenu()
	if err := chooseTestMenu(t, tt, "当前连接", "Topics"); err != nil {
		t.Fatalf("choose Topics shortcut: %v (menu=%q)", err, testMenu(tt))
	}
	waitFor(t, tt, "Topics section revealed", func() bool {
		return visibleInSidebar(tt, "topic-01", winH)
	})

	// Collapse all / expand all.
	openMenu()
	if err := chooseTestMenu(t, tt, "全部收起"); err != nil {
		t.Fatalf("choose collapse all: %v (menu=%q)", err, testMenu(tt))
	}
	waitFor(t, tt, "all connections collapsed", func() bool {
		return !tt.HasText("刷新 Topic 列表")
	})
	openMenu()
	if err := chooseTestMenu(t, tt, "全部展开"); err != nil {
		t.Fatalf("choose expand all: %v (menu=%q)", err, testMenu(tt))
	}
	waitFor(t, tt, "all connections expanded", func() bool {
		return tt.HasText("刷新 Topic 列表")
	})

	// Consumer groups quick jump expands/scrolls to the section, and a normal
	// row right-click still opens the row's own context menu.
	openMenu()
	if err := chooseTestMenu(t, tt, "当前连接", "消费组"); err != nil {
		t.Fatalf("choose consumer groups shortcut: %v (menu=%q)", err, testMenu(tt))
	}
	waitFor(t, tt, "consumer groups section revealed", func() bool {
		return visibleInSidebar(tt, "group-01", winH)
	})
	if err := tt.RightClick("group-01"); err != nil {
		t.Fatalf("right-click consumer group row: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !hasMenuItem(testMenu(tt), "复制消费组 ID") {
		t.Errorf("row context menu missing after scrollbar menu; menu=%q", testMenu(tt))
	}
	checkClean(t, tt)
}

// TestSidebarScrollbarMenuDisabledCurrentConnection verifies the current
// connection submenu is disabled when there is no active connected cluster.
func TestSidebarScrollbarMenuDisabledCurrentConnection(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1200, 700)
	t.Cleanup(tt.Close)
	tt.Frame()
	tt.RightClickAt(sidebarScrollbarPoint(tt, 300))
	tt.Frame()
	if !hasMenuItem(testMenu(tt), "回到顶部") {
		t.Fatalf("scrollbar menu did not open; menu=%q", testMenu(tt))
	}
	if err := chooseTestMenu(t, tt, "当前连接", "集群概览"); err == nil {
		t.Errorf("disabled current connection submenu should not be usable")
	}
	closeTestMenu(tt)
	tt.Frame()
	if len(st.Tabs.Peek()) != 0 {
		t.Errorf("tabs opened from disabled cluster overview: %+v", st.Tabs.Peek())
	}
	checkClean(t, tt)
}

// TestSidebarFooterShortcutMenuButton verifies the visible footer "⋯" button
// opens the same shortcut menu as right-clicking the scrollbar strip.
func TestSidebarFooterShortcutMenuButton(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tt := ui.NewTester(func() { Root(st) }, 1380, 760)
	t.Cleanup(tt.Close)
	tt.Frame()
	if err := tt.Click("打开侧边栏快捷菜单"); err != nil {
		t.Fatalf("click footer shortcut menu: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	// PopoverMenuButton draws its menu in the window instead of using the
	// native menu API, so assert the visible menu labels in the rendered text.
	for _, want := range []string{"回到顶部", "回到底部", "定位当前标签", "当前连接", "全部展开", "全部收起"} {
		if !tt.HasText(want) {
			t.Errorf("footer shortcut menu missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}
