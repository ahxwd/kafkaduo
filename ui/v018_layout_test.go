// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"math"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
	"mygo-kafkatool/update"
)

func withChromeGOOS(t *testing.T, name string) {
	t.Helper()
	old := chromeGOOS
	chromeGOOS = func() string { return name }
	t.Cleanup(func() { chromeGOOS = old })
}

// layoutChromeState builds a connected state with a topic tab and a broker
// overview tab so both the merged chrome row and the workspace content render.
func layoutChromeState(t *testing.T) (*state.AppState, string) {
	t.Helper()
	p := sampleProfile()
	p.Env = kafka.EnvProd
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 2}})
	st.TopicsProfile.Set(p.ID)
	st.Brokers.Set([]kafka.BrokerInfo{{ID: 1, Host: "10.0.0.1", Port: 9092, IsController: true, Source: "bootstrap"}})
	st.ProcessCPU.Set(18.0)
	st.ProcessMem.Set(142 << 20)
	b1 := state.WorkspaceTab{ID: "brokers:" + p.ID, Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID}
	b2 := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "订单主题", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{b1, b2})
	st.ActiveTabID.Set(b2.ID)
	return st, b2.ID
}

// TestGuardBorderAtWorkspaceTop verifies the 4 DIP environment guard line is
// rendered at the top of the right-hand workspace (below the merged chrome
// row) instead of across the full window, so it never clashes with the
// window-control buttons on any platform.
func TestGuardBorderAtWorkspaceTop(t *testing.T) {
	const winW, winH float32 = 1280, 820
	st, _ := layoutChromeState(t)
	tt := ui.NewTester(func() { Root(st) }, winW, winH)
	t.Cleanup(tt.Close)
	tt.Frame()

	check := func(where string, collapsed bool) {
		t.Helper()
		r, ok := tt.Find("环境警戒边框")
		if !ok {
			t.Fatalf("%s: guard border missing; texts=%q", where, tt.Texts())
		}
		if math.Abs(float64(r.Y-chromeRowHeight)) > 1 {
			t.Errorf("%s: guard border Y = %.1f, want %.1f (below merged chrome row)", where, r.Y, chromeRowHeight)
		}
		if math.Abs(float64(r.H-guardBorderHeight)) > 0.6 {
			t.Errorf("%s: guard border height = %.1f, want %.1f", where, r.H, guardBorderHeight)
		}
		if r.X < -0.5 || r.X+r.W > winW+1 {
			t.Errorf("%s: guard border outside window: %+v", where, r)
		}
		if math.Abs(float64(r.X+r.W-winW)) > 1 {
			t.Errorf("%s: guard border should end at the right window edge: %+v", where, r)
		}
		if collapsed {
			if r.X > 1 {
				t.Errorf("%s: collapsed sidebar guard should start at x=0: %+v", where, r)
			}
			if r.W < winW-1 {
				t.Errorf("%s: collapsed sidebar guard should span the full workspace: %+v", where, r)
			}
		} else {
			if r.X < 220 || r.W >= winW {
				t.Errorf("%s: expanded sidebar guard should cover only the right workspace: %+v", where, r)
			}
		}
		// The merged top row starts at y=0 and is not replaced by the guard.
		action, ok := tt.Find("新建连接")
		if !ok {
			t.Fatalf("%s: top-row action missing; texts=%q", where, tt.Texts())
		}
		if action.Y+action.H > r.Y+0.5 {
			t.Errorf("%s: top-row action overlaps guard border: action=%+v guard=%+v", where, action, r)
		}
	}
	check("topic tab", false)

	// Collapse the sidebar: the guard starts at the left edge of the window.
	if err := tt.Click("收起侧边栏"); err != nil {
		t.Fatalf("collapse sidebar: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	check("sidebar collapsed", true)

	// Settings page keeps the same workspace-top guard.
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	check("settings page", true)
	checkClean(t, tt)
}

// TestChromeLayoutSlotsFallback verifies the chrome slot fallback when the host
// reports no title-bar metrics, plus the macOS and Windows/Linux safe widths.
func TestChromeLayoutSlotsFallback(t *testing.T) {
	mac := chromeLayoutSlotsFor("darwin", ui.TitleBar{})
	if mac.Leading < 64 || mac.Leading > 72 || !mac.Fallback {
		t.Errorf("macOS zero-titlebar fallback = %+v, want leading 64..72 fallback=true", mac)
	}
	if mac.Height < chromeRowHeight {
		t.Errorf("macOS fallback height = %.1f, want >= %.1f", mac.Height, chromeRowHeight)
	}
	// A real host value wins over the fallback.
	macReal := chromeLayoutSlotsFor("darwin", ui.TitleBar{Height: 32, Left: 78, Bottom: 32})
	if macReal.Leading != 78 || macReal.Fallback {
		t.Errorf("macOS host slots = %+v, want leading 78 fallback=false", macReal)
	}
	for _, platform := range []string{"windows", "linux"} {
		slots := chromeLayoutSlotsFor(platform, ui.TitleBar{})
		if slots.Leading != 0 || slots.Trailing < 138 || !slots.Fallback {
			t.Errorf("%s zero-titlebar fallback = %+v, want leading 0 trailing >=138 fallback=true", platform, slots)
		}
		real := chromeLayoutSlotsFor(platform, ui.TitleBar{Height: 32, Right: 150})
		if real.Trailing != 150 || real.Fallback {
			t.Errorf("%s host slots = %+v, want trailing 150 fallback=false", platform, real)
		}
	}
}

// TestMergedChromeRowMacLayout verifies the macOS merged row at y=0:
// traffic lights in a 64-72px safe zone, aligned sidebar actions right of
// them, the tab strip on the same row, the workspace guard line below the row,
// and drag isolation.
func TestMergedChromeRowMacLayout(t *testing.T) {
	withChromeGOOS(t, "darwin")
	const winW, winH float32 = 1280, 820
	bar := ui.TitleBar{Height: 32, Left: 72, Bottom: 32, ControlsLeft: 12}
	slots := chromeLayoutSlotsFor("darwin", bar)
	st, _ := layoutChromeState(t)
	tt := ui.NewTester(func() { Root(st) }, winW, winH)
	t.Cleanup(tt.Close)
	tt.SetTitleBar(bar)
	tt.Frame()

	guard, ok := tt.Find("环境警戒边框")
	if !ok {
		t.Fatalf("guard border missing")
	}
	if math.Abs(float64(guard.Y-slots.Height)) > 1 {
		t.Errorf("guard border should sit directly below the merged row: guard=%+v rowHeight=%.1f", guard, slots.Height)
	}
	if guard.X < 1 || math.Abs(float64(guard.X+guard.W-winW)) > 1 {
		t.Errorf("guard border should cover only the right workspace width: %+v", guard)
	}
	const rowTop float32 = 0
	tabTitle, ok := tt.Find("订单主题")
	if !ok {
		t.Fatalf("tab title missing; texts=%q", tt.Texts())
	}
	if tabTitle.Y < rowTop-0.5 || tabTitle.Y+tabTitle.H > rowTop+slots.Height+1 {
		t.Errorf("tab title not in the merged top row: guard=%+v tab=%+v rowHeight=%.1f", guard, tabTitle, slots.Height)
	}
	// Sidebar actions sit right of the traffic-light safe zone and are
	// vertically aligned with the traffic lights (same 28x28 buttons, centered
	// 14px icons).
	action, ok := tt.Find("新建连接")
	if !ok {
		t.Fatalf("top-row new connection action missing; texts=%q", tt.Texts())
	}
	if action.X < 64 || action.X > 90 {
		t.Errorf("sidebar actions should respect the 64-72px traffic-light reserve: %+v", action)
	}
	if action.W != 28 || action.H != 28 {
		t.Errorf("top-row icon button should be 28x28: %+v", action)
	}
	toggle, ok := tt.Find("收起侧边栏")
	if !ok {
		t.Fatalf("top-row collapse action missing; texts=%q", tt.Texts())
	}
	if math.Abs(float64(toggle.Center().Y-action.Center().Y)) > 0.75 {
		t.Errorf("new connection and collapse icons are not aligned: action=%+v toggle=%+v", action, toggle)
	}
	for _, label := range []string{"关闭窗口", "最小化窗口", "最大化窗口"} {
		r, ok := tt.Find(label)
		if !ok {
			t.Fatalf("macOS control %q missing; texts=%q", label, tt.Texts())
		}
		if r.Y < rowTop-0.5 || r.Y+r.H > rowTop+slots.Height+1 {
			t.Errorf("macOS control %q outside merged row: %+v", label, r)
		}
		if r.X+r.W > action.X {
			t.Errorf("macOS control %q overlaps sidebar actions: %+v action=%+v", label, r, action)
		}
		if math.Abs(float64(r.Center().Y-action.Center().Y)) > 0.75 {
			t.Errorf("macOS control %q not vertically aligned with top-row icon buttons: control=%+v action=%+v", label, r, action)
		}
	}
	// No search icon button duplicates the sidebar search field.
	if _, ok := tt.Find("侧栏搜索"); ok {
		t.Errorf("top row should not duplicate the sidebar search icon; texts=%q", tt.Texts())
	}
	// The search field is in the sidebar header below the merged row.
	search, ok := tt.Find("搜索连接")
	if !ok {
		t.Fatalf("sidebar search field missing; texts=%q", tt.Texts())
	}
	if search.Y < slots.Height-0.5 || search.X > 40 {
		t.Errorf("sidebar search field should sit at the top of the sidebar: %+v", search)
	}
	// Tab strip follows the sidebar actions.
	if tabTitle.X <= toggle.X+toggle.W {
		t.Errorf("tab strip should follow sidebar actions: toggle=%+v tab=%+v", toggle, tabTitle)
	}
	if closeBtn, ok := tt.Find("关闭 订单主题"); !ok || closeBtn.X+closeBtn.W > winW {
		t.Errorf("tab close button overflows window: %+v ok=%v", closeBtn, ok)
	}

	// Drag isolation: blank row area drags; buttons and tabs do not.
	blank := ui.Point{X: winW - 24, Y: rowTop + 18}
	if !tt.DragRegionAt(blank) {
		t.Errorf("blank top-row segment should be a drag region at %+v", blank)
	}
	if tt.DragRegionAt(ui.Point{X: action.Center().X, Y: action.Center().Y}) {
		t.Errorf("new connection button must not be a drag region")
	}
	if tt.DragRegionAt(ui.Point{X: tabTitle.Center().X, Y: tabTitle.Center().Y}) {
		t.Errorf("tab item must not be a drag region")
	}
	checkClean(t, tt)
}

// TestMergedChromeRowWindowsLinuxLayout verifies Windows/Linux: sidebar
// actions start at x = 0, the tab strip extends to the right caption-button
// reserve, and nothing overlaps the reserved 138px slot.
func TestMergedChromeRowWindowsLinuxLayout(t *testing.T) {
	for _, platform := range []string{"windows", "linux"} {
		t.Run(platform, func(t *testing.T) {
			withChromeGOOS(t, platform)
			const winW, winH float32 = 1280, 820
			st, _ := layoutChromeState(t)
			tt := ui.NewTester(func() { Root(st) }, winW, winH)
			t.Cleanup(tt.Close)
			tt.SetTitleBar(ui.TitleBar{Height: 32, Right: 138, Bottom: 32})
			tt.Frame()

			guard, ok := tt.Find("环境警戒边框")
			if !ok {
				t.Fatalf("%s guard border missing; texts=%q", platform, tt.Texts())
			}
			slots := chromeLayoutSlotsFor(platform, ui.TitleBar{Height: 32, Right: 138, Bottom: 32})
			if math.Abs(float64(guard.Y-slots.Height)) > 1 || math.Abs(float64(guard.X+guard.W-winW)) > 1 || guard.X < 1 {
				t.Errorf("%s guard border should sit at the workspace top below the row: %+v", platform, guard)
			}
			const rowTop float32 = 0
			firstAction, ok := tt.Find("新建连接")
			if !ok {
				t.Fatalf("%s sidebar action missing; texts=%q", platform, tt.Texts())
			}
			if firstAction.X > 8 {
				t.Errorf("%s sidebar actions should start at the left edge: %+v", platform, firstAction)
			}
			toggle, ok := tt.Find("收起侧边栏")
			if !ok {
				t.Fatalf("%s sidebar toggle missing; texts=%q", platform, tt.Texts())
			}
			if math.Abs(float64(toggle.Center().Y-firstAction.Center().Y)) > 0.75 {
				t.Errorf("%s top-row icon buttons are not vertically aligned: action=%+v toggle=%+v", platform, firstAction, toggle)
			}
			if _, ok := tt.Find("侧栏搜索"); ok {
				t.Errorf("%s top row should not duplicate the sidebar search icon", platform)
			}
			tabTitle, ok := tt.Find("订单主题")
			if !ok {
				t.Fatalf("%s tab missing; texts=%q", platform, tt.Texts())
			}
			if tabTitle.Y < rowTop-0.5 || tabTitle.Y+tabTitle.H > rowTop+slots.Height+1 {
				t.Errorf("%s tab not in merged top row: guard=%+v tab=%+v", platform, guard, tabTitle)
			}
			// Everything in the top row stops before the caption reserve.
			for _, label := range []string{"新建连接", "收起侧边栏", "关闭 订单主题"} {
				r, ok := tt.Find(label)
				if !ok {
					t.Errorf("%s top-row element %q missing; texts=%q", platform, label, tt.Texts())
					continue
				}
				if r.X < 0 || r.X+r.W > winW-138+1 {
					t.Errorf("%s top-row element %q intrudes into the caption reserve: %+v", platform, label, r)
				}
			}
			// The blank tab-strip segment is draggable.
			blank := ui.Point{X: winW - 160, Y: rowTop + 18}
			if !tt.DragRegionAt(blank) {
				t.Errorf("%s blank tab-strip segment should be draggable at %+v", platform, blank)
			}
			if tt.DragRegionAt(ui.Point{X: tabTitle.Center().X, Y: tabTitle.Center().Y}) {
				t.Errorf("%s tab item must not be a drag region", platform)
			}
			checkClean(t, tt)
		})
	}
}

// TestSidebarHasNoResourceSummary verifies the sidebar no longer shows the
// old bottom node/resource summary block and the tree reaches the status bar.
func TestSidebarHasNoResourceSummary(t *testing.T) {
	st, _ := layoutChromeState(t)
	st.Health.Set(sampleClusterHealth())
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()
	for _, gone := range []string{"节点与资源摘要", "资源摘要", "Nodes & resources"} {
		if tt.HasText(gone) {
			t.Errorf("sidebar still shows %q; texts=%q", gone, tt.Texts())
		}
	}
	if !tt.HasText("搜索连接") {
		t.Fatalf("sidebar search missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func assertAnchorOrder(t *testing.T, tt *ui.Tester, winW, winH float32) {
	t.Helper()
	labels := []string{"全部标签", "通知中心", "打开设置", "锁定"}
	prevRight := float32(-1)
	for _, label := range labels {
		r, ok := tt.Find(label)
		if !ok {
			t.Fatalf("status anchor %q missing; texts=%q", label, tt.Texts())
		}
		if r.W < 24 || r.H < 24 {
			t.Errorf("status anchor %q hit target too small: %.1fx%.1f, want >=24x24", label, r.W, r.H)
		}
		if r.X <= prevRight {
			t.Errorf("status anchor %q out of order: rect=%+v previousRight=%.1f", label, r, prevRight)
		}
		if r.X < 0 || r.X+r.W > winW+0.5 {
			t.Errorf("status anchor %q overflows horizontally: %+v", label, r)
		}
		if r.Y+r.H > winH+1 || r.Y < winH-40 {
			t.Errorf("status anchor %q not pinned to the bottom: %+v", label, r)
		}
		prevRight = r.X + r.W
	}
	lock, _ := tt.Find("锁定")
	if lock.X+lock.W < winW-16 {
		t.Errorf("lock anchor should sit at the right edge: %+v", lock)
	}
}

// TestStatusBarAnchorOrderAndReachability verifies the fixed rightmost order
// [🔍] [🔔] [⚙] [🔒] and that every anchor stays clickable while a modal
// dialog is open.
func TestStatusBarAnchorOrderAndReachability(t *testing.T) {
	const winW, winH float32 = 1380, 900
	st, _ := lockTestState(t, "abcd", 0)
	tt := ui.NewTester(func() { Root(st) }, winW, winH)
	t.Cleanup(tt.Close)
	tt.Frame()
	assertAnchorOrder(t, tt, winW, winH)

	base := map[string]ui.Rect{}
	for _, l := range []string{"全部标签", "通知中心", "打开设置", "锁定"} {
		base[l], _ = tt.Find(l)
	}

	// Open a modal dialog (connection editor) and verify the same anchors
	// remain visible, fixed and clickable.
	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("open connection dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("保存连接") {
		t.Fatalf("connection dialog did not open; texts=%q", tt.Texts())
	}
	assertAnchorOrder(t, tt, winW, winH)
	for _, l := range []string{"全部标签", "通知中心", "打开设置", "锁定"} {
		r, _ := tt.Find(l)
		if math.Abs(float64(r.X-base[l].X)) > 0.5 || math.Abs(float64(r.Y-base[l].Y)) > 0.5 {
			t.Errorf("anchor %q moved under dialog: base=%+v got=%+v", l, base[l], r)
		}
	}
	shell := shellFor(st)
	if err := tt.Click("通知中心"); err != nil {
		t.Fatalf("click notification anchor under dialog: %v", err)
	}
	tt.Frame()
	if !shell.notif.open.Peek() {
		t.Errorf("notification anchor did not respond under dialog")
	}
	if err := tt.Click("关闭通知中心"); err != nil {
		t.Fatalf("close notification panel under dialog: %v", err)
	}
	tt.Frame()
	if err := tt.Click("全部标签"); err != nil {
		t.Fatalf("click all-tabs anchor under dialog: %v", err)
	}
	tt.Frame()
	if !shell.allTabsOpen.Peek() {
		t.Errorf("all-tabs anchor did not respond under dialog")
	}
	shell.allTabsOpen.Set(false)
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("click settings anchor under dialog: %v", err)
	}
	tt.Frame()
	if !st.SettingsOpen.Peek() {
		t.Errorf("settings anchor did not respond under dialog")
	}
	if err := tt.Click("锁定"); err != nil {
		t.Fatalf("click lock anchor under dialog: %v", err)
	}
	tt.Frame()
	if !st.Locked.Peek() {
		t.Errorf("lock anchor did not lock the app under dialog")
	}
	checkClean(t, tt)
}

// TestNotificationCenterAggregatesEvents verifies notifications from existing
// signals aggregate with an unread badge and can be opened, cleared and closed.
func TestNotificationCenterAggregatesEvents(t *testing.T) {
	p := sampleProfile()
	q := kafka.NewProfile()
	q.ID = "conn-bad"
	q.Name = "故障集群"
	q.BootstrapServers = "10.9.9.9:9092"
	st := newTestState(t, p, q)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	shell := shellFor(st)

	st.Update.Release.Set(&update.Release{Version: "9.9.9", Notes: "test release notes"})
	st.ConnStates.Set(map[string]state.ConnState{
		p.ID: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: 1},
		q.ID: {Status: state.StatusError, Message: "dial tcp: connection refused"},
	})
	st.MemoryReleaseNote.Set("已释放 12.0 MiB · 进程内存 200.0 MiB → 188.0 MiB")
	tt.Frame()
	if got := shell.notif.unread(); got != 3 {
		t.Fatalf("unread notifications = %d, want 3; entries=%+v", got, shell.notif.entries.Peek())
	}
	if err := tt.Click("通知中心"); err != nil {
		t.Fatalf("open notification center: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{
		"发现新版本 v9.9.9", "test release notes",
		"连接失败：故障集群", "dial tcp: connection refused",
		"已释放内存", "已释放 12.0 MiB",
	} {
		if !tt.HasText(want) {
			t.Errorf("notification center missing %q; texts=%q", want, tt.Texts())
		}
	}
	if got := shell.notif.unread(); got != 0 {
		t.Errorf("opening notification center should mark entries read, unread=%d", got)
	}
	if err := tt.Click("清空通知"); err != nil {
		t.Fatalf("clear notifications: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("暂无通知") || len(shell.notif.entries.Peek()) != 0 {
		t.Errorf("notifications not cleared; texts=%q", tt.Texts())
	}
	if err := tt.Click("关闭通知中心"); err != nil {
		t.Fatalf("close notification center: %v", err)
	}
	tt.Frame()
	if shell.notif.open.Peek() {
		t.Errorf("notification center still open")
	}
	checkClean(t, tt)
}

// TestStatusBarResourceFormatAndRelease verifies the compact RSS / CPU text on
// narrow windows and the release button feedback.
func TestStatusBarResourceFormatAndRelease(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.ProcessCPU.Set(12.0)
	st.ProcessMem.Set(88 << 20)

	tt := ui.NewTester(func() { Root(st) }, 1040, 700)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("88MB · 12%") {
		t.Errorf("narrow status bar should compact to 88MB · 12%%; texts=%q", tt.Texts())
	}
	if btn, ok := tt.Find("一键释放内存"); !ok || btn.W <= 0 {
		t.Fatalf("release button missing")
	}
	if err := tt.Click("一键释放内存"); err != nil {
		t.Fatalf("click release memory: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "memory release note", func() bool {
		note := st.MemoryReleaseNote.Peek()
		return note != "" && note != "正在释放内存…" && !st.MemoryReleaseBusy.Peek()
	})
	tt.Frame()
	if got := shellFor(st).notif.unread(); got < 1 {
		t.Errorf("memory release should add a notification, unread=%d", got)
	}
	checkClean(t, tt)
}

// TestWorkspaceFillsWidthAndNarrowLayoutNoOverflow verifies the overview cards
// fill the available width, the disk/brokers grid is 1.35fr : 1fr on wide
// windows, stacks when narrow, and narrow windows never overflow the viewport.
func TestWorkspaceFillsWidthAndNarrowLayoutNoOverflow(t *testing.T) {
	// Wide: standalone overview view at 1380px.
	wideSt, _ := layoutChromeState(t)
	wideSt.Health.Set(sampleClusterHealth())
	tab := state.WorkspaceTab{ID: "brokers:" + wideSt.ActiveProfileID.Peek(), Kind: state.TabBrokers, Title: "集群概览", ProfileID: wideSt.ActiveProfileID.Peek()}
	ttWide := ui.NewTester(func() { BrokersView(wideSt, tab) }, 1380, 900)
	t.Cleanup(ttWide.Close)
	ttWide.Frame()
	disk, ok := ttWide.Find("card:disk")
	if !ok {
		t.Fatalf("disk card missing; texts=%q", ttWide.Texts())
	}
	brokers, ok := ttWide.Find("card:brokers")
	if !ok {
		t.Fatalf("brokers card missing; texts=%q", ttWide.Texts())
	}
	health, ok := ttWide.Find("card:health")
	if !ok {
		t.Fatalf("health card missing; texts=%q", ttWide.Texts())
	}
	topics, ok := ttWide.Find("card:topics")
	if !ok {
		t.Fatalf("topics card missing; texts=%q", ttWide.Texts())
	}
	if math.Abs(float64(disk.Y-brokers.Y)) > 2 {
		t.Errorf("disk and brokers should share a row on wide windows: disk=%+v brokers=%+v", disk, brokers)
	}
	if disk.X+disk.W >= brokers.X+1 {
		t.Errorf("disk and brokers overlap horizontally: disk=%+v brokers=%+v", disk, brokers)
	}
	if disk.W <= brokers.W {
		t.Errorf("disk column should be wider than brokers (1.35fr : 1fr): disk=%.1f brokers=%.1f", disk.W, brokers.W)
	}
	ratio := disk.W / brokers.W
	if ratio < 1.2 || ratio > 1.5 {
		t.Errorf("disk:brokers width ratio = %.2f, want ~1.35", ratio)
	}
	for name, r := range map[string]ui.Rect{"health": health, "topics": topics} {
		if r.X+r.W < 1380-24 {
			t.Errorf("%s card leaves a right gap: rect=%+v", name, r)
		}
		if r.X > 20 {
			t.Errorf("%s card does not start near the left padding: rect=%+v", name, r)
		}
	}
	if disk.X+disk.W > 1380-8 || brokers.X+brokers.W > 1380-8 {
		t.Errorf("overview grid cards exceed the window padding: disk=%+v brokers=%+v", disk, brokers)
	}
	checkClean(t, ttWide)

	// Narrow root window: grid stacks, top row and status anchors stay inside.
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Health.Set(sampleClusterHealth())
	st.Brokers.Set([]kafka.BrokerInfo{{ID: 1, Host: "10.0.0.1", Port: 9092, IsController: true, Source: "bootstrap"}})
	st.ProcessCPU.Set(12.0)
	st.ProcessMem.Set(88 << 20)
	const winW, winH float32 = 1040, 680
	brokersTab := state.WorkspaceTab{ID: "brokers:" + p.ID, Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID}
	dataTab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "数据主题", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{brokersTab, dataTab})
	st.ActiveTabID.Set(brokersTab.ID)
	ttNarrow := ui.NewTester(func() { Root(st) }, winW, winH)
	t.Cleanup(ttNarrow.Close)
	ttNarrow.Frame()
	nd, ok := ttNarrow.Find("card:disk")
	if !ok {
		t.Fatalf("narrow disk card missing; texts=%q", ttNarrow.Texts())
	}
	nb, ok := ttNarrow.Find("card:brokers")
	if !ok {
		t.Fatalf("narrow brokers card missing; texts=%q", ttNarrow.Texts())
	}
	if nb.Y < nd.Y+nd.H-1 {
		t.Errorf("narrow overview should stack disk and brokers: disk=%+v brokers=%+v", nd, nb)
	}
	for _, label := range []string{"新建连接", "收起侧边栏", "侧栏底部新建文件夹", "关闭 数据主题", "关闭 集群概览", "全部标签", "通知中心", "打开设置"} {
		r, ok := ttNarrow.Find(label)
		if !ok {
			// Tab close labels may be clipped; only the visible tab controls are required.
			if label == "关闭 数据主题" || label == "关闭 集群概览" {
				continue
			}
			t.Errorf("narrow layout missing %q; texts=%q", label, ttNarrow.Texts())
			continue
		}
		if r.X < -0.5 || r.X+r.W > winW+1 {
			t.Errorf("narrow layout element %q overflows viewport width: %+v", label, r)
		}
	}
	if !ttNarrow.HasText("88MB · 12%") {
		t.Errorf("narrow status bar missing compact resource text; texts=%q", ttNarrow.Texts())
	}
	assertAnchorOrderExceptLock(t, ttNarrow, winW, winH)
	checkClean(t, ttNarrow)
}

func assertAnchorOrderExceptLock(t *testing.T, tt *ui.Tester, winW, winH float32) {
	t.Helper()
	prevRight := float32(-1)
	for _, label := range []string{"全部标签", "通知中心", "打开设置"} {
		r, ok := tt.Find(label)
		if !ok {
			t.Fatalf("status anchor %q missing; texts=%q", label, tt.Texts())
		}
		if r.X <= prevRight || r.X+r.W > winW+0.5 || r.Y+r.H > winH+1 {
			t.Errorf("status anchor %q misplaced in narrow window: %+v", label, r)
		}
		prevRight = r.X + r.W
	}
}
