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

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"
)

// Geometry helpers for layout regression tests. Coordinates come from
// ui.Tester.Find (logical DIPs in the window viewport, origin top-left), which
// are the same Rect values the view layout produces. On Windows/Linux the
// system-drawn caption buttons are not part of the app view tree, so their
// reserved slot is the Rect derived from chromeLayoutSlotsFor (right edge
// width slots.Trailing, merged row height); the macOS traffic-light buttons
// are app-drawn and read directly from the tree as well as checked against
// their slot.

func geomMustRect(t *testing.T, tt *ui.Tester, label string) ui.Rect {
	t.Helper()
	r, ok := tt.Find(label)
	if !ok {
		t.Fatalf("geometry control %q not found; texts=%q", label, tt.Texts())
	}
	return r
}

func geomRectValid(r ui.Rect) bool {
	if math.IsNaN(float64(r.X)) || math.IsNaN(float64(r.Y)) || math.IsNaN(float64(r.W)) || math.IsNaN(float64(r.H)) {
		return false
	}
	return r.W > 0 && r.H > 0
}

func geomRectWithin(r ui.Rect, winW, winH float32) bool {
	if !geomRectValid(r) {
		return false
	}
	const eps = 0.75
	return r.X >= -eps && r.Y >= -eps && r.X+r.W <= winW+eps && r.Y+r.H <= winH+eps
}

// geomRectsOverlap reports a non-trivial intersection (more than 0.5 DIP in
// both axes) so touching edges are not treated as overlap.
func geomRectsOverlap(a, b ui.Rect) bool {
	if !geomRectValid(a) || !geomRectValid(b) {
		return false
	}
	ox := math.Min(float64(a.X+a.W), float64(b.X+b.W)) - math.Max(float64(a.X), float64(b.X))
	oy := math.Min(float64(a.Y+a.H), float64(b.Y+b.H)) - math.Max(float64(a.Y), float64(b.Y))
	return ox > 0.5 && oy > 0.5
}

// geomControlSlot returns the reserved window-control slot of the merged top
// row: left safety zone on macOS, right caption-button zone on Windows/Linux.
func geomControlSlot(platform string, slots chromeLayoutSlots, winW, winH, rowTop float32) ui.Rect {
	if platform == "darwin" {
		return ui.Rect{X: 0, Y: rowTop, W: slots.Leading, H: slots.Height}
	}
	return ui.Rect{X: winW - slots.Trailing, Y: rowTop, W: slots.Trailing, H: slots.Height}
}

func geomStatusAnchors(tt *ui.Tester) []ui.Rect {
	var out []ui.Rect
	for _, label := range []string{"全部标签", "通知中心", "打开设置", "锁定"} {
		if r, ok := tt.Find(label); ok {
			out = append(out, r)
		}
	}
	return out
}

// TestGeometryWindowControlsAndTabsMergedRow is the layout contract regression:
// the merged top row starts at y=0, the guard line sits at the top of the
// right-hand workspace below it, window controls and tabs share the row
// without intersecting, sibling controls have zero overlap, icons align, and
// every visible key control stays inside the viewport on all three platforms
// and the 1280x720 / 1440x900 / 1600x900 viewports.
func TestGeometryWindowControlsAndTabsMergedRow(t *testing.T) {
	viewports := []struct {
		w, h float32
	}{
		{1280, 720}, // narrow squeeze
		{1440, 900}, // regular desktop
		{1600, 900}, // wide desktop
	}
	platforms := []struct {
		name string
		bar  ui.TitleBar
	}{
		{"darwin", ui.TitleBar{Height: 32, Left: 72, Bottom: 32, ControlsLeft: 12}},
		{"windows", ui.TitleBar{Height: 32, Right: 138, Bottom: 32}},
		{"linux", ui.TitleBar{Height: 32, Right: 138, Bottom: 32}},
	}
	for _, platform := range platforms {
		for _, vp := range viewports {
			name := fmt.Sprintf("%s-%dx%d", platform.name, int(vp.w), int(vp.h))
			t.Run(name, func(t *testing.T) {
				withChromeGOOS(t, platform.name)
				st, _ := layoutChromeState(t)
				tt := ui.NewTester(func() { Root(st) }, vp.w, vp.h)
				t.Cleanup(tt.Close)
				tt.SetTitleBar(platform.bar)
				tt.Frame()

				slots := chromeLayoutSlotsFor(platform.name, platform.bar)
				const rowTop float32 = 0
				// 1) Guard line: top of the right-hand workspace, directly
				// below the merged chrome row, ending at the window's right
				// edge and never crossing the window controls.
				guard := geomMustRect(t, tt, "环境警戒边框")
				if math.Abs(float64(guard.Y-slots.Height)) > 1 {
					t.Fatalf("%s guard border Y = %.1f, want %.1f (workspace top below merged row)", platform.name, guard.Y, slots.Height)
				}
				if math.Abs(float64(guard.H-guardBorderHeight)) > 0.6 {
					t.Fatalf("%s guard border height = %.1f, want %.1f", platform.name, guard.H, guardBorderHeight)
				}
				if guard.X < 1 || math.Abs(float64(guard.X+guard.W-vp.w)) > 1 {
					t.Fatalf("%s guard border should span only the right workspace up to the window edge: %+v", platform.name, guard)
				}
				slot := geomControlSlot(platform.name, slots, vp.w, vp.h, rowTop)
				if geomRectsOverlap(guard, slot) {
					t.Errorf("%s guard border overlaps window-control slot: guard=%+v slot=%+v", platform.name, guard, slot)
				}

				// 2) Key visible controls: valid size and fully inside viewport.
				labels := []string{
					"新建连接", "收起侧边栏", "侧栏底部新建文件夹",
					"标签 集群概览", "标签 订单主题", "关闭 集群概览", "关闭 订单主题",
					"全部标签", "通知中心", "打开设置", "一键释放内存", "status:resource",
				}
				if platform.name == "darwin" {
					labels = append(labels, "关闭窗口", "最小化窗口", "最大化窗口")
				}
				rects := map[string]ui.Rect{}
				for _, l := range labels {
					r := geomMustRect(t, tt, l)
					rects[l] = r
					if !geomRectValid(r) {
						t.Errorf("control %q has non-positive size: %+v", l, r)
					}
					if !geomRectWithin(r, vp.w, vp.h) {
						t.Errorf("control %q outside viewport %.0fx%.0f: %+v", l, vp.w, vp.h, r)
					}
				}

				// 3) Merged top row: actions, tabs and controls stay in the
				// row's height; the sidebar search icon is not duplicated in
				// the top row.
				if _, ok := tt.Find("侧栏搜索"); ok {
					t.Errorf("%s top row should not duplicate the sidebar search icon", platform.name)
				}
				rowLabels := []string{"新建连接", "收起侧边栏", "标签 集群概览", "标签 订单主题"}
				for _, l := range rowLabels {
					r := rects[l]
					if r.Y < rowTop-0.5 || r.Y+r.H > rowTop+slots.Height+1 {
						t.Errorf("%s top-row control %q escapes the merged row: %+v", platform.name, l, r)
					}
				}
				// Icon buttons share the same 28x28 size and vertical center;
				// on macOS the traffic-light dots are centered on the same line.
				for _, l := range []string{"新建连接", "收起侧边栏"} {
					r := rects[l]
					if r.W != 28 || r.H != 28 {
						t.Errorf("%s top-row icon button %q should be 28x28: %+v", platform.name, l, r)
					}
				}
				if math.Abs(float64(rects["新建连接"].Center().Y-rects["收起侧边栏"].Center().Y)) > 0.75 {
					t.Errorf("%s top-row icon buttons are misaligned: new=%+v toggle=%+v", platform.name, rects["新建连接"], rects["收起侧边栏"])
				}
				// 4) Control slot vs tabs/sidebar actions: zero intersection.
				tabLabels := []string{"标签 集群概览", "标签 订单主题"}
				for _, l := range tabLabels {
					r := rects[l]
					if geomRectsOverlap(r, slot) {
						t.Errorf("%s: tab %q intersects window-control slot %+v: tab=%+v", platform.name, l, slot, r)
					}
				}
				for _, l := range []string{"新建连接", "收起侧边栏"} {
					r := rects[l]
					if geomRectsOverlap(r, slot) {
						t.Errorf("%s: sidebar action %q intersects control slot: action=%+v slot=%+v", platform.name, l, r, slot)
					}
					for _, tl := range tabLabels {
						if geomRectsOverlap(r, rects[tl]) {
							t.Errorf("%s: sidebar action %q overlaps tab %q: action=%+v tab=%+v", platform.name, l, tl, r, rects[tl])
						}
					}
				}
				if platform.name == "darwin" {
					// Traffic lights sit inside the left safe slot and left of
					// the sidebar actions / tabs, aligned vertically.
					for _, l := range []string{"关闭窗口", "最小化窗口", "最大化窗口"} {
						r := rects[l]
						if r.X < 0 || r.X+r.W > slot.X+slot.W+0.5 {
							t.Errorf("macOS control %q escapes the left safe slot %+v: %+v", l, slot, r)
						}
						for _, other := range []string{"标签 集群概览", "标签 订单主题", "新建连接", "收起侧边栏"} {
							if geomRectsOverlap(r, rects[other]) {
								t.Errorf("macOS control %q overlaps %q: %+v vs %+v", l, other, r, rects[other])
							}
						}
						if math.Abs(float64(r.Center().Y-rects["新建连接"].Center().Y)) > 0.75 {
							t.Errorf("macOS control %q is not vertically aligned with top-row icons: control=%+v action=%+v", l, r, rects["新建连接"])
						}
					}
					if rects["新建连接"].X < 64 || rects["新建连接"].X > 90 {
						t.Errorf("macOS sidebar actions should respect the 64-72px traffic-light reserve: %+v", rects["新建连接"])
					}
				} else {
					// Windows/Linux: native caption buttons are system-drawn;
					// all view-drawn top-row controls must end left of the
					// reserved slot and never enter it.
					for _, l := range []string{"新建连接", "收起侧边栏", "标签 集群概览", "标签 订单主题", "关闭 集群概览", "关闭 订单主题"} {
						r := rects[l]
						if r.X+r.W > slot.X+0.5 {
							t.Errorf("%s: %q enters the right caption slot %+v: %+v", platform.name, l, slot, r)
						}
					}
				}

				// 5) Sibling zero-overlap matrix.
				assertNoPairOverlap(t, "tabs", rects, []string{"标签 集群概览", "标签 订单主题"})
				assertNoPairOverlap(t, "tab close buttons", rects, []string{"关闭 集群概览", "关闭 订单主题"})
				assertNoPairOverlap(t, "sidebar actions", rects, []string{"新建连接", "收起侧边栏"})
				if platform.name == "darwin" {
					assertNoPairOverlap(t, "macOS controls", rects, []string{"关闭窗口", "最小化窗口", "最大化窗口"})
				}
				// Status resource area, release button and anchors: zero overlap
				// and ordered from left to right.
				if geomRectsOverlap(rects["status:resource"], rects["一键释放内存"]) {
					t.Errorf("resource text overlaps release button: %+v vs %+v", rects["status:resource"], rects["一键释放内存"])
				}
				if geomRectsOverlap(rects["一键释放内存"], rects["全部标签"]) {
					t.Errorf("release button overlaps anchor group: %+v vs %+v", rects["一键释放内存"], rects["全部标签"])
				}
				// The inline folder creation button stays at the bottom of the
				// sidebar, clear of the status anchors.
				for _, anchor := range geomStatusAnchors(tt) {
					if geomRectsOverlap(rects["侧栏底部新建文件夹"], anchor) {
						t.Errorf("sidebar folder button overlaps status anchor: button=%+v anchor=%+v", rects["侧栏底部新建文件夹"], anchor)
					}
				}
				anchors := geomStatusAnchors(tt)
				for i := 0; i < len(anchors); i++ {
					if geomRectsOverlap(rects["一键释放内存"], anchors[i]) {
						t.Errorf("release button overlaps status anchor %d: %+v vs %+v", i, rects["一键释放内存"], anchors[i])
					}
					if i > 0 && geomRectsOverlap(anchors[i-1], anchors[i]) {
						t.Errorf("status anchors %d and %d overlap: %+v vs %+v", i-1, i, anchors[i-1], anchors[i])
					}
				}

				// 6) No extra second title-bar / context strip: workspace
				// content starts directly below the merged row + guard line.
				refreshWatermark, ok := tt.Find("刷新水位")
				if !ok {
					t.Fatalf("topic header action missing; texts=%q", tt.Texts())
				}
				contentTop := rowTop + slots.Height + guardBorderHeight
				if refreshWatermark.Y < contentTop-1 || refreshWatermark.Y > contentTop+56 {
					t.Errorf("%s: workspace content starts too low (extra title-row band?): contentTop=%.1f button=%+v", platform.name, contentTop, refreshWatermark)
				}
			})
		}
	}
}

func assertNoPairOverlap(t *testing.T, group string, rects map[string]ui.Rect, labels []string) {
	t.Helper()
	for i := 0; i < len(labels); i++ {
		for j := i + 1; j < len(labels); j++ {
			a, b := rects[labels[i]], rects[labels[j]]
			if geomRectsOverlap(a, b) {
				t.Errorf("%s %q and %q overlap: %+v vs %+v", group, labels[i], labels[j], a, b)
			}
		}
	}
}

// TestGeometryHighDPIScale checks the same merged-row invariants under a high
// DPI backing scale and interface zoom.
func TestGeometryHighDPIScale(t *testing.T) {
	const winW, winH float32 = 1440, 900
	const zoom float32 = 1.25
	for _, platform := range []string{"darwin", "windows"} {
		t.Run(platform, func(t *testing.T) {
			withChromeGOOS(t, platform)
			st, _ := layoutChromeState(t)
			tt := ui.NewTester(func() { Root(st) }, winW, winH)
			t.Cleanup(tt.Close)
			bar := ui.TitleBar{Height: 32, Left: 72, Bottom: 32}
			if platform != "darwin" {
				bar = ui.TitleBar{Height: 32, Right: 138, Bottom: 32}
			}
			tt.SetTitleBar(bar)
			tt.SetScale(1.5)
			tt.SetZoom(zoom)
			tt.Frame()

			slots := chromeLayoutSlotsFor(platform, bar)
			guard := geomMustRect(t, tt, "环境警戒边框")
			wantY := slots.Height * zoom
			if math.Abs(float64(guard.Y-wantY)) > 1.5 {
				t.Errorf("high-DPI guard border Y = %.1f, want ~%.1f below merged row", guard.Y, wantY)
			}
			if guard.X < 1 || math.Abs(float64(guard.X+guard.W-winW)) > 1.5 {
				t.Errorf("high-DPI guard border should span only the right workspace: %+v", guard)
			}
			if guard.H < guardBorderHeight {
				t.Errorf("high-DPI guard border height too small: %+v", guard)
			}
			const rowTop float32 = 0
			slot := geomControlSlot(platform, slots, winW, winH, rowTop)
			rowLabels := []string{"新建连接", "收起侧边栏", "标签 订单主题", "全部标签", "通知中心", "打开设置"}
			rects := map[string]ui.Rect{}
			for _, l := range rowLabels {
				r := geomMustRect(t, tt, l)
				rects[l] = r
				if !geomRectValid(r) {
					t.Errorf("high-DPI control %q non-positive: %+v", l, r)
					continue
				}
				if r.X < -0.75 || r.X+r.W > winW+0.75 || r.Y < -0.75 || r.Y+r.H > winH+0.75 {
					t.Errorf("high-DPI control %q outside viewport: %+v", l, r)
				}
			}
			if math.Abs(float64(rects["新建连接"].Center().Y-rects["收起侧边栏"].Center().Y)) > 1 {
				t.Errorf("high-DPI top-row icons misaligned: new=%+v toggle=%+v", rects["新建连接"], rects["收起侧边栏"])
			}
			if rects["标签 订单主题"].Y+rects["标签 订单主题"].H > guard.Y+1 {
				t.Errorf("high-DPI tab should stay in the merged row above guard: tab=%+v guard=%+v", rects["标签 订单主题"], guard)
			}
			if geomRectsOverlap(rects["标签 订单主题"], slot) {
				t.Errorf("high-DPI tab overlaps control slot: tab=%+v slot=%+v", rects["标签 订单主题"], slot)
			}
			checkClean(t, tt)
		})
	}
}

// TestInlineFolderCreationAtSidebarBottom drives folder creation from the
// bottom of the sidebar through validation errors, cancel, reopen and submit
// (no modal dialog), checks the overlap whitelist, hit reachability and
// coordinate restoration, and verifies collapsing the sidebar hides the
// creation entry.
func TestInlineFolderCreationAtSidebarBottom(t *testing.T) {
	viewports := []struct {
		name string
		w, h float32
	}{
		{"1280x720", 1280, 720},
		{"1440x900", 1440, 900},
	}
	for _, vp := range viewports {
		t.Run(vp.name, func(t *testing.T) {
			withChromeGOOS(t, "darwin")
			st, _ := layoutChromeState(t)
			tt := ui.NewTester(func() { Root(st) }, vp.w, vp.h)
			t.Cleanup(tt.Close)
			tt.SetTitleBar(ui.TitleBar{Height: 32, Left: 72, Bottom: 32, ControlsLeft: 12})
			tt.Frame()

			keyLabels := []string{"新建连接", "收起侧边栏", "标签 集群概览", "标签 订单主题", "全部标签", "通知中心", "打开设置"}
			before := map[string]ui.Rect{}
			for _, l := range keyLabels {
				before[l] = geomMustRect(t, tt, l)
			}
			footerBefore := geomMustRect(t, tt, "侧栏底部新建文件夹")
			guard := geomMustRect(t, tt, "环境警戒边框")
			// The creation button lives at the very bottom of the sidebar,
			// above the status bar and left of the workspace guard line.
			if footerBefore.Y < vp.h/2 || footerBefore.X+footerBefore.W > guard.X+1 {
				t.Errorf("folder creation button should sit at the sidebar bottom (%s): button=%+v guard=%+v", vp.name, footerBefore, guard)
			}

			// Open the inline creator from the sidebar bottom button.
			if err := tt.Click("侧栏底部新建文件夹"); err != nil {
				t.Fatalf("open inline folder creator: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if !tt.HasText("文件夹名称") || !tt.HasText("最多支持 3 层嵌套，用 / 分隔") {
				t.Fatalf("inline folder creator did not open; texts=%q", tt.Texts())
			}
			if tt.HasText("文件夹用于按环境、团队或项目对连接分组") {
				t.Errorf("folder creation should not open a modal dialog; texts=%q", tt.Texts())
			}
			// Opening the inline creator must not shift the top row, tabs or
			// status anchors (only the sidebar tree shrinks).
			assertGeomRectsSame(t, "after open", before, func(l string) ui.Rect { return geomMustRect(t, tt, l) })

			// Empty input validation.
			if err := tt.Click("保存"); err != nil {
				t.Fatalf("save empty folder name: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if !tt.HasText("文件夹名称不能为空") {
				t.Errorf("missing empty folder validation; texts=%q", tt.Texts())
			}
			if !tt.HasText("文件夹名称") {
				t.Fatalf("inline form closed on validation failure; texts=%q", tt.Texts())
			}

			// Overlong input validation (41 runes > 40 rune limit).
			if err := tt.Click("文件夹名称"); err != nil {
				t.Fatalf("focus folder name: %v (texts=%q)", err, tt.Texts())
			}
			tt.Key(ui.Cmd, ui.KeyA)
			tt.Type(strings.Repeat("长", 41))
			tt.Frame()
			if err := tt.Click("保存"); err != nil {
				t.Fatalf("save overlong folder name: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if !tt.HasText("文件夹名称不能超过 40 个字符") {
				t.Errorf("missing overlong folder validation; texts=%q", tt.Texts())
			}

			// Overlap whitelist while the inline form is open: the input and
			// its buttons stay inside the sidebar, above the status bar and
			// clear of the rightmost status anchors; they never overlap each
			// other.
			nameInput := geomMustRect(t, tt, "文件夹名称")
			cancel := geomMustRect(t, tt, "取消")
			save := geomMustRect(t, tt, "保存")
			for label, r := range map[string]ui.Rect{"input": nameInput, "取消": cancel, "保存": save} {
				if !geomRectValid(r) || !geomRectWithin(r, vp.w, vp.h) {
					t.Errorf("inline form %s outside viewport: %+v", label, r)
				}
				if r.X < 0 || r.X+r.W > guard.X+1 {
					t.Errorf("inline form %s should stay inside the sidebar (guard.X=%.1f): %+v", label, guard.X, r)
				}
				for _, anchor := range geomStatusAnchors(tt) {
					if geomRectsOverlap(r, anchor) {
						t.Errorf("inline form %s overlaps status anchor %+v with %+v", label, anchor, r)
					}
				}
			}
			if geomRectsOverlap(cancel, save) {
				t.Errorf("inline form 取消 overlaps 保存: %+v vs %+v", cancel, save)
			}
			if geomRectsOverlap(nameInput, cancel) || geomRectsOverlap(nameInput, save) {
				t.Errorf("inline form input overlaps buttons: input=%+v cancel=%+v save=%+v", nameInput, cancel, save)
			}
			for _, anchor := range geomStatusAnchors(tt) {
				if !geomRectValid(anchor) || !geomRectWithin(anchor, vp.w, vp.h) {
					t.Errorf("status anchor under inline form invalid/outside: %+v", anchor)
				}
			}

			// No modal backdrop: switching tabs still works while the inline
			// form is open, and the form stays open (not lost).
			activeBefore := st.ActiveTabID.Peek()
			if err := tt.Click("标签 集群概览"); err != nil {
				t.Fatalf("switch tab while inline folder form open: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if st.ActiveTabID.Peek() == activeBefore {
				t.Errorf("tab click was blocked by inline folder form")
			}
			if !tt.HasText("文件夹名称") {
				t.Errorf("inline folder form should stay open after tab switch; texts=%q", tt.Texts())
			}
			if err := tt.Click("标签 订单主题"); err != nil {
				t.Fatalf("switch back to topic tab: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()

			// Cancel and verify coordinate restoration.
			if err := tt.Click("取消"); err != nil {
				t.Fatalf("cancel inline folder form: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if tt.HasText("文件夹名称") {
				t.Fatalf("inline folder form still visible after cancel; texts=%q", tt.Texts())
			}
			assertGeomRectsSame(t, "after cancel", before, func(l string) ui.Rect { return geomMustRect(t, tt, l) })
			footerAfter := geomMustRect(t, tt, "侧栏底部新建文件夹")
			if math.Abs(float64(footerAfter.X-footerBefore.X)) > 0.5 || math.Abs(float64(footerAfter.Y-footerBefore.Y)) > 0.5 {
				t.Errorf("folder creation button moved after cancel: before=%+v after=%+v", footerBefore, footerAfter)
			}

			// Reopen from the sidebar bottom, submit a valid name, then switch
			// tab: the new folder exists and the inline form closes.
			if err := tt.Click("侧栏底部新建文件夹"); err != nil {
				t.Fatalf("reopen inline folder creator: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if err := tt.Click("文件夹名称"); err != nil {
				t.Fatalf("focus folder name again: %v", err)
			}
			tt.Key(ui.Cmd, ui.KeyA)
			tt.Type("质量目录")
			tt.Frame()
			if err := tt.Click("保存"); err != nil {
				t.Fatalf("save valid folder: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if !st.FolderExists("质量目录") {
				t.Errorf("folder 质量目录 not created: %v", st.FolderList())
			}
			if tt.HasText("文件夹名称") {
				t.Errorf("inline folder form still open after valid submit; texts=%q", tt.Texts())
			}
			if !tt.HasText("展开或收起文件夹 质量目录") {
				t.Errorf("new folder row missing from sidebar; texts=%q", tt.Texts())
			}
			assertGeomRectsSame(t, "after submit", before, func(l string) ui.Rect { return geomMustRect(t, tt, l) })
			footerAfter = geomMustRect(t, tt, "侧栏底部新建文件夹")
			if math.Abs(float64(footerAfter.Y-footerBefore.Y)) > 1 {
				t.Errorf("folder creation button moved after submit: before=%+v after=%+v", footerBefore, footerAfter)
			}

			if err := tt.Click("标签 集群概览"); err != nil {
				t.Fatalf("switch tab after folder creation: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if got := st.ActiveTabID.Peek(); got != "brokers:"+st.ActiveProfileID.Peek() {
				t.Errorf("active tab after switch = %q, want brokers tab", got)
			}
			checkClean(t, tt)
		})
	}
}

// TestSidebarCollapsedHidesFolderCreation verifies that collapsing the sidebar
// removes folder creation completely (top row has no folder action and the
// bottom inline creator is hidden), and expanding restores it.
func TestSidebarCollapsedHidesFolderCreation(t *testing.T) {
	withChromeGOOS(t, "darwin")
	st, _ := layoutChromeState(t)
	const winW, winH float32 = 1280, 720
	tt := ui.NewTester(func() { Root(st) }, winW, winH)
	t.Cleanup(tt.Close)
	tt.SetTitleBar(ui.TitleBar{Height: 32, Left: 72, Bottom: 32, ControlsLeft: 12})
	tt.Frame()

	if err := tt.Click("侧栏底部新建文件夹"); err != nil {
		t.Fatalf("open inline folder creator: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("文件夹名称") {
		t.Fatalf("inline folder form did not open; texts=%q", tt.Texts())
	}
	if err := tt.Click("收起侧边栏"); err != nil {
		t.Fatalf("collapse sidebar: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, gone := range []string{"文件夹名称", "侧栏底部新建文件夹", "收起侧边栏", "搜索连接"} {
		if _, ok := tt.Find(gone); ok || tt.HasText(gone) {
			t.Errorf("collapsed sidebar should hide %q; texts=%q", gone, tt.Texts())
		}
	}
	if _, ok := tt.Find("新建文件夹"); ok {
		t.Errorf("collapsed top row should not expose a new-folder action")
	}
	for _, want := range []string{"新建连接", "展开侧边栏"} {
		if _, ok := tt.Find(want); !ok {
			t.Errorf("collapsed top row missing %q; texts=%q", want, tt.Texts())
		}
	}
	guard := geomMustRect(t, tt, "环境警戒边框")
	if math.Abs(float64(guard.X)) > 0.5 || math.Abs(float64(guard.X+guard.W-winW)) > 1 {
		t.Errorf("collapsed workspace guard should span the full width: %+v", guard)
	}
	if err := tt.Click("展开侧边栏"); err != nil {
		t.Fatalf("expand sidebar: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	// Collapsing cancelled the unfinished inline form, so expanding shows
	// the clean creation button again (no latent editor).
	if tt.HasText("文件夹名称") {
		t.Errorf("expanding sidebar should not restore a cancelled inline folder form; texts=%q", tt.Texts())
	}
	if _, ok := tt.Find("侧栏底部新建文件夹"); !ok {
		t.Errorf("expanding sidebar should restore folder creation at the bottom; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func assertGeomRectsSame(t *testing.T, where string, before map[string]ui.Rect, read func(string) ui.Rect) {
	t.Helper()
	for label, want := range before {
		got := read(label)
		if math.Abs(float64(got.X-want.X)) > 0.5 || math.Abs(float64(got.Y-want.Y)) > 0.5 ||
			math.Abs(float64(got.W-want.W)) > 0.5 || math.Abs(float64(got.H-want.H)) > 0.5 {
			t.Errorf("%s: control %q moved: before=%+v after=%+v", where, label, want, got)
		}
	}
}

// TestGeometryHelpersDetectInjectedMisalignment is the reverse self-check:
// intentionally overlapping / off-screen synthetic controls must be flagged by
// the geometry helpers, proving the suite catches misalignment instead of
// only checking that labels exist.
func TestGeometryHelpersDetectInjectedMisalignment(t *testing.T) {
	const winW, winH float32 = 320, 180
	tt := ui.NewTester(func() {
		ui.ZStack().Style(s.Width(winW), s.Height(winH)).Children(func() {
			ui.Box().Style(s.Position(s.Absolute), s.Left(10), s.Top(20), s.Width(120), s.Height(50)).Label("probe:a")
			ui.Box().Style(s.Position(s.Absolute), s.Left(70), s.Top(40), s.Width(120), s.Height(50)).Label("probe:b")
			ui.Box().Style(s.Position(s.Absolute), s.Left(270), s.Top(20), s.Width(80), s.Height(50)).Label("probe:overflow")
		})
	}, winW, winH)
	t.Cleanup(tt.Close)
	tt.Frame()

	a := geomMustRect(t, tt, "probe:a")
	b := geomMustRect(t, tt, "probe:b")
	overflow := geomMustRect(t, tt, "probe:overflow")
	if !geomRectsOverlap(a, b) {
		t.Errorf("fault injection: injected overlap was not detected: a=%+v b=%+v", a, b)
	}
	if geomRectWithin(overflow, winW, winH) {
		t.Errorf("fault injection: injected off-screen control was not detected: %+v", overflow)
	}

	// Fault injection in the control slot: a tab placed inside the reserved
	// macOS sample slot must intersect the slot; an injected offset of the
	// traffic lights outside the slot must be reported by geomRectWithin.
	slots := chromeLayoutSlotsFor("darwin", ui.TitleBar{Height: 32, Left: 72})
	slot := geomControlSlot("darwin", slots, winW, winH, 4)
	badTab := ui.Rect{X: 20, Y: 6, W: 100, H: 24}
	if !geomRectsOverlap(badTab, slot) {
		t.Errorf("fault injection: tab inside reserved slot was not detected: tab=%+v slot=%+v", badTab, slot)
	}
	badControls := ui.Rect{X: winW - 20, Y: 6, W: 40, H: 12}
	if geomRectWithin(badControls, winW, winH) {
		t.Errorf("fault injection: off-screen macOS control was not detected: %+v", badControls)
	}
}

// TestNewFolderDialogFaultInjectionOversizedPanel checks that a synthetic
// oversized folder-creation panel which reaches into the status-bar anchor
// area is flagged by the same overlap rule used by the inline form test (no
// reliance on label lookup alone).
func TestNewFolderDialogFaultInjectionOversizedPanel(t *testing.T) {
	const winW, winH float32 = 640, 320
	tt := ui.NewTester(func() {
		ui.ZStack().Style(s.Width(winW), s.Height(winH), s.Background(s.Palette.Background)).Children(func() {
			ui.Box().Style(
				s.Position(s.Absolute), s.Left(120), s.Top(60), s.Width(560), s.Height(280),
				s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
			).Label("probe:oversized-dialog").Children(func() {
				ui.Button("保存").Label("probe:save").Style(s.Position(s.Absolute), s.Left(400), s.Top(240), s.Width(140), s.Height(28))
			})
			ui.Button("").Label("probe:anchor").Style(
				s.Position(s.Absolute), s.Left(winW-60), s.Top(winH-34), s.Width(48), s.Height(28),
			)
		})
	}, winW, winH)
	t.Cleanup(tt.Close)
	tt.Frame()

	save := geomMustRect(t, tt, "probe:save")
	anchor := geomMustRect(t, tt, "probe:anchor")
	if !geomRectsOverlap(save, anchor) {
		t.Fatalf("fault injection: oversized dialog footer should overlap status anchor: save=%+v anchor=%+v", save, anchor)
	}
	// Confirm the whitelist rule used in the real dialog test would reject it.
	if !geomRectsOverlap(save, anchor) {
		t.Errorf("overlap checker failed to reject oversized dialog")
	}
}
