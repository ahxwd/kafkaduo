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
// guard border at y=0 full width, window controls and tabs share the merged
// top row without intersecting, sibling controls have zero overlap and every
// visible key control stays inside the viewport on all three platforms and the
// 1280x720 / 1440x900 / 1600x900 viewports.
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

				// 1) Top guard border: y=0, full window width, 4 DIP.
				guard := geomMustRect(t, tt, "环境警戒边框")
				if math.Abs(float64(guard.X)) > 0.5 || math.Abs(float64(guard.Y)) > 0.5 {
					t.Fatalf("guard border origin = (%.1f,%.1f), want (0,0)", guard.X, guard.Y)
				}
				if math.Abs(float64(guard.W-vp.w)) > 1 || math.Abs(float64(guard.H-guardBorderHeight)) > 0.6 {
					t.Fatalf("guard border rect = %+v, want width %.0f height %.1f", guard, vp.w, guardBorderHeight)
				}
				rowTop := guard.Y + guard.H
				slots := chromeLayoutSlotsFor(platform.name, platform.bar)
				slot := geomControlSlot(platform.name, slots, vp.w, vp.h, rowTop)

				// 2) Key visible controls: valid size and fully inside viewport.
				labels := []string{
					"侧栏搜索", "新建连接", "新建文件夹", "收起侧边栏",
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

				// 3) Control slot vs tabs/sidebar actions: zero intersection.
				tabLabels := []string{"标签 集群概览", "标签 订单主题"}
				for _, l := range tabLabels {
					r := rects[l]
					if geomRectsOverlap(r, slot) {
						t.Errorf("%s: tab %q intersects window-control slot %+v: tab=%+v", platform.name, l, slot, r)
					}
					if r.Y < rowTop-0.5 || r.Y+r.H > rowTop+slots.Height+1 {
						t.Errorf("%s: tab %q not on merged top row (rowTop=%.1f height=%.1f): %+v", platform.name, l, rowTop, slots.Height, r)
					}
				}
				for _, l := range []string{"侧栏搜索", "新建连接", "新建文件夹", "收起侧边栏"} {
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
					// the sidebar actions / tabs.
					for _, l := range []string{"关闭窗口", "最小化窗口", "最大化窗口"} {
						r := rects[l]
						if r.X < 0 || r.X+r.W > slot.X+slot.W+0.5 {
							t.Errorf("macOS control %q escapes the left safe slot %+v: %+v", l, slot, r)
						}
						for _, other := range []string{"标签 集群概览", "标签 订单主题", "侧栏搜索", "新建连接", "新建文件夹", "收起侧边栏"} {
							if geomRectsOverlap(r, rects[other]) {
								t.Errorf("macOS control %q overlaps %q: %+v vs %+v", l, other, r, rects[other])
							}
						}
					}
				} else {
					// Windows/Linux: native caption buttons are system-drawn;
					// all view-drawn top-row controls must end left of the
					// reserved slot and never enter it.
					for _, l := range []string{"侧栏搜索", "新建连接", "新建文件夹", "收起侧边栏", "标签 集群概览", "标签 订单主题", "关闭 集群概览", "关闭 订单主题"} {
						r := rects[l]
						if r.X+r.W > slot.X+0.5 {
							t.Errorf("%s: %q enters the right caption slot %+v: %+v", platform.name, l, slot, r)
						}
					}
				}

				// 4) Sibling zero-overlap matrix.
				assertNoPairOverlap(t, "tabs", rects, []string{"标签 集群概览", "标签 订单主题"})
				assertNoPairOverlap(t, "tab close buttons", rects, []string{"关闭 集群概览", "关闭 订单主题"})
				assertNoPairOverlap(t, "sidebar actions", rects, []string{"侧栏搜索", "新建连接", "新建文件夹", "收起侧边栏"})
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
				anchors := geomStatusAnchors(tt)
				for i := 0; i < len(anchors); i++ {
					if geomRectsOverlap(rects["一键释放内存"], anchors[i]) {
						t.Errorf("release button overlaps status anchor %d: %+v vs %+v", i, rects["一键释放内存"], anchors[i])
					}
					if i > 0 && geomRectsOverlap(anchors[i-1], anchors[i]) {
						t.Errorf("status anchors %d and %d overlap: %+v vs %+v", i-1, i, anchors[i-1], anchors[i])
					}
				}

				// 5) No extra second title-bar / context strip: the Topic view's
				// own header starts immediately under the merged top row.
				refreshWatermark, ok := tt.Find("刷新水位")
				if !ok {
					t.Fatalf("topic header action missing; texts=%q", tt.Texts())
				}
				contentTop := rowTop + slots.Height
				if refreshWatermark.Y < contentTop-1 || refreshWatermark.Y > contentTop+48 {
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
			tt.SetZoom(1.25)
			tt.Frame()

			guard := geomMustRect(t, tt, "环境警戒边框")
			if math.Abs(float64(guard.X)) > 0.5 || math.Abs(float64(guard.Y)) > 0.5 || guard.W < winW-1 {
				t.Errorf("high-DPI guard border = %+v, want y=0 x=0 width>=%.0f", guard, winW)
			}
			rowTop := guard.Y + guard.H
			slots := chromeLayoutSlotsFor(platform, bar)
			slot := geomControlSlot(platform, slots, winW, winH, rowTop)
			for _, l := range []string{"侧栏搜索", "新建连接", "新建文件夹", "收起侧边栏", "标签 订单主题", "全部标签", "通知中心", "打开设置"} {
				r := geomMustRect(t, tt, l)
				if !geomRectValid(r) {
					t.Errorf("high-DPI control %q non-positive: %+v", l, r)
					continue
				}
				if r.X < -0.75 || r.X+r.W > winW+0.75 || r.Y < -0.75 || r.Y+r.H > winH+0.75 {
					t.Errorf("high-DPI control %q outside viewport: %+v", l, r)
				}
				if l == "标签 订单主题" && geomRectsOverlap(r, slot) {
					t.Errorf("high-DPI tab overlaps control slot: tab=%+v slot=%+v", r, slot)
				}
			}
			checkClean(t, tt)
		})
	}
}

// TestNewFolderDialogOverlapAndStateMachine drives the new-folder dialog from
// the sidebar menu through validation errors, cancel, reopen and submit, and
// checks the overlap whitelist plus hit isolation and coordinate restoration.
func TestNewFolderDialogOverlapAndStateMachine(t *testing.T) {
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

			keyLabels := []string{"侧栏搜索", "新建连接", "新建文件夹", "收起侧边栏", "标签 集群概览", "标签 订单主题", "全部标签", "通知中心", "打开设置"}
			before := map[string]ui.Rect{}
			for _, l := range keyLabels {
				before[l] = geomMustRect(t, tt, l)
			}

			// Open via the sidebar blank-area right-click menu → 新建文件夹.
			row := geomMustRect(t, tt, "展开或收起 本地测试")
			blank := ui.Point{X: row.Center().X, Y: row.Y + 300}
			if blank.Y > vp.h-90 {
				blank.Y = vp.h - 90
			}
			tt.RightClickAt(blank)
			tt.Frame()
			if err := tt.Click("新建文件夹"); err != nil {
				t.Fatalf("click 新建文件夹 from sidebar blank menu: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if !tt.HasText("文件夹用于按环境、团队或项目对连接分组") {
				t.Fatalf("new-folder dialog did not open; texts=%q", tt.Texts())
			}

			// Empty input validation.
			if err := tt.Click("保存"); err != nil {
				t.Fatalf("save empty folder name: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if !tt.HasText("文件夹名称不能为空") {
				t.Errorf("missing empty folder validation; texts=%q", tt.Texts())
			}
			if !tt.HasText("文件夹用于按环境、团队或项目对连接分组") {
				t.Fatalf("dialog closed on validation failure; texts=%q", tt.Texts())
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

			// Overlap whitelist while the dialog is open: the dimmed backdrop
			// may cover the tree / workspace, but dialog fields and footer
			// buttons must not intersect the bottom-right status anchors.
			nameInput := geomMustRect(t, tt, "文件夹名称")
			cancel := geomMustRect(t, tt, "取消")
			save := geomMustRect(t, tt, "保存")
			for label, r := range map[string]ui.Rect{"input": nameInput, "取消": cancel, "保存": save} {
				if !geomRectValid(r) || !geomRectWithin(r, vp.w, vp.h) {
					t.Errorf("dialog %s outside viewport: %+v", label, r)
				}
				for _, anchor := range geomStatusAnchors(tt) {
					if geomRectsOverlap(r, anchor) {
						t.Errorf("dialog %s overlaps status anchor %+v with %+v", label, anchor, r)
					}
				}
			}
			if geomRectsOverlap(cancel, save) {
				t.Errorf("dialog 取消 overlaps 保存: %+v vs %+v", cancel, save)
			}
			if geomRectsOverlap(nameInput, cancel) || geomRectsOverlap(nameInput, save) {
				t.Errorf("dialog input overlaps footer buttons: input=%+v cancel=%+v save=%+v", nameInput, cancel, save)
			}
			for _, anchor := range geomStatusAnchors(tt) {
				if !geomRectValid(anchor) || !geomRectWithin(anchor, vp.w, vp.h) {
					t.Errorf("status anchor under dialog invalid/outside: %+v", anchor)
				}
			}

			// Hit isolation: clicking a control underneath the modal backdrop
			// must not reach the tree / tabs; the dialog stays open.
			activeBefore := st.ActiveTabID.Peek()
			_ = tt.Click("标签 集群概览") // expected to fail with "covered"
			tt.Frame()
			if st.ActiveTabID.Peek() != activeBefore {
				t.Errorf("underlying tab received a click while dialog open: active=%q was %q", st.ActiveTabID.Peek(), activeBefore)
			}
			if !tt.HasText("文件夹用于按环境、团队或项目对连接分组") {
				t.Fatalf("dialog closed after clicking underlying control; texts=%q", tt.Texts())
			}

			// Cancel and verify coordinate restoration.
			if err := tt.Click("取消"); err != nil {
				t.Fatalf("cancel folder dialog: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if tt.HasText("文件夹用于按环境、团队或项目对连接分组") {
				t.Fatalf("folder dialog still visible after cancel; texts=%q", tt.Texts())
			}
			assertGeomRectsSame(t, "after cancel", before, func(l string) ui.Rect { return geomMustRect(t, tt, l) })

			// Reopen through the top-row action, submit a valid name, then
			// switch tab: the new folder exists and the dialog closes.
			if err := tt.Click("新建文件夹"); err != nil {
				t.Fatalf("reopen new-folder dialog: %v (texts=%q)", err, tt.Texts())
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
			if tt.HasText("文件夹用于按环境、团队或项目对连接分组") {
				t.Errorf("dialog still open after valid submit; texts=%q", tt.Texts())
			}
			assertGeomRectsSame(t, "after submit", before, func(l string) ui.Rect { return geomMustRect(t, tt, l) })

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
// oversized panel which reaches into the status-bar anchor area is flagged by
// the same overlap rule used by the dialog test (no reliance on label lookup
// alone).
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
