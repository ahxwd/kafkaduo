package uiapp

import (
	"math"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// TestTitleBarIconOnlyButtonsAtFarLeft verifies the custom title bar drops the
// brand text and places icon-only settings and sidebar toggle buttons at the
// far left of the strip that also hosts the native window controls.
func TestTitleBarIconOnlyButtonsAtFarLeft(t *testing.T) {
	st := newTestState(t, sampleProfile())
	st.ActiveProfileID.Set("conn-test")
	markConnected(st, "conn-test")

	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()

	if brand, ok := tt.Find("KafkaDuo"); ok && brand.Y < windowTitleBarHeight {
		t.Errorf("title bar still shows the KafkaDuo brand: %+v", brand)
	}
	settings, ok := tt.Find("打开设置")
	if !ok {
		t.Fatalf("settings button not found; texts=%q", tt.Texts())
	}
	toggle, ok := tt.Find("收起侧边栏")
	if !ok {
		t.Fatalf("sidebar toggle not found; texts=%q", tt.Texts())
	}
	if settings.Y > 10 || toggle.Y > 10 {
		t.Errorf("title bar buttons not at the top: settings=%+v toggle=%+v", settings, toggle)
	}
	if settings.X > 20 {
		t.Errorf("settings button is not at the far left: %+v", settings)
	}
	if toggle.X <= settings.X+settings.W-1 {
		t.Errorf("sidebar toggle should sit right of the settings icon: settings=%+v toggle=%+v", settings, toggle)
	}
	if gap := toggle.X - (settings.X + settings.W); gap > 12 {
		t.Errorf("title bar buttons not adjacent: gap=%.1f", gap)
	}
	checkClean(t, tt)
}

// TestSettingsDisplayAndSidebarPositionPersist exercises the display &
// layout settings: font size, interface zoom, window opacity and the
// left/right sidebar position. Saving persists them, applies the font scale
// and flips the sidebar to the right side of the workspace.
func TestSettingsDisplayAndSidebarPositionPersist(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 1}})
	st.TopicsProfile.Set(p.ID)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(func() {
		setFontScale(1)
		tt.Close()
	})
	tt.Frame()

	search, ok := tt.Find("搜索连接")
	if !ok {
		t.Fatalf("sidebar search not found; texts=%q", tt.Texts())
	}
	if search.X > 690 {
		t.Fatalf("sidebar should start on the left: %+v", search)
	}

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"显示与布局", "字体大小", "界面缩放", "窗口透明度", "侧边栏位置"} {
		if !tt.HasText(want) {
			t.Fatalf("settings missing %q; texts=%q", want, tt.Texts())
		}
	}

	// 字体大小 120%
	if err := tt.Click("字体大小"); err != nil {
		t.Fatalf("open font size select: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("120%"); err != nil {
		t.Fatalf("choose font size: %v (texts=%q)", err, tt.Texts())
	}
	// 界面缩放 125%
	if err := tt.Click("界面缩放"); err != nil {
		t.Fatalf("open zoom select: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("125%"); err != nil {
		t.Fatalf("choose zoom: %v (texts=%q)", err, tt.Texts())
	}
	// 窗口透明度 90%
	if err := tt.Click("窗口透明度"); err != nil {
		t.Fatalf("open opacity select: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("90%"); err != nil {
		t.Fatalf("choose opacity: %v (texts=%q)", err, tt.Texts())
	}
	// 侧边栏位置 右侧
	if err := tt.Click("侧边栏位置"); err != nil {
		t.Fatalf("open sidebar position select: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("右侧"); err != nil {
		t.Fatalf("choose right sidebar: %v (texts=%q)", err, tt.Texts())
	}

	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "display prefs saved", func() bool {
		prefs := st.Prefs.Peek()
		return prefs.SidebarPosition == "right"
	})

	prefs := st.Prefs.Peek()
	if prefs.FontScale != 1.2 || prefs.Zoom != 1.25 || prefs.WindowOpacity != 0.9 || prefs.SidebarPosition != "right" {
		t.Fatalf("display prefs not updated: %+v", prefs)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	lp := loaded.Preferences
	if lp.FontScale != 1.2 || lp.Zoom != 1.25 || lp.WindowOpacity != 0.9 || lp.EffectiveSidebarPosition() != "right" {
		t.Errorf("display prefs not persisted: %+v", lp)
	}
	if got := fs(10); math.Abs(float64(got)-12) > 0.05 {
		t.Errorf("font scale not applied: fs(10)=%.3f, want 12", got)
	}

	// The sidebar now lives on the right side of the workspace and the
	// title-bar buttons stay at the far left.
	waitFor(t, tt, "sidebar moved to the right", func() bool {
		r, ok := tt.Find("搜索连接")
		return ok && r.X > 690
	})
	if settings, ok := tt.Find("打开设置"); !ok || settings.X > 20 {
		t.Errorf("settings icon moved away from far left after sidebar flip: %+v (ok=%v)", settings, ok)
	}
	checkClean(t, tt)
}

// TestSidebarFooterMovedIntoSettings verifies the sidebar no longer shows the
// app version or the backup / restore buttons; they now live in the settings
// dialog (version in the header, backup & restore under 备份与恢复).
func TestSidebarFooterMovedIntoSettings(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)

	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()

	version := "v" + st.CurrentVersion()
	if tt.HasText(version) {
		t.Errorf("sidebar still shows the version %q; texts=%q", version, tt.Texts())
	}
	if tt.HasText("备份") || tt.HasText("恢复") {
		t.Errorf("sidebar still shows 备份/恢复 entry; texts=%q", tt.Texts())
	}

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText(version) {
		t.Errorf("settings missing the version %q; texts=%q", version, tt.Texts())
	}
	if err := tt.Click("备份与恢复"); err != nil {
		t.Fatalf("open backup category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"立即备份", "备份", "恢复", "打开备份目录"} {
		if !tt.HasText(want) {
			t.Errorf("settings backup section missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}
