// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"image/png"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

// TestSettingsSearchFiltersAndJumps verifies the settings search box filters
// categories, jumps to the first matching category and reports no matches.
func TestSettingsSearchFiltersAndJumps(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("搜索设置"); err != nil {
		t.Fatalf("focus settings search: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("反馈")
	tt.Frame()
	if !tt.HasText("反馈问题") {
		t.Errorf("search should jump to the logs category; texts=%q", tt.Texts())
	}
	if tt.HasText("消息浏览") {
		t.Errorf("non-matching category still listed after search; texts=%q", tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("zzzz-no-such-setting")
	tt.Frame()
	if !tt.HasText("没有匹配的设置") {
		t.Errorf("missing no-match hint; texts=%q", tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyBackspace)
	tt.Frame()
	if !tt.HasText("消息浏览") || !tt.HasText("关于") {
		t.Errorf("clearing search should restore all categories; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestSettingsApplyButtonKeepsDialogOpen verifies the new Apply button saves
// preferences immediately without closing the settings dialog.
func TestSettingsApplyButtonKeepsDialogOpen(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "侧边栏隐藏内部 Topic（如 __consumer_offsets）")
	if err := tt.Click("侧边栏隐藏内部 Topic（如 __consumer_offsets）"); err != nil {
		t.Fatalf("toggle hide internal: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("应用"); err != nil {
		t.Fatalf("click Apply: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.Prefs.Peek().HideInternalTopics {
		t.Error("Apply should persist preferences")
	}
	if !st.SettingsOpen.Peek() {
		t.Error("Apply must keep the settings dialog open")
	}
	if _, ok := tt.Find("保存设置"); !ok {
		t.Errorf("settings footer missing after Apply; texts=%q", tt.Texts())
	}
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save and close: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if st.SettingsOpen.Peek() {
		t.Error("Save should close the settings dialog")
	}
	checkClean(t, tt)
}

// TestSettingsExportImportJSON verifies the settings export/import envelope,
// including dropping per-install state and accepting a bare preferences file.
func TestSettingsExportImportJSON(t *testing.T) {
	p := storage.Preferences{
		Theme:                     themeDark,
		FontFamily:                "serif",
		AppIcon:                   "mono",
		DefaultTopicRetentionHour: 72,
		LagMonitorThreshold:       500,
		ActiveProfileID:           "local-profile",
		LastTopic:                 map[string]string{"tab": "orders"},
		SidebarWidth:              300,
	}
	data, err := exportSettingsJSON(p, "2026-01-02T03:04:05Z")
	if err != nil {
		t.Fatalf("export settings: %v", err)
	}
	for _, leaked := range []string{"local-profile", "orders", "password", "token"} {
		if strings.Contains(string(data), leaked) {
			t.Errorf("exported settings should not contain %q: %s", leaked, data)
		}
	}
	got, err := importSettingsJSON(data)
	if err != nil {
		t.Fatalf("import exported settings: %v", err)
	}
	if got.Theme != themeDark || got.FontFamily != "serif" || got.AppIcon != "mono" ||
		got.DefaultTopicRetentionHour != 72 || got.LagMonitorThreshold != 500 || got.SidebarWidth != 300 {
		t.Errorf("round-tripped preferences = %+v", got)
	}
	if got.ActiveProfileID != "" || len(got.LastTopic) != 0 {
		t.Errorf("export must drop per-install state: %+v", got)
	}

	// A bare preferences object is accepted as well.
	bare, err := json.Marshal(storage.Preferences{Theme: themeGitHubLight, FontScale: 1.15})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := importSettingsJSON(bare); err != nil || got.Theme != themeGitHubLight || got.FontScale != 1.15 {
		t.Errorf("bare preferences import = (%+v, %v)", got, err)
	}
	if _, err := importSettingsJSON([]byte(`{"kind":"something-else","preferences":{}}`)); err == nil {
		t.Error("unknown settings kind should be rejected")
	}
	if _, err := importSettingsJSON([]byte(`{"kind":"kafkaduo-settings"}`)); err == nil {
		t.Error("envelope without preferences should be rejected")
	}
	if _, err := importSettingsJSON([]byte(`not json`)); err == nil {
		t.Error("invalid JSON should be rejected")
	}
}

// TestFeedbackZipAndIssueURL verifies the feedback archive contains the debug
// log and system info, and the issue URL carries the environment and path.
func TestFeedbackZipAndIssueURL(t *testing.T) {
	path, err := createFeedbackZip("debug line 1\ndebug line 2\n", "KafkaDuo: v1.2.3\nOS: test")
	if err != nil {
		t.Fatalf("create feedback zip: %v", err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })
	if !strings.HasPrefix(filepath.Base(path), "kafkaduo-debug-") || !strings.HasSuffix(path, ".zip") {
		t.Errorf("unexpected feedback zip name: %q", path)
	}
	zr, err := zip.OpenReader(path)
	if err != nil {
		t.Fatalf("open feedback zip: %v", err)
	}
	defer zr.Close()
	files := map[string]string{}
	for _, f := range zr.File {
		rc, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(rc)
		rc.Close()
		files[f.Name] = string(body)
	}
	if files["debug.log"] != "debug line 1\ndebug line 2\n" {
		t.Errorf("debug.log = %q", files["debug.log"])
	}
	if !strings.Contains(files["system-info.txt"], "KafkaDuo: v1.2.3") {
		t.Errorf("system-info.txt = %q", files["system-info.txt"])
	}

	raw := feedbackIssueURL("1.2.3", path, "KafkaDuo: v1.2.3\nOS: test")
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse issue URL: %v", err)
	}
	if u.Scheme != "https" || u.Host != "github.com" || !strings.HasSuffix(u.Path, "/issues/new") {
		t.Errorf("unexpected issue URL: %s", raw)
	}
	q := u.Query()
	if !strings.Contains(q.Get("title"), "v1.2.3") {
		t.Errorf("issue title = %q", q.Get("title"))
	}
	body := q.Get("body")
	if !strings.Contains(body, "KafkaDuo: v1.2.3") || !strings.Contains(body, filepath.Base(path)) {
		t.Errorf("issue body missing environment or zip name: %q", body)
	}
	// The bundle helper itself must also create a readable zip.
	direct := filepath.Join(t.TempDir(), "bundle.zip")
	if err := writeFeedbackBundle(direct, "log", "info"); err != nil {
		t.Fatalf("writeFeedbackBundle: %v", err)
	}
	data, err := os.ReadFile(direct)
	if err != nil || len(data) == 0 || !bytes.HasPrefix(data, []byte("PK")) {
		t.Errorf("feedback bundle file invalid: len=%d err=%v", len(data), err)
	}
}

// TestAppIconVariants verifies the embedded icon and its derived color
// variants are valid PNG images.
func TestAppIconVariants(t *testing.T) {
	base, err := appIconPNG("default")
	if err != nil || len(base) == 0 {
		t.Fatalf("default icon: len=%d err=%v", len(base), err)
	}
	img, err := png.Decode(bytes.NewReader(base))
	if err != nil {
		t.Errorf("default icon is not a valid PNG: %v", err)
	} else if b := img.Bounds(); b.Dx() != 512 || b.Dy() != 512 {
		t.Errorf("default icon size = %dx%d, want 512x512", b.Dx(), b.Dy())
	}
	// Keep the embedded icon compact; the previous 1024px RGBA asset was
	// over 600 KB and inflated every packaged binary.
	if len(base) > 64<<10 {
		t.Errorf("default icon is %d bytes, want <= 64 KB", len(base))
	}
	if resIcon, rerr := os.ReadFile(filepath.Join("..", "resources", "icon.png")); rerr != nil {
		t.Errorf("read resources/icon.png: %v", rerr)
	} else if !bytes.Equal(resIcon, base) {
		t.Error("resources/icon.png must match the embedded ui/assets/icon.png")
	}
	seen := map[string]bool{}
	for _, variant := range []string{"dark", "light", "mono"} {
		data, err := appIconPNG(variant)
		if err != nil {
			t.Fatalf("icon %q: %v", variant, err)
		}
		if bytes.Equal(data, base) {
			t.Errorf("icon variant %q should differ from the default", variant)
		}
		if _, err := png.Decode(bytes.NewReader(data)); err != nil {
			t.Errorf("icon variant %q is not a valid PNG: %v", variant, err)
		}
		seen[variant] = true
	}
	if len(seen) != 3 {
		t.Errorf("missing icon variants: %v", seen)
	}
	applyAppIcon("mono")
	applyAppIcon("mono")
	if got := clampByte(300); got != 255 {
		t.Errorf("clampByte(300) = %d, want 255", got)
	}
	if got := clampByte(-1); got != 0 {
		t.Errorf("clampByte(-1) = %d, want 0", got)
	}
}

// TestCreateTopicDialogUsesDefaultRetention verifies the create-topic dialog
// prefills the configured default retention and validates the field before
// submitting.
func TestCreateTopicDialogUsesDefaultRetention(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 1}})
	st.TopicsProfile.Set(p.ID)
	prefs := st.Prefs.Peek()
	prefs.DefaultTopicRetentionHour = 72
	st.Prefs.Set(prefs)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("创建 Topic"); err != nil {
		t.Fatalf("open create topic dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("Topic 名称"); err != nil {
		t.Fatalf("focus topic name: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("events")
	if err := tt.Click("保存周期（小时）"); err != nil {
		t.Fatalf("focus retention: %v (texts=%q)", err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("0")
	if err := tt.Click("创建"); err != nil {
		t.Fatalf("click create with invalid retention: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("保存周期需为 1–") {
		t.Errorf("missing retention validation message; texts=%q", tt.Texts())
	}
	// The dialog stays open after a validation failure.
	if !tt.HasText("保存周期（小时）") {
		t.Errorf("create dialog closed on validation failure; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestWindowOptionsAdaptsToOS checks that macOS uses the native traffic
// lights instead of app-drawn window buttons, while the view still leaves the
// reserved top-left slot clear for them.
func TestWindowOptionsAdaptsToOS(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS window style assertions")
	}
	st := newTestState(t, sampleProfile())
	st.ActiveProfileID.Set("conn-test")
	markConnected(st, "conn-test")
	tt := ui.NewTester(func() {
		Root(st)
	}, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()
	for _, label := range []string{"关闭窗口", "最小化窗口", "最大化窗口"} {
		if _, ok := tt.Find(label); ok {
			t.Errorf("macOS should use native traffic lights, found custom window button %q", label)
		}
	}
	toggle, ok := tt.Find("收起侧边栏")
	if !ok {
		t.Fatalf("sidebar toggle missing; texts=%q", tt.Texts())
	}
	if toggle.X < 64 {
		t.Errorf("macOS sidebar actions should clear the native traffic-light reserve: %+v", toggle)
	}
}

// TestSettingsSectionsAndActions verifies the reorganized settings dialog
// exposes the appearance, config, export/import, backup, app-lock, feedback
// and about/update actions in the expected categories.
func TestSettingsSectionsAndActions(t *testing.T) {
	st := newTestState(t, sampleProfile())
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{
		"外观", "显示与布局", "配置目录", "打开配置目录", "导出与导入", "导出设置", "导入设置",
		"备份与恢复", "立即备份", "打开备份目录", "应用锁", "启用生物识别解锁",
	} {
		if !tt.HasText(want) {
			t.Errorf("general settings missing %q", want)
		}
	}
	// Logs category hosts the feedback action.
	if err := tt.Click("日志"); err != nil {
		t.Fatalf("open logs category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"调试模式", "反馈问题"} {
		if !tt.HasText(want) {
			t.Errorf("logs settings missing %q", want)
		}
	}
	// About category hosts project links and manual update checks.
	if err := tt.Click("关于"); err != nil {
		t.Fatalf("open about category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{
		"关于 KafkaDuo", "更新日志", "官网", "赞助", "开源许可", "THIRD_PARTY_NOTICES.md",
		"软件更新", "自动检查更新", "更新通道", "检查更新",
	} {
		if !tt.HasText(want) {
			t.Errorf("about settings missing %q", want)
		}
	}
	checkClean(t, tt)
}
