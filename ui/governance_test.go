// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

func governanceProfileUI(id, name, folder string) kafka.ClusterProfile {
	p := kafka.NewProfile()
	p.ID = id
	p.Name = name
	p.Folder = folder
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-" + id
	return p
}

func waitForUIText(t *testing.T, tt *ui.Tester, what, substr string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		tt.Frame()
		if strings.Contains(strings.Join(tt.Texts(), "\n"), substr) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s (%q); texts=%q", what, substr, tt.Texts())
}

// chooseGovernanceSelect opens a select by clicking just below its visible
// field label, then picks the option by visible text.
func chooseGovernanceSelect(t *testing.T, tt *ui.Tester, label, option string) {
	t.Helper()
	r, ok := tt.Find(label)
	if !ok {
		t.Fatalf("select label %q not found; texts=%q", label, tt.Texts())
	}
	tt.ClickAt(ui.Point{X: r.X + 32, Y: r.Y + r.H + 14})
	tt.Frame()
	if err := tt.Click(option); err != nil {
		t.Fatalf("choose option %q for %q: %v (texts=%q)", option, label, err, tt.Texts())
	}
	tt.Frame()
}

func openGovernancePage(t *testing.T, tt *ui.Tester) {
	t.Helper()
	if err := tt.Click("批量连接治理"); err != nil {
		t.Fatalf("click governance button: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("检查") && !tt.HasText("属性修改") {
		t.Fatalf("governance page did not open; texts=%q", tt.Texts())
	}
}

func TestGovernanceOpensAsWorkspacePageWithAllTabs(t *testing.T) {
	st := newTestState(t, governanceProfileUI("page-a", "页面连接A", "生产"))
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	openGovernancePage(t, tt)
	if !st.GovernanceOpen.Peek() {
		t.Fatal("governance page signal not set")
	}
	if st.SettingsOpen.Peek() {
		t.Fatal("settings page still open beside governance")
	}
	for _, want := range []string{
		"属性修改", "批量重命名", "连通性检测", "Topic 配置对比", "无效连接清理", "模板导入导出",
		"连接列表", "关闭批量连接治理",
	} {
		if !tt.HasText(want) {
			t.Fatalf("governance page missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Opening settings switches the workspace away from governance.
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if st.GovernanceOpen.Peek() || !st.SettingsOpen.Peek() {
		t.Fatalf("settings switch did not close governance: gov=%v settings=%v", st.GovernanceOpen.Peek(), st.SettingsOpen.Peek())
	}
	if err := tt.Click("关闭"); err != nil {
		t.Fatalf("close settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	checkClean(t, tt)
}

func TestGovernanceBatchEditRequiresProdAndUnlockConfirmation(t *testing.T) {
	prod := governanceProfileUI("gov-prod", "生产集群", "生产")
	prod.Env = kafka.EnvProd
	prod.ReadOnly = true
	dev := governanceProfileUI("gov-dev", "开发集群", "开发")
	dev.Env = kafka.EnvDev
	dev.ReadOnly = true
	testProf := governanceProfileUI("gov-test", "测试集群", "测试")
	testProf.Env = kafka.EnvTest

	st := newTestState(t, prod, dev, testProf)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	openGovernancePage(t, tt)
	if !tt.HasText("批量连接治理") || !tt.HasText("属性修改") {
		t.Fatalf("governance page missing header/tabs; texts=%q", tt.Texts())
	}
	if err := tt.Click("全选当前过滤结果"); err != nil {
		// The visible text button is "全选"; accept either label form.
		if err2 := tt.Click("全选"); err2 != nil {
			t.Fatalf("select all: %v / %v (texts=%q)", err, err2, tt.Texts())
		}
	}
	tt.Frame()
	if !tt.HasText("已选 3 / 3") {
		t.Fatalf("selection count = %q", tt.Texts())
	}

	// Empty change is rejected without a confirmation.
	if err := tt.Click("预览受影响连接"); err != nil {
		t.Fatalf("preview button: %v", err)
	}
	tt.Frame()
	if !tt.HasText("请至少选择一项要修改的属性") {
		t.Fatalf("missing empty-change hint; texts=%q", tt.Texts())
	}

	// Unlocking read-only on a set containing prod is a high-risk change:
	// the preview must show affected count + names and demand a second click.
	chooseGovernanceSelect(t, tt, "只读开关", "设为可写")
	if err := tt.Click("预览受影响连接"); err != nil {
		t.Fatalf("preview readonly: %v", err)
	}
	tt.Frame()
	for _, want := range []string{
		"将修改 2 个连接：", "生产集群", "开发集群",
		"将关闭只读保护", "涉及生产环境（prod）", "确认高风险修改",
	} {
		if !tt.HasText(want) {
			t.Fatalf("confirmation missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Nothing is applied before the second confirmation.
	if p, _ := st.Profile("gov-prod"); !p.ReadOnly {
		t.Fatal("read-only unlocked before confirmation")
	}
	if err := tt.Click("确认高风险修改"); err != nil {
		t.Fatalf("confirm high-risk: %v", err)
	}
	tt.Frame()
	for _, id := range []string{"gov-prod", "gov-dev"} {
		if p, _ := st.Profile(id); p.ReadOnly {
			t.Errorf("%s still read-only after confirmation", id)
		}
	}
	if p, _ := st.Profile("gov-test"); p.ReadOnly {
		t.Error("no-op profile unexpectedly changed")
	}

	// Switching a profile to prod is flagged as high risk even without unlock.
	chooseGovernanceSelect(t, tt, "只读开关", "保持不变")
	if err := tt.Click("清空已选连接"); err != nil {
		if err2 := tt.Click("清空"); err2 != nil {
			t.Fatalf("clear selection: %v / %v", err, err2)
		}
	}
	tt.Frame()
	if err := tt.Click("选择连接 开发集群"); err != nil {
		t.Fatalf("select dev profile: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("已选 1 / 3") {
		t.Fatalf("selection count after single pick: %q", tt.Texts())
	}
	chooseGovernanceSelect(t, tt, "环境标签", "设为生产")
	if err := tt.Click("预览受影响连接"); err != nil {
		t.Fatalf("preview env prod: %v", err)
	}
	tt.Frame()
	for _, want := range []string{"将修改 1 个连接：", "开发集群", "涉及生产环境（prod）", "确认高风险修改"} {
		if !tt.HasText(want) {
			t.Fatalf("prod-env confirmation missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("确认高风险修改"); err != nil {
		t.Fatalf("confirm prod env: %v", err)
	}
	tt.Frame()
	if p, _ := st.Profile("gov-dev"); p.Env != kafka.EnvProd {
		t.Errorf("dev env = %q, want prod", p.Env)
	}

	// A low-risk change on a non-prod profile still previews count + names
	// but uses the normal confirmation button.
	chooseGovernanceSelect(t, tt, "环境标签", "保持不变")
	if err := tt.Click("清空已选连接"); err != nil {
		if err2 := tt.Click("清空"); err2 != nil {
			t.Fatalf("clear selection: %v / %v", err, err2)
		}
	}
	tt.Frame()
	if err := tt.Click("选择连接 测试集群"); err != nil {
		t.Fatalf("select test profile: %v", err)
	}
	tt.Frame()
	chooseGovernanceSelect(t, tt, "环境标签", "设为开发")
	if err := tt.Click("预览受影响连接"); err != nil {
		t.Fatalf("preview low-risk: %v", err)
	}
	tt.Frame()
	if !tt.HasText("将修改 1 个连接：") || !tt.HasText("确认应用修改") {
		t.Fatalf("low-risk confirmation missing; texts=%q", tt.Texts())
	}
	if tt.HasText("高风险变更：") {
		t.Fatalf("low-risk change marked high-risk; texts=%q", tt.Texts())
	}
	if err := tt.Click("确认应用修改"); err != nil {
		t.Fatalf("confirm low-risk: %v", err)
	}
	tt.Frame()
	if p, _ := st.Profile("gov-test"); p.Env != kafka.EnvDev {
		t.Errorf("test env = %q, want dev", p.Env)
	}

	// Persisted and no connection was opened by any config edit.
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatalf("store load: %v", err)
	}
	for _, p := range loaded.Profiles {
		if p.ID == "gov-test" && p.Env != kafka.EnvDev {
			t.Errorf("persisted test env = %q", p.Env)
		}
		if p.ID == "gov-prod" && p.ReadOnly {
			t.Error("persisted prod still read-only after unlock")
		}
	}
	for _, id := range []string{"gov-prod", "gov-dev", "gov-test"} {
		if cs := st.ConnStateOf(id); cs.Status != state.StatusIdle {
			t.Errorf("batch edit changed conn state of %s: %+v", id, cs)
		}
	}
	checkClean(t, tt)
}

func TestGovernanceBatchRenamePreviewAndApply(t *testing.T) {
	a := governanceProfileUI("rn-a", "payments-dev", "生产/支付")
	b := governanceProfileUI("rn-b", "payments-test", "生产/支付")
	keep := governanceProfileUI("rn-c", "orders-prod", "生产/支付")
	st := newTestState(t, a, b, keep)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	openGovernancePage(t, tt)
	if err := tt.Click("批量重命名"); err != nil {
		t.Fatalf("open rename tab: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"批量重命名连接", "重命名方式", "查找内容", "替换为"} {
		if !tt.HasText(want) {
			t.Fatalf("rename tab missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("选择连接 payments-dev"); err != nil {
		t.Fatalf("select rn-a: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("选择连接 payments-test"); err != nil {
		t.Fatalf("select rn-b: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Focus("查找内容输入框"); err != nil {
		t.Fatalf("focus find input: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("payments")
	if err := tt.Focus("替换内容输入框"); err != nil {
		t.Fatalf("focus replace input: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("pay")
	tt.Frame()
	for _, want := range []string{"已选 2 个连接", "将重命名 2 个", "pay-dev", "pay-test"} {
		if !tt.HasText(want) {
			t.Fatalf("rename preview missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("应用批量重命名"); err != nil {
		t.Fatalf("apply rename: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if p, _ := st.Profile("rn-a"); p.Name != "pay-dev" {
		t.Fatalf("rn-a name = %q, want pay-dev", p.Name)
	}
	if p, _ := st.Profile("rn-b"); p.Name != "pay-test" {
		t.Fatalf("rn-b name = %q, want pay-test", p.Name)
	}
	if p, _ := st.Profile("rn-c"); p.Name != "orders-prod" {
		t.Fatalf("unselected profile renamed: %q", p.Name)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	persisted := map[string]string{}
	for _, p := range loaded.Profiles {
		persisted[p.ID] = p.Name
	}
	if persisted["rn-a"] != "pay-dev" || persisted["rn-b"] != "pay-test" {
		t.Fatalf("renames not persisted: %+v", persisted)
	}
	// Renaming is config-only and never opens connections.
	for _, id := range []string{"rn-a", "rn-b", "rn-c"} {
		if cs := st.ConnStateOf(id); cs.Status != state.StatusIdle {
			t.Errorf("rename changed conn state of %s: %+v", id, cs)
		}
	}
	checkClean(t, tt)
}

func TestGovernanceBatchRenameShowsConflicts(t *testing.T) {
	a := governanceProfileUI("cn-a", "alpha", "生产")
	b := governanceProfileUI("cn-b", "beta", "生产")
	st := newTestState(t, a, b)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	openGovernancePage(t, tt)
	if err := tt.Click("批量重命名"); err != nil {
		t.Fatalf("open rename tab: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("选择连接 alpha"); err != nil {
		t.Fatalf("select cn-a: %v", err)
	}
	tt.Frame()
	if err := tt.Focus("查找内容输入框"); err != nil {
		t.Fatalf("focus find input: %v", err)
	}
	tt.Type("alpha")
	if err := tt.Focus("替换内容输入框"); err != nil {
		t.Fatalf("focus replace input: %v", err)
	}
	tt.Type("beta")
	tt.Frame()
	for _, want := range []string{"1 个冲突", "存在重名或无效名称", "同文件夹内与"} {
		if !tt.HasText(want) {
			t.Fatalf("rename conflict preview missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Nothing was renamed while the rule is conflicting.
	if p, _ := st.Profile("cn-a"); p.Name != "alpha" {
		t.Fatalf("conflicting rename mutated profile: %q", p.Name)
	}
	// Prefix mode renders its own input and previews cleanly.
	chooseGovernanceSelect(t, tt, "重命名方式", "添加前缀")
	tt.Frame()
	if !tt.HasText("前缀") {
		t.Fatalf("prefix input missing; texts=%q", tt.Texts())
	}
	if err := tt.Focus("前缀输入框"); err != nil {
		t.Fatalf("focus prefix input: %v", err)
	}
	tt.Type("prod-")
	tt.Frame()
	if !tt.HasText("prod-alpha") || !tt.HasText("将重命名 1 个") {
		t.Fatalf("prefix preview missing: %q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestGovernanceInvalidCleanupFlow(t *testing.T) {
	valid := governanceProfileUI("cl-ok", "有效集群", "生产")
	badProd := governanceProfileUI("cl-bad", "坏生产", "生产")
	badProd.Env = kafka.EnvProd
	badProd.ReadOnly = true
	badProd.BootstrapServers = ""
	badBusy := governanceProfileUI("cl-busy", "坏在线", "测试")
	badBusy.BootstrapServers = ""
	st := newTestState(t, valid, badProd, badBusy)
	// All idle except the invalid online one.
	st.ConnStates.Set(map[string]state.ConnState{
		valid.ID:   {Status: state.StatusIdle},
		badProd.ID: {Status: state.StatusIdle},
		badBusy.ID: {Status: state.StatusConnected, Message: "已连接"},
	})
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	openGovernancePage(t, tt)
	if err := tt.Click("无效连接清理"); err != nil {
		t.Fatalf("open cleanup tab: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{
		"无效连接清理", "无效连接 2 个", "可清理 1 个", "在线跳过 1 个",
		"坏生产", "坏在线", "在线连接需先断开后才能清理", "bootstrap.servers",
	} {
		if !tt.HasText(want) {
			t.Fatalf("cleanup tab missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("全选可清理连接"); err != nil {
		t.Fatalf("select all cleanable: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("已选 1 个可清理连接") {
		t.Fatalf("cleanup selection count missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("预览清理影响"); err != nil {
		t.Fatalf("preview cleanup: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{
		"将删除 1 个无效连接：", "坏生产", "高风险清理：",
		"包含生产环境（prod）连接", "包含只读保护连接", "确认高风险清理",
	} {
		if !tt.HasText(want) {
			t.Fatalf("cleanup confirmation missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Not deleted before confirmation.
	if len(st.Profiles.Peek()) != 3 {
		t.Fatalf("cleanup mutated before confirmation: %d", len(st.Profiles.Peek()))
	}
	if err := tt.Click("确认高风险清理"); err != nil {
		t.Fatalf("confirm cleanup: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if _, ok := st.Profile("cl-bad"); ok {
		t.Fatal("invalid prod connection was not deleted")
	}
	if _, ok := st.Profile("cl-ok"); !ok {
		t.Fatal("valid connection was deleted")
	}
	if _, ok := st.Profile("cl-busy"); !ok {
		t.Fatal("online invalid connection should be skipped")
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	if len(loaded.Profiles) != 2 {
		t.Fatalf("persisted profiles = %d, want 2: %+v", len(loaded.Profiles), loaded.Profiles)
	}
	for _, p := range loaded.Profiles {
		if p.ID == "cl-bad" {
			t.Fatalf("deleted connection still persisted: %+v", p)
		}
	}
	checkClean(t, tt)
}

func TestGovernanceConnectivityCheckWritesNotificationCenter(t *testing.T) {
	// Profiles with empty bootstrap fail validation immediately, so the
	// sweep finishes deterministically without network I/O.
	mk := func(id, name string) kafka.ClusterProfile {
		p := kafka.NewProfile()
		p.ID = id
		p.Name = name
		p.BootstrapServers = ""
		p.ClientID = "kafkaduo-" + id
		return p
	}
	st := newTestState(t, mk("bad-a", "坏连接A"), mk("bad-b", "坏连接B"), mk("bad-c", "坏连接C"))
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	openGovernancePage(t, tt)
	if err := tt.Click("连通性检测"); err != nil {
		t.Fatalf("open check tab: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("全选"); err != nil {
		if err2 := tt.Click("全选当前过滤结果"); err2 != nil {
			t.Fatalf("select all for check: %v / %v", err, err2)
		}
	}
	tt.Frame()
	if err := tt.Click("开始批量连通性检测"); err != nil {
		t.Fatalf("start check: %v (texts=%q)", err, tt.Texts())
	}
	waitForUIText(t, tt, "check completion", "失败明细（3）")
	if !tt.HasText("检测完成：共 3 个 · 正常 0 · 失败 3") {
		t.Fatalf("missing completion summary; texts=%q", tt.Texts())
	}
	if !tt.HasText("配置校验未通过") {
		t.Fatalf("missing failure detail; texts=%q", tt.Texts())
	}

	deadline := time.Now().Add(3 * time.Second)
	found := false
	for time.Now().Before(deadline) && !found {
		tt.Frame()
		for _, e := range shellFor(st).notif.entries.Peek() {
			if strings.Contains(e.Title, "批量连通性检测完成") &&
				strings.Contains(e.Detail, "失败明细") &&
				strings.Contains(e.Detail, "坏连接A") &&
				strings.Contains(e.Detail, "配置校验未通过") {
				found = true
				if e.Kind != "error" {
					t.Errorf("notification kind = %q, want error", e.Kind)
				}
			}
		}
		if !found {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !found {
		t.Fatalf("notification center missing failure details: %+v", shellFor(st).notif.entries.Peek())
	}
	checkClean(t, tt)
}

func TestGovernanceTemplateImportInlinePreviewStrategies(t *testing.T) {
	// Existing conflict.
	existing := governanceProfileUI("exist-a", "支付集群", "生产")
	existing.Env = kafka.EnvProd
	existing.ReadOnly = true
	existing.BootstrapServers = "192.168.1.1:9092"

	// Template contains a same-name conflict and a brand-new connection.
	tplA := governanceProfileUI("tpl-a", "支付集群", "生产")
	tplA.Env = kafka.EnvProd
	tplA.BootstrapServers = "10.1.1.1:9092"
	tplA.ClientID = "tpl-a"
	tplB := governanceProfileUI("tpl-b", "风控集群", "生产/风控")
	tplB.BootstrapServers = "10.2.2.2:9092"
	tplB.ClientID = "tpl-b"
	raw, err := storage.ExportTemplates([]kafka.ClusterProfile{tplA, tplB}, []string{"生产", "生产/风控"})
	if err != nil {
		t.Fatalf("ExportTemplates: %v", err)
	}
	st := newTestState(t, existing)
	shellFor(st).importTpl.Set(&templateImportRequest{FileName: "tpl.json", Raw: raw})
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	openGovernancePage(t, tt)
	if err := tt.Click("模板导入导出"); err != nil {
		t.Fatalf("open template tab: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{
		"导入连接模板", "待导入模板", "tpl.json", "共 2 个连接", "1 个同名冲突", "含生产环境连接", "确认导入",
	} {
		if !tt.HasText(want) {
			t.Fatalf("template preview missing %q; texts=%q", want, tt.Texts())
		}
	}
	chooseGovernanceSelect(t, tt, "同名冲突处理策略", "重命名")
	if err := tt.Click("确认导入"); err != nil {
		t.Fatalf("confirm import: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("确认导入") {
		t.Fatalf("template preview did not close after import; texts=%q", tt.Texts())
	}
	profiles := st.Profiles.Peek()
	if len(profiles) != 3 {
		t.Fatalf("profiles after rename import = %d, want 3: %+v", len(profiles), profiles)
	}
	byName := map[string]kafka.ClusterProfile{}
	for _, p := range profiles {
		byName[p.Name] = p
	}
	old, ok := byName["支付集群"]
	if !ok || old.ID != "exist-a" || !old.ReadOnly || old.BootstrapServers != "192.168.1.1:9092" {
		t.Errorf("existing conflict modified by rename: %+v", old)
	}
	renamed, ok := byName["支付集群 (2)"]
	if !ok {
		t.Fatalf("renamed connection missing: %+v", profiles)
	}
	if renamed.ID == "exist-a" || renamed.BootstrapServers != "10.1.1.1:9092" {
		t.Errorf("renamed connection wrong: %+v", renamed)
	}
	if added, ok := byName["风控集群"]; !ok || added.Folder != "生产/风控" {
		t.Errorf("new connection/folder wrong: %+v (all=%+v)", added, profiles)
	}
	// Credentials never survive a template round-trip.
	for _, p := range profiles {
		if p.SASLPassword != "" || p.KSQLDBPassword != "" {
			t.Errorf("imported profile carries credentials: %+v", p)
		}
	}
	checkClean(t, tt)
}

func TestGovernanceCorruptTemplateShowsInlineError(t *testing.T) {
	keep := governanceProfileUI("keep", "保留连接", "")
	st := newTestState(t, keep)
	shellFor(st).importTpl.Set(&templateImportRequest{FileName: "bad.json", Raw: []byte("not a template")})
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	openGovernancePage(t, tt)
	if err := tt.Click("模板导入导出"); err != nil {
		t.Fatalf("open template tab: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("连接模板无效") {
		t.Fatalf("corrupt template preview missing error; texts=%q", tt.Texts())
	}
	if len(st.Profiles.Peek()) != 1 {
		t.Fatalf("corrupt template mutated profiles: %+v", st.Profiles.Peek())
	}
	if err := tt.Click("清除待导入模板"); err != nil {
		t.Fatalf("dismiss corrupt template: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("连接模板无效") {
		t.Fatalf("corrupt template error not dismissed; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestGovernanceTopicCompareTabRender(t *testing.T) {
	a := governanceProfileUI("cmp-a", "预发集群", "预发")
	a.Env = kafka.EnvStaging
	b := governanceProfileUI("cmp-b", "生产集群", "生产")
	b.Env = kafka.EnvProd
	st := newTestState(t, a, b)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	openGovernancePage(t, tt)
	if err := tt.Click("Topic 配置对比"); err != nil {
		t.Fatalf("open compare tab: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"基准连接", "目标连接", "Topic 过滤（可选）"} {
		if !tt.HasText(want) {
			t.Fatalf("compare tab missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Do not start a real comparison here (no broker in unit tests); just
	// verify the tab renders and obeys the Signal binding rules.
	tt.Frame()
	checkClean(t, tt)
}
