// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

// TestNestedFolderTreeAndSubfolderMenu covers the 3-level folder tree in the
// sidebar: indentation by depth, collapsing a parent hides descendants,
// right-click menu exposes subfolder creation and batch connect, and the
// subfolder dialog creates a child inside its parent.
func TestNestedFolderTreeAndSubfolderMenu(t *testing.T) {
	p := sampleProfile()
	p.Folder = "生产/支付/核心"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 1}})
	st.TopicsProfile.Set(p.ID)
	prefs := st.Prefs.Peek()
	prefs.ConnectionFolders = []string{"生产", "生产/支付", "生产/支付/核心"}
	st.Prefs.Set(prefs)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	for _, want := range []string{
		"展开或收起文件夹 生产",
		"展开或收起文件夹 生产/支付",
		"展开或收起文件夹 生产/支付/核心",
		"展开或收起 " + p.Name,
		"支付", "核心",
	} {
		if !tt.HasText(want) {
			t.Fatalf("nested folder tree missing %q; texts=%q", want, tt.Texts())
		}
	}

	// Collapsing the top folder hides every descendant folder and connection.
	if err := tt.Click("展开或收起文件夹 生产"); err != nil {
		t.Fatalf("collapse top folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("展开或收起文件夹 生产/支付") || tt.HasText("展开或收起 "+p.Name) {
		t.Fatalf("descendants visible after collapsing parent; texts=%q", tt.Texts())
	}
	if err := tt.Click("展开或收起文件夹 生产"); err != nil {
		t.Fatalf("expand top folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("展开或收起文件夹 生产/支付/核心") || !tt.HasText("展开或收起 "+p.Name) {
		t.Fatalf("descendants not restored after expanding; texts=%q", tt.Texts())
	}

	// The folder context menu carries the batch-connect entry and subfolder
	// creation for a non-leaf folder.
	if err := tt.RightClick("展开或收起文件夹 生产/支付"); err != nil {
		t.Fatalf("right-click folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	menu := testMenu(tt)
	for _, want := range []string{"新建子文件夹", "一键连接当前文件夹下所有连接", "一键断开当前文件夹下所有连接", "重命名文件夹", "删除文件夹"} {
		if !hasMenuItem(menu, want) {
			t.Fatalf("folder context menu = %q, missing %q", menu, want)
		}
	}
	if err := chooseTestMenu(t, tt, "新建子文件夹"); err != nil {
		t.Fatalf("choose 新建子文件夹: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("新建子文件夹") || !tt.HasText("父文件夹：生产/支付") {
		t.Fatalf("subfolder dialog missing parent hint; texts=%q", tt.Texts())
	}
	if err := tt.Click("文件夹名称"); err != nil {
		t.Fatalf("focus subfolder name: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("对账")
	tt.Frame()
	if err := tt.Click("保存"); err != nil {
		t.Fatalf("save subfolder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.FolderExists("生产/支付/对账") {
		t.Fatalf("subfolder not created: %v", st.FolderList())
	}
	if !tt.HasText("展开或收起文件夹 生产/支付/对账") {
		t.Fatalf("new subfolder row missing; texts=%q", tt.Texts())
	}

	// A depth-3 folder cannot create another subfolder.
	if err := tt.RightClick("展开或收起文件夹 生产/支付/核心"); err != nil {
		t.Fatalf("right-click depth-3 folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if hasMenuItem(testMenu(tt), "新建子文件夹") {
		t.Errorf("depth-3 folder menu should not offer 新建子文件夹: %q", testMenu(tt))
	}
	closeTestMenu(tt)
	tt.Frame()
	checkClean(t, tt)
}

// TestCollapsedSectionQuickSearch verifies the inline magnifier search button
// replaces the always-visible search row: when a section is collapsed the
// quick-search button expands it and focuses a search field.
func TestCollapsedSectionQuickSearch(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{
		{Name: "orders", PartitionCount: 1},
		{Name: "payments", PartitionCount: 1},
	})
	st.TopicsProfile.Set(p.ID)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("收起或展开 Topics"); err != nil {
		t.Fatalf("collapse topics: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("搜索 Topic 主题") {
		t.Fatalf("expanded search field label still present while collapsed; texts=%q", tt.Texts())
	}
	if !tt.HasText("快速检索 Topic") {
		t.Fatalf("quick-search button missing while collapsed; texts=%q", tt.Texts())
	}
	if err := tt.Click("快速检索 Topic"); err != nil {
		t.Fatalf("click quick-search: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	// The quick-search expansion exists to surface results: with the query
	// still empty the section shows only the search field, not every topic.
	if !tt.HasText("搜索 Topic 主题") {
		t.Fatalf("quick-search did not expand Topics; texts=%q", tt.Texts())
	}
	if tt.HasText("orders") {
		t.Fatalf("quick-search dumped the full topic list; texts=%q", tt.Texts())
	}
	tt.Type("PAY")
	tt.Frame()
	if !tt.HasText("payments") || tt.HasText("orders") {
		t.Fatalf("quick-search filter did not apply; texts=%q", tt.Texts())
	}
	if err := tt.Click("关闭 Topic 搜索"); err != nil {
		t.Fatalf("close inline search: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("orders") || tt.HasText("关闭 Topic 搜索") {
		t.Fatalf("closing inline search did not clear/restore; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestTopBarDisambiguationAndTooltip checks same-name connections get a
// disambiguation suffix in the workspace headers while the tooltip carries
// the full address and client.id.
func TestTopBarDisambiguationAndTooltip(t *testing.T) {
	p1 := sampleProfile()
	p1.Name = "同名集群"
	p1.Env = kafka.EnvProd
	p1.BootstrapServers = "10.0.0.1:9092"
	p1.ClientID = "cid-alpha"
	p2 := kafka.NewProfile()
	p2.ID = "conn-two"
	p2.Name = "同名集群"
	p2.Env = kafka.EnvDev
	p2.BootstrapServers = "10.0.0.2:9092"
	p2.ClientID = "cid-bravo"

	if got, want := profileTopTitleForTest(t, p1, p1, p2), "同名集群 · 10.0.0.1:9092"; got != want {
		t.Fatalf("profileTopTitle = %q, want %q", got, want)
	}
	tip := profileTooltipText(p1)
	for _, want := range []string{"同名集群", "生产", "10.0.0.1:9092", "client.id: cid-alpha"} {
		if !strings.Contains(tip, want) {
			t.Errorf("tooltip missing %q: %q", want, tip)
		}
	}

	st := newTestState(t, p1, p2)
	st.ActiveProfileID.Set(p1.ID)
	markConnected(st, p1.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p1.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p1.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	st.TopicDataFor(tab.ID, "orders")

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("同名集群 · 10.0.0.1:9092") {
		t.Fatalf("top bar missing disambiguated connection title; texts=%q", tt.Texts())
	}
	if !tt.HasText("生产") {
		t.Fatalf("top bar missing environment badge; texts=%q", tt.Texts())
	}
	if got := countText(tt, "同名集群 · 10.0.0.1:9092"); got < 2 {
		t.Errorf("connection title occurrences = %d, want top bar + Topic header (>=2); texts=%q", got, tt.Texts())
	}
	checkClean(t, tt)
}

func profileTopTitleForTest(t *testing.T, active kafka.ClusterProfile, profiles ...kafka.ClusterProfile) string {
	t.Helper()
	st := newTestState(t, profiles...)
	st.ActiveProfileID.Set(active.ID)
	return profileTopTitle(st, active)
}

// TestTabContextMenuAndAllTabsSwitcher covers tab right-click batch closing
// and the top-bar "全部标签" search switcher filtering by connection,
// environment, kind and title.
func TestTabContextMenuAndAllTabsSwitcher(t *testing.T) {
	pA := sampleProfile()
	pA.Name = "开发集群"
	pA.Env = kafka.EnvDev
	pB := kafka.NewProfile()
	pB.ID = "conn-b"
	pB.Name = "生产集群"
	pB.Env = kafka.EnvProd
	pB.BootstrapServers = "10.0.0.2:9092"
	pB.ClientID = "kafkaduo-prod"

	st := newTestState(t, pA, pB)
	st.ConnStates.Set(map[string]state.ConnState{
		pA.ID: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: 1},
		pB.ID: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: 1},
	})
	st.ActiveProfileID.Set(pA.ID)
	tab1 := state.WorkspaceTab{ID: "topic:dev:orders", Kind: state.TabTopic, Title: "订单主题", Topic: "orders", ProfileID: pA.ID}
	tab2 := state.WorkspaceTab{ID: "topic:dev:users", Kind: state.TabTopic, Title: "用户主题", Topic: "users", ProfileID: pA.ID}
	tab3 := state.WorkspaceTab{ID: "topic:prod:orders", Kind: state.TabTopic, Title: "生产订单", Topic: "prod-orders", ProfileID: pB.ID}
	tab4 := state.WorkspaceTab{ID: "groups:prod", Kind: state.TabGroups, Title: "生产消费组", ProfileID: pB.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab1, tab2, tab3, tab4})
	st.ActiveTabID.Set(tab2.ID)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	// Open the all-tabs switcher and filter by environment.
	if err := tt.Click("全部标签"); err != nil {
		t.Fatalf("open all-tabs switcher: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("搜索全部标签") || !tt.HasText("共 4 个") {
		t.Fatalf("all-tabs overlay missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("搜索全部标签"); err != nil {
		t.Fatalf("focus all-tabs search: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("生产")
	tt.Frame()
	if _, ok := tt.Find("切换到标签 生产订单"); !ok {
		t.Fatalf("filtered all-tabs missing 生产订单; texts=%q", tt.Texts())
	}
	if _, ok := tt.Find("切换到标签 订单主题"); ok {
		t.Fatalf("filter did not exclude dev tab; texts=%q", tt.Texts())
	}
	// Filter by kind as well.
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("消费组")
	tt.Frame()
	if _, ok := tt.Find("切换到标签 生产消费组"); !ok {
		t.Fatalf("kind filter missing group tab; texts=%q", tt.Texts())
	}
	if _, ok := tt.Find("切换到标签 生产订单"); ok {
		t.Fatalf("kind filter did not exclude topic tab; texts=%q", tt.Texts())
	}
	// Switch with one click; the overlay closes and the tab becomes active.
	if err := tt.Click("切换到标签 生产消费组"); err != nil {
		t.Fatalf("switch tab from all-tabs: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if st.ActiveTabID.Peek() != tab4.ID {
		t.Fatalf("active tab = %q, want %q", st.ActiveTabID.Peek(), tab4.ID)
	}
	if tt.HasText("搜索全部标签") {
		t.Fatalf("all-tabs overlay should close after switching; texts=%q", tt.Texts())
	}

	// Tab context menu: close left of 用户主题 (tab2) removes tab1.
	if err := tt.RightClick("用户主题"); err != nil {
		t.Fatalf("right-click tab: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	menu := testMenu(tt)
	for _, want := range []string{"关闭当前", "关闭左侧全部", "关闭右侧全部"} {
		if !hasMenuItem(menu, want) {
			t.Fatalf("tab context menu = %q, missing %q", menu, want)
		}
	}
	if err := chooseTestMenu(t, tt, "关闭左侧全部"); err != nil {
		t.Fatalf("choose 关闭左侧全部: %v", err)
	}
	tt.Frame()
	if ids := tabIDs(st); len(ids) != 3 || ids[0] != tab2.ID || ids[1] != tab3.ID || ids[2] != tab4.ID {
		t.Fatalf("tabs after 关闭左侧全部 = %v, want [%s %s %s]", ids, tab2.ID, tab3.ID, tab4.ID)
	}

	// Close right of 生产订单 (tab3) removes tab4.
	if err := tt.RightClick("生产订单"); err != nil {
		t.Fatalf("right-click tab 生产订单: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := chooseTestMenu(t, tt, "关闭右侧全部"); err != nil {
		t.Fatalf("choose 关闭右侧全部: %v", err)
	}
	tt.Frame()
	if ids := tabIDs(st); len(ids) != 2 || ids[0] != tab2.ID || ids[1] != tab3.ID {
		t.Fatalf("tabs after 关闭右侧全部 = %v, want [%s %s]", ids, tab2.ID, tab3.ID)
	}

	// Close the active tab itself (生产订单 was active from the switcher).
	if err := tt.RightClick("生产订单"); err != nil {
		t.Fatalf("right-click active tab: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := chooseTestMenu(t, tt, "关闭当前"); err != nil {
		t.Fatalf("choose 关闭当前: %v", err)
	}
	tt.Frame()
	if ids := tabIDs(st); len(ids) != 1 || ids[0] != tab2.ID {
		t.Fatalf("tabs after 关闭当前 = %v, want [%s]", ids, tab2.ID)
	}
	if st.ActiveTabID.Peek() != tab2.ID {
		t.Errorf("active tab after closing active = %q, want %q", st.ActiveTabID.Peek(), tab2.ID)
	}
	checkClean(t, tt)
}

func tabIDs(st *state.AppState) []string {
	var out []string
	for _, t := range st.Tabs.Peek() {
		out = append(out, t.ID)
	}
	return out
}

// TestOverviewTopicsNewTopicEntry verifies the create-topic entry moved into
// the cluster overview Topics card and opens the shared dialog prefilled with
// the configured defaults (validated through the submit path).
func TestOverviewTopicsNewTopicEntry(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "brokers:" + p.ID, Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	prefs := st.Prefs.Peek()
	prefs.DefaultTopicPartitions = 6
	prefs.DefaultTopicReplicas = 2
	prefs.DefaultTopicRetentionHour = 48
	prefs.DefaultTopicCompression = "zstd"
	prefs.DefaultTopicCleanupPolicy = "compact"
	prefs.DefaultTopicMinInsyncReplicas = 2
	st.Prefs.Set(prefs)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("新建 Topic") || !tt.HasText("刷新 Topic") {
		t.Fatalf("overview Topics card missing create/refresh entries; texts=%q", tt.Texts())
	}
	if err := tt.Click("新建 Topic"); err != nil {
		t.Fatalf("open create topic from overview: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"压缩方式", "清理策略", "min.insync.replicas", "保存周期（小时）"} {
		if !tt.HasText(want) {
			t.Fatalf("create dialog missing default field %q; texts=%q", want, tt.Texts())
		}
	}
	// Submitting without a name keeps the dialog open with the validation
	// error, proving the overview entry uses the same validated dialog.
	if err := tt.Click("创建"); err != nil {
		t.Fatalf("submit empty create dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("请填写 Topic 名称") {
		t.Fatalf("missing name validation from overview dialog; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestSettingsImportExportFolderLimits verifies settings import rejects
// over-depth and over-cap folder lists and export sanitizes legacy paths.
func TestSettingsImportExportFolderLimits(t *testing.T) {
	if _, err := importSettingsJSON([]byte(`{"preferences":{"connection_folders":["a/b/c/d"]}}`)); err == nil {
		t.Fatal("import accepted a 4-level folder path")
	}
	many := make([]string, 0, state.MaxFolders+1)
	for i := 0; i <= state.MaxFolders; i++ {
		many = append(many, "目录 "+itoa(i))
	}
	payload, err := json.Marshal(map[string]any{
		"preferences": map[string]any{"connection_folders": many},
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	if _, err := importSettingsJSON(payload); err == nil {
		t.Fatal("import accepted more folders than MaxFolders")
	}
	// Export drops over-depth legacy paths and keeps valid ancestors.
	var prefs storage.Preferences
	prefs.ConnectionFolders = []string{"x/y/z/too-deep", "x"}
	data, err := exportSettingsJSON(prefs, "2026-01-02T03:04:05Z")
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	got, err := importSettingsJSON(data)
	if err != nil {
		t.Fatalf("re-import exported settings: %v", err)
	}
	if len(got.ConnectionFolders) != 3 || got.ConnectionFolders[2] != "x/y/z" {
		t.Fatalf("exported folders = %v, want x, x/y, x/y/z", got.ConnectionFolders)
	}
}

// TestFolderMenuOneClickDisconnect verifies the folder context menu's
// one-click disconnect tears the connection down and discards cached data.
func TestFolderMenuOneClickDisconnect(t *testing.T) {
	p := sampleProfile()
	p.Folder = "待断文件夹"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.Messages.Set([]kafka.MessageRecord{{Topic: "orders", Value: []byte("cached")}})
	d.Configs.Set([]kafka.TopicConfig{{Name: "retention.ms", Value: "1000"}})

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.RightClick("展开或收起文件夹 待断文件夹"); err != nil {
		t.Fatalf("right-click folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := chooseTestMenu(t, tt, "一键断开当前文件夹下所有连接"); err != nil {
		t.Fatalf("choose one-click disconnect: %v", err)
	}
	tt.Frame()
	if cs := st.ConnStateOf(p.ID); cs.Status != state.StatusIdle {
		t.Errorf("status after one-click disconnect = %s, want idle", cs.Status)
	}
	if len(st.Tabs.Peek()) != 0 {
		t.Errorf("tabs after folder disconnect = %v, want none", st.Tabs.Peek())
	}
	if len(d.Messages.Peek()) != 0 || len(d.Configs.Peek()) != 0 {
		t.Errorf("cached data not discarded on disconnect: messages=%d configs=%v", len(d.Messages.Peek()), d.Configs.Peek())
	}
	if !st.FolderExists("待断文件夹") {
		t.Errorf("folder should remain after one-click disconnect")
	}
	if _, ok := st.Profile(p.ID); !ok {
		t.Errorf("saved connection profile should remain after one-click disconnect")
	}
	checkClean(t, tt)
}
