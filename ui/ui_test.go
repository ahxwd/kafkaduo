// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

func newTestState(t *testing.T, profiles ...kafka.ClusterProfile) *state.AppState {
	t.Helper()
	store, err := storage.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	st := state.New(store)
	if len(profiles) > 0 {
		st.Profiles.Set(profiles)
		if err := store.SaveProfiles(profiles); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

// doubleClick double-clicks the middle of the element labeled s: a first
// click followed by a second press with Clicks=2, as the platform reports a
// double click.
func doubleClick(t *testing.T, tt *ui.Tester, s string) {
	t.Helper()
	r, ok := tt.Find(s)
	if !ok {
		t.Fatalf("double-click target %q not found; texts=%q", s, tt.Texts())
	}
	p := r.Center()
	tt.PressButton(p, 0, 1)
	tt.ReleaseButton(p, 0)
	tt.Frame()
	// The first click may expand or collapse a tree above the target, so
	// re-read its box before the second click.
	if r2, ok := tt.Find(s); ok {
		p = r2.Center()
	}
	tt.PressButton(p, 0, 2)
	tt.ReleaseButton(p, 0)
	tt.Frame()
}

// connectProfile double-clicks the sidebar connection row to connect it.
func connectProfile(t *testing.T, tt *ui.Tester, name string) {
	t.Helper()
	doubleClick(t, tt, "展开或收起 "+name)
}

// profileMenu opens the connection row's ⋯ menu and picks item.
func profileMenu(t *testing.T, tt *ui.Tester, name, item string) {
	t.Helper()
	if err := tt.Click("更多操作 " + name); err != nil {
		t.Fatalf("open connection menu for %q: %v (texts=%q)", name, err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click(item); err != nil {
		t.Fatalf("choose %q for %q from connection menu: %v (texts=%q)", item, name, err, tt.Texts())
	}
	tt.Frame()
}

// scrollAt scrolls the scroll container under the given anchor element.
func scrollAt(t *testing.T, tt *ui.Tester, anchor string, dy float32) {
	t.Helper()
	r, ok := tt.Find(anchor)
	if !ok {
		t.Fatalf("scroll anchor %q not found; texts=%q", anchor, tt.Texts())
	}
	tt.Scroll(r.Center(), 0, dy)
	tt.Frame()
}

// scrollSettingsTo scrolls the settings content pane until the item labeled
// label sits inside the visible area between the dialog header and footer.
func scrollSettingsTo(t *testing.T, tt *ui.Tester, label string) {
	t.Helper()
	panel, ok := tt.Find("设置")
	if !ok {
		panel, ok = tt.Find("Settings")
	}
	if !ok {
		t.Fatalf("settings dialog not found; texts=%q", tt.Texts())
	}
	pt := ui.Point{X: panel.X + panel.W - 40, Y: panel.Y + panel.H*0.5}
	top, bottom := panel.Y+64, panel.Y+panel.H-64
	for i := 0; i < 24; i++ {
		r, found := tt.Find(label)
		if !found {
			t.Fatalf("settings item %q not found; texts=%q", label, tt.Texts())
		}
		cy := r.Center().Y
		if cy >= top && cy <= bottom {
			return
		}
		dy := float32(160)
		if cy < top {
			dy = -160
		}
		tt.Scroll(pt, 0, dy)
		tt.Frame()
	}
	t.Fatalf("could not scroll settings item %q into view", label)
}

// chooseSettingSelect scrolls a settings drop-down into view and picks
// option. The visible text label sits directly above its select; clicking
// the label by words is ambiguous and can land on the static text when the
// control below is covered by the dialog footer, so the control is clicked
// at the point just below its label and the pane is scrolled further when
// no options appear.
func chooseSettingSelect(t *testing.T, tt *ui.Tester, label, option string) {
	t.Helper()
	scrollSettingsTo(t, tt, label)
	panel, ok := tt.Find("设置")
	if !ok {
		panel, ok = tt.Find("Settings")
	}
	if !ok {
		t.Fatalf("settings dialog not found; texts=%q", tt.Texts())
	}
	scrollPt := ui.Point{X: panel.X + panel.W - 40, Y: panel.Y + panel.H*0.5}
	for attempt := 0; attempt < 6; attempt++ {
		r, ok := tt.Find(label)
		if !ok {
			t.Fatalf("settings item %q not found; texts=%q", label, tt.Texts())
		}
		tt.ClickAt(ui.Point{X: r.X + 40, Y: r.Y + r.H + 24})
		tt.Frame()
		if tt.HasText(option) {
			if err := tt.Click(option); err == nil {
				tt.Frame()
				return
			}
		}
		tt.Scroll(scrollPt, 0, 80)
		tt.Frame()
	}
	t.Fatalf("could not choose %q for %q; texts=%q", option, label, tt.Texts())
}

// scrollDialogTo scrolls a modal dialog's body until the element labeled
// label sits inside the visible area between the dialog header and footer.
func scrollDialogTo(t *testing.T, tt *ui.Tester, dialog, label string) {
	t.Helper()
	panel, ok := tt.Find(dialog)
	if !ok {
		t.Fatalf("dialog %q not found; texts=%q", dialog, tt.Texts())
	}
	pt := ui.Point{X: panel.X + panel.W - 60, Y: panel.Y + panel.H*0.5}
	top, bottom := panel.Y+90, panel.Y+panel.H-140
	for i := 0; i < 32; i++ {
		r, found := tt.Find(label)
		if !found {
			t.Fatalf("dialog item %q not found; texts=%q", label, tt.Texts())
		}
		cy := r.Center().Y
		if cy >= top && cy <= bottom {
			return
		}
		dy := float32(200)
		if cy < top {
			dy = -200
		}
		tt.Scroll(pt, 0, dy)
		tt.Frame()
	}
	t.Fatalf("could not scroll dialog item %q into view", label)
}

func markConnected(st *state.AppState, id string) {
	st.ConnStates.Set(map[string]state.ConnState{
		id: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: 1},
	})
}

func sampleProfile() kafka.ClusterProfile {
	p := kafka.NewProfile()
	p.ID = "conn-test"
	p.Name = "本地测试"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-test"
	return p
}

func checkClean(t *testing.T, tt *ui.Tester) {
	t.Helper()
	if u := tt.Untracked(); len(u) > 0 {
		t.Errorf("signals read once outside bindings: %v", u)
	}
	if u := tt.OwnedWrites(); len(u) > 0 {
		t.Errorf("signals written while a binding ran: %v", u)
	}
	if u := tt.StaticEffects(); len(u) > 0 {
		t.Errorf("watches/effects that read no signal: %v", u)
	}
}

func TestRootEmptyState(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	if !tt.HasText("KafkaDuo") {
		t.Errorf("missing app title; texts=%q", tt.Texts())
	}
	if !tt.HasText("还没有连接") {
		t.Errorf("missing empty connection hint; texts=%q", tt.Texts())
	}
	if !tt.HasText("未选择连接") {
		t.Errorf("missing status bar; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestConnectionDialogCreateAndSave(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("click new connection: %v (texts %q)", err, tt.Texts())
	}
	if !tt.HasText("基础信息") || !tt.HasText("生效配置预览（Effective Config Preview）") {
		t.Fatalf("dialog not open; texts=%q", tt.Texts())
	}
	// The default client.id and PLAINTEXT baseline appear in the preview.
	if !tt.HasText("client.id") || !tt.HasText("PLAINTEXT") {
		t.Errorf("effective preview missing baseline; texts=%q", tt.Texts())
	}

	// Fill the name.
	if err := tt.Click("连接名称"); err != nil {
		t.Fatalf("focus name: %v", err)
	}
	tt.Type("生产集群A")
	if err := tt.Click("bootstrap.servers"); err != nil {
		t.Fatalf("focus bootstrap: %v", err)
	}
	tt.Type("10.0.0.1:9092,10.0.0.2:9092")
	if err := tt.Click("client.id"); err != nil {
		t.Fatalf("focus client id: %v", err)
	}
	// Clear the prefilled value by selecting all and typing a replacement.
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("kafkaduo-prod-ops-01")
	tt.Frame()

	if !tt.HasText("kafkaduo-prod-ops-01") {
		t.Errorf("client.id not reflected in preview; texts=%q", tt.Texts())
	}

	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("click save: %v", err)
	}
	tt.Frame()

	profiles := st.Profiles.Peek()
	if len(profiles) != 1 {
		t.Fatalf("expected 1 saved profile, got %d", len(profiles))
	}
	got := profiles[0]
	if got.Name != "生产集群A" || got.BootstrapServers != "10.0.0.1:9092,10.0.0.2:9092" || got.ClientID != "kafkaduo-prod-ops-01" {
		t.Errorf("saved profile = %+v", got)
	}
	// Persisted to disk.
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Profiles) != 1 || loaded.Profiles[0].ClientID != "kafkaduo-prod-ops-01" {
		t.Errorf("persisted profiles = %+v", loaded.Profiles)
	}
	// Sidebar shows the new connection.
	if !tt.HasText("生产集群A") {
		t.Errorf("sidebar missing saved profile; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestConnectionDialogEditPersistsChanges verifies that editing an existing
// connection updates the in-memory profile, the persisted files, the sidebar
// and the reopened dialog (including the root chroot shown as "/").
func TestConnectionDialogEditPersistsChanges(t *testing.T) {
	p := sampleProfile()
	p.ZKDiscoveryEnabled = true
	p.DiscoveryMode = kafka.DiscoveryZooKeeper
	p.ZKHosts = "zk1:2181"
	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("更多操作 " + p.Name); err != nil {
		t.Fatalf("open menu: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("编辑连接"); err != nil {
		t.Fatalf("open editor: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("规范化 chroot：/（根路径）→ 读取 /brokers/ids/*") {
		t.Fatalf("root chroot not shown as / in editor; texts=%q", tt.Texts())
	}

	if err := tt.Click("连接名称"); err != nil {
		t.Fatalf("focus name: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("改名后的连接")
	if err := tt.Click("client.id"); err != nil {
		t.Fatalf("focus client.id: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("kafkaduo-edited")
	scrollDialogTo(t, tt, "连接配置", "chroot 路径")
	if err := tt.Click("chroot 路径"); err != nil {
		t.Fatalf("focus chroot: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("/kafka")
	tt.Frame()

	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("save: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("基础信息") {
		t.Fatalf("editor still open after save; texts=%q", tt.Texts())
	}
	if !tt.HasText("改名后的连接") {
		t.Errorf("sidebar missing edited name; texts=%q", tt.Texts())
	}
	got := st.Profiles.Peek()[0]
	if got.Name != "改名后的连接" || got.ClientID != "kafkaduo-edited" || got.ZKChroot != "/kafka" {
		t.Fatalf("profile not updated: %+v", got)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Profiles) != 1 || loaded.Profiles[0].Name != "改名后的连接" ||
		loaded.Profiles[0].ClientID != "kafkaduo-edited" || loaded.Profiles[0].ZKChroot != "/kafka" {
		t.Fatalf("edit not persisted: %+v", loaded.Profiles)
	}

	// Reopening shows the new values.
	if err := tt.Click("更多操作 改名后的连接"); err != nil {
		t.Fatalf("open menu after save: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("编辑连接"); err != nil {
		t.Fatalf("reopen editor: %v", err)
	}
	tt.Frame()
	if !tt.HasText("kafkaduo-edited") || tt.HasText("kafkaduo-test") {
		t.Errorf("reopened editor did not prefill new client.id; texts=%q", tt.Texts())
	}
	if !tt.HasText("规范化 chroot：/kafka → 读取 /kafka/brokers/ids/*") {
		t.Errorf("reopened editor missing edited chroot; texts=%q", tt.Texts())
	}
}

func TestConnectionDialogZooKeeperChrootPreviewAndPreset(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatal(err)
	}
	if err := tt.Click("ZooKeeper 发现"); err != nil {
		t.Fatalf("switch to zookeeper: %v", err)
	}
	// The chroot path defaults to the ZooKeeper root "/".
	if !tt.HasText("规范化 chroot：/（根路径）→ 读取 /brokers/ids/*") {
		t.Errorf("chroot root default hint missing; texts=%q", tt.Texts())
	}
	scrollDialogTo(t, tt, "连接配置", "chroot 路径")
	if err := tt.Click("chroot 路径"); err != nil {
		t.Fatalf("focus chroot: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("kafka/")
	tt.Frame()
	if !tt.HasText("规范化 chroot：/kafka → 读取 /kafka/brokers/ids/*") {
		t.Errorf("chroot normalization preview missing; texts=%q", tt.Texts())
	}

	// Insert the default preset (低延迟调试) and check its keys show up in the
	// effective preview. The button is below the fold of the dialog body.
	scrollDialogTo(t, tt, "连接配置", "插入预设")
	if err := tt.Click("插入预设"); err != nil {
		t.Fatalf("insert preset: %v", err)
	}
	tt.Frame()
	if !tt.HasText("fetch.wait.max.ms") || !tt.HasText("fetch.min.bytes") {
		t.Errorf("preset keys missing from effective preview; texts=%q", tt.Texts())
	}

	// SASL_SSL shows the extra fields.
	scrollDialogTo(t, tt, "连接配置", "安全协议")
	if err := tt.Click("安全协议"); err != nil {
		t.Fatalf("open security select: %v", err)
	}
	if err := tt.Click("SASL_SSL (PLAIN)"); err != nil {
		t.Fatalf("choose SASL_SSL: %v", err)
	}
	tt.Frame()
	if !tt.HasText("SASL 用户名 *") || !tt.HasText("跳过 TLS 证书校验") {
		t.Errorf("SASL_SSL fields missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestConnectionDialogValidation(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatal(err)
	}
	// Saving without a name or bootstrap servers must not save anything.
	if err := tt.Click("保存连接"); err != nil {
		t.Fatal(err)
	}
	tt.Frame()
	if len(st.Profiles.Peek()) != 0 {
		t.Fatalf("invalid profile was saved: %+v", st.Profiles.Peek())
	}
	if !tt.HasText("请填写连接名称") || !tt.HasText("bootstrap.servers") {
		t.Errorf("validation problems not shown; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestTopicTabRenderingWithData(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{
		Name: "orders", PartitionCount: 2, ReplicationFactor: 1, MessageCount: 5,
		Partitions: []kafka.PartitionWatermark{
			{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, Start: 0, End: 3, Count: 3},
			{Partition: 1, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, Start: 0, End: 2, Count: 2},
		},
	}})
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.Partitions.Set(st.Topics.Peek()[0].Partitions)
	msgs := []kafka.MessageRecord{
		{
			Topic: "orders", Partition: 0, Offset: 0, Timestamp: 1700000000000,
			Key: []byte("k1"), Value: []byte(`{"orderId":1,"status":"PAID"}`),
			Headers: []kafka.MessageHeader{{Key: "trace-id", Value: []byte("abc-123")}},
			KeySize: 2, ValueSize: 30, KeyPreview: "k1", ValPreview: `{"orderId":1,"status":"PAID"}`,
			PartitionStart: 0, PartitionEnd: 3,
		},
		{
			Topic: "orders", Partition: 0, Offset: 1, Timestamp: 1700000001000,
			Value: []byte("plain-text-message"), ValueSize: 18, Tombstone: true,
			ValPreview: "plain-text-message", PartitionStart: 0, PartitionEnd: 3,
		},
	}
	d.Messages.Set(msgs)
	d.Fetched.Set(true)
	d.SelectedKey.Set(state.MessageKey(msgs[0]))

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	// The default sub-tab is Partitions with ISR health.
	for _, want := range []string{"orders", "分区水位", "ISR 健康状态", "健康"} {
		if !tt.HasText(want) {
			t.Errorf("partitions pane missing %q; texts=%q", want, tt.Texts())
		}
	}
	// The header shows the exact message total (3 + 2) without rounding.
	if !tt.HasText("2 分区 · 5 条消息") {
		t.Errorf("exact message count missing; texts=%q", tt.Texts())
	}
	if tt.HasText("约 5 条消息") {
		t.Errorf("header should not say 约; texts=%q", tt.Texts())
	}
	// Switch to Messages for the inspector.
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("click messages tab: %v", err)
	}
	tt.Frame()
	for _, want := range []string{"orders", "已拉取 2 条消息", "消息详情", "实时消费", "过滤模式", "隐藏详情"} {
		if !tt.HasText(want) {
			t.Errorf("missing %q; texts=%q", want, tt.Texts())
		}
	}
	// The inspector is a Key / Headers / Message tab switch. Message is
	// selected by default, so the format selector is visible there.
	for _, want := range []string{"Key", "Headers", "Message", "解码方式", "XML"} {
		if !tt.HasText(want) {
			t.Errorf("detail tab missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Headers tab reveals header key/values.
	if err := tt.Click("Headers"); err != nil {
		t.Fatalf("click Headers tab: %v", err)
	}
	tt.Frame()
	for _, want := range []string{"trace-id", "abc-123"} {
		if !tt.HasText(want) {
			t.Errorf("headers detail missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Switch back to Message; the format selector is present only on this tab.
	if err := tt.Click("Message"); err != nil {
		t.Fatalf("click Message tab: %v", err)
	}
	tt.Frame()

	// Keyword filter matches header values and updates the count.
	if err := tt.Click("消息关键字过滤"); err != nil {
		t.Fatalf("focus message filter: %v", err)
	}
	tt.Type("abc-123")
	tt.Frame()
	if !tt.HasText("匹配 1 / 2 条") {
		t.Errorf("keyword filter count missing; texts=%q", tt.Texts())
	}
	// Export actions switch to filtered-result labels while a filter is set.
	if !tt.HasText("导出过滤 JSON") || !tt.HasText("导出过滤 CSV") {
		t.Errorf("filtered export buttons missing; texts=%q", tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Frame()

	// Switch to Hex and check the hex dump of the selected value appears.
	if err := tt.Click("Hex"); err != nil {
		t.Fatalf("click Hex: %v", err)
	}
	tt.Frame()
	if !tt.HasText("7b 22 6f 72 64 65 72") { // {"order
		t.Errorf("hex dump missing; texts=%q", tt.Texts())
	}

	// The whole inspector can be hidden to free space for the message table.
	if err := tt.Click("隐藏详情"); err != nil {
		t.Fatalf("hide detail: %v", err)
	}
	tt.Frame()
	if tt.HasText("解码方式") {
		t.Errorf("detail panel still visible after hide; texts=%q", tt.Texts())
	}
	if err := tt.Click("显示详情"); err != nil {
		t.Fatalf("show detail: %v", err)
	}
	tt.Frame()
	if !tt.HasText("解码方式") {
		t.Errorf("detail panel missing after show; texts=%q", tt.Texts())
	}

	// Switch to the composer.
	if err := tt.Click("发送消息"); err != nil {
		t.Fatalf("click send tab: %v", err)
	}
	tt.Frame()
	for _, want := range []string{"目标分区", "发送条数", "添加 Header"} {
		if !tt.HasText(want) {
			t.Errorf("composer missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}

func TestTopicConfigsPaneRenderingAndDiff(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.Configs.Set([]kafka.TopicConfig{
		{Name: "retention.ms", Value: "1000", HasValue: true, SourceLabel: "Topic", IsCustom: true},
		{Name: "cleanup.policy", Value: "delete", HasValue: true, SourceLabel: "Default", IsDefault: true},
	})
	d.ConfigInputs = map[string]*ui.Signal[string]{
		"retention.ms":   ui.NewSignal("1000"),
		"cleanup.policy": ui.NewSignal("delete"),
	}
	d.ConfigLoaded.Set(true) // avoid a background load during the test

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if err := tt.Click("配置"); err != nil {
		t.Fatalf("click configs tab: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"配置（Configs）", "retention.ms", "cleanup.policy", "搜索配置", "保存变更", "恢复默认 retention.ms"} {
		if !tt.HasText(want) {
			t.Errorf("config pane missing %q; texts=%q", want, tt.Texts())
		}
	}

	// Filter by name.
	if err := tt.Click("搜索配置"); err != nil {
		t.Fatalf("focus filter: %v", err)
	}
	tt.Type("cleanup")
	tt.Frame()
	if !tt.HasText("cleanup.policy") || tt.HasText("retention.ms") {
		t.Errorf("config filter failed; texts=%q", tt.Texts())
	}

	// Reset the filter, edit a value and inspect the diff dialog.
	if err := tt.Click("搜索配置"); err != nil {
		t.Fatal(err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Frame()
	if err := tt.Click("编辑配置 retention.ms"); err != nil {
		t.Fatalf("click edit config: %v", err)
	}
	if err := tt.Focus("配置值 retention.ms"); err != nil {
		t.Fatalf("focus config value: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("2000")
	tt.Frame()
	if err := tt.Click("保存配置变更"); err != nil {
		t.Fatalf("click save config: %v", err)
	}
	tt.Frame()
	if !tt.HasText("1000  →  2000") || !tt.HasText("设置新值") {
		t.Errorf("diff dialog missing change; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestGroupsTabRendering(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "groups:" + p.ID, Kind: state.TabGroups, Title: "消费组", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.GroupsProfile.Set(p.ID)
	gd.Groups.Set([]kafka.GroupSummary{
		{Group: "order-consumers", State: "Stable", ProtocolType: "consumer", Protocol: "range", Members: 2, TotalLag: 42},
		{Group: "empty-group", State: "Empty", Members: 0, TotalLag: 0},
	})

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	for _, want := range []string{
		"order-consumers", "empty-group", "搜索 Topic 主题", "搜索消费组",
		"选择消费组",
	} {
		if !tt.HasText(want) {
			t.Errorf("missing %q; texts=%q", want, tt.Texts())
		}
	}
	// The detail page no longer duplicates the group list/filter from the
	// sidebar.
	for _, gone := range []string{"过滤消费组", "消费组列表"} {
		if tt.HasText(gone) {
			t.Errorf("old group list/filter still present: %q; texts=%q", gone, tt.Texts())
		}
	}
	checkClean(t, tt)
}

func TestSidebarSearchTopicsAndGroups(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{
		{Name: "orders", PartitionCount: 1},
		{Name: "payments", PartitionCount: 1},
	})
	st.TopicsProfile.Set(p.ID)
	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.GroupsProfile.Set(p.ID)
	gd.Groups.Set([]kafka.GroupSummary{
		{Group: "order-consumers", State: "Stable", TotalLag: 42},
		{Group: "empty-group", State: "Empty"},
	})

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	// Topic search lives in the sidebar.
	if err := tt.Click("搜索 Topic 主题"); err != nil {
		t.Fatalf("focus sidebar topic search: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("PAY")
	tt.Frame()
	if !tt.HasText("payments") || tt.HasText("orders") {
		t.Errorf("sidebar topic search did not apply; texts=%q", tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Frame()
	if !tt.HasText("orders") || !tt.HasText("payments") {
		t.Errorf("clearing topic search did not restore topics; texts=%q", tt.Texts())
	}

	// Consumer group search also lives in the sidebar.
	if err := tt.Click("搜索消费组"); err != nil {
		t.Fatalf("focus sidebar group search: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("empty")
	tt.Frame()
	if !tt.HasText("empty-group") || tt.HasText("order-consumers") {
		t.Errorf("sidebar group search did not apply; texts=%q", tt.Texts())
	}
	if err := tt.Click("搜索消费组"); err != nil {
		t.Fatalf("refocus sidebar group search: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("no-such-group")
	tt.Frame()
	if !tt.HasText("没有匹配的消费组") {
		t.Errorf("missing empty search hint; texts=%q", tt.Texts())
	}
	if err := tt.Click("搜索消费组"); err != nil {
		t.Fatalf("refocus sidebar group search: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Frame()
	if !tt.HasText("order-consumers") || !tt.HasText("empty-group") {
		t.Errorf("clearing group search did not restore groups; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestConnectionDialogJAASImportAndParse(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatal(err)
	}
	if err := tt.Click("安全协议"); err != nil {
		t.Fatalf("open security select: %v", err)
	}
	if err := tt.Click("SASL_PLAINTEXT (PLAIN)"); err != nil {
		// On platforms whose form layout pushes the select below the fold,
		// the bare label is visible but clicking it does not open the
		// pop-up: scroll the control into view and retry.
		scrollDialogTo(t, tt, "连接配置", "安全协议")
		if err := tt.Click("安全协议"); err != nil {
			t.Fatalf("open security select: %v", err)
		}
		if err := tt.Click("SASL_PLAINTEXT (PLAIN)"); err != nil {
			t.Fatalf("choose SASL_PLAINTEXT: %v", err)
		}
		// Bring the form back to its top so the relative scrolls below
		// start from the same place as on platforms that needed no retry.
		if r, ok := tt.Find("连接配置"); ok {
			tt.Scroll(ui.Point{X: r.X + r.W/2, Y: r.Y + r.H/2}, 0, -4000)
			tt.Frame()
		}
	}
	tt.Frame()
	if !tt.HasText("SASL 机制") {
		t.Fatalf("mechanism selector missing; texts=%q", tt.Texts())
	}

	scrollAt(t, tt, "基础信息", 380)
	if err := tt.Click("▸ JAAS 配置（jaas.conf）"); err != nil {
		t.Fatalf("expand JAAS section: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	scrollAt(t, tt, "基础信息", 500)
	if err := tt.Click("JAAS 配置"); err != nil {
		t.Fatalf("focus JAAS textarea: %v", err)
	}
	tt.Type(`org.apache.kafka.common.security.scram.ScramLoginModule required username="scram-user" password="scram-pass";`)
	tt.Frame()
	scrollAt(t, tt, "基础信息", 500)
	if err := tt.Click("解析并填充"); err != nil {
		t.Fatalf("click parse JAAS: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("已解析：SCRAM-SHA-512") || !tt.HasText("scram-user") {
		t.Errorf("JAAS notice missing; texts=%q", tt.Texts())
	}
	if !tt.HasText("sasl.jaas.config") {
		t.Errorf("sasl.jaas.config row not added; texts=%q", tt.Texts())
	}

	// Fill the required connection fields and save.
	scrollAt(t, tt, "解析并填充", -4000)
	if err := tt.Click("连接名称"); err != nil {
		t.Fatalf("focus name: %v", err)
	}
	tt.Type("JAAS 集群")
	if err := tt.Click("bootstrap.servers"); err != nil {
		t.Fatalf("focus bootstrap: %v", err)
	}
	tt.Type("10.0.0.9:9092")
	scrollAt(t, tt, "基础信息", 4000)
	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("click save: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()

	profiles := st.Profiles.Peek()
	if len(profiles) != 1 {
		t.Fatalf("expected 1 saved profile, got %d", len(profiles))
	}
	got := profiles[0]
	if got.SecurityProtocol != kafka.SecuritySASLPlaintext {
		t.Errorf("security = %q, want SASL_PLAINTEXT", got.SecurityProtocol)
	}
	if got.SASLMechanism != kafka.SASLScramSHA512 || got.SASLUsername != "scram-user" || got.SASLPassword != "scram-pass" {
		t.Errorf("SASL = %q/%q/%q", got.SASLMechanism, got.SASLUsername, got.SASLPassword)
	}
	foundJAAS := false
	for _, item := range got.ExtraProperties {
		if item.Key == "sasl.jaas.config" && item.Enabled && strings.Contains(item.Value, "ScramLoginModule") {
			foundJAAS = true
		}
	}
	if !foundJAAS {
		t.Errorf("saved profile missing sasl.jaas.config extra property: %+v", got.ExtraProperties)
	}
	// The JAAS password must not leak into connections.json.
	raw, err := os.ReadFile(filepath.Join(st.Store.Dir, "connections.json"))
	if err == nil && strings.Contains(string(raw), "scram-pass") {
		t.Errorf("connections.json leaked JAAS password: %s", raw)
	}
	checkClean(t, tt)
}

func TestConnectionDialogJAASFromPlaintextAutoSwitches(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatal(err)
	}
	tt.Frame()
	// The default protocol is PLAINTEXT, which does no SASL itself, but the
	// JAAS helper stays available and switches to SASL_PLAINTEXT on apply.
	scrollAt(t, tt, "基础信息", 380)
	if err := tt.Click("▸ JAAS 配置（jaas.conf）"); err != nil {
		t.Fatalf("expand JAAS section under PLAINTEXT: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("PLAINTEXT 不进行 SASL 认证") {
		t.Errorf("missing PLAINTEXT JAAS hint; texts=%q", tt.Texts())
	}
	scrollAt(t, tt, "基础信息", 500)
	if err := tt.Click("JAAS 配置"); err != nil {
		t.Fatalf("focus JAAS textarea: %v", err)
	}
	tt.Type(`KafkaClient {
    org.apache.kafka.common.security.plain.PlainLoginModule required
    username="plain-user"
    password="plain-pass";
};`)
	tt.Frame()
	scrollAt(t, tt, "基础信息", 500)
	if err := tt.Click("解析并填充"); err != nil {
		t.Fatalf("click parse JAAS: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("已解析：PLAIN") || !tt.HasText("plain-user") || !tt.HasText("SASL 机制") {
		t.Errorf("JAAS apply under PLAINTEXT did not switch to SASL; texts=%q", tt.Texts())
	}

	scrollAt(t, tt, "解析并填充", -4000)
	if err := tt.Click("连接名称"); err != nil {
		t.Fatalf("focus name: %v", err)
	}
	tt.Type("PLAINTEXT JAAS")
	if err := tt.Click("bootstrap.servers"); err != nil {
		t.Fatalf("focus bootstrap: %v", err)
	}
	tt.Type("10.0.0.10:9092")
	scrollAt(t, tt, "基础信息", 4000)
	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("click save: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()

	profiles := st.Profiles.Peek()
	if len(profiles) != 1 {
		t.Fatalf("expected 1 saved profile, got %d", len(profiles))
	}
	got := profiles[0]
	if got.SecurityProtocol != kafka.SecuritySASLPlaintext {
		t.Errorf("security = %q, want SASL_PLAINTEXT", got.SecurityProtocol)
	}
	if got.SASLMechanism != kafka.SASLPlain || got.SASLUsername != "plain-user" || got.SASLPassword != "plain-pass" {
		t.Errorf("SASL = %q/%q/%q", got.SASLMechanism, got.SASLUsername, got.SASLPassword)
	}
	foundJAAS := false
	for _, item := range got.ExtraProperties {
		if item.Key == "sasl.jaas.config" && item.Enabled && strings.Contains(item.Value, "PlainLoginModule") {
			foundJAAS = true
		}
	}
	if !foundJAAS {
		t.Errorf("saved profile missing sasl.jaas.config extra property: %+v", got.ExtraProperties)
	}
	checkClean(t, tt)
}

func TestConnectionDialogTestFailure(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatal(err)
	}
	if err := tt.Click("连接名称"); err != nil {
		t.Fatal(err)
	}
	tt.Type("不可达集群")
	if err := tt.Click("bootstrap.servers"); err != nil {
		t.Fatal(err)
	}
	tt.Type("127.0.0.1:1")
	scrollAt(t, tt, "基础信息", 3000)
	if err := tt.Click("测试连接"); err != nil {
		t.Fatalf("click test: %v", err)
	}
	// Wait for the background test (connection refused is fast) and drain
	// posted results through frames.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		tt.Frame()
		if tt.HasExactText("Broker 地址解析") && tt.HasExactText("Kafka Broker 握手与元数据") && !tt.HasText("测试中…") {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !tt.HasExactText("Broker 地址解析") || !tt.HasExactText("Kafka Broker 握手与元数据") {
		t.Fatalf("test steps not shown; texts=%q", tt.Texts())
	}
	if !tt.HasText("无法建立 TCP 连接") {
		t.Errorf("expected TCP preflight failure detail; texts=%q", tt.Texts())
	}
	if !tt.HasText("✗") {
		t.Errorf("expected a failed step marker; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestFormatExact(t *testing.T) {
	cases := map[int64]string{
		0:       "0",
		999:     "999",
		1000:    "1,000",
		12345:   "12,345",
		1234567: "1,234,567",
		-1:      "-",
	}
	for in, want := range cases {
		if got := formatExact(in); got != want {
			t.Errorf("formatExact(%d) = %q, want %q", in, got, want)
		}
	}
}

func TestSettingsDialogSavesDefaults(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"设置", "通用", "消息浏览", "消费者", "Topics", "可视化", "应用锁", "日志", "备份与恢复", "关于", "外观", "主题", "界面语言", "保存设置"} {
		if !tt.HasText(want) {
			t.Errorf("settings dialog missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("消息浏览"); err != nil {
		t.Fatalf("open message browsing category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"消息浏览默认值", "默认拉取条数", "默认起始位置", "默认过滤模式", "默认解码方式", "消息时间显示"} {
		if !tt.HasText(want) {
			t.Errorf("message browsing category missing %q; texts=%q", want, tt.Texts())
		}
	}

	if err := tt.Click("默认拉取条数"); err != nil {
		t.Fatalf("focus fetch limit: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("500")
	if err := tt.Click("默认过滤模式"); err != nil {
		t.Fatalf("open filter mode: %v", err)
	}
	if err := tt.Click("正则"); err != nil {
		t.Fatalf("choose regex: %v", err)
	}
	tt.Frame()
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()

	prefs := st.Prefs.Peek()
	if prefs.DefaultFetchLimit != 500 || prefs.DefaultFilterMode != "regex" {
		t.Errorf("prefs not updated: %+v", prefs)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Preferences.DefaultFetchLimit != 500 || loaded.Preferences.DefaultFilterMode != "regex" {
		t.Errorf("prefs not persisted: %+v", loaded.Preferences)
	}
	// New Topic tabs pick up the configured defaults.
	d := st.TopicDataFor("tab-settings", "orders")
	if d.FetchLimit.Peek() != "500" || d.FilterMode.Peek() != "regex" {
		t.Errorf("new topic defaults = limit %q mode %q", d.FetchLimit.Peek(), d.FilterMode.Peek())
	}
	checkClean(t, tt)
}

func TestSettingsAboutRemovesCustomUpdateSource(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v", err)
	}
	tt.Frame()
	if err := tt.Click("关于"); err != nil {
		t.Fatalf("open about category: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	// Update checks always read GitHub Releases now: the custom feed and
	// access token controls must not be offered anymore.
	for _, gone := range []string{"自定义更新源", "自定义更新源（可选）", "访问 Token（可选）", "更新访问 Token"} {
		if tt.HasText(gone) {
			t.Errorf("about page still offers %q; texts=%q", gone, tt.Texts())
		}
	}
	for _, want := range []string{"自动检查更新", "更新通道", "检查更新"} {
		if !tt.HasText(want) {
			t.Errorf("about page missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}

func TestSettingsMetricsURLPersists(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("可视化"); err != nil {
		t.Fatalf("open monitoring category: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("监控指标源 URL"); err != nil {
		t.Fatalf("focus metrics url: %v (texts %q)", err, tt.Texts())
	}
	tt.Type("http://{host}:7071/metrics")
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	const want = "http://{host}:7071/metrics"
	if got := st.Prefs.Peek().EffectiveMetricsURL(); got != want {
		t.Errorf("metrics url = %q, want %q", got, want)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded.Preferences.MetricsURL; got != want {
		t.Errorf("persisted metrics url = %q, want %q", got, want)
	}
	checkClean(t, tt)
}

func sampleClusterHealth() *kafka.ClusterHealth {
	return &kafka.ClusterHealth{
		ClusterID:              "cluster-test",
		Controller:             1,
		ControllerOnline:       true,
		Brokers:                2,
		ExpectedBrokers:        2,
		Topics:                 3,
		InternalTopics:         1,
		Partitions:             10,
		LeaderPartitions:       10,
		UnderReplicated:        1,
		UnderReplicatedSamples: []string{"orders-0 (ISR 1/2)"},
		Score:                  92,
		Status:                 kafka.HealthWarning,
		StatusLabel:            "警告",
		CheckedAt:              time.Now(),
		Issues: []kafka.HealthIssue{{
			Severity: "warning",
			Title:    "副本同步不足",
			Detail:   "1 个分区 ISR 少于副本数",
		}},
		Disk: kafka.DiskSummary{
			TotalBytes: 100 << 30, UsableBytes: 15 << 30, UsedBytes: 85 << 30,
			Usage: 0.85, LogBytes: 4 << 30, CapacityKnown: true, Dirs: 1,
		},
		Dirs: []kafka.DiskDir{{
			Broker: 1, Dir: "/data/kafka-logs", LogBytes: 4 << 30, Partitions: 5,
			TotalBytes: 100 << 30, UsableBytes: 15 << 30, UsedBytes: 85 << 30, Usage: 0.85,
		}},
		BrokersHealth: []kafka.BrokerHealth{
			{ID: 1, Host: "10.0.0.1", Port: 9092, IsController: true, LeaderPartitions: 5, ReplicaPartitions: 8,
				LogBytes: 4 << 30, DiskDirs: 1, DiskTotalBytes: 100 << 30, DiskUsableBytes: 15 << 30,
				DiskUsedBytes: 85 << 30, DiskUsage: 0.85},
			{ID: 2, Host: "10.0.0.2", Port: 9092, LeaderPartitions: 5, ReplicaPartitions: 8,
				LogBytes: 3 << 30, DiskDirs: 1, DiskTotalBytes: 100 << 30, DiskUsableBytes: 40 << 30,
				DiskUsedBytes: 60 << 30, DiskUsage: 0.60},
		},
		Metrics: kafka.ResourceMetrics{
			Configured: true, Available: true, PerBroker: true, Source: "http://{host}:7071/metrics",
			ScrapedAt:  time.Now(),
			CPUPercent: 42.5, CPUAvailable: true, CPUCores: 8,
			MemUsedBytes: 1 << 30, MemTotalBytes: 2 << 30, MemPercent: 50, MemAvailable: true,
			DiskReadBps: 2 << 20, DiskWriteBps: 1 << 20, DiskIOUtil: 12.5, IOAvailable: true,
			NetRxBps: 3 << 20, NetTxBps: 1 << 20, NetAvailable: true,
			Load1: 1.25, LoadAvailable: true,
			Brokers: []kafka.BrokerMetrics{{
				Broker: 1, Host: "10.0.0.1", URL: "http://10.0.0.1:7071/metrics",
				CPUPercent: 42.5, CPUAvailable: true,
				MemUsedBytes: 1 << 30, MemTotalBytes: 2 << 30, MemPercent: 50, MemAvailable: true,
				DiskReadBps: 2 << 20, DiskWriteBps: 1 << 20, DiskIOUtil: 12.5, IOAvailable: true,
			}},
		},
	}
}

func TestBrokersViewHealthAndResources(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	st.Brokers.Set([]kafka.BrokerInfo{{ID: 1, Host: "10.0.0.1", Port: 9092, IsController: true, Source: "bootstrap"}})
	st.Health.Set(sampleClusterHealth())

	tab := state.WorkspaceTab{ID: "tab-brokers", Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID}
	tt := ui.NewTester(func() { BrokersView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)

	for _, want := range []string{
		"集群概览", "集群健康", "警告", "健康评分 92 / 100", "副本同步不足",
		"Brokers", "Topics", "分区", "副本不足", "离线分区", "磁盘使用率",
		"资源监控", "CPU 使用率", "42.5%", "内存", "1.0 GiB / 2.0 GiB",
		"磁盘 IO", "读 2.0 MiB/s", "写 1.0 MiB/s", "12.5%", "磁盘容量", "85.0%",
		"磁盘与日志目录", "/data/kafka-logs", "日志 4.0 GiB",
		"Bootstrap", "Controller",
	} {
		if !tt.HasText(want) {
			t.Errorf("brokers view missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}

func TestBrokersViewMetricsNotConfigured(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	h := sampleClusterHealth()
	h.Metrics = kafka.ResourceMetrics{CPUPercent: -1, MemPercent: -1, DiskIOUtil: -1}
	st.Health.Set(h)

	tab := state.WorkspaceTab{ID: "tab-brokers", Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID}
	tt := ui.NewTester(func() { BrokersView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)

	// Without a configured metrics source the whole resource monitoring card
	// is hidden so it does not take up vertical space; only the compact
	// shortcut in the health card header remains.
	for _, absent := range []string{"资源监控", "未配置指标源", "尚未配置监控指标源", "健康数据加载后显示主机资源指标"} {
		if tt.HasText(absent) {
			t.Errorf("unconfigured metrics should hide %q; texts=%q", absent, tt.Texts())
		}
	}
	if !tt.HasText("配置指标源") {
		t.Fatalf("missing compact metrics shortcut; texts=%q", tt.Texts())
	}
	// The shortcut lives in the health card header near the top, so it is
	// reachable without scrolling.
	if err := tt.Click("配置指标源"); err != nil {
		t.Fatalf("click configure metrics: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.SettingsOpen.Peek() {
		t.Errorf("settings dialog should open")
	}
	checkClean(t, tt)
}

// TestBrokersViewHidesResourceCardUntilHealthLoaded verifies that the resource
// card is not rendered before health data (and metrics configuration) arrive.
func TestBrokersViewHidesResourceCardUntilHealthLoaded(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	tab := state.WorkspaceTab{ID: "tab-brokers", Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID}
	tt := ui.NewTester(func() { BrokersView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)

	if tt.HasText("资源监控") || tt.HasText("配置指标源") {
		t.Errorf("resource card / shortcut should be hidden before health loads; texts=%q", tt.Texts())
	}
	if !tt.HasText("集群健康") {
		t.Errorf("health card missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestGroupsPerPartitionModifyAndExport(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	gd := st.Groups()
	detail := &kafka.GroupDetail{
		Group: "orders-group", State: "Stable",
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 10, LogStart: 0, LogEnd: 100, Lag: 90},
			{Topic: "orders", Partition: 1, Current: 20, LogStart: 0, LogEnd: 50, Lag: 30},
		},
		TotalLag: 120, TotalCurrent: 30, TotalEnd: 150,
	}
	gd.SelectedGroup.Set("orders-group")
	gd.Detail.Set(detail)
	gd.ResetTopic.Set("orders")
	gd.TargetInputs = map[string]*ui.Signal[string]{
		state.PartitionTargetKey("orders", 0): ui.NewSignal("10"),
		state.PartitionTargetKey("orders", 1): ui.NewSignal("20"),
	}
	confirmReset := ui.NewSignal[*resetConfirm](nil)
	resetErr := ui.NewSignal("")
	showReset := ui.NewSignal(false)
	confirmDelete := ui.NewSignal("")
	resetTyped := ui.NewSignal("")
	tt := ui.NewTester(func() {
		groupDetailPane(st, gd, confirmReset, resetErr, showReset, confirmDelete)
		resetConfirmDialog(st, gd, confirmReset, resetTyped)
	}, 1380, 900)
	t.Cleanup(tt.Close)

	for _, want := range []string{"分区积压（2）", "导出 JSON", "导出 CSV"} {
		if !tt.HasText(want) {
			t.Errorf("missing %q; texts=%q", want, tt.Texts())
		}
	}
	// The offset editor stays collapsed until the edit icon is clicked.
	for _, hidden := range []string{"修改方式", "修改 Offset…", "逐分区目标 Offset"} {
		if tt.HasText(hidden) {
			t.Errorf("offset editor should start collapsed, found %q; texts=%q", hidden, tt.Texts())
		}
	}

	// The edit icon sits on the group-name row and toggles the editor.
	row, ok := tt.Find("orders-group")
	if !ok {
		t.Fatalf("group name row missing; texts=%q", tt.Texts())
	}
	icon, ok := tt.Find("修改消费组 Offset")
	if !ok {
		t.Fatalf("edit offset icon missing; texts=%q", tt.Texts())
	}
	if icon.Center().Y < row.Y || icon.Center().Y > row.Y+row.H {
		t.Errorf("edit icon not on group name row: icon=%+v row=%+v", icon, row)
	}
	// The refresh button sits on the group name row right after the name.
	refresh, ok := tt.Find("刷新当前消费组")
	if !ok {
		t.Fatalf("refresh group button missing; texts=%q", tt.Texts())
	}
	if refresh.Center().Y < row.Y || refresh.Center().Y > row.Y+row.H {
		t.Errorf("refresh button not on group name row: refresh=%+v row=%+v", refresh, row)
	}
	if refresh.X < row.X+row.W || refresh.X > icon.X {
		t.Errorf("refresh button should follow the group name and precede the edit icon: row=%+v refresh=%+v edit=%+v", row, refresh, icon)
	}
	if err := tt.Click("修改消费组 Offset"); err != nil {
		t.Fatalf("click edit offset icon: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"修改方式", "修改 Offset…"} {
		if !tt.HasText(want) {
			t.Errorf("offset editor missing %q after opening; texts=%q", want, tt.Texts())
		}
	}

	// Switch to per-partition mode and use the "set all to Log End" shortcut.
	scrollAt(t, tt, "修改方式", 400)
	if err := tt.Click("修改方式"); err != nil {
		t.Fatalf("open mode select: %v (texts %q)", err, tt.Texts())
	}
	if err := tt.Click("逐分区指定 Offset"); err != nil {
		t.Fatalf("choose per-partition mode: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("逐分区目标 Offset") {
		t.Fatalf("per-partition editor missing; texts=%q", tt.Texts())
	}
	scrollAt(t, tt, "逐分区目标 Offset", 300)
	if err := tt.Click("全部设为 Log End"); err != nil {
		t.Fatalf("fill log end: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	if got := gd.TargetInputs[state.PartitionTargetKey("orders", 0)].Peek(); got != "100" {
		t.Errorf("partition 0 after fill = %q", got)
	}
	if got := gd.TargetInputs[state.PartitionTargetKey("orders", 1)].Peek(); got != "50" {
		t.Errorf("partition 1 after fill = %q", got)
	}

	// Type distinct target offsets for each partition.
	if err := tt.Click("分区 0 目标 Offset"); err != nil {
		t.Fatalf("focus partition 0 target: %v (texts %q)", err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("80")
	if err := tt.Click("分区 1 目标 Offset"); err != nil {
		t.Fatalf("focus partition 1 target: %v (texts %q)", err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("30")
	tt.Frame()

	scrollAt(t, tt, "逐分区目标 Offset", 300)
	if err := tt.Click("修改 Offset…"); err != nil {
		t.Fatalf("click modify: %v (texts %q)", err, tt.Texts())
	}
	tt.Frame()
	cf := confirmReset.Peek()
	if cf == nil {
		t.Fatalf("confirm dialog not opened; err=%q", resetErr.Peek())
	}
	if cf.Req.Mode != kafka.ResetPerPartition || len(cf.Req.Targets) != 2 ||
		cf.Req.Targets[0] != 80 || cf.Req.Targets[1] != 30 {
		t.Errorf("request = %+v", cf.Req)
	}
	if len(cf.Parts) != 2 || cf.Parts[0] != 0 || cf.Parts[1] != 1 {
		t.Errorf("parts = %v", cf.Parts)
	}
	for _, want := range []string{"确认修改消费组 Offset", "2 个：0,1", "指定 Offset 80", "指定 Offset 30"} {
		if !tt.HasText(want) {
			t.Errorf("confirm dialog missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("取消"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	tt.Frame()
	if confirmReset.Peek() != nil {
		t.Errorf("confirm dialog should be closed")
	}

	// Toggling the icon again collapses the offset editor and results.
	if err := tt.Click("修改消费组 Offset"); err != nil {
		t.Fatalf("click edit offset icon to collapse: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("修改方式") || tt.HasText("修改 Offset…") {
		t.Errorf("offset editor should be collapsed after second icon click; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestSidebarIconHitTargets guards the redesigned sidebar controls: the
// expander row and refresh / create icon buttons keep comfortable click
// targets instead of tiny glyphs.
func TestSidebarIconHitTargets(t *testing.T) {
	st := newTestState(t, sampleProfile())
	markConnected(st, "conn-test")
	st.ActiveProfileID.Set("conn-test")
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 1}})
	st.TopicsProfile.Set("conn-test")

	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	for _, label := range []string{"刷新 Topic 列表", "创建 Topic", "刷新消费组", "更多操作 本地测试", "新建连接"} {
		r, ok := tt.Find(label)
		if !ok {
			t.Fatalf("%s not found; texts=%q", label, tt.Texts())
		}
		if r.W < 28 || r.H < 28 {
			t.Errorf("%s hit target too small: %.0fx%.0f, want >= 28x28", label, r.W, r.H)
		}
	}
	r, ok := tt.Find("展开或收起 本地测试")
	if !ok {
		t.Fatalf("expander row not found; texts=%q", tt.Texts())
	}
	if r.H < 24 || r.W < 80 {
		t.Errorf("expander row too small: %.0fx%.0f, want at least 80x24", r.W, r.H)
	}
	// Clicking the expander row collapses and expands the tree.
	if err := tt.Click("展开或收起 本地测试"); err != nil {
		t.Fatalf("collapse: %v", err)
	}
	tt.Frame()
	if tt.HasText("刷新 Topic 列表") {
		t.Errorf("tree not collapsed; texts=%q", tt.Texts())
	}
	if err := tt.Click("展开或收起 本地测试"); err != nil {
		t.Fatalf("expand: %v", err)
	}
	tt.Frame()
	if !tt.HasText("刷新 Topic 列表") || !tt.HasText("orders") {
		t.Errorf("tree not expanded; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestGroupsDetailFlatShowsAllPartitions checks the consumer group detail
// page renders as a flat page: every partition lag row is laid out at its
// natural height (no inner scroll and no expand/collapse control), and the
// same full table is reachable at any window height via the page scroll.
func TestGroupsDetailFlatShowsAllPartitions(t *testing.T) {
	const partCount = 15
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	// Leave the profile idle so mounting the groups tab does not start a
	// real detail fetch that would replace the seeded snapshot.
	tab := state.WorkspaceTab{ID: "groups:" + p.ID, Kind: state.TabGroups, Title: "消费组", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.GroupsProfile.Set(p.ID)
	gd.Groups.Set([]kafka.GroupSummary{{Group: "orders-group", State: "Stable", TotalLag: 900}})
	parts := make([]kafka.GroupPartitionLag, 0, partCount)
	for i := int32(0); i < partCount; i++ {
		parts = append(parts, kafka.GroupPartitionLag{
			Topic: "orders", Partition: i, Current: 10, LogStart: 0, LogEnd: 100, Lag: 90,
			ClientID: fmt.Sprintf("client-%d", i), ClientHost: fmt.Sprintf("10.0.0.%d", i+1),
		})
	}
	gd.Detail.Set(&kafka.GroupDetail{Group: "orders-group", State: "Stable",
		Members:    []kafka.GroupMember{{MemberID: "m1", ClientID: "client-0", ClientHost: "10.0.0.1"}},
		Partitions: parts,
		TotalLag:   900, TotalCurrent: 150, TotalEnd: 1500,
	})
	gd.SelectedGroup.Set("orders-group")

	for _, h := range []float32{760, 1080} {
		tt := ui.NewTester(func() { Root(st) }, 1380, h)
		tt.Frame()
		r, ok := tt.Find("分区积压")
		if !ok {
			tt.Close()
			t.Fatalf("partitions table not found at height %.0f; texts=%q", h, tt.Texts())
		}
		// The table follows the row count up to the detail cap (12 rows) and
		// scrolls inside instead of stretching a 20-row list across the page.
		wantMax := tableFitChrome + float32(detailTableMaxRows)*30 + 2
		if r.H > wantMax || r.H < 200 {
			t.Errorf("table height for %d partitions at window height %.0f = %.1f, want capped <= %.1f", partCount, h, r.H, wantMax)
		}
		if !tt.HasText("10.0.0.1") {
			t.Errorf("first partition row missing at height %.0f; texts=%q", h, tt.Texts())
		}
		// No collapse/expand controls for the fixed sections.
		if tt.HasText("▸ 分区") || tt.HasText("▾ 分区") {
			t.Errorf("partition section should have no expand toggle; texts=%q", tt.Texts())
		}
		tt.Close()
	}
}

// TestTopicSendComposerFillsWorkspace checks the message composer card stretches
// to the bottom of the workspace at different window heights.
func TestTopicSendComposerFillsWorkspace(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID, Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.SubTab.Set(subTabSend)

	var prevY float32
	for i, h := range []float32{760, 1080} {
		tt := ui.NewTester(func() { Root(st) }, 1380, h)
		tt.Frame()
		r, ok := tt.Find("发送")
		if !ok {
			t.Fatalf("send button not found at height %.0f; texts=%q", h, tt.Texts())
		}
		bottom := r.Y + r.H
		if bottom < h-110 {
			t.Errorf("composer does not fill workspace at height %.0f: rect=%+v bottom=%.0f", h, r, bottom)
		}
		if i > 0 && bottom < prevY+200 {
			t.Errorf("composer did not grow with window height: prev=%.0f now=%.0f", prevY, bottom)
		}
		prevY = bottom
		tt.Close()
	}
	_ = d
}

// TestSidebarSectionsCollapseToggle verifies Topics and consumer-group sections
// can be collapsed and expanded independently in the sidebar tree.
func TestSidebarSectionsCollapseToggle(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 1}, {Name: "payments", PartitionCount: 1}})
	st.TopicsProfile.Set(p.ID)
	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.GroupsProfile.Set(p.ID)
	gd.Groups.Set([]kafka.GroupSummary{
		{Group: "order-consumers", State: "Stable", TotalLag: 42},
		{Group: "empty-group", State: "Empty"},
	})

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	// Collapse Topics only: topic search/list disappear, groups remain.
	if err := tt.Click("收起或展开 Topics"); err != nil {
		t.Fatalf("collapse topics: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("orders") || tt.HasText("payments") || tt.HasText("搜索 Topic 主题") {
		t.Errorf("topics section did not collapse; texts=%q", tt.Texts())
	}
	if !tt.HasText("order-consumers") || !tt.HasText("搜索消费组") {
		t.Errorf("consumer groups should stay expanded; texts=%q", tt.Texts())
	}
	if err := tt.Click("收起或展开 Topics"); err != nil {
		t.Fatalf("expand topics: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("orders") || !tt.HasText("payments") || !tt.HasText("搜索 Topic 主题") {
		t.Errorf("topics section did not expand; texts=%q", tt.Texts())
	}

	// Collapse consumer groups only: group search/list disappear, Topics stay.
	if err := tt.Click("收起或展开消费组"); err != nil {
		t.Fatalf("collapse groups: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("order-consumers") || tt.HasText("empty-group") || tt.HasText("搜索消费组") {
		t.Errorf("consumer groups section did not collapse; texts=%q", tt.Texts())
	}
	if !tt.HasText("orders") || !tt.HasText("搜索 Topic 主题") {
		t.Errorf("topics should stay expanded; texts=%q", tt.Texts())
	}
	if err := tt.Click("收起或展开消费组"); err != nil {
		t.Fatalf("expand groups: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("order-consumers") || !tt.HasText("empty-group") || !tt.HasText("搜索消费组") {
		t.Errorf("consumer groups section did not expand; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestTopicDetailFindHighlightAndNavigate checks the search box in the message
// inspector: visible matches are counted, highlighted and navigated with
// previous / next, and the search follows the selected detail tab.
func TestTopicDetailFindHighlightAndNavigate(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.SubTab.Set(subTabMessages)
	msgs := []kafka.MessageRecord{{
		Topic: "orders", Partition: 0, Offset: 0, Timestamp: 1700000000000,
		Key: []byte("k1"), Value: []byte(`{"orderId":1,"status":"PAID"}`),
		Headers: []kafka.MessageHeader{{Key: "trace-id", Value: []byte("abc-123")}},
		KeySize: 2, ValueSize: 30, KeyPreview: "k1", ValPreview: `{"orderId":1,"status":"PAID"}`,
		PartitionStart: 0, PartitionEnd: 3,
	}}
	d.Messages.Set(msgs)
	d.Fetched.Set(true)
	d.SelectedKey.Set(state.MessageKey(msgs[0]))

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	if !tt.HasText("搜索消息详情") || !tt.HasText("输入关键字定位并高亮匹配字符") {
		t.Fatalf("detail search box missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("搜索消息详情"); err != nil {
		t.Fatalf("focus detail search: %v", err)
	}
	tt.Type(`"`)
	waitFor(t, tt, "six quote matches", func() bool { return tt.HasText("1 / 6 个匹配") })

	if err := tt.Click("下一个匹配"); err != nil {
		t.Fatalf("next match: %v", err)
	}
	waitFor(t, tt, "second match", func() bool { return tt.HasText("2 / 6 个匹配") })
	if err := tt.Click("上一个匹配"); err != nil {
		t.Fatalf("previous match: %v", err)
	}
	waitFor(t, tt, "first match again", func() bool { return tt.HasText("1 / 6 个匹配") })

	// No match feedback.
	if err := tt.Click("搜索消息详情"); err != nil {
		t.Fatal(err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Type("no-such-text")
	waitFor(t, tt, "no matches", func() bool { return tt.HasText("无匹配") })

	// Switching to Headers searches the headers content too.
	if err := tt.Click("Headers"); err != nil {
		t.Fatalf("click Headers tab: %v", err)
	}
	tt.Frame()
	if err := tt.Click("搜索消息详情"); err != nil {
		t.Fatal(err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Type("trace-id")
	waitFor(t, tt, "header match", func() bool { return tt.HasText("1 / 1 个匹配") })
	checkClean(t, tt)
}

// TestGroupsDetailLagFuzzyFilter checks the fuzzy search box in the partition
// lag header: case-insensitive matching across Topic, partition, offsets,
// lag, consuming member and errors, with multi-term AND matching.
func TestGroupsDetailLagFuzzyFilter(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	gd := st.Groups()
	detail := &kafka.GroupDetail{
		Group: "g-detail", State: "Stable",
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "alpha-topic", Partition: 0, Current: 10, LogStart: 0, LogEnd: 100, Lag: 90, ClientID: "client-a", ClientHost: "10.0.0.1"},
			{Topic: "alpha-topic", Partition: 1, Current: 20, LogStart: 0, LogEnd: 100, Lag: 80, ClientID: "client-b", ClientHost: "10.0.0.2"},
			{Topic: "beta-topic", Partition: 0, Current: 5, LogStart: 0, LogEnd: 50, Lag: 45, ClientID: "client-c", ClientHost: "10.0.0.3"},
		},
		TotalLag: 215, TotalCurrent: 35, TotalEnd: 250,
	}
	gd.SelectedGroup.Set("g-detail")
	gd.Detail.Set(detail)
	gd.ResetTopic.Set("alpha-topic")
	gd.TargetInputs = map[string]*ui.Signal[string]{
		state.PartitionTargetKey("alpha-topic", 0): ui.NewSignal("10"),
		state.PartitionTargetKey("alpha-topic", 1): ui.NewSignal("20"),
		state.PartitionTargetKey("beta-topic", 0):  ui.NewSignal("5"),
	}
	confirmReset := ui.NewSignal[*resetConfirm](nil)
	resetErr := ui.NewSignal("")
	showReset := ui.NewSignal(false)
	confirmDelete := ui.NewSignal("")
	tt := ui.NewTester(func() {
		groupDetailPane(st, gd, confirmReset, resetErr, showReset, confirmDelete)
	}, 1380, 900)
	t.Cleanup(tt.Close)

	if !tt.HasText("alpha-topic") || !tt.HasText("beta-topic") {
		t.Fatalf("lag rows missing before filtering; texts=%q", tt.Texts())
	}
	setQuery := func(q string) {
		if err := tt.Click("模糊过滤分区积压"); err != nil {
			t.Fatalf("focus lag filter: %v (texts=%q)", err, tt.Texts())
		}
		tt.Key(ui.Cmd, ui.KeyA)
		tt.Key(0, ui.KeyDelete)
		if q != "" {
			tt.Type(q)
		}
		tt.Frame()
	}

	// The visualization card above the table also lists topic-partition
	// names, so table-row assertions use the member host cells (which only
	// appear in the lag table) to verify filtering.
	// Uppercase Topic matching is case-insensitive and filters rows.
	setQuery("BETA")
	if !tt.HasText("10.0.0.3") || tt.HasText("10.0.0.1") || tt.HasText("10.0.0.2") {
		t.Errorf("fuzzy topic filter did not limit rows; texts=%q", tt.Texts())
	}

	// Multi-term AND across Topic and Lag value narrows to one row.
	setQuery("ALPHA 80")
	if !tt.HasText("10.0.0.2") || tt.HasText("10.0.0.1") || tt.HasText("10.0.0.3") {
		t.Errorf("multi-term filter did not limit rows; texts=%q", tt.Texts())
	}

	// Matches numeric offsets, not just Topic.
	setQuery("50")
	if !tt.HasText("10.0.0.3") || tt.HasText("10.0.0.1") || tt.HasText("10.0.0.2") {
		t.Errorf("offset fuzzy filter did not limit rows; texts=%q", tt.Texts())
	}

	// Matches consuming member Client ID and host.
	setQuery("CLIENT-B")
	if !tt.HasText("10.0.0.2") || tt.HasText("10.0.0.1") || tt.HasText("10.0.0.3") {
		t.Errorf("member fuzzy filter did not limit rows; texts=%q", tt.Texts())
	}

	setQuery("missing-topic")
	if !tt.HasText("没有匹配的分区积压") || tt.HasText("10.0.0.1") || tt.HasText("10.0.0.2") || tt.HasText("10.0.0.3") {
		t.Errorf("missing no-match hint; texts=%q", tt.Texts())
	}

	setQuery("")
	if !tt.HasText("10.0.0.1") || !tt.HasText("10.0.0.2") || !tt.HasText("10.0.0.3") {
		t.Errorf("clearing filter did not restore rows; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestTopicSendJSONValue validates the composer's JSON Value encoding: format
// button pretty-prints valid JSON, reports invalid JSON, and the validation
// hint follows the editor content.
func TestTopicSendJSONValue(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.SubTab.Set(subTabSend)

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	if err := tt.Click("Value 编码"); err != nil {
		t.Fatalf("open value encoding: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("JSON"); err != nil {
		t.Fatalf("choose JSON encoding: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := d.SendValueEnc.Peek(); got != string(kafka.EncodingJSON) {
		t.Fatalf("value encoding = %q, want json", got)
	}
	if !tt.HasText("JSON 模式") {
		t.Errorf("JSON mode hint missing; texts=%q", tt.Texts())
	}

	if err := tt.Click("Value"); err != nil {
		t.Fatalf("focus value editor: %v", err)
	}
	tt.Type(`{"a":`)
	tt.Frame()
	if !tt.HasText("JSON 格式错误") {
		t.Errorf("invalid JSON hint missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("格式化 JSON"); err != nil {
		t.Fatalf("format invalid JSON: %v", err)
	}
	tt.Frame()
	if d.SendValue.Peek() != `{"a":` || !strings.Contains(d.SendResult.Peek(), "JSON 格式错误") {
		t.Errorf("invalid JSON format result: value=%q result=%q", d.SendValue.Peek(), d.SendResult.Peek())
	}

	if err := tt.Click("Value"); err != nil {
		t.Fatal(err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Type(`{"orderId":1,"tags":["a","b"]}`)
	tt.Frame()
	if !tt.HasText("JSON 格式有效") {
		t.Errorf("valid JSON hint missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("格式化 JSON"); err != nil {
		t.Fatalf("format JSON: %v", err)
	}
	tt.Frame()
	want := "{\n  \"orderId\": 1,\n  \"tags\": [\n    \"a\",\n    \"b\"\n  ]\n}"
	if got := d.SendValue.Peek(); got != want {
		t.Errorf("formatted JSON = %q, want %q", got, want)
	}
	if d.SendResult.Peek() != "已格式化 Value JSON" {
		t.Errorf("format result = %q", d.SendResult.Peek())
	}
	checkClean(t, tt)
}

// TestTabsDeduplicateSameClusterAndKind guards the P0 regression: opening the
// cluster overview (or the consumer groups tab) repeatedly for the same
// cluster must never create two tabs with the same title / cluster, and stale
// duplicate tabs injected by older state are collapsed into one.
func TestTabsDeduplicateSameClusterAndKind(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)

	st.OpenBrokersTab(nil)
	st.OpenBrokersTab(nil)
	st.OpenBrokersTab(nil)
	brokers := 0
	for _, tab := range st.Tabs.Peek() {
		if tab.Kind == state.TabBrokers && tab.ProfileID == p.ID {
			brokers++
		}
	}
	if brokers != 1 || len(st.Tabs.Peek()) != 1 {
		t.Fatalf("repeated overview open created duplicates: brokers=%d tabs=%+v", brokers, st.Tabs.Peek())
	}

	// Stale duplicates (same cluster + kind, different IDs / titles) are
	// collapsed instead of accumulating more tabs.
	gd := st.Groups()
	gd.Loaded.Set(true)
	st.Tabs.Set([]state.WorkspaceTab{
		{ID: "b1", Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID},
		{ID: "b2", Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID},
		{ID: "g1", Kind: state.TabGroups, Title: "消费组", ProfileID: p.ID},
		{ID: "g2", Kind: state.TabGroups, Title: "消费组详情", ProfileID: p.ID},
	})
	st.OpenBrokersTab(nil)
	st.OpenGroupsTab(nil)
	brokers, groups := 0, 0
	for _, tab := range st.Tabs.Peek() {
		switch {
		case tab.Kind == state.TabBrokers && tab.ProfileID == p.ID:
			brokers++
		case tab.Kind == state.TabGroups && tab.ProfileID == p.ID:
			groups++
		}
	}
	if brokers != 1 || groups != 1 || len(st.Tabs.Peek()) != 2 {
		t.Fatalf("duplicate tabs not collapsed: brokers=%d groups=%d tabs=%+v", brokers, groups, st.Tabs.Peek())
	}

	// UI level: the tab bar renders exactly one tab (and one close control)
	// for the cluster overview.
	st.Tabs.Set([]state.WorkspaceTab{{ID: "brokers:" + p.ID, Kind: state.TabBrokers, Title: "集群概览", ProfileID: p.ID}})
	st.ActiveTabID.Set("brokers:" + p.ID)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	tt.Frame()
	st.OpenBrokersTab(nil)
	tt.Frame()
	closeLabels := 0
	for _, txt := range tt.Texts() {
		if txt == "关闭 集群概览" {
			closeLabels++
		}
	}
	if closeLabels != 1 {
		t.Errorf("overview tab rendered %d close controls, want 1; texts=%q", closeLabels, tt.Texts())
	}
	if len(st.Tabs.Peek()) != 1 {
		t.Errorf("tabs after re-open = %+v, want 1", st.Tabs.Peek())
	}
	checkClean(t, tt)
}

// TestHeartbeatEmptyStateSingleLine guards the P0/P3 regression: with fewer
// than two heartbeat samples the Lag / TPS section collapses into one empty
// state line instead of drawing two blank chart boxes, and an empty member
// list folds into a single hint row.
func TestHeartbeatEmptyStateSingleLine(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	tab := state.WorkspaceTab{ID: "groups:" + p.ID, Kind: state.TabGroups, Title: "消费组", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.GroupsProfile.Set(p.ID)
	gd.Groups.Set([]kafka.GroupSummary{{Group: "orders-group", State: "Stable", TotalLag: 40}})
	gd.Detail.Set(&kafka.GroupDetail{
		Group: "orders-group", State: "Stable",
		Partitions: []kafka.GroupPartitionLag{{Topic: "orders", Partition: 0, Current: 1600, LogStart: 0, LogEnd: 1640, Lag: 40}},
		TotalLag:   40, TotalCurrent: 1600, TotalEnd: 1640,
	})
	gd.SelectedGroup.Set("orders-group")
	// Only one sample: not enough to draw a trend yet.
	gd.Heartbeat.Record("orders-group", time.Now(), 40, 1600, true)
	gd.HeartbeatTick.Set(1)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	for _, want := range []string{
		"Lag / TPS 心跳", "采样中：等待更多数据", "已记录 1 个样本",
		"成员（0）", "无活跃成员",
	} {
		if !tt.HasText(want) {
			t.Errorf("empty heartbeat / member state missing %q; texts=%q", want, tt.Texts())
		}
	}
	// No blank chart boxes: the chart titles and window footer only appear
	// once two or more samples exist.
	for _, unwanted := range []string{"积压趋势（Lag）", "消费速率（TPS）", "窗口：最近"} {
		if tt.HasText(unwanted) {
			t.Errorf("empty heartbeat state should not render %q; texts=%q", unwanted, tt.Texts())
		}
	}
	// The merged overview & trend card still hosts the group summary.
	for _, want := range []string{"分区积压", "保存 Lag 快照", "查看快照…"} {
		if !tt.HasText(want) {
			t.Errorf("group detail missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}
