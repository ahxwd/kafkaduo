// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// waitFor drains posted callbacks through frames until cond holds or the
// deadline passes.
func waitFor(t *testing.T, tt *ui.Tester, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		tt.Frame()
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s; texts=%q", what, tt.Texts())
}

// TestEndToEndConnectBrowseSend drives the real UI against an in-memory Kafka
// broker (kfake): connect from the sidebar, browse topics, send a message from
// the composer, fetch it back and inspect the decoded value.
func TestEndToEndConnectBrowseSend(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(2, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "e2e"
	p.Name = "E2E集群"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-e2e"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	// 1. Connect by double-clicking the sidebar profile row.
	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "connection established", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected && len(st.Topics.Peek()) == 1
	})
	// The row itself stays quiet: connect / reconnect / disconnect live in
	// the context menu and the ⋯ menu instead of inline buttons.
	if tt.HasText("重连") || tt.HasText("断开") {
		t.Errorf("inline connect/reconnect/disconnect buttons should be removed; texts=%q", tt.Texts())
	}
	if !tt.HasText("1 个连接 · 1 个在线") {
		t.Errorf("sidebar summary missing; texts=%q", tt.Texts())
	}
	// The cluster overview tab opened automatically and health collection
	// fills in the health / disk cards.
	waitFor(t, tt, "cluster health", func() bool {
		return st.Health.Peek() != nil && !st.HealthLoading.Peek()
	})
	if !tt.HasText("集群概览") || !tt.HasText("Bootstrap") || !tt.HasText("Controller") {
		t.Errorf("overview not shown; texts=%q", tt.Texts())
	}
	for _, want := range []string{"集群健康", "健康评分", "Brokers", "磁盘与日志目录"} {
		if !tt.HasText(want) {
			t.Errorf("overview missing %q; texts=%q", want, tt.Texts())
		}
	}
	if h := st.Health.Peek(); h == nil || h.Brokers != 3 || h.Topics != 1 {
		t.Errorf("health = %+v", h)
	}
	// Topics loaded into the sidebar. The partition count lives in the row
	// tooltip (P2 noise reduction), so only the topic name is rendered.
	if !tt.HasText("orders") {
		t.Errorf("topic row missing; texts=%q", tt.Texts())
	}

	// 2. Open the topic tab: it auto-fetches latest messages (none yet).
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("open topic: %v", err)
	}
	waitFor(t, tt, "initial fetch", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		if !ok || tab.Kind != state.TabTopic {
			return false
		}
		d := st.TopicDataFor(tab.ID, tab.Topic)
		return d.Fetched.Peek() && !d.Loading.Peek()
	})
	if !tt.HasText("分区水位") || !tt.HasText("ISR 健康状态") {
		t.Errorf("partitions view not shown; texts=%q", tt.Texts())
	}
	tab, _ := st.TabByID(st.ActiveTabID.Peek())
	d := st.TopicDataFor(tab.ID, tab.Topic)
	if len(d.Partitions.Peek()) != 2 {
		t.Errorf("partitions = %+v", d.Partitions.Peek())
	}

	// 3. Send a message from the composer.
	if err := tt.Click("发送消息"); err != nil {
		t.Fatalf("open composer: %v", err)
	}
	if err := tt.Click("Value"); err != nil {
		t.Fatalf("focus value: %v", err)
	}
	tt.Type(`{"hello":"kafkaduo"}`)
	tt.Frame()
	if err := tt.Click("发送"); err != nil {
		t.Fatalf("click send: %v", err)
	}
	waitFor(t, tt, "message sent", func() bool {
		return strings.Contains(d.SendResult.Peek(), "发送成功")
	})
	if got := d.SendResult.Peek(); !strings.Contains(got, "partition=") || !strings.Contains(got, "offset=0") {
		t.Errorf("send result = %q", got)
	}

	// 4. Browse back and fetch: the produced message appears with decoded JSON.
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("back to browse: %v", err)
	}
	if err := tt.Click("拉取消息"); err != nil {
		t.Fatalf("click fetch: %v", err)
	}
	waitFor(t, tt, "message fetched", func() bool {
		return len(d.Messages.Peek()) == 1 && !d.Loading.Peek()
	})
	if !tt.HasText("已拉取 1 条消息") {
		t.Errorf("fetched count missing; texts=%q", tt.Texts())
	}
	if !tt.HasText("kafkaduo") {
		t.Errorf("decoded value missing from detail; texts=%q", tt.Texts())
	}
	// Switch the inspector to Hex and verify the hex dump of the value.
	if err := tt.Click("Hex"); err != nil {
		t.Fatalf("click hex: %v", err)
	}
	tt.Frame()
	if !tt.HasText("7b 22 68 65 6c 6c 6f") { // {"hello
		t.Errorf("hex dump missing; texts=%q", tt.Texts())
	}

	// 5. Open the all-consumer-groups list (kfake has no groups here).
	if err := tt.Click("消费组"); err != nil {
		t.Fatalf("open groups: %v", err)
	}
	waitFor(t, tt, "groups loaded", func() bool {
		return st.Groups().Loaded.Peek() && !st.Groups().Loading.Peek()
	})
	if !tt.HasText("全部消费组") || !tt.HasText("还没有消费组") {
		t.Errorf("groups list view not shown; texts=%q", tt.Texts())
	}

	checkClean(t, tt)
}

// TestEndToEndLiveTail starts a live follow from the current end offset,
// produces a new record directly into kfake, and verifies the tail streams it
// into the browse pane while the keyword filter stays active.
func TestEndToEndLiveTail(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "tail-e2e"
	p.Name = "实时E2E"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-tail-e2e"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "connection established", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected
	})
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("open topic: %v", err)
	}
	waitFor(t, tt, "topic tab", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopic
	})
	tab, _ := st.TabByID(st.ActiveTabID.Peek())
	d := st.TopicDataFor(tab.ID, tab.Topic)
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("browse: %v", err)
	}
	waitFor(t, tt, "initial fetch done", func() bool { return d.Fetched.Peek() && !d.Loading.Peek() })

	// Start the live tail from the UI and wait until it is running.
	if err := tt.Click("实时消费"); err != nil {
		t.Fatalf("start tail: %v", err)
	}
	waitFor(t, tt, "tail running", func() bool { return d.TailRunning.Peek() })
	if !tt.HasText("实时消费中") {
		t.Errorf("tail status missing; texts=%q", tt.Texts())
	}

	// Produce a new record after the tail has started; it must appear via the
	// live follow without a manual fetch.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := kafka.ProduceMessages(ctx, p, kafka.ProduceRequest{
		Topic: "orders", Partition: 0, Key: "t1", Value: `{"event":"live"}`,
	}); err != nil {
		t.Fatalf("produce live record: %v", err)
	}
	waitFor(t, tt, "live record received", func() bool {
		return len(d.Messages.Peek()) >= 1 && strings.Contains(string(d.Messages.Peek()[0].Value), "live")
	})

	// Filtering stays active while tailing.
	if err := tt.Click("消息关键字过滤"); err != nil {
		t.Fatalf("focus filter: %v", err)
	}
	tt.Type("live")
	tt.Frame()
	if !tt.HasText("匹配 1 / 1 条") {
		t.Errorf("live filter count missing; texts=%q", tt.Texts())
	}

	// Stop the tail.
	if err := tt.Click("停止"); err != nil {
		t.Fatalf("stop tail: %v", err)
	}
	waitFor(t, tt, "tail stopped", func() bool { return !d.TailRunning.Peek() })
	checkClean(t, tt)
}

// TestEndToEndTopicConfigs loads configs from kfake through the Configs
// sub-tab, edits a value and applies it after the diff confirmation.
func TestEndToEndTopicConfigs(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "cfg-e2e"
	p.Name = "配置E2E"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-cfg-e2e"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 920)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "connection established", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected
	})
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("open topic: %v", err)
	}
	waitFor(t, tt, "topic tab", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopic
	})
	tab, _ := st.TabByID(st.ActiveTabID.Peek())
	d := st.TopicDataFor(tab.ID, tab.Topic)

	if err := tt.Click("配置"); err != nil {
		t.Fatalf("open configs: %v", err)
	}
	waitFor(t, tt, "topic configs loaded", func() bool {
		return d.ConfigLoaded.Peek() && len(d.Configs.Peek()) > 0 && !d.ConfigLoading.Peek()
	})
	if !tt.HasText("retention.ms") {
		t.Errorf("configs not visible; texts=%q", tt.Texts())
	}

	if err := tt.Click("编辑配置 retention.ms"); err != nil {
		t.Fatalf("edit retention.ms: %v", err)
	}
	if err := tt.Focus("配置值 retention.ms"); err != nil {
		t.Fatalf("focus retention value: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("123456")
	tt.Frame()
	if err := tt.Click("保存配置变更"); err != nil {
		t.Fatalf("save configs: %v", err)
	}
	tt.Frame()
	if !tt.HasText("设置新值") || !tt.HasText("123456") {
		t.Fatalf("diff dialog missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("确认保存"); err != nil {
		t.Fatalf("confirm save: %v", err)
	}
	waitFor(t, tt, "config applied", func() bool {
		for _, cfg := range d.Configs.Peek() {
			if cfg.Name == "retention.ms" {
				return cfg.IsCustom && cfg.Value == "123456" && !d.ConfigSaving.Peek()
			}
		}
		return false
	})
	if !tt.HasText("已保存 1 项配置变更") {
		t.Errorf("config result missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestEndToEndReconnectAndDisconnect drives the reconnect/disconnect buttons
// from the sidebar against a live kfake cluster.
func TestEndToEndReconnectAndDisconnect(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "reconn-e2e"
	p.Name = "重连E2E"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-reconn-e2e"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "connection established", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected && len(st.Topics.Peek()) == 1
	})

	// Reconnect keeps the session and reports it in a toast.
	profileMenu(t, tt, p.Name, "重新连接")
	waitFor(t, tt, "reconnect toast", func() bool {
		return tt.HasText("已重新连接 " + p.Name)
	})
	if st.ConnStateOf(p.ID).Status != state.StatusConnected {
		t.Fatalf("status after reconnect = %q", st.ConnStateOf(p.ID).Status)
	}

	// Disconnect clears brokers/topics and leaves the profile saved.
	profileMenu(t, tt, p.Name, "断开连接")
	waitFor(t, tt, "disconnect", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusIdle && len(st.Topics.Peek()) == 0 && st.Health.Peek() == nil
	})
	if !tt.HasText("已断开 " + p.Name) {
		t.Errorf("disconnect toast missing; texts=%q", tt.Texts())
	}
	if len(st.Profiles.Peek()) != 1 {
		t.Errorf("profile was removed by disconnect: %+v", st.Profiles.Peek())
	}

	// The same profile can be connected again by double-clicking its row.
	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "reconnect from idle", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected && len(st.Topics.Peek()) == 1
	})
	checkClean(t, tt)
}

// TestBlackBoxDisconnectClosesTabsAndAutoExpandsOnReconnect covers the
// reported issue: disconnecting must close every tab of the connection and
// collapse the sidebar tree, and connecting again must expand Topics and
// consumer groups without the user hunting for a tiny arrow.
func TestBlackBoxDisconnectClosesTabsAndAutoExpandsOnReconnect(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "bb-disc"
	p.Name = "断开黑盒"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-bb-disc"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "connected", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected && len(st.Topics.Peek()) == 1
	})
	if !tt.HasText("刷新 Topic 列表") || !tt.HasText("刷新消费组") || !tt.HasText("orders") {
		t.Fatalf("sidebar tree not expanded after connect; texts=%q", tt.Texts())
	}

	// Open a topic tab (auto-fetches) and the consumer-groups tab.
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("open topic: %v", err)
	}
	waitFor(t, tt, "topic tab", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopic
	})
	if err := tt.Click("消费组"); err != nil {
		t.Fatalf("open groups: %v", err)
	}
	waitFor(t, tt, "groups tab", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabGroupsList
	})
	if len(st.Tabs.Peek()) != 3 {
		t.Fatalf("expected overview + topic + groups tabs, got %+v", st.Tabs.Peek())
	}

	// Disconnect: all tabs close, the tree collapses and stale data is gone.
	profileMenu(t, tt, p.Name, "断开连接")
	waitFor(t, tt, "disconnected", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusIdle && len(st.Tabs.Peek()) == 0
	})
	if st.ActiveTabID.Peek() != "" {
		t.Errorf("active tab after disconnect = %q", st.ActiveTabID.Peek())
	}
	if st.Health.Peek() != nil {
		t.Error("health snapshot not cleared on disconnect")
	}
	if tt.HasText("刷新 Topic 列表") || tt.HasText("刷新消费组") || tt.HasText("打开集群概览") {
		t.Errorf("tree or reopen actions still visible after disconnect; texts=%q", tt.Texts())
	}

	// Reconnecting must expand the tree automatically and let us browse again.
	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "reconnected", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected && len(st.Topics.Peek()) == 1
	})
	if !tt.HasText("刷新 Topic 列表") || !tt.HasText("orders") || !tt.HasText("刷新消费组") {
		t.Fatalf("sidebar tree not expanded after reconnect; texts=%q", tt.Texts())
	}
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("reopen topic after reconnect: %v", err)
	}
	waitFor(t, tt, "topic tab after reconnect", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopic
	})
	checkClean(t, tt)
}

// TestBlackBoxProfileMenuRequiresDisconnect verifies that edit / duplicate /
// delete are blocked while connected and work after disconnecting.
func TestBlackBoxProfileMenuRequiresDisconnect(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "bb-menu"
	p.Name = "菜单黑盒"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-bb-menu"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "connected", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected
	})

	// While connected the menu explains why the items are disabled.
	if err := tt.Click("更多操作 " + p.Name); err != nil {
		t.Fatalf("open more menu: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("请先断开连接后再编辑或删除") {
		t.Fatalf("busy hint missing from menu; texts=%q", tt.Texts())
	}
	// Disabled items ignore clicks and never open the editor or delete dialog.
	_ = tt.Click("编辑连接")
	tt.Frame()
	if tt.HasText("基础信息") {
		t.Error("connection editor opened while connected")
	}
	_ = tt.Click("删除连接")
	tt.Frame()
	if tt.HasText("确认删除") {
		t.Error("delete confirmation opened while connected")
	}
	// Disconnect straight from the same ⋯ menu.
	if err := tt.Click("断开连接"); err != nil {
		t.Fatalf("disconnect from more menu: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "disconnected", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusIdle
	})

	// Editing is allowed after disconnect.
	if err := tt.Click("更多操作 " + p.Name); err != nil {
		t.Fatalf("open more menu after disconnect: %v", err)
	}
	if err := tt.Click("编辑连接"); err != nil {
		t.Fatalf("edit after disconnect: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("基础信息") {
		t.Fatalf("editor did not open after disconnect; texts=%q", tt.Texts())
	}
	if err := tt.Click("取消"); err != nil {
		t.Fatalf("cancel editor: %v", err)
	}
	tt.Frame()

	// Duplicate works after disconnect.
	if err := tt.Click("更多操作 " + p.Name); err != nil {
		t.Fatalf("open menu for duplicate: %v", err)
	}
	if err := tt.Click("复制连接"); err != nil {
		t.Fatalf("duplicate: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "duplicated profile", func() bool { return len(st.Profiles.Peek()) == 2 })
	if !tt.HasText(p.Name + " 副本") {
		t.Errorf("duplicate row missing; texts=%q", tt.Texts())
	}

	// Delete works after disconnect.
	if err := tt.Click("更多操作 " + p.Name); err != nil {
		t.Fatalf("open menu for delete: %v", err)
	}
	if err := tt.Click("删除连接"); err != nil {
		t.Fatalf("delete menu item: %v", err)
	}
	tt.Frame()
	if !tt.HasText("确认删除") {
		t.Fatalf("delete confirmation missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("confirm delete: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "profile deleted", func() bool { return len(st.Profiles.Peek()) == 1 })
	if got := st.Profiles.Peek()[0].Name; got != p.Name+" 副本" {
		t.Errorf("remaining profile = %q", got)
	}
	checkClean(t, tt)
}

// TestBlackBoxDebugModeSettings turns debug mode on in the settings dialog,
// verifies debug.log is written, clears the log and turns debug mode off.
func TestBlackBoxDebugModeSettings(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	openDebugSection := func() {
		if err := tt.Click("打开设置"); err != nil {
			t.Fatalf("open settings: %v", err)
		}
		tt.Frame()
		if err := tt.Click("日志"); err != nil {
			t.Fatalf("open debug category: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
	}

	openDebugSection()
	if err := tt.Click("启用调试模式（采集运行日志）"); err != nil {
		t.Fatalf("toggle debug mode: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.Prefs.Peek().DebugMode || !st.Debug.Enabled.Peek() {
		t.Fatalf("debug mode not enabled: prefs=%+v", st.Prefs.Peek())
	}
	path := st.Debug.Path()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("debug.log not written: %v", err)
	}
	if !strings.Contains(string(data), "调试模式已开启") || !strings.Contains(string(data), "[settings]") {
		t.Errorf("debug.log content unexpected:\n%s", string(data))
	}
	if !tt.HasText("调试中") {
		t.Errorf("sidebar debug indicator missing; texts=%q", tt.Texts())
	}

	// Reopen settings, clear the log and verify it is truncated.
	openDebugSection()
	if err := tt.Click("清空日志"); err != nil {
		t.Fatalf("clear debug log: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if len(st.Debug.Lines.Peek()) != 0 || st.Debug.Snapshot() != "" {
		t.Errorf("debug log not cleared: %q", st.Debug.Snapshot())
	}

	// Turn debug mode off and save.
	if err := tt.Click("启用调试模式（采集运行日志）"); err != nil {
		t.Fatalf("toggle debug off: %v", err)
	}
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings off: %v", err)
	}
	tt.Frame()
	if st.Prefs.Peek().DebugMode || st.Debug.Enabled.Peek() {
		t.Errorf("debug mode still enabled: prefs=%+v", st.Prefs.Peek())
	}
	checkClean(t, tt)
}

// TestBlackBoxSidebarTopicFilter checks the sidebar topic filter and that
// clearing it restores every topic.
func TestBlackBoxSidebarTopicFilter(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders", "payments"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "bb-filter"
	p.Name = "过滤黑盒"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-bb-filter"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "connected", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected && len(st.Topics.Peek()) == 2
	})
	if !tt.HasText("orders") || !tt.HasText("payments") {
		t.Fatalf("topics missing from sidebar; texts=%q", tt.Texts())
	}
	if err := tt.Click("搜索 Topic 主题"); err != nil {
		t.Fatalf("focus topic filter: %v", err)
	}
	tt.Type("PAY")
	tt.Frame()
	if !tt.HasText("payments") || countText(tt, "orders") != 1 {
		// "orders" still appears once in the cluster overview Topics table, so
		// the sidebar's filtered list must be the only other occurrence gone.
		t.Errorf("filter did not apply; orders occurrences=%d texts=%q", countText(tt, "orders"), tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyBackspace)
	tt.Frame()
	if countText(tt, "orders") != 2 || countText(tt, "payments") != 2 {
		t.Errorf("clearing filter did not restore topics; orders=%d payments=%d texts=%q", countText(tt, "orders"), countText(tt, "payments"), tt.Texts())
	}
	checkClean(t, tt)
}
