// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"strings"
	"testing"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestConnectionDialogEnvAndReadOnlyBadges drives the connection dialog's
// environment selector and read-only switch, saves the profile and verifies
// the badges show up in the sidebar / workspace.
func TestConnectionDialogEnvAndReadOnlyBadges(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("new connection: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("连接名称"); err != nil {
		t.Fatalf("focus name: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("生产只读A")
	if err := tt.Click("bootstrap.servers"); err != nil {
		t.Fatalf("focus bootstrap: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("10.0.0.1:9092")
	tt.Frame()

	// Pick the production environment.
	if err := tt.Click("环境标识"); err != nil {
		t.Fatalf("open env select: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, opt := range []string{"开发", "测试", "预发", "生产"} {
		if !tt.HasText(opt) {
			t.Errorf("env option %q missing; texts=%q", opt, tt.Texts())
		}
	}
	if err := tt.Click("生产"); err != nil {
		t.Fatalf("choose prod env: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("生产环境：高危操作需输入资源名确认") {
		t.Errorf("prod warning pill missing; texts=%q", tt.Texts())
	}

	// Turn on read-only mode.
	if err := tt.Click("只读模式（拦截所有写操作）"); err != nil {
		t.Fatalf("toggle read-only: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.Checked("只读模式（拦截所有写操作）") {
		t.Errorf("read-only switch should be on; texts=%q", tt.Texts())
	}
	if !tt.HasText("只读") {
		t.Errorf("read-only pill missing in dialog; texts=%q", tt.Texts())
	}

	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("save connection: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	profiles := st.Profiles.Peek()
	if len(profiles) != 1 {
		t.Fatalf("saved profiles = %+v", profiles)
	}
	got := profiles[0]
	if got.Name != "生产只读A" || got.Env != kafka.EnvProd || !got.ReadOnly || !got.IsProd() {
		t.Errorf("saved profile = %+v", got)
	}
	if !tt.HasText("生产只读A") || !tt.HasText("生产") || !tt.HasText("只读") {
		t.Errorf("sidebar badges missing; texts=%q", tt.Texts())
	}
	// Persisted to disk with the new fields.
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Profiles) != 1 || loaded.Profiles[0].Env != kafka.EnvProd || !loaded.Profiles[0].ReadOnly {
		t.Errorf("persisted profiles = %+v", loaded.Profiles)
	}
	checkClean(t, tt)
}

// TestReadOnlyDisablesWriteActions renders a read-only topic tab and checks
// every write action is inert while cloning the message into the composer
// still works (cloning never touches the cluster).
func TestReadOnlyDisablesWriteActions(t *testing.T) {
	p := sampleProfile()
	p.Env = kafka.EnvProd
	p.ReadOnly = true
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)

	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.Partitions.Set([]kafka.PartitionWatermark{
		{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, Start: 0, End: 10, Count: 10},
		{Partition: 1, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, Start: 0, End: 5, Count: 5},
	})
	d.Configs.Set([]kafka.TopicConfig{{Name: "retention.ms", Value: "1000", HasValue: true, SourceLabel: "Topic", IsCustom: true}})
	d.ConfigInputs = map[string]*ui.Signal[string]{"retention.ms": ui.NewSignal("1000")}
	d.ConfigRemoved.Set(map[string]bool{})
	d.ConfigLoaded.Set(true)
	msgs := []kafka.MessageRecord{{
		Topic: "orders", Partition: 1, Offset: 4, Timestamp: 1700000000000,
		Key: []byte("k1"), Value: []byte(`{"orderId":1,"status":"PAID"}`),
		Headers: []kafka.MessageHeader{{Key: "trace-id", Value: []byte("abc-123")}},
		KeySize: 2, ValueSize: 30, KeyPreview: "k1", ValPreview: `{"orderId":1,"status":"PAID"}`,
		PartitionStart: 0, PartitionEnd: 5,
	}}
	d.Messages.Set(msgs)
	d.Fetched.Set(true)
	d.SelectedKey.Set(state.MessageKey(msgs[0]))

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	// Partitions pane: header delete and maintenance actions are inert.
	if !tt.HasText("只读") {
		t.Errorf("read-only badge missing in topic view; texts=%q", tt.Texts())
	}
	if err := tt.Click("删除 Topic"); err != nil {
		t.Fatalf("click delete topic: %v", err)
	}
	tt.Frame()
	if tt.HasText("确定要删除 Topic") {
		t.Errorf("delete topic dialog opened in read-only mode; texts=%q", tt.Texts())
	}
	if err := tt.Click("增加分区"); err != nil {
		t.Fatalf("click add partitions: %v", err)
	}
	tt.Frame()
	if tt.HasText("当前分区数：") || tt.HasText("新的分区总数") {
		t.Errorf("add partitions dialog opened in read-only mode; texts=%q", tt.Texts())
	}
	if err := tt.Click("删除记录…"); err != nil {
		t.Fatalf("click delete records: %v", err)
	}
	tt.Frame()
	if tt.HasText("删除位点") || tt.HasText("确认删除") {
		t.Errorf("delete records dialog opened in read-only mode; texts=%q", tt.Texts())
	}

	// Configs pane: save and row edit are disabled with an explicit hint.
	if err := tt.Click("配置"); err != nil {
		t.Fatalf("switch to configs: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("只读模式已开启：配置编辑与保存已禁用") {
		t.Errorf("config read-only hint missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("保存变更"); err != nil {
		t.Fatalf("click save configs: %v", err)
	}
	tt.Frame()
	if tt.HasText("确认保存配置变更") {
		t.Errorf("config diff dialog opened in read-only mode; texts=%q", tt.Texts())
	}
	if err := tt.Click("编辑"); err != nil {
		t.Fatalf("click edit config: %v", err)
	}
	tt.Frame()
	if tt.HasText("配置值 retention.ms") {
		t.Errorf("config row entered edit mode in read-only mode; texts=%q", tt.Texts())
	}

	// Messages pane: clone still works, then the send button is disabled.
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("switch to messages: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("克隆到发送区"); err != nil {
		t.Fatalf("click clone in read-only mode: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := d.SubTab.Peek(); got != subTabSend {
		t.Fatalf("SubTab after clone = %d, want send", got)
	}
	if !tt.HasText("只读模式已开启：发送已禁用，仍可查看或克隆消息内容") {
		t.Errorf("send read-only hint missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("发送"); err != nil {
		t.Fatalf("click send: %v", err)
	}
	tt.Frame()
	if got := d.SendResult.Peek(); got != "" {
		t.Errorf("send should be inert in read-only mode, SendResult=%q", got)
	}
	if d.Sending.Peek() {
		t.Error("sending started in read-only mode")
	}
	checkClean(t, tt)
}

// TestProdTypedConfirmDialogs checks the production typed-confirmation gates
// of the topic config, add-partitions, delete-records, group-delete and
// group-offset-reset dialogs. Actions stop at validation or a disconnected
// session once the resource name is typed so no network call is made.
func TestProdTypedConfirmDialogs(t *testing.T) {
	newProdState := func(t *testing.T) (*state.AppState, kafka.ClusterProfile, state.WorkspaceTab, *state.TopicData) {
		t.Helper()
		p := sampleProfile()
		p.Env = kafka.EnvProd
		p.ReadOnly = false
		st := newTestState(t, p)
		st.ActiveProfileID.Set(p.ID)
		markConnected(st, p.ID)
		tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
		st.Tabs.Set([]state.WorkspaceTab{tab})
		st.ActiveTabID.Set(tab.ID)
		d := st.TopicDataFor(tab.ID, "orders")
		d.Partitions.Set([]kafka.PartitionWatermark{
			{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, End: 10},
			{Partition: 1, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, End: 5},
		})
		d.Configs.Set([]kafka.TopicConfig{{Name: "retention.ms", Value: "1000", HasValue: true, SourceLabel: "Topic", IsCustom: true}})
		d.ConfigInputs = map[string]*ui.Signal[string]{"retention.ms": ui.NewSignal("1000")}
		d.ConfigRemoved.Set(map[string]bool{})
		d.ConfigLoaded.Set(true)
		return st, p, tab, d
	}

	t.Run("delete topic dialog", func(t *testing.T) {
		st, _, _, _ := newProdState(t)
		tt := ui.NewTester(func() { Root(st) }, 1380, 900)
		t.Cleanup(tt.Close)
		if err := tt.Click("删除 Topic"); err != nil {
			t.Fatalf("click delete topic: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if !tt.HasText("生产环境高危操作：请输入 Topic “orders” 以确认。") {
			t.Fatalf("prod delete confirm hint missing; texts=%q", tt.Texts())
		}
		if err := tt.Click("确认删除"); err != nil {
			t.Fatalf("click disabled confirm: %v", err)
		}
		tt.Frame()
		if !tt.HasText("确定要删除 Topic “orders” 吗？") {
			t.Errorf("dialog should stay open while confirmation is empty; texts=%q", tt.Texts())
		}
		if err := tt.Click("取消"); err != nil {
			t.Fatalf("cancel: %v", err)
		}
		tt.Frame()
		if tt.HasText("确定要删除 Topic “orders” 吗？") {
			t.Errorf("dialog did not close; texts=%q", tt.Texts())
		}
		checkClean(t, tt)
	})

	t.Run("add partitions", func(t *testing.T) {
		st, _, _, d := newProdState(t)
		tt := ui.NewTester(func() { Root(st) }, 1380, 900)
		t.Cleanup(tt.Close)
		if err := tt.Click("增加分区"); err != nil {
			t.Fatalf("click add partitions: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if !tt.HasText("当前分区数：2；新分区数必须大于当前值，Kafka 不支持减少分区。") {
			t.Fatalf("add partitions dialog missing; texts=%q", tt.Texts())
		}
		if !tt.HasText("生产环境高危操作：请输入 Topic “orders” 以确认。") {
			t.Errorf("prod confirm hint missing; texts=%q", tt.Texts())
		}
		// Confirm is disabled until the topic name is typed.
		if err := tt.Click("确认增加"); err != nil {
			t.Fatalf("click disabled confirm: %v", err)
		}
		tt.Frame()
		if tt.HasText("新的分区总数必须大于当前分区数") {
			t.Errorf("disabled confirm ran validation; texts=%q", tt.Texts())
		}
		if err := tt.Click("输入资源名确认"); err != nil {
			t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
		}
		tt.Type("orders")
		// Make the new total invalid so confirming stops at validation.
		if err := tt.Click("新的分区总数"); err != nil {
			t.Fatalf("focus partition total: %v (texts=%q)", err, tt.Texts())
		}
		tt.Key(ui.Cmd, ui.KeyA)
		tt.Type("1")
		tt.Frame()
		if err := tt.Click("确认增加"); err != nil {
			t.Fatalf("click enabled confirm: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if !tt.HasText("新的分区总数必须大于当前分区数 2") {
			t.Errorf("validation error missing after typed confirm; texts=%q", tt.Texts())
		}
		if got := len(d.Partitions.Peek()); got != 2 {
			t.Errorf("partitions changed unexpectedly: %d", got)
		}
		if err := tt.Click("取消"); err != nil {
			t.Fatalf("cancel: %v", err)
		}
		checkClean(t, tt)
	})

	t.Run("delete records", func(t *testing.T) {
		st, _, _, _ := newProdState(t)
		tt := ui.NewTester(func() { Root(st) }, 1380, 900)
		t.Cleanup(tt.Close)
		if err := tt.Click("删除记录…"); err != nil {
			t.Fatalf("click delete records: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if !tt.HasText("生产环境高危操作：请输入 Topic “orders” 以确认。") {
			t.Fatalf("prod confirm hint missing; texts=%q", tt.Texts())
		}
		if err := tt.Click("确认删除"); err != nil {
			t.Fatalf("click disabled confirm: %v", err)
		}
		tt.Frame()
		if tt.HasText("删除位点需要填写非负整数") {
			t.Errorf("disabled confirm ran validation; texts=%q", tt.Texts())
		}
		if err := tt.Click("输入资源名确认"); err != nil {
			t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
		}
		tt.Type("orders")
		tt.Frame()
		if err := tt.Click("确认删除"); err != nil {
			t.Fatalf("click enabled confirm: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if !tt.HasText("删除位点需要填写非负整数") {
			t.Errorf("validation error missing after typed confirm; texts=%q", tt.Texts())
		}
		if err := tt.Click("取消"); err != nil {
			t.Fatalf("cancel: %v", err)
		}
		checkClean(t, tt)
	})

	t.Run("topic config diff", func(t *testing.T) {
		st, _, _, d := newProdState(t)
		d.SubTab.Set(subTabConfigs)
		tt := ui.NewTester(func() { Root(st) }, 1380, 900)
		t.Cleanup(tt.Close)
		if err := tt.Click("编辑"); err != nil {
			t.Fatalf("click edit config: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if err := tt.Click("配置值 retention.ms"); err != nil {
			t.Fatalf("focus config value: %v (texts=%q)", err, tt.Texts())
		}
		tt.Key(ui.Cmd, ui.KeyA)
		tt.Type("2000")
		tt.Frame()
		if err := tt.Click("保存变更"); err != nil {
			t.Fatalf("click save configs: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if !tt.HasText("确认保存配置变更") {
			t.Fatalf("config diff dialog missing; texts=%q", tt.Texts())
		}
		if !tt.HasText("生产环境高危操作：请输入 Topic “orders” 以确认。") {
			t.Errorf("prod confirm hint missing; texts=%q", tt.Texts())
		}
		// Disabled until the topic name is typed.
		if err := tt.Click("确认保存配置变更"); err != nil {
			t.Fatalf("click disabled confirm: %v", err)
		}
		tt.Frame()
		if !tt.HasText("确认保存配置变更") {
			t.Errorf("dialog closed while confirm should be disabled; texts=%q", tt.Texts())
		}
		if err := tt.Click("输入资源名确认"); err != nil {
			t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
		}
		tt.Type("orders")
		tt.Frame()
		// Disconnect so the confirmed save stops at the connection check.
		st.ConnStates.Set(map[string]state.ConnState{})
		if err := tt.Click("确认保存配置变更"); err != nil {
			t.Fatalf("click enabled confirm: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if tt.HasText("确认保存配置变更") {
			t.Errorf("dialog should close after typed confirm; texts=%q", tt.Texts())
		}
		if got := d.ConfigResult.Peek(); !strings.Contains(got, "当前连接已断开") {
			t.Errorf("ConfigResult = %q, want disconnected message", got)
		}
		checkClean(t, tt)
	})
}

// TestProdConfirmFieldCopyAndPaste verifies the copy button on the
// production typed-confirmation field: it puts the exact resource name on
// the clipboard, and pasting it into the input satisfies the gate, so
// long names never have to be typed by hand.
func TestProdConfirmFieldCopyAndPaste(t *testing.T) {
	input := ui.NewSignal("")
	tt := ui.NewTester(func() { prodConfirmField(input, "Topic", "orders") }, 1380, 900)
	t.Cleanup(tt.Close)

	if !tt.HasText("生产环境高危操作：请输入 Topic “orders” 以确认。") {
		t.Fatalf("confirm hint missing; texts=%q", tt.Texts())
	}
	if !tt.HasText("复制资源名") {
		t.Fatalf("copy button missing; texts=%q", tt.Texts())
	}
	// Copying puts the resource name on the clipboard and shows feedback.
	if err := tt.Click("复制资源名"); err != nil {
		t.Fatalf("click copy: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := tt.Clipboard(); got != "orders" {
		t.Errorf("clipboard = %q, want orders", got)
	}
	if !tt.HasText("已复制到剪贴板，可在下方粘贴（" + pasteShortcutLabel() + "）") {
		t.Errorf("copied feedback missing; texts=%q", tt.Texts())
	}
	// Pasting into the focused input satisfies the gate.
	if err := tt.Click("输入资源名确认"); err != nil {
		t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyV)
	tt.Frame()
	if got := input.Get(); got != "orders" {
		t.Errorf("input after paste = %q, want orders", got)
	}
	if !typedConfirmOK(input, "orders") {
		t.Error("pasted resource name does not satisfy the confirmation gate")
	}
	checkClean(t, tt)
}

// TestProdTypedConfirmGroupDialogs covers the production confirmation gate on
// the consumer-group delete and offset-reset dialogs.
func TestProdTypedConfirmGroupDialogs(t *testing.T) {
	setup := func(t *testing.T) (*state.AppState, *state.GroupsData) {
		t.Helper()
		p := sampleProfile()
		p.Env = kafka.EnvProd
		st := newTestState(t, p)
		st.ActiveProfileID.Set(p.ID)
		markConnected(st, p.ID)
		gd := st.Groups()
		detail := &kafka.GroupDetail{
			Group: "empty-group", State: "Empty",
			Partitions: []kafka.GroupPartitionLag{
				{Topic: "orders", Partition: 0, Current: 10, LogStart: 0, LogEnd: 100, Lag: 90},
			},
			TotalLag: 90, TotalCurrent: 10, TotalEnd: 100,
		}
		gd.SelectedGroup.Set("empty-group")
		gd.Detail.Set(detail)
		gd.ResetTopic.Set("orders")
		return st, gd
	}
	newTester := func(st *state.AppState, gd *state.GroupsData) (*ui.Tester, *ui.Signal[*resetConfirm], *ui.Signal[string]) {
		confirmReset := ui.NewSignal[*resetConfirm](nil)
		resetErr := ui.NewSignal("")
		showReset := ui.NewSignal(false)
		confirmDelete := ui.NewSignal("")
		resetTyped := ui.NewSignal("")
		deleteTyped := ui.NewSignal("")
		tt := ui.NewTester(func() {
			groupDetailPane(st, gd, confirmReset, resetErr, showReset, confirmDelete)
			resetConfirmDialog(st, gd, confirmReset, resetTyped)
			deleteGroupDialog(st, gd, confirmDelete, deleteTyped)
		}, 1380, 900)
		return tt, confirmReset, confirmDelete
	}

	t.Run("delete group", func(t *testing.T) {
		st, gd := setup(t)
		tt, _, confirmDelete := newTester(st, gd)
		t.Cleanup(tt.Close)
		if err := tt.Click("删除消费组"); err != nil {
			t.Fatalf("click delete group: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if !tt.HasText("删除消费组 “empty-group”？") {
			t.Fatalf("delete group dialog missing; texts=%q", tt.Texts())
		}
		if !tt.HasText("生产环境高危操作：请输入 消费组 “empty-group” 以确认。") {
			t.Fatalf("prod delete group confirm hint missing; texts=%q", tt.Texts())
		}
		if err := tt.Click("确认删除"); err != nil {
			t.Fatalf("click disabled confirm: %v", err)
		}
		tt.Frame()
		if confirmDelete.Peek() != "empty-group" {
			t.Errorf("dialog closed while confirm disabled: %q", confirmDelete.Peek())
		}
		if err := tt.Click("输入资源名确认"); err != nil {
			t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
		}
		tt.Type("empty-group")
		tt.Frame()
		// Disconnect so the confirmed delete stops at the connection check.
		st.ConnStates.Set(map[string]state.ConnState{})
		if err := tt.Click("确认删除"); err != nil {
			t.Fatalf("click enabled confirm: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if confirmDelete.Peek() != "" {
			t.Errorf("dialog did not close after typed confirm: %q", confirmDelete.Peek())
		}
		if gd.Detail.Peek() == nil {
			t.Error("disconnected delete should not clear the detail")
		}
		checkClean(t, tt)
	})

	t.Run("reset offsets", func(t *testing.T) {
		st, gd := setup(t)
		tt, confirmReset, _ := newTester(st, gd)
		t.Cleanup(tt.Close)
		if err := tt.Click("修改消费组 Offset"); err != nil {
			t.Fatalf("open offset editor: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if err := tt.Click("修改 Offset…"); err != nil {
			t.Fatalf("open reset confirm: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if confirmReset.Peek() == nil {
			t.Fatalf("reset confirm dialog did not open; texts=%q", tt.Texts())
		}
		if !tt.HasText("确认修改消费组 Offset") || !tt.HasText("生产环境高危操作：请输入 消费组 “empty-group” 以确认。") {
			t.Fatalf("reset confirm content missing; texts=%q", tt.Texts())
		}
		if err := tt.Click("确认修改"); err != nil {
			t.Fatalf("click disabled confirm: %v", err)
		}
		tt.Frame()
		if confirmReset.Peek() == nil {
			t.Errorf("dialog closed while confirm disabled")
		}
		if err := tt.Click("输入资源名确认"); err != nil {
			t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
		}
		tt.Type("empty-group")
		tt.Frame()
		st.ConnStates.Set(map[string]state.ConnState{})
		if err := tt.Click("确认修改"); err != nil {
			t.Fatalf("click enabled confirm: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if confirmReset.Peek() != nil {
			t.Errorf("dialog did not close after typed confirm")
		}
		if gd.Resetting.Peek() {
			t.Error("disconnected reset should not start")
		}
		checkClean(t, tt)
	})
}

// TestProdTypedConfirmDeleteTopicE2E drives the production typed confirmation
// end to end against kfake: the confirm button stays inert until the topic
// name is typed, then the topic is deleted and its tab closes.
func TestProdTypedConfirmDeleteTopicE2E(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "prod-e2e"
	p.Name = "生产E2E"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-prod-e2e"
	p.Env = kafka.EnvProd

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "connection established", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected && len(st.Runtime(p.ID).Topics.Peek()) == 1
	})
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("open topic: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "topic tab fetched", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		if !ok || tab.Kind != state.TabTopic || tab.Topic != "orders" {
			return false
		}
		d := st.TopicDataFor(tab.ID, tab.Topic)
		return d.Fetched.Peek() && !d.Loading.Peek()
	})

	if err := tt.Click("删除 Topic"); err != nil {
		t.Fatalf("click delete topic: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("生产环境高危操作：请输入 Topic “orders” 以确认。") {
		t.Fatalf("prod delete confirm hint missing; texts=%q", tt.Texts())
	}
	// Confirm is disabled before typing.
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("click disabled confirm: %v", err)
	}
	tt.Frame()
	if !tt.HasText("确定要删除 Topic “orders” 吗？") {
		t.Errorf("dialog closed while confirm disabled; texts=%q", tt.Texts())
	}
	if len(st.Runtime(p.ID).Topics.Peek()) != 1 {
		t.Fatalf("topic deleted before confirmation was typed")
	}

	if err := tt.Click("输入资源名确认"); err != nil {
		t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("orders")
	tt.Frame()
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("click enabled confirm: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "topic deleted", func() bool {
		return len(st.Runtime(p.ID).Topics.Peek()) == 0
	})
	if tt.HasText("确定要删除 Topic “orders” 吗？") {
		t.Errorf("dialog still open after delete; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestCloneMessageAndOversizedDetail checks the inspector's clone, copy and
// save-as actions plus the collapse / expand controls for oversized bodies.
func TestCloneMessageAndOversizedDetail(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.Partitions.Set([]kafka.PartitionWatermark{
		{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, End: 2},
		{Partition: 2, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, End: 2},
	})
	d.SubTab.Set(subTabMessages)
	d.DecodeMode.Set(state.DecodeModeIndex(string(kafka.DecodeJSON)))

	normal := kafka.MessageRecord{
		Topic: "orders", Partition: 2, Offset: 5, Timestamp: 1700000000000,
		Key: []byte("user-1"), Value: []byte(`{"orderId":101,"status":"PAID"}`),
		Headers: []kafka.MessageHeader{{Key: "trace-id", Value: []byte("abc-123")}},
		KeySize: 6, ValueSize: 30, KeyPreview: "user-1", ValPreview: `{"orderId":101,"status":"PAID"}`,
		PartitionStart: 0, PartitionEnd: 10,
	}
	d.Messages.Set([]kafka.MessageRecord{normal})
	d.Fetched.Set(true)
	d.SelectedKey.Set(state.MessageKey(normal))

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	// Clone to the composer: auto partition, key/headers/value/encoding, toast.
	if err := tt.Click("克隆到发送区"); err != nil {
		t.Fatalf("click clone: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := d.SubTab.Peek(); got != subTabSend {
		t.Fatalf("SubTab after clone = %d, want send", got)
	}
	if got := d.SendPartition.Peek(); got != "" {
		t.Errorf("auto clone partition = %q, want empty", got)
	}
	if got := d.SendKey.Peek(); got != "user-1" {
		t.Errorf("SendKey = %q", got)
	}
	if got := d.SendValueEnc.Peek(); got != string(kafka.EncodingJSON) {
		t.Errorf("SendValueEnc = %q, want json", got)
	}
	pretty, err := kafka.FormatJSONInput(string(normal.Value))
	if err != nil {
		t.Fatal(err)
	}
	if got := d.SendValue.Peek(); got != pretty {
		t.Errorf("SendValue = %q, want %q", got, pretty)
	}
	headers := d.SendHeaders.Peek()
	if len(headers) != 1 || headers[0].Key.Peek() != "trace-id" || headers[0].Value.Peek() != "abc-123" {
		t.Errorf("SendHeaders = %+v", headers)
	}
	for _, want := range []string{"已克隆到发送区", "已带入 Key / Headers / Value，目标：自动分区"} {
		if !tt.HasText(want) {
			t.Errorf("clone toast missing %q; texts=%q", want, tt.Texts())
		}
	}

	// Back to messages: the duplicate resend entry is gone, while the copy
	// action still works and save-as sits next to it as the single save entry.
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("back to messages: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasExactText("重发到原分区") {
		t.Errorf("duplicate resend entry should be removed; texts=%q", tt.Texts())
	}
	if err := tt.Click("复制"); err != nil {
		t.Fatalf("click copy: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got, want := tt.Clipboard(), kafka.DecodeBytes(normal.Value, kafka.DecodeJSON); got != want {
		t.Errorf("copied content = %q, want %q", got, want)
	}
	if !tt.HasText("已复制当前内容") {
		t.Errorf("copy toast missing; texts=%q", tt.Texts())
	}
	saveButtons := 0
	for _, text := range tt.Texts() {
		if text == "另存为…" {
			saveButtons++
		}
	}
	if saveButtons != 1 {
		t.Errorf("save-as entries = %d, want 1 (header only); texts=%q", saveButtons, tt.Texts())
	}

	// Oversized detail collapses with expand / collapse and save controls.
	bigValue := strings.Repeat("x", detailCollapseThreshold+2048)
	big := kafka.MessageRecord{
		Topic: "orders", Partition: 0, Offset: 9, Timestamp: 1700000000000,
		Key: []byte("big"), Value: []byte(bigValue),
		KeySize: 3, ValueSize: len(bigValue), KeyPreview: "big", ValPreview: bigValue[:64],
		PartitionStart: 0, PartitionEnd: 1,
	}
	d.Messages.Set([]kafka.MessageRecord{big})
	d.SelectedKey.Set(state.MessageKey(big))
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("back to messages for oversized detail: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	if !tt.HasExactText("展开全文") {
		t.Errorf("expand button missing for oversized body; texts=%q", tt.Texts())
	}
	if !tt.HasText("已折叠其余") || !tt.HasText("另存为…") {
		t.Errorf("collapse notice / save button missing; texts=%q", tt.Texts())
	}
	if tt.HasExactText("折叠全文") {
		t.Errorf("collapse button should not show before expanding; texts=%q", tt.Texts())
	}
	if err := tt.Click("展开或折叠全文"); err != nil {
		t.Fatalf("expand oversized body: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasExactText("折叠全文") || tt.HasExactText("展开全文") {
		t.Errorf("expanded state did not switch toggle; texts=%q", tt.Texts())
	}
	if tt.HasText("已折叠其余") {
		t.Errorf("collapse notice still shown after expanding; texts=%q", tt.Texts())
	}
	if err := tt.Click("展开或折叠全文"); err != nil {
		t.Fatalf("collapse oversized body: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasExactText("展开全文") || !tt.HasText("已折叠其余") {
		t.Errorf("collapsed state not restored; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestGroupLagSnapshotUI checks the lag table's baseline row, delta column and
// clear-snapshot control.
func TestGroupLagSnapshotUI(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	gd := st.Groups()
	detail := &kafka.GroupDetail{
		Group: "lag-group", State: "Stable",
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 10, LogStart: 0, LogEnd: 100, Lag: 90},
			{Topic: "orders", Partition: 1, Current: 20, LogStart: 0, LogEnd: 50, Lag: 30},
		},
		TotalLag: 120, TotalCurrent: 30, TotalEnd: 150,
	}
	gd.SelectedGroup.Set("lag-group")
	gd.Detail.Set(detail)
	confirmReset := ui.NewSignal[*resetConfirm](nil)
	resetErr := ui.NewSignal("")
	showReset := ui.NewSignal(false)
	confirmDelete := ui.NewSignal("")
	tt := ui.NewTester(func() {
		groupDetailPane(st, gd, confirmReset, resetErr, showReset, confirmDelete)
		snapshotDialog(st, gd)
	}, 1380, 900)
	t.Cleanup(tt.Close)

	if !tt.HasText("Lag Δ") || !tt.HasText("保存 Lag 快照") || !tt.HasText("查看快照…") {
		t.Fatalf("lag delta column / snapshot buttons missing; texts=%q", tt.Texts())
	}
	if tt.HasText("Lag 基线") || tt.HasText("清除快照") {
		t.Errorf("baseline UI should start hidden; texts=%q", tt.Texts())
	}
	// Without a snapshot the viewer button is inert.
	if err := tt.Click("查看快照…"); err != nil {
		t.Fatalf("click view snapshot: %v", err)
	}
	tt.Frame()
	if gd.SnapshotOpen.Peek() || tt.HasText("Lag 快照对比") {
		t.Errorf("snapshot viewer should stay closed before saving; texts=%q", tt.Texts())
	}

	if err := tt.Click("保存 Lag 快照"); err != nil {
		t.Fatalf("click save snapshot: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	snap := gd.LagSnapshots.Peek()["lag-group"]
	if snap == nil || snap.Group != "lag-group" || snap.TotalLag != 120 {
		t.Fatalf("snapshot = %+v", snap)
	}
	for _, want := range []string{"已保存 Lag 快照", "lag-group · 总 Lag 120 · 2 个分区", "Lag 基线", "清除快照", "基线总 Lag 120 · 当前 120", "总 Lag Δ +0", "Δ = 当前 − 基线"} {
		if !tt.HasText(want) {
			t.Errorf("snapshot UI missing %q; texts=%q", want, tt.Texts())
		}
	}

	// The viewer dialog lists the baseline and current lag per partition.
	if err := tt.Click("查看快照…"); err != nil {
		t.Fatalf("click view snapshot after save: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !gd.SnapshotOpen.Peek() {
		t.Fatalf("snapshot dialog did not open; texts=%q", tt.Texts())
	}
	for _, want := range []string{"Lag 快照对比", "消费组 lag-group · 保存于", "基线总 Lag 120 · 当前总 Lag 120", "总 Lag Δ +0", "基线 Lag", "当前 Lag", "持平", "导出快照 JSON"} {
		if !tt.HasText(want) {
			t.Errorf("snapshot dialog missing %q; texts=%q", want, tt.Texts())
		}
	}

	// Simulate a backlog change: partition 0 grows by 15, partition 1
	// shrinks by 3 and a new partition appears.
	detail2 := &kafka.GroupDetail{
		Group: "lag-group", State: "Stable",
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 10, LogStart: 0, LogEnd: 115, Lag: 105},
			{Topic: "orders", Partition: 1, Current: 23, LogStart: 0, LogEnd: 50, Lag: 27},
			{Topic: "orders", Partition: 2, Current: 0, LogStart: 0, LogEnd: 10, Lag: 10},
		},
		TotalLag: 142, TotalCurrent: 33, TotalEnd: 175,
	}
	gd.Detail.Set(detail2)
	tt.Frame()
	for _, want := range []string{"+15", "-3", "新增", "总 Lag Δ +22", "基线总 Lag 120 · 当前 142", "新增分区", "积压增加", "积压减少", "基线总 Lag 120 · 当前总 Lag 142"} {
		if !tt.HasText(want) {
			t.Errorf("delta UI missing %q; texts=%q", want, tt.Texts())
		}
	}

	// Close the viewer, then clear the baseline from the toolbar.
	if err := tt.Click("关闭"); err != nil {
		t.Fatalf("close snapshot dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if gd.SnapshotOpen.Peek() {
		t.Errorf("snapshot dialog should be closed")
	}
	if err := tt.Click("清除快照"); err != nil {
		t.Fatalf("click clear snapshot: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if len(gd.LagSnapshots.Peek()) != 0 {
		t.Errorf("snapshot not cleared: %+v", gd.LagSnapshots.Peek())
	}
	if tt.HasText("Lag 基线") || tt.HasText("清除快照") {
		t.Errorf("baseline UI still visible after clear; texts=%q", tt.Texts())
	}
	if !tt.HasText("Lag Δ") {
		t.Errorf("delta column should stay in the table; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestDeleteGroupDialogAndDisabledState checks the delete-group dialog and
// that active groups (with members) cannot be deleted from the UI.
func TestDeleteGroupDialogAndDisabledState(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	gd := st.Groups()
	detail := &kafka.GroupDetail{
		Group: "empty-group", State: "Empty",
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 10, LogStart: 0, LogEnd: 100, Lag: 90},
		},
		TotalLag: 90, TotalCurrent: 10, TotalEnd: 100,
	}
	gd.SelectedGroup.Set("empty-group")
	gd.Detail.Set(detail)
	confirmReset := ui.NewSignal[*resetConfirm](nil)
	resetErr := ui.NewSignal("")
	showReset := ui.NewSignal(false)
	confirmDelete := ui.NewSignal("")
	deleteTyped := ui.NewSignal("")
	tt := ui.NewTester(func() {
		groupDetailPane(st, gd, confirmReset, resetErr, showReset, confirmDelete)
		deleteGroupDialog(st, gd, confirmDelete, deleteTyped)
	}, 1380, 900)
	t.Cleanup(tt.Close)

	// Empty group: the dialog opens and can be cancelled.
	if err := tt.Click("删除消费组"); err != nil {
		t.Fatalf("click delete group: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("删除消费组 “empty-group”？") {
		t.Fatalf("delete dialog missing; texts=%q", tt.Texts())
	}
	if !tt.HasText("Empty · 0 个成员") {
		t.Errorf("dialog missing current state row; texts=%q", tt.Texts())
	}
	if !tt.HasText("删除操作不可恢复：请输入“确认”以继续。") {
		t.Errorf("non-prod delete dialog should also require typing 确认; texts=%q", tt.Texts())
	}
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("click disabled confirm: %v", err)
	}
	tt.Frame()
	if confirmDelete.Peek() != "empty-group" {
		t.Errorf("dialog closed before 确认 was typed: %q", confirmDelete.Peek())
	}
	if err := tt.Click("取消"); err != nil {
		t.Fatalf("cancel delete: %v", err)
	}
	tt.Frame()
	if confirmDelete.Peek() != "" {
		t.Errorf("delete dialog did not close: %q", confirmDelete.Peek())
	}
	if gd.Detail.Peek() == nil {
		t.Error("cancelling must keep the group detail")
	}

	// Active group with members: the delete button is inert.
	active := &kafka.GroupDetail{
		Group: "active-group", State: "Stable",
		Members: []kafka.GroupMember{{MemberID: "m-1", ClientID: "consumer-1", ClientHost: "10.0.0.5"}},
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 10, LogStart: 0, LogEnd: 100, Lag: 90, ClientID: "consumer-1", ClientHost: "10.0.0.5"},
		},
		TotalLag: 90, TotalCurrent: 10, TotalEnd: 100,
	}
	gd.SelectedGroup.Set("active-group")
	gd.Detail.Set(active)
	tt.Frame()
	if err := tt.Click("删除消费组"); err != nil {
		t.Fatalf("click delete active group: %v", err)
	}
	tt.Frame()
	if confirmDelete.Peek() != "" || tt.HasText("确定要删除消费组 “active-group” 吗？") {
		t.Errorf("active group delete dialog should not open; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestTruncateUTF8AndDetailSaveExt(t *testing.T) {
	s := "你好世界abc"
	// 3 bytes per CJK rune: cutting at 4 bytes must not split the second rune.
	got := truncateUTF8(s, 4)
	if got != "你" {
		t.Errorf("truncateUTF8(%q, 4) = %q, want 你", s, got)
	}
	if got := truncateUTF8(s, len(s)); got != s {
		t.Errorf("truncateUTF8 within limit = %q", got)
	}
	if got := truncateUTF8(s, 0); got != "" {
		t.Errorf("truncateUTF8(%q, 0) = %q", s, got)
	}
	if got := truncateUTF8("abcdef", 4); got != "abcd" {
		t.Errorf("truncateUTF8 ASCII = %q", got)
	}

	cases := map[kafka.DecodeMode]string{
		kafka.DecodeJSON:   ".json",
		kafka.DecodeXML:    ".xml",
		kafka.DecodeText:   ".txt",
		kafka.DecodeHex:    ".txt",
		kafka.DecodeBase64: ".txt",
		kafka.DecodeAuto:   ".txt",
	}
	for mode, want := range cases {
		if got := detailSaveExt(mode); got != want {
			t.Errorf("detailSaveExt(%v) = %q, want %q", mode, got, want)
		}
	}
}
