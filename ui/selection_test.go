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

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// dragCopySelection drags across the given text element from its start to the
// given fraction of its width and returns what Ctrl+C puts on the clipboard.
func dragCopySelection(t *testing.T, tt *ui.Tester, text string, fraction float32) string {
	t.Helper()
	rect, ok := tt.Find(text)
	if !ok {
		t.Fatalf("text %q not found; texts=%q", text, tt.Texts())
	}
	y := rect.Y + 8
	tt.Drag(ui.Point{X: rect.X + 2, Y: y}, ui.Point{X: rect.X + rect.W*fraction, Y: y})
	tt.Frame()
	tt.SetClipboard("")
	tt.Key(ui.Cmd, ui.KeyC)
	tt.Frame()
	return tt.Clipboard()
}

// TestMessageDetailSupportsPartialSelection verifies the message inspector
// body is selectable: dragging over part of the value and pressing Ctrl+C
// copies just that part instead of the whole message.
func TestMessageDetailSupportsPartialSelection(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{
		Name: "orders", PartitionCount: 1, ReplicationFactor: 1, MessageCount: 1,
		Partitions: []kafka.PartitionWatermark{{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, End: 1, Count: 1}},
	}})
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.Partitions.Set(st.Topics.Peek()[0].Partitions)

	longValue := strings.Repeat("abcdefghij", 12) // long enough to wrap in the inspector
	msgs := []kafka.MessageRecord{{
		Topic: "orders", Partition: 0, Offset: 0, Timestamp: 1700000000000,
		Key: []byte("k1"), Value: []byte(longValue),
		KeySize: 2, ValueSize: len(longValue), KeyPreview: "k1", ValPreview: "preview-only",
		PartitionStart: 0, PartitionEnd: 1,
	}}
	d.Messages.Set(msgs)
	d.Fetched.Set(true)
	d.SelectedKey.Set(state.MessageKey(msgs[0]))

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("click messages tab: %v", err)
	}
	tt.Frame()
	if !tt.HasText(longValue) {
		t.Fatalf("detail value missing; texts=%q", tt.Texts())
	}

	got := dragCopySelection(t, tt, longValue, 0.45)
	if got == "" {
		t.Fatal("selecting part of the message and copying produced an empty clipboard")
	}
	if !strings.HasPrefix(longValue, got) {
		t.Fatalf("copied %q, want a prefix of the message value", got)
	}
	if len(got) >= len(longValue) {
		t.Fatalf("copied %q, want only the selected part, not the whole message", got)
	}
}

// TestPartitionLagTableTextIsSelectable verifies cell text in the consumer
// group lag table can be selected and copied.
func TestPartitionLagTableTextIsSelectable(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	gd := st.Groups()
	topic := "orders-partition-lag-topic-2026"
	detail := &kafka.GroupDetail{
		Group: "orders-group", State: "Stable",
		Partitions: []kafka.GroupPartitionLag{
			{Topic: topic, Partition: 0, Current: 10, LogStart: 0, LogEnd: 100, Lag: 90},
		},
		TotalLag: 90, TotalCurrent: 10, TotalEnd: 100,
	}
	gd.SelectedGroup.Set("orders-group")
	gd.Detail.Set(detail)
	confirmReset := ui.NewSignal[*resetConfirm](nil)
	resetErr := ui.NewSignal("")
	showReset := ui.NewSignal(false)
	confirmDelete := ui.NewSignal("")
	tt := ui.NewTester(func() {
		groupDetailPane(st, gd, confirmReset, resetErr, showReset, confirmDelete)
	}, 1380, 900)
	t.Cleanup(tt.Close)
	if !tt.HasText(topic) {
		t.Fatalf("lag table topic missing; texts=%q", tt.Texts())
	}

	got := dragCopySelection(t, tt, topic, 0.35)
	if got == "" {
		t.Fatal("selecting lag table cell text produced an empty clipboard")
	}
	if !strings.HasPrefix(topic, got) {
		t.Fatalf("copied %q, want a prefix of topic %q", got, topic)
	}
}

// TestSidebarContextMenuCopiesTopicAndGroupNames covers the sidebar rows whose
// text is not directly selectable because a click navigates the tree.
func TestSidebarContextMenuCopiesTopicAndGroupNames(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 2}})
	st.TopicsProfile.Set(p.ID)
	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.GroupsProfile.Set(p.ID)
	gd.Groups.Set([]kafka.GroupSummary{{Group: "order-consumers", State: "Stable", TotalLag: 42}})

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.RightClick("orders"); err != nil {
		t.Fatalf("right-click topic row: %v", err)
	}
	tt.Frame()
	if !hasMenuItem(testMenu(tt), "复制 Topic 名称") {
		t.Fatalf("topic context menu = %q, want 复制 Topic 名称", testMenu(tt))
	}
	if err := chooseTestMenu(t, tt, "复制 Topic 名称"); err != nil {
		t.Fatalf("choose copy topic: %v", err)
	}
	if got := tt.Clipboard(); got != "orders" {
		t.Fatalf("clipboard = %q, want orders", got)
	}

	if err := tt.RightClick("order-consumers"); err != nil {
		t.Fatalf("right-click group row: %v", err)
	}
	tt.Frame()
	if !hasMenuItem(testMenu(tt), "复制消费组 ID") {
		t.Fatalf("group context menu = %q, want 复制消费组 ID", testMenu(tt))
	}
	if err := chooseTestMenu(t, tt, "复制消费组 ID"); err != nil {
		t.Fatalf("choose copy group: %v", err)
	}
	if got := tt.Clipboard(); got != "order-consumers" {
		t.Fatalf("clipboard = %q, want order-consumers", got)
	}
}

func hasMenuItem(menu []string, want string) bool {
	for _, m := range menu {
		if m == want {
			return true
		}
	}
	return false
}
