// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestDeleteRequiresConfirmWordInEveryEnv verifies non-production deletes
// require typing 确认 and production deletes require the exact resource name.
func TestDeleteRequiresConfirmWordInEveryEnv(t *testing.T) {
	envs := []string{kafka.EnvDev, kafka.EnvTest, kafka.EnvStaging, kafka.EnvProd}

	for _, env := range envs {
		isProd := env == kafka.EnvProd
		hint := "删除操作不可恢复：请输入“确认”以继续。"
		label := "输入确认以删除"
		bad := "确"
		good := "确认"
		if isProd {
			hint = "生产环境高危操作：请输入 Topic “orders” 以确认。"
			label = "输入资源名确认"
			bad = "ord"
			good = "orders"
		}
		groupHint := hint
		groupGood := good
		if isProd {
			groupHint = "生产环境高危操作：请输入 消费组 “empty-group” 以确认。"
			groupGood = "empty-group"
		}
		t.Run("topic/"+env, func(t *testing.T) {
			p := sampleProfile()
			p.Env = env
			st := newTestState(t, p)
			st.ActiveProfileID.Set(p.ID)
			tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
			st.Tabs.Set([]state.WorkspaceTab{tab})
			st.ActiveTabID.Set(tab.ID)
			d := st.TopicDataFor(tab.ID, "orders")
			d.Partitions.Set([]kafka.PartitionWatermark{
				{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, End: 10},
			})

			tt := ui.NewTester(func() { TopicView(st, tab) }, 1380, 900)
			t.Cleanup(tt.Close)
			if err := tt.Click("删除 Topic"); err != nil {
				t.Fatalf("click delete topic: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if !tt.HasText(hint) {
				t.Fatalf("delete hint missing for env %s; texts=%q", env, tt.Texts())
			}
			if !tt.HasText("确定要删除 Topic “orders” 吗？") {
				t.Fatalf("delete dialog missing for env %s; texts=%q", env, tt.Texts())
			}
			// Empty or wrong input keeps the confirm button inert.
			if err := tt.Click("确认删除"); err != nil {
				t.Fatalf("click disabled confirm: %v", err)
			}
			tt.Frame()
			if !tt.HasText("确定要删除 Topic “orders” 吗？") {
				t.Fatalf("dialog closed without confirmation for env %s", env)
			}
			if err := tt.Click(label); err != nil {
				t.Fatalf("focus confirm input: %v (texts=%q)", err, tt.Texts())
			}
			tt.Type(bad)
			tt.Frame()
			if err := tt.Click("确认删除"); err != nil {
				t.Fatalf("click confirm with wrong word: %v", err)
			}
			tt.Frame()
			if !tt.HasText("确定要删除 Topic “orders” 吗？") {
				t.Fatalf("dialog closed with wrong confirmation for env %s", env)
			}
			// Typing the exact word/name enables the confirm action.
			if err := tt.Click(label); err != nil {
				t.Fatalf("refocus confirm input: %v (texts=%q)", err, tt.Texts())
			}
			tt.Key(ui.Cmd, ui.KeyA)
			tt.Key(0, ui.KeyDelete)
			tt.Type(good)
			tt.Frame()
			if err := tt.Click("确认删除"); err != nil {
				t.Fatalf("click enabled confirm: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if tt.HasText("确定要删除 Topic “orders” 吗？") {
				t.Errorf("dialog did not close after typing %q for env %s; texts=%q", good, env, tt.Texts())
			}
			checkClean(t, tt)
		})

		t.Run("group/"+env, func(t *testing.T) {
			p := sampleProfile()
			p.Env = env
			st := newTestState(t, p)
			st.ActiveProfileID.Set(p.ID)
			gd := st.Groups()
			gd.SelectedGroup.Set("empty-group")
			gd.Detail.Set(&kafka.GroupDetail{
				Group: "empty-group", State: "Empty",
				Partitions: []kafka.GroupPartitionLag{
					{Topic: "orders", Partition: 0, Current: 10, LogStart: 0, LogEnd: 100, Lag: 90},
				},
				TotalLag: 90, TotalCurrent: 10, TotalEnd: 100,
			})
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
			if err := tt.Click("删除消费组"); err != nil {
				t.Fatalf("click delete group: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if !tt.HasText(groupHint) {
				t.Fatalf("delete hint missing for env %s; texts=%q", env, tt.Texts())
			}
			if err := tt.Click("确认删除"); err != nil {
				t.Fatalf("click disabled confirm: %v", err)
			}
			tt.Frame()
			if confirmDelete.Peek() != "empty-group" {
				t.Fatalf("dialog closed without confirmation for env %s", env)
			}
			if err := tt.Click(label); err != nil {
				t.Fatalf("focus confirm input: %v (texts=%q)", err, tt.Texts())
			}
			tt.Type(bad)
			tt.Frame()
			if err := tt.Click("确认删除"); err != nil {
				t.Fatalf("click confirm with wrong word: %v", err)
			}
			tt.Frame()
			if confirmDelete.Peek() != "empty-group" {
				t.Fatalf("dialog closed with wrong confirmation for env %s", env)
			}
			if err := tt.Click(label); err != nil {
				t.Fatalf("refocus confirm input: %v (texts=%q)", err, tt.Texts())
			}
			tt.Key(ui.Cmd, ui.KeyA)
			tt.Key(0, ui.KeyDelete)
			tt.Type(groupGood)
			tt.Frame()
			if err := tt.Click("确认删除"); err != nil {
				t.Fatalf("click enabled confirm: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if confirmDelete.Peek() != "" {
				t.Errorf("dialog did not close after typing %q for env %s", groupGood, env)
			}
			checkClean(t, tt)
		})
	}
}

// TestSidebarDeleteTopicDialogRequiresConfirmWord guards the sidebar copy of
// the delete dialog: it must use the same typed-confirmation gate as the
// in-topic dialog, in every environment.
// TestDeleteConfirmFieldCopyResourceName verifies non-production delete
// dialogs show the resource name with a copy button that puts the exact
// string on the clipboard for easy pasting.
func TestDeleteConfirmFieldCopyResourceName(t *testing.T) {
	input := ui.NewSignal("")
	tt := ui.NewTester(func() { deleteConfirmField(input, "Topic", "orders") }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.SetClipboard("")
	if !tt.HasText("Topic：orders") {
		t.Fatalf("resource name missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("复制资源名"); err != nil {
		t.Fatalf("click copy: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if got := tt.Clipboard(); got != "orders" {
		t.Errorf("clipboard = %q, want orders", got)
	}
	if !tt.HasText("已复制到剪贴板，可在下方粘贴（" + pasteShortcutLabel() + "）") {
		t.Errorf("copy feedback missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestSidebarDeleteTopicDialogRequiresConfirmWord(t *testing.T) {
	const hint = "删除操作不可恢复：请输入“确认”以继续。"

	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	confirm := ui.NewSignal("orders")
	typed := ui.NewSignal("")
	tt := ui.NewTester(func() { confirmDeleteTopicDialog(st, confirm, typed) }, 1380, 900)
	t.Cleanup(tt.Close)

	if !tt.HasText(hint) {
		t.Fatalf("sidebar delete hint missing; texts=%q", tt.Texts())
	}
	// Empty or wrong input keeps the confirm button inert.
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("click disabled confirm: %v", err)
	}
	tt.Frame()
	if confirm.Peek() != "orders" {
		t.Fatal("dialog closed without confirmation")
	}
	if err := tt.Click("输入确认以删除"); err != nil {
		t.Fatalf("focus confirm input: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("确")
	tt.Frame()
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("click confirm with wrong word: %v", err)
	}
	tt.Frame()
	if confirm.Peek() != "orders" {
		t.Fatal("dialog closed with wrong confirmation word")
	}
	// Typing the exact word enables the confirm action.
	if err := tt.Click("输入确认以删除"); err != nil {
		t.Fatalf("refocus confirm input: %v (texts=%q)", err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Type("确认")
	tt.Frame()
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("click enabled confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if confirm.Peek() != "" || typed.Peek() != "" {
		t.Errorf("dialog did not reset after typing 确认: confirm=%q typed=%q", confirm.Peek(), typed.Peek())
	}
	checkClean(t, tt)
}
