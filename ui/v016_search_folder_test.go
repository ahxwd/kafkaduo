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
)

// TestSidebarSearchAutoExpandsCollapsedFolder verifies that typing a query
// in the connection search reveals matching connections even when their
// folder is collapsed, and that the search field's built-in clear button
// restores the collapsed state.
func TestSidebarSearchAutoExpandsCollapsedFolder(t *testing.T) {
	a := kafka.NewProfile()
	a.ID = "conn-prod"
	a.Name = "生产集群"
	a.BootstrapServers = "10.0.0.1:9092"
	b := kafka.NewProfile()
	b.ID = "conn-test"
	b.Name = "测试集群"
	b.BootstrapServers = "10.0.1.1:9092"
	st := newTestState(t, a, b)
	if err := st.CreateFolder(nil, "生产环境"); err != nil {
		t.Fatalf("create folder: %v", err)
	}
	st.MoveProfileToFolder(nil, a.ID, "生产环境")

	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()

	if !tt.HasText("展开或收起文件夹 生产环境") || !tt.HasText("展开或收起 生产集群") {
		t.Fatalf("folder tree not rendered; texts=%q", tt.Texts())
	}
	// Collapse the folder: its connection row disappears.
	if err := tt.Click("展开或收起文件夹 生产环境"); err != nil {
		t.Fatalf("collapse folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("展开或收起 生产集群") {
		t.Fatalf("connection still visible inside collapsed folder; texts=%q", tt.Texts())
	}

	// Searching auto-expands the collapsed folder to reveal the match.
	if err := tt.Click("搜索连接"); err != nil {
		t.Fatalf("focus search: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("生产")
	tt.Frame()
	if !tt.HasText("展开或收起 生产集群") {
		t.Fatalf("search did not reveal connection inside collapsed folder; texts=%q", tt.Texts())
	}
	if tt.HasText("展开或收起 测试集群") {
		t.Errorf("non-matching connection shown during search; texts=%q", tt.Texts())
	}

	// The search field's clear button empties the query and restores the
	// collapsed folder.
	if err := tt.Click("Clear"); err != nil {
		t.Fatalf("click search clear: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("展开或收起 生产集群") {
		t.Errorf("collapsed folder should hide its connection after clearing search; texts=%q", tt.Texts())
	}
	if !tt.HasText("展开或收起 测试集群") {
		t.Errorf("unfiled connection missing after clearing search; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestConnectionDialogFolderSelection covers choosing a folder when creating
// or editing a connection: typing a new folder name, picking an existing
// folder, leaving it blank, and validation of an overlong folder name.
func TestConnectionDialogFolderSelection(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	fillBasics := func(name, bootstrap string) {
		t.Helper()
		if err := tt.Click("连接名称"); err != nil {
			t.Fatalf("focus name: %v (texts=%q)", err, tt.Texts())
		}
		tt.Type(name)
		if err := tt.Click("bootstrap.servers"); err != nil {
			t.Fatalf("focus bootstrap: %v (texts=%q)", err, tt.Texts())
		}
		tt.Type(bootstrap)
	}

	// 1) Type a brand-new folder name: saving creates the folder and files
	// the connection under it.
	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("open new connection: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("分组（可选）") {
		t.Fatalf("folder field missing; texts=%q", tt.Texts())
	}
	fillBasics("新连接A", "10.0.0.1:9092")
	if err := tt.Click("分组"); err != nil {
		t.Fatalf("focus folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("生产环境")
	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("save connection A: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	profileByName := func(name string) (kafka.ClusterProfile, bool) {
		for _, p := range st.Profiles.Peek() {
			if p.Name == name {
				return p, true
			}
		}
		return kafka.ClusterProfile{}, false
	}
	a, ok := profileByName("新连接A")
	if !ok {
		t.Fatalf("connection A not saved; profiles=%+v", st.Profiles.Peek())
	}
	if a.Folder != "生产环境" {
		t.Errorf("connection A folder = %q, want 生产环境", a.Folder)
	}
	if folders := st.FolderList(); len(folders) != 1 || folders[0] != "生产环境" {
		t.Errorf("folders after new folder save = %v, want [生产环境]", folders)
	}
	if !tt.HasText("展开或收起文件夹 生产环境") || !tt.HasText("展开或收起 新连接A") {
		t.Errorf("sidebar missing new folder or connection; texts=%q", tt.Texts())
	}

	// 2) Pick an existing folder from the dialog's suggestion buttons.
	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("open new connection B: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("已有分组：") {
		t.Fatalf("existing folder suggestions missing; texts=%q", tt.Texts())
	}
	fillBasics("新连接B", "10.0.0.2:9092")
	if err := tt.Click("选择已有分组 生产环境"); err != nil {
		t.Fatalf("pick existing folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("save connection B: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	b, ok := profileByName("新连接B")
	if !ok {
		t.Fatalf("connection B not saved; profiles=%+v", st.Profiles.Peek())
	}
	if b.Folder != "生产环境" {
		t.Errorf("connection B folder = %q, want 生产环境", b.Folder)
	}
	if folders := st.FolderList(); len(folders) != 1 || folders[0] != "生产环境" {
		t.Errorf("picking an existing folder should not duplicate it: %v", folders)
	}

	// 3) Leaving the folder blank keeps the connection at the top level.
	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("open new connection C: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	fillBasics("新连接C", "10.0.0.3:9092")
	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("save connection C: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	c, ok := profileByName("新连接C")
	if !ok {
		t.Fatalf("connection C not saved; profiles=%+v", st.Profiles.Peek())
	}
	if c.Folder != "" {
		t.Errorf("connection C folder = %q, want empty", c.Folder)
	}
	if !tt.HasText("展开或收起 新连接C") {
		t.Errorf("unfiled connection C missing from sidebar; texts=%q", tt.Texts())
	}

	// 4) An overlong folder name is rejected without closing the dialog.
	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("open new connection D: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	fillBasics("新连接D", "10.0.0.4:9092")
	if err := tt.Click("分组"); err != nil {
		t.Fatalf("focus folder D: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type(strings.Repeat("长", 41))
	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("save connection D: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("文件夹名称不能超过 40 个字符") {
		t.Errorf("overlong folder error missing; texts=%q", tt.Texts())
	}
	if _, ok := profileByName("新连接D"); ok {
		t.Errorf("connection D should not be saved with an invalid folder")
	}
	if !tt.HasText("保存连接") {
		t.Errorf("dialog should stay open after invalid folder; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}
