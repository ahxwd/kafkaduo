// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"errors"
	"fmt"
	"testing"

	"mygo-kafkatool/kafka"
)

// TestNestedFolderDepthAndCycleGuards verifies the 3-level nesting limit and
// cycle protection for folder moves/renames.
func TestNestedFolderDepthAndCycleGuards(t *testing.T) {
	st := newStateWithStore(t)

	// Three levels are allowed.
	if err := st.CreateFolder(nil, "生产/支付/核心"); err != nil {
		t.Fatalf("create 3-level folder: %v", err)
	}
	got := st.FolderList()
	want := []string{"生产", "生产/支付", "生产/支付/核心"}
	if len(got) != len(want) {
		t.Fatalf("FolderList = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("FolderList = %v, want %v", got, want)
		}
	}
	if d := FolderDepth("生产/支付/核心"); d != MaxFolderDepth {
		t.Fatalf("depth = %d, want %d", d, MaxFolderDepth)
	}

	// A fourth level is rejected by every entry point.
	if _, err := NormalizeFolderPath("生产/支付/核心/超限"); !errors.Is(err, ErrFolderDepth) {
		t.Fatalf("NormalizeFolderPath 4 levels err = %v, want ErrFolderDepth", err)
	}
	if err := st.CreateFolder(nil, "生产/支付/核心/超限"); !errors.Is(err, ErrFolderDepth) {
		t.Fatalf("CreateFolder 4 levels err = %v, want ErrFolderDepth", err)
	}
	if err := st.CreateSubFolder(nil, "生产/支付/核心", "超限"); !errors.Is(err, ErrFolderDepth) {
		t.Fatalf("CreateSubFolder at max depth err = %v, want ErrFolderDepth", err)
	}
	if len(st.FolderList()) != 3 {
		t.Fatalf("rejected folders changed the list: %v", st.FolderList())
	}

	// Moving a folder into itself or a descendant is rejected.
	if err := st.MoveFolder(nil, "生产", "生产/支付"); err == nil {
		t.Fatal("MoveFolder allowed moving a folder under its descendant")
	}
	if err := st.MoveFolder(nil, "生产", "生产"); err == nil {
		t.Fatal("MoveFolder allowed moving a folder under itself")
	}
	if err := st.RenameFolder(nil, "生产/支付", "生产/支付/核心/x"); err == nil {
		t.Fatal("RenameFolder allowed moving a folder under its descendant")
	}
	if got := st.FolderList(); len(got) != 3 || got[0] != "生产" {
		t.Fatalf("rejected moves changed the list: %v", got)
	}

	// A valid move keeps descendants attached.
	if err := st.RenameFolder(nil, "生产/支付", "生产/财务"); err != nil {
		t.Fatalf("rename folder: %v", err)
	}
	if !st.FolderExists("生产/财务/核心") || st.FolderExists("生产/支付/核心") {
		t.Fatalf("descendant not moved with parent: %v", st.FolderList())
	}
}

// TestDeleteNestedFolderPromotesOneLevel verifies deleting an inner or
// top-level folder moves child folders and connections up one level without
// deleting them.
func TestDeleteNestedFolderPromotesOneLevel(t *testing.T) {
	p1 := v016Profile("p1", "核心库")
	p2 := v016Profile("p2", "支付库")
	p3 := v016Profile("p3", "总库")
	p1.Folder = "生产/支付/核心"
	p2.Folder = "生产/支付"
	p3.Folder = "生产"
	st := newStateWithStore(t)
	st.Profiles.Set([]kafka.ClusterProfile{p1, p2, p3})
	// FolderList already includes the paths referenced by the connections
	// (ancestors auto-completed).
	if got := len(st.FolderList()); got != 3 {
		t.Fatalf("FolderList = %v, want 3", st.FolderList())
	}
	// Deep folder lookup includes descendant connections.
	if got := len(st.FolderProfiles("生产")); got != 3 {
		t.Fatalf("FolderProfiles(生产) = %d, want 3", got)
	}

	// Deleting the middle folder moves its child up one level and its
	// direct connection to the parent.
	st.DeleteFolder(nil, "生产/支付")
	profiles := st.Profiles.Peek()
	folderOf := func(id string) string {
		for _, p := range profiles {
			if p.ID == id {
				return p.Folder
			}
		}
		return "<missing>"
	}
	if got := folderOf("p1"); got != "生产/核心" {
		t.Errorf("p1 folder = %q, want 生产/核心", got)
	}
	if got := folderOf("p2"); got != "生产" {
		t.Errorf("p2 folder = %q, want 生产", got)
	}
	if got := folderOf("p3"); got != "生产" {
		t.Errorf("p3 folder = %q, want 生产", got)
	}
	folders := st.FolderList()
	wantFolders := []string{"生产", "生产/核心"}
	if len(folders) != len(wantFolders) {
		t.Fatalf("folders after delete = %v, want %v", folders, wantFolders)
	}
	for i := range wantFolders {
		if folders[i] != wantFolders[i] {
			t.Fatalf("folders after delete = %v, want %v", folders, wantFolders)
		}
	}

	// Deleting a top-level folder moves its child folder and every remaining
	// connection back to the top level (connections keep working).
	st.DeleteFolder(nil, "生产")
	profiles = st.Profiles.Peek()
	for _, p := range profiles {
		want := ""
		if p.ID == "p1" {
			// p1 was in 生产/核心, so it follows the promoted child folder 核心.
			want = "核心"
		}
		if p.Folder != want {
			t.Errorf("profile %s folder = %q, want %q", p.ID, p.Folder, want)
		}
	}
	folders = st.FolderList()
	if len(folders) != 1 || folders[0] != "核心" {
		t.Fatalf("folders after deleting top-level = %v, want [核心]", folders)
	}
}

// TestNestedFolderCapAndImportSetLimits verifies the 2000-folder cap counts
// implicit ancestors and the import/backup validation helper enforces both
// depth and count.
func TestNestedFolderCapAndImportSetLimits(t *testing.T) {
	st := newStateWithStore(t)
	prefs := st.Prefs.Peek()
	prefs.ConnectionFolders = make([]string, 0, MaxFolders)
	for i := 0; i < MaxFolders-1; i++ {
		prefs.ConnectionFolders = append(prefs.ConnectionFolders, fmt.Sprintf("目录 %04d", i))
	}
	st.Prefs.Set(prefs)
	if got := len(st.FolderList()); got != MaxFolders-1 {
		t.Fatalf("seeded folders = %d, want %d", got, MaxFolders-1)
	}
	// "a/b/c" needs three slots but only one is left: refused atomically.
	if err := st.CreateFolder(nil, "a/b/c"); !errors.Is(err, ErrTooManyFolders) {
		t.Fatalf("CreateFolder with insufficient slots err = %v, want ErrTooManyFolders", err)
	}
	if got := len(st.FolderList()); got != MaxFolders-1 {
		t.Fatalf("failed nested create partially wrote folders: %d, want %d", got, MaxFolders-1)
	}
	// A single top-level folder still fits.
	if err := st.CreateFolder(nil, "最后一个"); err != nil {
		t.Fatalf("create last folder: %v", err)
	}
	if got := len(st.FolderList()); got != MaxFolders {
		t.Fatalf("folders = %d, want %d", got, MaxFolders)
	}

	// Import/restore validation: depth > 3 rejected; > 2000 expanded paths
	// rejected even when a single nested path expands to several ancestors.
	if _, err := NormalizeFolderSet([]string{"a/b/c/d"}); !errors.Is(err, ErrFolderDepth) {
		t.Errorf("NormalizeFolderSet depth err = %v, want ErrFolderDepth", err)
	}
	many := make([]string, 0, MaxFolders+1)
	for i := 0; i <= MaxFolders; i++ {
		many = append(many, fmt.Sprintf("导入目录 %04d", i))
	}
	if _, err := NormalizeFolderSet(many); !errors.Is(err, ErrTooManyFolders) {
		t.Errorf("NormalizeFolderSet cap err = %v, want ErrTooManyFolders", err)
	}
	clean, err := NormalizeFolderSet([]string{"b/c", "b", "c/d"})
	if err != nil {
		t.Fatalf("NormalizeFolderSet valid nested: %v", err)
	}
	want := []string{"b", "b/c", "c", "c/d"}
	if len(clean) != len(want) {
		t.Fatalf("NormalizeFolderSet = %v, want %v", clean, want)
	}
	for i := range want {
		if clean[i] != want[i] {
			t.Fatalf("NormalizeFolderSet = %v, want %v", clean, want)
		}
	}
	if got := SanitizeFolderSet([]string{"x/y/z/too/deep", "x"}); len(got) != 3 {
		t.Fatalf("SanitizeFolderSet = %v, want 3 truncated levels", got)
	}
}
