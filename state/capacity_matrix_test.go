// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

// TestCapacityBoundaryMatrix walks the exact 0/1/200/2000/2001 boundaries for
// connections and folders. The 2000/2001 connection and 200/201 folder caps
// themselves are asserted in boundary_test.go; this matrix pins the small
// ends (empty / single / mid) so a refactor cannot off-by-one the limits.
func TestCapacityBoundaryMatrix(t *testing.T) {
	t.Run("connections", func(t *testing.T) {
		for _, n := range []int{0, 1, 200} {
			st := newStateWithStore(t)
			if n > 0 {
				profiles := make([]kafka.ClusterProfile, n)
				for i := range profiles {
					profiles[i] = bulkProfile(i)
				}
				st.Profiles.Set(profiles)
			}
			if got := len(st.Profiles.Peek()); got != n {
				t.Fatalf("seed %d profiles: got %d", n, got)
			}
			if !st.UpsertProfile(nil, bulkProfile(n)) {
				t.Fatalf("adding connection #%d under the cap was refused", n+1)
			}
			if got := len(st.Profiles.Peek()); got != n+1 {
				t.Fatalf("after add at %d: profiles = %d, want %d", n, got, n+1)
			}
		}
	})

	t.Run("folders", func(t *testing.T) {
		st := newStateWithStore(t)
		if got := len(st.FolderList()); got != 0 {
			t.Fatalf("fresh folder list = %d, want 0", got)
		}
		if err := st.CreateFolder(nil, "第一个文件夹"); err != nil {
			t.Fatalf("create first folder: %v", err)
		}
		if got := len(st.FolderList()); got != 1 {
			t.Fatalf("after one folder = %d, want 1", got)
		}
		// Fill to the cap and confirm the one-past case is refused.
		for len(st.FolderList()) < MaxFolders {
			name := fmt.Sprintf("边界文件夹 %03d", len(st.FolderList()))
			if err := st.CreateFolder(nil, name); err != nil {
				t.Fatalf("create folder at %d: %v", len(st.FolderList()), err)
			}
		}
		if got := len(st.FolderList()); got != MaxFolders {
			t.Fatalf("folder list = %d, want cap %d", got, MaxFolders)
		}
		if err := st.CreateFolder(nil, "超出上限"); err != ErrTooManyFolders {
			t.Fatalf("create beyond cap error = %v, want ErrTooManyFolders", err)
		}
		if got := len(st.FolderList()); got != MaxFolders {
			t.Fatalf("folder list after refusal = %d, want %d", got, MaxFolders)
		}
	})
}

// TestRestoreBackupZeroAndOneConnection confirms the restore path accepts an
// empty workspace document and a single-connection document, replacing the
// current set cleanly at both ends of the range.
func TestRestoreBackupZeroAndOneConnection(t *testing.T) {
	writeBackup := func(t *testing.T, profiles []kafka.ClusterProfile) []byte {
		t.Helper()
		doc, err := json.Marshal(storage.BackupFile{
			Format:    storage.BackupFormat,
			Version:   storage.BackupVersion,
			CreatedAt: time.Now().UTC().Format(time.RFC3339),
			Data: &storage.BackupData{
				Profiles:    profiles,
				Preferences: storage.Preferences{LastTopic: map[string]string{}},
			},
		})
		if err != nil {
			t.Fatalf("marshal backup: %v", err)
		}
		return doc
	}

	st := newStateWithStore(t)
	if !st.UpsertProfile(nil, bulkProfile(0)) {
		t.Fatal("seed profile")
	}

	if _, err := st.RestoreBackup(nil, writeBackup(t, nil), ""); err != nil {
		t.Fatalf("restore empty document: %v", err)
	}
	if got := len(st.Profiles.Peek()); got != 0 {
		t.Fatalf("after empty restore: profiles = %d, want 0", got)
	}

	one := bulkProfile(1)
	one.Name = "唯一连接"
	if _, err := st.RestoreBackup(nil, writeBackup(t, []kafka.ClusterProfile{one}), ""); err != nil {
		t.Fatalf("restore single document: %v", err)
	}
	if got := st.Profiles.Peek(); len(got) != 1 || got[0].Name != "唯一连接" {
		t.Fatalf("after single restore: %+v", got)
	}
}

// TestRestoreRejectsCorruptedBackupPreservesState feeds truncated / garbage
// documents into restore and verifies every one fails without touching the
// existing workspace (no partial replacement, no disconnect side effects).
func TestRestoreRejectsCorruptedBackupPreservesState(t *testing.T) {
	st := newStateWithStore(t)
	keep := bulkProfile(0)
	keep.Name = "保留连接"
	if !st.UpsertProfile(nil, keep) {
		t.Fatal("seed profile")
	}

	cases := []struct {
		name string
		raw  string
	}{
		{"empty", ""},
		{"garbage", "{not json"},
		{"truncated", `{"format":"kafkaduo-backup","version":1,"data":`},
		{"wrong type", `{"format":"kafkaduo-backup","version":1,"data":"oops"}`},
		{"null data", `{"format":"kafkaduo-backup","version":1,"data":null}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := st.RestoreBackup(nil, []byte(tc.raw), ""); err == nil {
				t.Fatalf("restore accepted corrupted document %q", tc.raw)
			}
			got := st.Profiles.Peek()
			if len(got) != 1 || got[0].Name != "保留连接" {
				t.Fatalf("workspace damaged by rejected restore: %+v", got)
			}
			if len(st.Tabs.Peek()) != 0 {
				t.Errorf("tabs changed by rejected restore: %d", len(st.Tabs.Peek()))
			}
		})
	}
}
