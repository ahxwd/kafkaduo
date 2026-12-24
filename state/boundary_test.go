// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

// Boundary tests: the app must survive hostile or accidental bulk input —
// a million-connection import, thousands of folders, megabyte field values —
// by refusing past the hard caps instead of freezing or exhausting memory.

func bulkProfile(i int) kafka.ClusterProfile {
	p := kafka.NewProfile()
	p.Name = fmt.Sprintf("集群 %04d", i)
	p.BootstrapServers = fmt.Sprintf("10.0.%d.%d:9092", i/256%256, i%256)
	return p
}

// TestUpsertProfileConnectionCap verifies the connection cap: filling the
// list to the maximum leaves no room for a new or duplicated connection, and
// the refusal keeps the stored set unchanged.
func TestUpsertProfileConnectionCap(t *testing.T) {
	st := newStateWithStore(t)

	profiles := make([]kafka.ClusterProfile, MaxConnections)
	for i := range profiles {
		profiles[i] = bulkProfile(i)
	}
	st.Profiles.Set(profiles)

	added := bulkProfile(MaxConnections)
	if st.UpsertProfile(nil, added) {
		t.Fatal("UpsertProfile accepted a connection beyond the cap")
	}
	if got := len(st.Profiles.Peek()); got != MaxConnections {
		t.Fatalf("profiles after refused add = %d, want %d", got, MaxConnections)
	}

	// Duplicating is another way past the cap and must be refused too.
	first, _ := st.Profile(st.Profiles.Peek()[0].ID)
	st.DuplicateProfile(nil, first.ID)
	if got := len(st.Profiles.Peek()); got != MaxConnections {
		t.Fatalf("profiles after refused duplicate = %d, want %d", got, MaxConnections)
	}

	// Editing an existing connection still works at the cap.
	first.Name = "改名仍可用"
	if !st.UpsertProfile(nil, first) {
		t.Fatal("editing within the cap must succeed")
	}
}

// TestCreateFolderCap verifies the folder cap and that existing folders keep
// working once it is reached.
func TestCreateFolderCap(t *testing.T) {
	st := newStateWithStore(t)

	for i := 0; i < MaxFolders; i++ {
		if err := st.CreateFolder(nil, fmt.Sprintf("文件夹 %03d", i)); err != nil {
			t.Fatalf("create folder %d: %v", i, err)
		}
	}
	if err := st.CreateFolder(nil, "超出的文件夹"); err == nil {
		t.Fatal("CreateFolder accepted a folder beyond the cap")
	}
	if got := len(st.FolderList()); got != MaxFolders {
		t.Fatalf("folders after refused create = %d, want %d", got, MaxFolders)
	}
	// Deleting one frees a slot again.
	st.DeleteFolder(nil, "文件夹 000")
	if err := st.CreateFolder(nil, "腾出位置后可以建"); err != nil {
		t.Fatalf("create after delete: %v", err)
	}
}

// TestRestoreBackupRejectsOversizedRaw verifies restore refuses a document
// beyond the size cap before doing any parsing work.
func TestRestoreBackupRejectsOversizedRaw(t *testing.T) {
	st := newStateWithStore(t)
	huge := make([]byte, MaxBackupBytes+1)
	raw := string(huge)
	start := time.Now()
	if _, err := st.RestoreBackup(nil, []byte(raw), ""); err == nil {
		t.Fatal("restore accepted an oversized document")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("rejecting an oversized raw took %v, want <1s", elapsed)
	}
	if len(st.Profiles.Peek()) != 0 {
		t.Error("oversized restore must not touch existing profiles")
	}
}

// TestRestoreBackupRejectsTooManyConnections verifies restore refuses a
// backup carrying more connections than the cap, without dropping the
// existing workspace.
func TestRestoreBackupRejectsTooManyConnections(t *testing.T) {
	st := newStateWithStore(t)
	keeper := bulkProfile(0)
	keeper.Name = "保留连接"
	if !st.UpsertProfile(nil, keeper) {
		t.Fatal("seed profile")
	}

	profiles := make([]kafka.ClusterProfile, MaxConnections+1)
	for i := range profiles {
		profiles[i] = bulkProfile(i)
	}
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
	if _, err := st.RestoreBackup(nil, doc, ""); err == nil {
		t.Fatal("restore accepted a backup beyond the connection cap")
	}
	if got := len(st.Profiles.Peek()); got != 1 || st.Profiles.Peek()[0].Name != "保留连接" {
		t.Fatalf("existing workspace damaged by refused restore: %d profiles", got)
	}
}

// TestNormalizeClampsHostileProfile verifies field clamps: a profile with
// megabyte-sized strings and thousands of extra properties comes out bounded
// on every field, so storage, memory and rendering all stay sane.
func TestNormalizeClampsHostileProfile(t *testing.T) {
	p := kafka.NewProfile()
	p.Name = strings.Repeat("名", 1_000_000)
	p.Folder = strings.Repeat("目", 1_000_000)
	p.BootstrapServers = strings.Repeat("a:9092,", 500_000)
	p.SASLUsername = strings.Repeat("u", 1_000_000)
	p.ExtraProperties = make([]kafka.ExtraPropItem, 0, 100_000)
	// Reuse one large value instead of allocating 100k × 100KB (10 GB) just
	// to verify Normalize truncates the list and each value.
	hugeValue := strings.Repeat("v", 100_000)
	for i := 0; i < 100_000; i++ {
		p.ExtraProperties = append(p.ExtraProperties, kafka.ExtraPropItem{
			Key:     fmt.Sprintf("key%d", i),
			Value:   hugeValue,
			Enabled: true,
		})
	}

	p.Normalize()

	if len([]rune(p.Name)) != kafka.MaxProfileNameRunes {
		t.Errorf("name runes = %d, want %d", len([]rune(p.Name)), kafka.MaxProfileNameRunes)
	}
	if len([]rune(p.Folder)) != kafka.MaxProfileLabelRunes {
		t.Errorf("folder runes = %d, want %d", len([]rune(p.Folder)), kafka.MaxProfileLabelRunes)
	}
	if len(p.BootstrapServers) != kafka.MaxBootstrapChars {
		t.Errorf("bootstrap chars = %d, want %d", len(p.BootstrapServers), kafka.MaxBootstrapChars)
	}
	if len(p.SASLUsername) != kafka.MaxCredentialChars {
		t.Errorf("sasl username chars = %d, want %d", len(p.SASLUsername), kafka.MaxCredentialChars)
	}
	if len(p.ExtraProperties) != kafka.MaxExtraProperties {
		t.Errorf("extra properties = %d, want %d", len(p.ExtraProperties), kafka.MaxExtraProperties)
	}
	if len(p.ExtraProperties[0].Value) != kafka.MaxExtraPropValueChars {
		t.Errorf("extra prop value chars = %d, want %d", len(p.ExtraProperties[0].Value), kafka.MaxExtraPropValueChars)
	}
	// The clamped UTF-8 tail must stay valid UTF-8 (no split runes).
	if !utf8.ValidString(p.BootstrapServers) || !utf8.ValidString(p.Name) {
		t.Error("clamped strings are not valid UTF-8")
	}
}
