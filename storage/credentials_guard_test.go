// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package storage

import (
	"os"
	"path/filepath"
	"testing"

	"mygo-kafkatool/kafka"
)

// TestCorruptCredentialsNeverWipedByWrites guards against a read-modify-write
// overwriting every stored secret with an empty document when credentials.json
// is unreadable or corrupt.
func TestCorruptCredentialsNeverWipedByWrites(t *testing.T) {
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	p := testProfile()
	if err := st.SaveProfiles([]kafka.ClusterProfile{p}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveUpdateToken("ghp_secret"); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveBackupKey("backup-pass"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetAppLockPassword("lock-pass"); err != nil {
		t.Fatal(err)
	}
	credPath := filepath.Join(dir, credentialsName)
	corrupt := []byte(`{"version":1,"passwords":{"conn-1":"s3cret"`)
	if err := os.WriteFile(credPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}
	expectError := func(name string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s succeeded over corrupt credentials.json; other secrets would be wiped", name)
		}
		raw, rerr := os.ReadFile(credPath)
		if rerr != nil {
			t.Fatalf("read credentials after %s: %v", name, rerr)
		}
		if string(raw) != string(corrupt) {
			t.Fatalf("%s rewrote corrupt credentials.json instead of preserving it", name)
		}
	}
	expectError("SaveProfiles", st.SaveProfiles([]kafka.ClusterProfile{p}))
	expectError("SaveUpdateToken", st.SaveUpdateToken("new-token"))
	expectError("SaveBackupKey", st.SaveBackupKey("new-backup"))
	expectError("SetAppLockPassword", st.SetAppLockPassword("new-lock"))
	expectError("ClearAppLockPassword", st.ClearAppLockPassword())
}
