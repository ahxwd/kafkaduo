// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadFileLimitedRejectsOversizedSelection(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "big.json")
	if err := os.WriteFile(path, []byte(strings.Repeat("x", 64)), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := readFileLimited(path, 64); err != nil || len(got) != 64 {
		t.Fatalf("exact-limit read = %d bytes err=%v, want 64", len(got), err)
	}
	if _, err := readFileLimited(path, 63); err == nil {
		t.Fatal("readFileLimited accepted a file above the limit")
	}
}

func TestReadFileTailReturnsNewestBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "debug.log")
	if err := os.WriteFile(path, []byte("oldest\nnewest\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := readFileTail(path, 7)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "newest\n" {
		t.Fatalf("tail = %q, want %q", got, "newest\n")
	}
}

func TestWritePrivateFileTightensExistingPermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "backup.json")
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writePrivateFile(path, []byte("new-secret")); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("mode = %o, want 600", got)
	}
	raw, err := os.ReadFile(path)
	if err != nil || string(raw) != "new-secret" {
		t.Fatalf("content = %q err=%v", raw, err)
	}
}
