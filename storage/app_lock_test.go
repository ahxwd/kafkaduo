// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package storage

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAppLockPasswordHashAndVerify(t *testing.T) {
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}

	// Nothing configured: verification reports false without an error.
	ok, err := st.VerifyAppLockPassword("anything")
	if err != nil || ok {
		t.Fatalf("unconfigured verify = (%v, %v), want (false, nil)", ok, err)
	}

	if err := st.SetAppLockPassword("s3cret-pass"); err != nil {
		t.Fatal(err)
	}
	// The hash is stored in credentials.json (0600) and never in plain text.
	credPath := filepath.Join(dir, credentialsName)
	info, err := os.Stat(credPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("credentials.json mode = %o, want 600", info.Mode().Perm())
	}
	raw, err := os.ReadFile(credPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "s3cret-pass") {
		t.Fatalf("credentials.json leaked the app lock password: %s", raw)
	}
	if !strings.Contains(string(raw), `"app_lock_salt"`) || !strings.Contains(string(raw), `"app_lock_hash"`) {
		t.Fatalf("credentials.json missing app lock fields: %s", raw)
	}

	// The salt must be random: setting the same password again changes it.
	first := string(raw)
	if err := st.SetAppLockPassword("s3cret-pass"); err != nil {
		t.Fatal(err)
	}
	second, _ := os.ReadFile(credPath)
	if string(second) == first {
		t.Error("setting the same password again should generate a new salt")
	}

	ok, err = st.VerifyAppLockPassword("s3cret-pass")
	if err != nil || !ok {
		t.Fatalf("correct password verify = (%v, %v), want (true, nil)", ok, err)
	}
	ok, err = st.VerifyAppLockPassword("wrong-pass")
	if err != nil || ok {
		t.Fatalf("wrong password verify = (%v, %v), want (false, nil)", ok, err)
	}
	ok, err = st.VerifyAppLockPassword("")
	if err != nil || ok {
		t.Fatalf("empty password verify = (%v, %v), want (false, nil)", ok, err)
	}

	// A fresh Store reads the same credentials file.
	st2, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := st2.VerifyAppLockPassword("s3cret-pass"); err != nil || !ok {
		t.Fatalf("reloaded verify = (%v, %v), want (true, nil)", ok, err)
	}

	// Changing the password invalidates the previous one.
	if err := st.SetAppLockPassword("newer-pass"); err != nil {
		t.Fatal(err)
	}
	if ok, _ := st.VerifyAppLockPassword("s3cret-pass"); ok {
		t.Error("old password still verifies after change")
	}
	if ok, err := st.VerifyAppLockPassword("newer-pass"); err != nil || !ok {
		t.Fatalf("new password verify = (%v, %v), want (true, nil)", ok, err)
	}

	// Clearing removes the lock while keeping other credentials.
	if err := st.ClearAppLockPassword(); err != nil {
		t.Fatal(err)
	}
	if ok, err := st.VerifyAppLockPassword("newer-pass"); err != nil || ok {
		t.Fatalf("cleared verify = (%v, %v), want (false, nil)", ok, err)
	}
	after, _ := os.ReadFile(credPath)
	if strings.Contains(string(after), `"app_lock_hash"`) {
		t.Errorf("cleared credentials still contain app_lock_hash: %s", after)
	}
}

func TestAppLockEmptyPasswordClears(t *testing.T) {
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SetAppLockPassword("first-pass"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetAppLockPassword(""); err != nil {
		t.Fatal(err)
	}
	if ok, err := st.VerifyAppLockPassword("first-pass"); err != nil || ok {
		t.Fatalf("empty SetAppLockPassword should clear, got (%v, %v)", ok, err)
	}
}

func TestAppLockCorruptedCredentials(t *testing.T) {
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	credPath := filepath.Join(dir, credentialsName)

	// Invalid salt hex reports a descriptive error.
	raw := []byte(`{"version":1,"app_lock_salt":"zz-not-hex","app_lock_hash":"` + strings.Repeat("ab", 32) + `"}`)
	if err := os.WriteFile(credPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := st.VerifyAppLockPassword("whatever"); err == nil || !strings.Contains(err.Error(), "应用锁盐值已损坏") {
		t.Fatalf("invalid salt error = %v", err)
	}

	// Invalid hash hex reports a descriptive error.
	raw = []byte(`{"version":1,"app_lock_salt":"00112233445566778899aabbccddeeff","app_lock_hash":"zz"}`)
	if err := os.WriteFile(credPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := st.VerifyAppLockPassword("whatever"); err == nil || !strings.Contains(err.Error(), "应用锁密码哈希已损坏") {
		t.Fatalf("invalid hash error = %v", err)
	}

	// A corrupt credentials.json is reported rather than treated as empty.
	if err := os.WriteFile(credPath, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := st.VerifyAppLockPassword("whatever"); err == nil || !strings.Contains(err.Error(), credentialsName) {
		t.Fatalf("corrupt credentials error = %v", err)
	}

	// A hash of the wrong length simply fails verification.
	raw = []byte(`{"version":1,"app_lock_salt":"00112233445566778899aabbccddeeff","app_lock_hash":"00112233"}`)
	if err := os.WriteFile(credPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if ok, err := st.VerifyAppLockPassword("whatever"); err != nil || ok {
		t.Fatalf("short hash verify = (%v, %v), want (false, nil)", ok, err)
	}
}
