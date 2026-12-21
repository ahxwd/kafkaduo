// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package storage

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mygo-kafkatool/kafka"
)

func backupTestData() BackupData {
	p := testProfile()
	p.KSQLDBURL = "http://localhost:8088"
	p.KSQLDBUsername = "ksql-user"
	p.KSQLDBPassword = "ksql-s3cret"
	p.ExtraProperties = append(p.ExtraProperties, kafka.ExtraPropItem{
		Key: "sasl.jaas.config", Enabled: true,
		Value: `org.apache.kafka.common.security.plain.PlainLoginModule required username="alice" password="jaas-s3cret";`,
	})
	return BackupData{
		Profiles:    []kafka.ClusterProfile{p},
		Preferences: Preferences{Theme: "dark", SidebarWidth: 300, BackupIntervalHours: 12, BackupKeep: 5, LastTopic: map[string]string{"conn-1": "orders"}},
		UpdateToken: "ghp_backup_token",
	}
}

func TestPlaintextBackupRoundTrip(t *testing.T) {
	now := time.Date(2026, 12, 17, 3, 0, 0, 0, time.UTC)
	raw, err := CreateBackup(backupTestData(), "", "0.1.4", now)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if !strings.Contains(text, "s3cret") || !strings.Contains(text, "ghp_backup_token") {
		t.Fatalf("plaintext backup should contain secrets: %s", text)
	}
	meta, err := BackupMetadata(raw)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Format != BackupFormat || meta.Encrypted || meta.CreatedAt != now.Format(time.RFC3339) || meta.AppVersion != "0.1.4" {
		t.Errorf("metadata = %+v", meta)
	}
	bf, data, err := ParseBackup(raw, "")
	if err != nil {
		t.Fatal(err)
	}
	if bf.Encrypted || len(data.Profiles) != 1 {
		t.Fatalf("parsed = %+v data=%+v", bf, data)
	}
	got := data.Profiles[0]
	if got.SASLPassword != "s3cret" || got.KSQLDBPassword != "ksql-s3cret" || got.KSQLDBURL != "http://localhost:8088" {
		t.Errorf("profile = %+v", got)
	}
	if data.Preferences.Theme != "dark" || data.Preferences.BackupIntervalHours != 12 || data.Preferences.BackupKeep != 5 {
		t.Errorf("prefs = %+v", data.Preferences)
	}
	if data.UpdateToken != "ghp_backup_token" {
		t.Errorf("token = %q", data.UpdateToken)
	}
}

func TestPostQuantumEncryptedBackupRoundTrip(t *testing.T) {
	const pass = "correct horse battery staple"
	raw, err := CreateBackup(backupTestData(), pass, "0.1.4", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, secret := range []string{"s3cret", "ksql-s3cret", "jaas-s3cret", "ghp_backup_token", "alice"} {
		if strings.Contains(text, secret) {
			t.Fatalf("encrypted backup leaked %q: %s", secret, text)
		}
	}
	var shape BackupFile
	if err := json.Unmarshal(raw, &shape); err != nil {
		t.Fatal(err)
	}
	if !shape.Encrypted || shape.Data != nil || shape.Payload == "" || shape.Encryption == nil {
		t.Fatalf("encrypted shape = %+v", shape)
	}
	if shape.Encryption.Algorithm != BackupEncryptionAlgorithm || shape.Encryption.KDF != BackupKDF {
		t.Errorf("encryption = %+v", shape.Encryption)
	}
	if shape.Encryption.Salt == "" || shape.Encryption.KEMCiphertext == "" || shape.Encryption.Nonce == "" {
		t.Errorf("encryption envelope incomplete: %+v", shape.Encryption)
	}
	meta, err := BackupMetadata(raw)
	if err != nil || !meta.Encrypted {
		t.Fatalf("metadata = %+v err=%v", meta, err)
	}
	bf, data, err := ParseBackup(raw, pass)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	if !bf.Encrypted || len(data.Profiles) != 1 || data.Profiles[0].SASLPassword != "s3cret" ||
		data.Profiles[0].KSQLDBPassword != "ksql-s3cret" || data.UpdateToken != "ghp_backup_token" {
		t.Errorf("decrypted = %+v data=%+v", bf, data)
	}
	if !strings.Contains(data.Profiles[0].ExtraProperties[1].Value, "jaas-s3cret") {
		t.Errorf("jaas not restored: %+v", data.Profiles[0].ExtraProperties)
	}

	// Wrong key and missing key are rejected with clear messages.
	if _, _, err := ParseBackup(raw, "wrong key"); err == nil || !strings.Contains(err.Error(), "密钥错误") {
		t.Errorf("wrong key error = %v", err)
	}
	if _, _, err := ParseBackup(raw, ""); err == nil || !strings.Contains(err.Error(), "后量子加密") {
		t.Errorf("empty key error = %v", err)
	}
	// Tampered payload fails authentication.
	bad := append([]byte(nil), raw...)
	idx := strings.Index(string(bad), `"payload": "`)
	if idx < 0 {
		t.Fatal("payload field missing")
	}
	pos := idx + len(`"payload": "`) + 4
	if bad[pos] == 'A' {
		bad[pos] = 'B'
	} else {
		bad[pos] = 'A'
	}
	if _, _, err := ParseBackup(bad, pass); err == nil {
		t.Error("tampered backup should fail authentication")
	}
	// Each backup uses a fresh salt and nonce.
	raw2, err := CreateBackup(backupTestData(), pass, "0.1.4", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	var shape2 BackupFile
	_ = json.Unmarshal(raw2, &shape2)
	if shape2.Encryption.Salt == shape.Encryption.Salt || shape2.Encryption.Nonce == shape.Encryption.Nonce {
		t.Error("salt/nonce reused between backups")
	}
}

func TestSaveBackupListAndPrune(t *testing.T) {
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	var paths []string
	for i := 0; i < 9; i++ {
		raw, err := CreateBackup(backupTestData(), "", "", base.Add(time.Duration(i)*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		p, err := st.SaveBackup(raw, DefaultBackupKeep, base.Add(time.Duration(i)*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		paths = append(paths, p)
		info, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Errorf("backup mode = %o, want 600", info.Mode().Perm())
		}
	}
	files, err := st.ListBackups()
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != DefaultBackupKeep {
		t.Fatalf("kept %d backups, want %d", len(files), DefaultBackupKeep)
	}
	if _, err := os.Stat(paths[0]); !os.IsNotExist(err) {
		t.Errorf("oldest backup %s should have been pruned", paths[0])
	}
	if _, err := os.Stat(paths[8]); err != nil {
		t.Errorf("newest backup missing: %v", err)
	}
	if files[0].Name != filepath.Base(paths[8]) {
		t.Errorf("newest listed first = %q, want %q", files[0].Name, filepath.Base(paths[8]))
	}
	latest, ok := st.LatestBackup()
	if !ok || latest.Name != filepath.Base(paths[8]) {
		t.Errorf("latest = %+v ok=%v", latest, ok)
	}
	// Same-second backups get unique names instead of overwriting.
	raw, _ := CreateBackup(backupTestData(), "", "", base)
	p1, err := st.SaveBackup(raw, 100, base.Add(20*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	p2, err := st.SaveBackup(raw, 100, base.Add(20*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if p1 == p2 {
		t.Errorf("same-second backups collided: %s", p1)
	}
}

func TestBackupKeyAndKSQLPasswordIsolation(t *testing.T) {
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	p := testProfile()
	p.KSQLDBPassword = "ksql-s3cret"
	if err := st.SaveProfiles([]kafka.ClusterProfile{p}); err != nil {
		t.Fatal(err)
	}
	connRaw, _ := os.ReadFile(filepath.Join(dir, connectionsName))
	if strings.Contains(string(connRaw), "ksql-s3cret") {
		t.Fatalf("connections.json leaked ksql password: %s", connRaw)
	}
	credRaw, _ := os.ReadFile(filepath.Join(dir, credentialsName))
	if !strings.Contains(string(credRaw), "ksqldb_passwords") || !strings.Contains(string(credRaw), "ksql-s3cret") {
		t.Errorf("credentials.json missing ksql password: %s", credRaw)
	}
	data, err := st.Load()
	if err != nil {
		t.Fatal(err)
	}
	if data.Profiles[0].KSQLDBPassword != "ksql-s3cret" {
		t.Errorf("loaded ksql password = %q", data.Profiles[0].KSQLDBPassword)
	}
	// Backup key persists in credentials and survives other credential writes.
	if err := st.SaveBackupKey("  pq-secret-key  "); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveUpdateToken("tok"); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveProfiles([]kafka.ClusterProfile{p}); err != nil {
		t.Fatal(err)
	}
	credRaw, _ = os.ReadFile(filepath.Join(dir, credentialsName))
	if !strings.Contains(string(credRaw), "pq-secret-key") || !strings.Contains(string(credRaw), "ksql-s3cret") {
		t.Errorf("credentials lost backup key or ksql password: %s", credRaw)
	}
	prefsRaw, _ := os.ReadFile(filepath.Join(dir, prefsName))
	if strings.Contains(string(prefsRaw), "pq-secret-key") {
		t.Errorf("preferences.json leaked backup key: %s", prefsRaw)
	}
	data, err = st.Load()
	if err != nil {
		t.Fatal(err)
	}
	if data.BackupKey != "pq-secret-key" {
		t.Errorf("loaded backup key = %q", data.BackupKey)
	}
	// Redacted export hides ksql passwords too.
	redacted, err := Export([]kafka.ClusterProfile{p}, true)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(redacted), "ksql-s3cret") || strings.Contains(string(redacted), "s3cret") {
		t.Errorf("redacted export leaked secret: %s", redacted)
	}
}

func TestBackupClampsLegacyFetchLimit(t *testing.T) {
	if MaxFetchLimit != 100000 {
		t.Fatalf("MaxFetchLimit = %d, want 100000", MaxFetchLimit)
	}
	// CreateBackup clamps an oversized legacy preference instead of writing
	// it back out.
	data := backupTestData()
	data.Preferences.DefaultFetchLimit = 10000000
	raw, err := CreateBackup(data, "", "0.1.3", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	_, parsed, err := ParseBackup(raw, "")
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Preferences.DefaultFetchLimit != MaxFetchLimit {
		t.Errorf("CreateBackup limit = %d, want %d", parsed.Preferences.DefaultFetchLimit, MaxFetchLimit)
	}

	// A legacy plaintext backup file that still carries 10,000,000 is clamped
	// by ParseBackup without error.
	legacy := BackupFile{
		Format:    BackupFormat,
		Version:   BackupVersion,
		CreatedAt: time.Now().Format(time.RFC3339),
		Data: &BackupData{
			Profiles: []kafka.ClusterProfile{testProfile()},
			Preferences: Preferences{
				DefaultFetchLimit: 10000000,
				LastTopic:         map[string]string{},
			},
		},
	}
	legacyRaw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(legacyRaw), "10000000") {
		t.Fatalf("fixture should contain the legacy limit: %s", legacyRaw)
	}
	_, restored, err := ParseBackup(legacyRaw, "")
	if err != nil {
		t.Fatalf("ParseBackup legacy limit: %v", err)
	}
	if restored.Preferences.DefaultFetchLimit != MaxFetchLimit {
		t.Errorf("ParseBackup limit = %d, want %d", restored.Preferences.DefaultFetchLimit, MaxFetchLimit)
	}
	if got := restored.Preferences.EffectiveFetchLimit(); got != MaxFetchLimit {
		t.Errorf("EffectiveFetchLimit = %d, want %d", got, MaxFetchLimit)
	}
	// An encrypted legacy backup is clamped after decryption as well.
	encRaw, err := CreateBackup(BackupData{
		Profiles:    []kafka.ClusterProfile{testProfile()},
		Preferences: Preferences{DefaultFetchLimit: 10000000, LastTopic: map[string]string{}},
	}, "legacy-pass", "0.1.2", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	_, encRestored, err := ParseBackup(encRaw, "legacy-pass")
	if err != nil {
		t.Fatalf("ParseBackup encrypted legacy limit: %v", err)
	}
	if encRestored.Preferences.DefaultFetchLimit != MaxFetchLimit {
		t.Errorf("encrypted ParseBackup limit = %d, want %d", encRestored.Preferences.DefaultFetchLimit, MaxFetchLimit)
	}
}

func TestParseLegacyExportAsBackup(t *testing.T) {
	p := testProfile()
	legacy, err := Export([]kafka.ClusterProfile{p}, false)
	if err != nil {
		t.Fatal(err)
	}
	bf, data, err := ParseBackup(legacy, "")
	if err != nil {
		t.Fatalf("legacy export should parse: %v", err)
	}
	if bf.Format != "kafkaduo-export" || len(data.Profiles) != 1 || data.Profiles[0].SASLPassword != "s3cret" {
		t.Errorf("legacy parsed = %+v data=%+v", bf, data)
	}
	if _, _, err := ParseBackup([]byte(`{"format":"other"}`), ""); err == nil {
		t.Error("unknown format should fail")
	}
	if _, _, err := ParseBackup([]byte("   "), ""); err == nil {
		t.Error("empty backup should fail")
	}
}

func TestEncryptedBackupRejectsTamperedKDFIterations(t *testing.T) {
	const pass = "correct horse battery staple"
	raw, err := CreateBackup(backupTestData(), pass, "0.1.4", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	for _, iterations := range []int{0, -1, maxBackupKDFIterations + 1, 1 << 30} {
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		enc, ok := doc["encryption"].(map[string]any)
		if !ok {
			t.Fatalf("encryption block missing: %v", doc)
		}
		enc["iterations"] = iterations
		tampered, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := ParseBackup(tampered, pass); err == nil || !strings.Contains(err.Error(), "iterations") {
			t.Errorf("iterations=%d: ParseBackup error = %v, want invalid iterations error", iterations, err)
		}
	}
}
