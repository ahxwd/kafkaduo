// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

func backupProfile() kafka.ClusterProfile {
	p := kafka.NewProfile()
	p.ID = "conn-backup"
	p.Name = "备份集群"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-backup"
	p.SASLPassword = "sasl-s3cret"
	p.KSQLDBURL = "http://localhost:8088"
	p.KSQLDBUsername = "ksql-user"
	p.KSQLDBPassword = "ksql-s3cret"
	return p
}

func TestBackupKeyPersistsAndBackupNow(t *testing.T) {
	st := newStateWithStore(t)
	p := backupProfile()
	st.Profiles.Set([]kafka.ClusterProfile{p})
	st.SaveProfiles(nil)
	st.UpdateToken.Set("ghp_state_token")
	st.Prefs.Set(storage.Preferences{Theme: "dark", BackupIntervalHours: 12, BackupKeep: 2, LastTopic: map[string]string{}})

	// No key → plaintext backup.
	path, err := st.BackupNow(nil)
	if err != nil {
		t.Fatalf("BackupNow plaintext: %v", err)
	}
	if filepath.Dir(path) != st.Store.BackupsDir() {
		t.Errorf("backup path %q not under %q", path, st.Store.BackupsDir())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "sasl-s3cret") || !strings.Contains(string(raw), "ghp_state_token") {
		t.Fatalf("plaintext backup missing secrets: %s", raw)
	}
	meta, err := storage.BackupMetadata(raw)
	if err != nil || meta.Encrypted || meta.Format != storage.BackupFormat {
		t.Fatalf("metadata = %+v err=%v", meta, err)
	}

	// Configuring a key persists it to credentials.json and encrypts new backups.
	st.SetBackupKey(nil, "  post-quantum-pass  ")
	if got := st.BackupKey.Peek(); got != "post-quantum-pass" {
		t.Errorf("BackupKey = %q", got)
	}
	data, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if data.BackupKey != "post-quantum-pass" {
		t.Errorf("persisted BackupKey = %q", data.BackupKey)
	}
	// A reloaded state picks the key back up.
	reloaded := New(st.Store)
	if reloaded.BackupKey.Peek() != "post-quantum-pass" {
		t.Errorf("reloaded BackupKey = %q", reloaded.BackupKey.Peek())
	}

	path2, err := st.BackupNow(nil)
	if err != nil {
		t.Fatalf("BackupNow encrypted: %v", err)
	}
	raw2, err := os.ReadFile(path2)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"sasl-s3cret", "ksql-s3cret", "ghp_state_token", "post-quantum-pass"} {
		if strings.Contains(string(raw2), secret) {
			t.Errorf("encrypted backup leaked %q", secret)
		}
	}
	meta2, err := storage.BackupMetadata(raw2)
	if err != nil || !meta2.Encrypted {
		t.Fatalf("encrypted metadata = %+v err=%v", meta2, err)
	}
	if st.BackupLast.Peek() != path2 || st.BackupLastAt.Peek() == "" {
		t.Errorf("BackupLast = %q / %q", st.BackupLast.Peek(), st.BackupLastAt.Peek())
	}

	// Third backup prunes to the configured keep count (2).
	path3, err := st.BackupNow(nil)
	if err != nil {
		t.Fatalf("BackupNow third: %v", err)
	}
	list, err := st.Store.ListBackups()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 {
		t.Fatalf("backups after prune = %d, want 2", len(list))
	}
	if list[0].Path != path3 {
		t.Errorf("newest backup = %q, want %q", list[0].Path, path3)
	}
}

func TestAutoBackupIfDue(t *testing.T) {
	st := newStateWithStore(t)
	st.Profiles.Set([]kafka.ClusterProfile{backupProfile()})

	// First check creates a backup because none exists yet.
	if !st.AutoBackupIfDue(nil) {
		t.Fatal("AutoBackupIfDue on empty backups = false, want true")
	}
	list, err := st.Store.ListBackups()
	if err != nil || len(list) != 1 {
		t.Fatalf("backups after first auto backup = %d err=%v", len(list), err)
	}
	// Immediately after, the interval (default 24h) has not elapsed.
	if st.AutoBackupIfDue(nil) {
		t.Fatal("AutoBackupIfDue immediately again = true, want false")
	}

	// Backdate the existing backup beyond the interval → due again.
	old := time.Now().Add(-25 * time.Hour)
	if err := os.Chtimes(list[0].Path, old, old); err != nil {
		t.Fatal(err)
	}
	if !st.AutoBackupIfDue(nil) {
		t.Fatal("AutoBackupIfDue after backdating past 24h = false, want true")
	}

	// Disabling automatic backups prevents any new file.
	disabled := false
	prefs := st.Prefs.Peek()
	prefs.BackupAuto = &disabled
	prefs.BackupKeep = 100
	st.Prefs.Set(prefs)
	before, _ := st.Store.ListBackups()
	if st.AutoBackupIfDue(nil) {
		t.Fatal("AutoBackupIfDue with auto disabled = true, want false")
	}
	after, _ := st.Store.ListBackups()
	if len(after) != len(before) {
		t.Errorf("auto disabled still created backups: %d -> %d", len(before), len(after))
	}

	// A custom 1-hour interval with a fresh backup is not due, but a backup
	// older than 1 hour is.
	enabled := true
	prefs.BackupAuto = &enabled
	prefs.BackupIntervalHours = 1
	prefs.BackupKeep = 5
	st.Prefs.Set(prefs)
	latest, ok := st.Store.LatestBackup()
	if !ok {
		t.Fatal("LatestBackup() = none")
	}
	fresh := time.Now().Add(-30 * time.Minute)
	if err := os.Chtimes(latest.Path, fresh, fresh); err != nil {
		t.Fatal(err)
	}
	if st.AutoBackupIfDue(nil) {
		t.Fatal("AutoBackupIfDue within 1h interval = true, want false")
	}
	stale := time.Now().Add(-90 * time.Minute)
	if err := os.Chtimes(latest.Path, stale, stale); err != nil {
		t.Fatal(err)
	}
	if !st.AutoBackupIfDue(nil) {
		t.Fatal("AutoBackupIfDue past 1h interval = false, want true")
	}
}

func TestRestoreBackupReplacesStateAndCredentials(t *testing.T) {
	st := newStateWithStore(t)
	// Existing live state that restore must tear down.
	old := backupProfile()
	old.ID = "old-conn"
	old.Name = "旧连接"
	st.Profiles.Set([]kafka.ClusterProfile{old})
	st.ActiveProfileID.Set(old.ID)
	st.setConnState(old.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	st.Tabs.Set([]WorkspaceTab{{ID: "topic:old-conn:orders", Kind: TabTopic, Title: "orders", ProfileID: old.ID}})
	st.ActiveTabID.Set("topic:old-conn:orders")

	restored := backupProfile()
	restored.ID = "restored-conn"
	restored.Name = "恢复连接"
	restored.ExtraProperties = append(restored.ExtraProperties, kafka.ExtraPropItem{
		Key: "sasl.jaas.config", Enabled: true,
		Value: `org.apache.kafka.common.security.plain.PlainLoginModule required username="alice" password="jaas-s3cret";`,
	})
	dup := restored
	dup.ID = "restored-conn" // duplicate ID should be reassigned
	dup.Name = ""
	raw, err := storage.CreateBackup(storage.BackupData{
		Profiles: []kafka.ClusterProfile{restored, dup},
		Preferences: storage.Preferences{
			ActiveProfileID:     "restored-conn",
			Theme:               "light",
			AutoConnect:         true,
			BackupIntervalHours: 6,
			BackupKeep:          3,
			LastTopic:           map[string]string{"restored-conn": "payments"},
		},
		UpdateToken: "ghp_restored",
	}, "restore-pass", "0.1.1", time.Now())
	if err != nil {
		t.Fatal(err)
	}

	// Wrong passphrase leaves the current state untouched.
	if _, err := st.RestoreBackup(nil, raw, "wrong-pass"); err == nil {
		t.Fatal("RestoreBackup with wrong passphrase = nil error")
	}
	if got := st.Profiles.Peek(); len(got) != 1 || got[0].ID != "old-conn" {
		t.Fatalf("profiles changed after failed restore: %+v", got)
	}
	if st.ConnStateOf(old.ID).Status != StatusConnected {
		t.Fatalf("connection state changed after failed restore: %+v", st.ConnStateOf(old.ID))
	}

	bf, err := st.RestoreBackup(nil, raw, "restore-pass")
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if !bf.Encrypted || bf.Format != storage.BackupFormat {
		t.Errorf("restore metadata = %+v", bf)
	}
	profiles := st.Profiles.Peek()
	if len(profiles) != 2 {
		t.Fatalf("restored profiles = %d, want 2", len(profiles))
	}
	if profiles[0].ID != "restored-conn" || profiles[0].SASLPassword != "sasl-s3cret" || profiles[0].KSQLDBPassword != "ksql-s3cret" {
		t.Errorf("restored profile[0] = %+v", profiles[0])
	}
	if profiles[1].ID == profiles[0].ID || profiles[1].ID == "" {
		t.Errorf("duplicate profile ID not reassigned: %+v", profiles[1])
	}
	if profiles[1].Name == "" {
		t.Errorf("empty profile name not filled: %+v", profiles[1])
	}
	if got := st.ConnStates.Peek(); len(got) != 0 {
		t.Errorf("connections not cleared on restore: %+v", got)
	}
	if got := st.Tabs.Peek(); len(got) != 0 || st.ActiveTabID.Peek() != "" {
		t.Errorf("tabs not cleared on restore: %+v active=%q", got, st.ActiveTabID.Peek())
	}
	prefs := st.Prefs.Peek()
	if prefs.AutoConnect {
		t.Error("AutoConnect stayed true after restore, want false")
	}
	if prefs.Theme != "light" || prefs.BackupIntervalHours != 6 || prefs.BackupKeep != 3 || prefs.ActiveProfileID != "restored-conn" {
		t.Errorf("restored prefs = %+v", prefs)
	}
	if st.ActiveProfileID.Peek() != "restored-conn" || st.UpdateToken.Peek() != "ghp_restored" {
		t.Errorf("active=%q token=%q", st.ActiveProfileID.Peek(), st.UpdateToken.Peek())
	}

	// Persisted files reflect the restored data with isolated credentials.
	data, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(data.Profiles) != 2 || data.Profiles[0].SASLPassword != "sasl-s3cret" || data.Profiles[0].KSQLDBPassword != "ksql-s3cret" {
		t.Errorf("persisted profiles = %+v", data.Profiles)
	}
	if data.UpdateToken != "ghp_restored" || data.Preferences.ActiveProfileID != "restored-conn" || data.Preferences.AutoConnect {
		t.Errorf("persisted data = token %q prefs %+v", data.UpdateToken, data.Preferences)
	}
	// connections.json must not contain plaintext passwords.
	connRaw, err := os.ReadFile(filepath.Join(st.Store.Dir, "connections.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(connRaw), "sasl-s3cret") || strings.Contains(string(connRaw), "ksql-s3cret") {
		t.Errorf("connections.json leaked passwords: %s", connRaw)
	}

	// A configured backup key is used when the passphrase is left empty.
	st2 := newStateWithStore(t)
	st2.SetBackupKey(nil, "restore-pass")
	if _, err := st2.RestoreBackup(nil, raw, "  "); err != nil {
		t.Fatalf("RestoreBackup with configured key: %v", err)
	}
	if got := st2.Profiles.Peek(); len(got) != 2 {
		t.Errorf("restored with configured key profiles = %d", len(got))
	}
}

// TestRestoreBackupClampsLegacyFetchLimit verifies a backup written by an
// older version with the former 10,000,000 fetch limit is silently clamped to
// 100,000 when restored, both in memory and in the persisted preferences.
func TestRestoreBackupValidationFailureKeepsLiveState(t *testing.T) {
	st := newStateWithStore(t)
	old := backupProfile()
	old.ID = "live-old"
	old.Name = "现有连接"
	st.Profiles.Set([]kafka.ClusterProfile{old})
	st.ActiveProfileID.Set(old.ID)
	st.setConnState(old.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	tab := WorkspaceTab{ID: "topic:" + old.ID + ":orders", Kind: TabTopic, Title: "orders", Topic: "orders", ProfileID: old.ID}
	st.Tabs.Set([]WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	st.TopicDataFor(tab.ID, "orders").Messages.Set([]kafka.MessageRecord{{Partition: 0, Offset: 1, Value: []byte("keep")}})
	oldRT := st.Runtime(old.ID)

	bad := backupProfile()
	bad.ID = "bad-folder"
	bad.Folder = "a/b/c/d" // deeper than MaxFolderDepth
	raw, err := storage.CreateBackup(storage.BackupData{
		Profiles:    []kafka.ClusterProfile{bad},
		Preferences: storage.Preferences{LastTopic: map[string]string{}},
	}, "", "0.1.8", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.RestoreBackup(nil, raw, ""); err == nil {
		t.Fatal("RestoreBackup accepted an invalid folder depth")
	}
	if got := st.ConnStateOf(old.ID).Status; got != StatusConnected {
		t.Fatalf("invalid backup cleared live connection status: %q", got)
	}
	if profiles := st.Profiles.Peek(); len(profiles) != 1 || profiles[0].ID != old.ID {
		t.Fatalf("invalid backup replaced profiles: %+v", profiles)
	}
	if tabs := st.Tabs.Peek(); len(tabs) != 1 || tabs[0].ID != tab.ID {
		t.Fatalf("invalid backup closed workspace tabs: %+v", tabs)
	}
	if st.ActiveTabID.Peek() != tab.ID {
		t.Fatalf("invalid backup changed active tab: %q", st.ActiveTabID.Peek())
	}
	if got := st.TopicDataFor(tab.ID, "orders").Messages.Peek(); len(got) != 1 {
		t.Fatalf("invalid backup dropped message data: %+v", got)
	}
	if st.Runtime(old.ID) != oldRT {
		t.Fatal("invalid backup discarded the live runtime")
	}
}

func TestRestoreBackupClearsStaleRuntimeCachesAndSnapshots(t *testing.T) {
	st := newStateWithStore(t)
	old := backupProfile()
	old.ID = "old-cache"
	old.Name = "旧缓存连接"
	st.Profiles.Set([]kafka.ClusterProfile{old})
	st.ActiveProfileID.Set(old.ID)
	st.setConnState(old.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	oldRT := st.Runtime(old.ID)
	cl := newIdleTestClient(t)
	oldRT.clientPool.seedSession(cl)
	st.TopicHealthFilterFor(old.ID).Set(kafka.TopicAnomalyOffline)
	st.VizStore().Append(old.ID, TopicVizScope("orders"), kafka.SamplePoint{AtMs: 1, MsgPerSec: 1})
	st.VizStore().SwapTopicTotal(old.ID, TopicVizScope("orders"), 5)
	st.setGroupSnapshots(old.ID, "legacy-group", []*kafka.GroupLagSnapshot{{Group: "legacy-group", TotalLag: 7}})
	st.saveLagSnapshots(nil)

	restored := backupProfile()
	restored.ID = "new-cache"
	restored.Name = "恢复连接"
	raw, err := storage.CreateBackup(storage.BackupData{
		Profiles:    []kafka.ClusterProfile{restored},
		Preferences: storage.Preferences{ActiveProfileID: restored.ID, LastTopic: map[string]string{}},
	}, "", "0.1.8", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.RestoreBackup(nil, raw, ""); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if got := st.VizStore().BytesByCluster(); len(got) != 0 {
		t.Errorf("visualization store kept stale cluster data: %v", got)
	}
	if len(st.VizStore().Samples(old.ID, TopicVizScope("orders"))) != 0 {
		t.Error("old cluster viz samples survived restore")
	}
	if got := st.TopicHealthFilterFor(old.ID).Peek(); got != "" {
		t.Errorf("old health filter survived restore: %q", got)
	}
	if _, _, ok := oldRT.clientPool.borrowShared(); ok {
		t.Error("old warmed session client was not retired on restore")
	}
	snaps, err := st.Store.LoadLagSnapshots()
	if err != nil || len(snaps) != 0 {
		t.Errorf("lag snapshots survived restore: %+v err=%v", snaps, err)
	}
	if got := st.Profiles.Peek(); len(got) != 1 || got[0].ID != restored.ID {
		t.Errorf("profiles after restore = %+v", got)
	}
}

func TestRestoreBackupClampsLegacyFetchLimit(t *testing.T) {
	st := newStateWithStore(t)
	raw, err := json.Marshal(storage.BackupFile{
		Format:    storage.BackupFormat,
		Version:   storage.BackupVersion,
		CreatedAt: time.Now().Format(time.RFC3339),
		Data: &storage.BackupData{
			Profiles: []kafka.ClusterProfile{backupProfile()},
			Preferences: storage.Preferences{
				DefaultFetchLimit: 10000000,
				LastTopic:         map[string]string{},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.RestoreBackup(nil, raw, ""); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if got := st.Prefs.Peek().DefaultFetchLimit; got != storage.MaxFetchLimit {
		t.Errorf("restored DefaultFetchLimit = %d, want %d", got, storage.MaxFetchLimit)
	}
	data, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if data.Preferences.DefaultFetchLimit != storage.MaxFetchLimit {
		t.Errorf("persisted DefaultFetchLimit = %d, want %d", data.Preferences.DefaultFetchLimit, storage.MaxFetchLimit)
	}
}

func TestRestoreLegacyPlaintextBackup(t *testing.T) {
	st := newStateWithStore(t)
	legacy := `{"connections":[{"id":"legacy-1","name":"旧版连接","bootstrap_servers":"127.0.0.1:9092","client_id":"legacy","sasl_password":"legacy-secret"}]}`
	if _, err := st.RestoreBackup(nil, []byte(legacy), ""); err != nil {
		t.Fatalf("RestoreBackup legacy: %v", err)
	}
	profiles := st.Profiles.Peek()
	if len(profiles) != 1 || profiles[0].ID != "legacy-1" || profiles[0].SASLPassword != "legacy-secret" {
		t.Fatalf("legacy restored profiles = %+v", profiles)
	}
	if st.ActiveProfileID.Peek() != "legacy-1" {
		t.Errorf("legacy active = %q", st.ActiveProfileID.Peek())
	}
	if _, err := st.RestoreBackup(nil, []byte("not json"), ""); err == nil {
		t.Error("RestoreBackup garbage = nil error")
	}
}

func TestKSQLIsSelect(t *testing.T) {
	selects := []string{
		"SELECT * FROM ORDERS EMIT CHANGES;",
		"  select id from orders;",
		"WITH x AS (SELECT * FROM orders) SELECT * FROM x;",
		"-- comment\nSELECT 1;",
		"/* block */ select * from t;",
		"\n\tSeLeCt * FROM t;",
	}
	for _, sql := range selects {
		if !ksqlIsSelect(sql) {
			t.Errorf("ksqlIsSelect(%q) = false, want true", sql)
		}
	}
	others := []string{
		"SHOW STREAMS;",
		"DESCRIBE ORDERS;",
		"CREATE STREAM x (id INT) WITH (kafka_topic='x');",
		"INSERT INTO x VALUES (1);",
		"DROP TABLE x;",
		"TERMINATE Q1;",
		"-- only a comment",
		"/* unterminated",
		"",
	}
	for _, sql := range others {
		if ksqlIsSelect(sql) {
			t.Errorf("ksqlIsSelect(%q) = true, want false", sql)
		}
	}
}

func TestSetProfileKSQLDBValidationAndPersistence(t *testing.T) {
	st := newStateWithStore(t)
	p := kafka.NewProfile()
	p.ID = "ksql-profile"
	p.Name = "ksql 连接"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-ksql"
	st.Profiles.Set([]kafka.ClusterProfile{p})
	st.SaveProfiles(nil)

	// Invalid URL is rejected and leaves the profile unchanged.
	if st.SetProfileKSQLDB(nil, p.ID, kafka.KSQLDBConfig{URL: "ftp://bad"}) {
		t.Fatal("SetProfileKSQLDB with invalid URL = true, want false")
	}
	if got, _ := st.Profile(p.ID); got.KSQLDBURL != "" {
		t.Errorf("invalid URL persisted: %q", got.KSQLDBURL)
	}

	if !st.SetProfileKSQLDB(nil, p.ID, kafka.KSQLDBConfig{
		URL:      " http://localhost:8088/ ",
		Username: " ksql-user ",
		Password: "ksql-secret",
	}) {
		t.Fatal("SetProfileKSQLDB valid = false")
	}
	got, _ := st.Profile(p.ID)
	if got.KSQLDBURL != "http://localhost:8088" || got.KSQLDBUsername != "ksql-user" || got.KSQLDBPassword != "ksql-secret" || !got.HasKSQLDB() {
		t.Errorf("updated profile = %+v", got)
	}
	data, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(data.Profiles) != 1 || data.Profiles[0].KSQLDBURL != "http://localhost:8088" || data.Profiles[0].KSQLDBPassword != "ksql-secret" {
		t.Errorf("persisted profile = %+v", data.Profiles)
	}
	// Clearing the URL disables the integration.
	if !st.SetProfileKSQLDB(nil, p.ID, kafka.KSQLDBConfig{}) {
		t.Fatal("SetProfileKSQLDB clear = false")
	}
	if got, _ := st.Profile(p.ID); got.HasKSQLDB() || got.KSQLDBPassword != "" {
		t.Errorf("cleared profile = %+v", got)
	}
	if st.SetProfileKSQLDB(nil, "missing", kafka.KSQLDBConfig{URL: "http://localhost:8088"}) {
		t.Error("SetProfileKSQLDB on missing profile = true")
	}
}

func TestKSQLHistoryPersistsAcrossReload(t *testing.T) {
	st := newStateWithStore(t)
	entries := []storage.KSQLHistoryEntry{{
		ID: "ksql-1", ProfileID: "p1", ProfileName: "集群", SQL: "SHOW STREAMS;",
		StartedAt: time.Now().Format(time.RFC3339), DurationMs: 12, Status: KSQLStatusSuccess, Rows: 2, Logs: []string{"✓ ok"},
	}}
	if err := st.Store.SaveKSQLHistory(entries); err != nil {
		t.Fatal(err)
	}
	reloaded := New(st.Store)
	got := reloaded.KSQLHistory.Peek()
	if len(got) != 1 || got[0].ID != "ksql-1" || got[0].SQL != "SHOW STREAMS;" || got[0].Rows != 2 || len(got[0].Logs) != 1 {
		t.Fatalf("reloaded KSQL history = %+v", got)
	}
	raw, err := os.ReadFile(filepath.Join(st.Store.Dir, storage.KSQLHistoryName))
	if err != nil {
		t.Fatal(err)
	}
	var decoded []storage.KSQLHistoryEntry
	if err := json.Unmarshal(raw, &decoded); err != nil || len(decoded) != 1 {
		t.Fatalf("history file = %s err=%v", raw, err)
	}
}
