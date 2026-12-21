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
	"strconv"
	"strings"
	"testing"

	"mygo-kafkatool/kafka"
)

func testProfile() kafka.ClusterProfile {
	return kafka.ClusterProfile{
		ID:               "conn-1",
		Name:             "prod",
		DiscoveryMode:    kafka.DiscoveryZooKeeper,
		ZKHosts:          "zk1:2181,zk2:2181",
		ZKChroot:         "/kafka",
		ClientID:         "kafkaduo-ops",
		SecurityProtocol: kafka.SecuritySASLSSL,
		SASLMechanism:    kafka.SASLPlain,
		SASLUsername:     "alice",
		SASLPassword:     "s3cret",
		ExtraProperties: []kafka.ExtraPropItem{
			{Key: "fetch.max.bytes", Value: "10485760", Enabled: true, Note: "big"},
		},
	}
}

func TestSaveLoadRoundTripIsolatesPassword(t *testing.T) {
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SaveProfiles([]kafka.ClusterProfile{testProfile()}); err != nil {
		t.Fatal(err)
	}

	// connections.json must not contain the password.
	connRaw, err := os.ReadFile(filepath.Join(dir, connectionsName))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(connRaw), "s3cret") {
		t.Fatalf("connections.json leaked the password: %s", connRaw)
	}
	if !strings.Contains(string(connRaw), "kafkaduo-ops") {
		t.Fatalf("connections.json missing client id: %s", connRaw)
	}
	// credentials.json holds it with 0600 permissions.
	credPath := filepath.Join(dir, credentialsName)
	info, err := os.Stat(credPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("credentials.json mode = %o, want 600", info.Mode().Perm())
	}
	credRaw, _ := os.ReadFile(credPath)
	if !strings.Contains(string(credRaw), "s3cret") {
		t.Errorf("credentials.json missing password: %s", credRaw)
	}
	// No temp files left behind.
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Errorf("temp file left behind: %s", e.Name())
		}
	}

	data, err := st.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(data.Profiles) != 1 {
		t.Fatalf("loaded %d profiles", len(data.Profiles))
	}
	got := data.Profiles[0]
	if got.SASLPassword != "s3cret" || got.ClientID != "kafkaduo-ops" || got.ZKChroot != "/kafka" {
		t.Errorf("loaded profile = %+v", got)
	}
	if len(got.ExtraProperties) != 1 || got.ExtraProperties[0].Note != "big" {
		t.Errorf("extra props = %+v", got.ExtraProperties)
	}
}

func TestJAASConfigIsolatedToCredentials(t *testing.T) {
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	p := testProfile()
	jaasValue := `org.apache.kafka.common.security.scram.ScramLoginModule required username="alice" password="jaas-s3cret";`
	p.ExtraProperties = append(p.ExtraProperties, kafka.ExtraPropItem{
		Key: "sasl.jaas.config", Value: jaasValue, Enabled: true,
	})
	if err := st.SaveProfiles([]kafka.ClusterProfile{p}); err != nil {
		t.Fatal(err)
	}

	connRaw, err := os.ReadFile(filepath.Join(dir, connectionsName))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(connRaw), "jaas-s3cret") {
		t.Fatalf("connections.json leaked jaas password: %s", connRaw)
	}
	if !strings.Contains(string(connRaw), "sasl.jaas.config") {
		t.Errorf("connections.json should keep the jaas property row: %s", connRaw)
	}
	credRaw, err := os.ReadFile(filepath.Join(dir, credentialsName))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(credRaw), "jaas_configs") || !strings.Contains(string(credRaw), "jaas-s3cret") {
		t.Errorf("credentials.json missing jaas config: %s", credRaw)
	}

	data, err := st.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(data.Profiles) != 1 {
		t.Fatalf("loaded %d profiles", len(data.Profiles))
	}
	var restored string
	for _, item := range data.Profiles[0].ExtraProperties {
		if strings.EqualFold(item.Key, "sasl.jaas.config") {
			restored = item.Value
		}
	}
	if restored != jaasValue {
		t.Errorf("jaas value = %q, want %q", restored, jaasValue)
	}

	redacted, err := Export([]kafka.ClusterProfile{p}, true)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(redacted), "jaas-s3cret") {
		t.Errorf("redacted export leaked jaas password: %s", redacted)
	}
	full, err := Export([]kafka.ClusterProfile{p}, false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(full), "jaas-s3cret") {
		t.Errorf("full export should keep jaas config: %s", full)
	}
}

func TestPreferencesDefaultsAndHelpers(t *testing.T) {
	var zero Preferences
	if zero.EffectiveFetchLimit() != 100 || zero.EffectiveFetchStart() != string(kafka.StartLatest) ||
		zero.EffectiveFilterMode() != "keyword" || zero.EffectiveDecodeMode() != "text" ||
		zero.AutoCheckEnabled() || zero.EffectiveUpdateChannel() != "stable" ||
		zero.EffectiveLanguage() != LanguageChinese ||
		zero.EffectiveMetricsURL() != "" {
		t.Errorf("zero prefs defaults = %+v", zero)
	}
	p := Preferences{
		DefaultFetchLimit: 500,
		DefaultFetchStart: string(kafka.StartEarliest),
		DefaultFilterMode: "regex",
		DefaultDecodeMode: "json",
		UpdateChannel:     "prerelease",
		MetricsURL:        "  http://{host}:7071/metrics  ",
	}
	off := false
	p.AutoCheckUpdates = &off
	on := true
	p.AutoCheckUpdates = &on
	if p.EffectiveFetchLimit() != 500 || p.EffectiveFetchStart() != string(kafka.StartEarliest) ||
		p.EffectiveFilterMode() != "regex" || p.EffectiveDecodeMode() != "json" ||
		!p.AutoCheckEnabled() || p.EffectiveUpdateChannel() != "prerelease" ||
		p.EffectiveMetricsURL() != "http://{host}:7071/metrics" {
		t.Errorf("prefs helpers = %+v", p)
	}
	p.DefaultFetchLimit = 999999
	if p.EffectiveFetchLimit() != MaxFetchLimit {
		t.Errorf("clamp = %d", p.EffectiveFetchLimit())
	}
	p.DefaultDecodeMode = "bogus"
	if p.EffectiveDecodeMode() != "text" {
		t.Errorf("decode fallback = %q", p.EffectiveDecodeMode())
	}
}

func TestLoadClampsLegacyFetchLimit(t *testing.T) {
	if MaxFetchLimit != 100000 || kafka.MaxFetchLimit != 100000 {
		t.Fatalf("MaxFetchLimit = %d (kafka %d), want 100000", MaxFetchLimit, kafka.MaxFetchLimit)
	}
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Older versions persisted the former 10,000,000 cap; Load must silently
	// clamp it to the current 100,000 cap without failing.
	raw := `{"version":1,"theme":"dark","default_fetch_limit":10000000,"last_topic":{"conn-1":"orders"}}`
	if err := os.WriteFile(filepath.Join(dir, prefsName), []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	data, err := st.Load()
	if err != nil {
		t.Fatalf("Load legacy preferences: %v", err)
	}
	if data.Preferences.DefaultFetchLimit != MaxFetchLimit {
		t.Errorf("DefaultFetchLimit = %d, want %d", data.Preferences.DefaultFetchLimit, MaxFetchLimit)
	}
	if got := data.Preferences.EffectiveFetchLimit(); got != MaxFetchLimit {
		t.Errorf("EffectiveFetchLimit = %d, want %d", got, MaxFetchLimit)
	}
	if data.Preferences.Theme != "dark" || data.Preferences.LastTopic["conn-1"] != "orders" {
		t.Errorf("legacy preferences lost fields: %+v", data.Preferences)
	}

	// Values at or below the cap are preserved unchanged.
	for _, tc := range []struct {
		stored int
		want   int
	}{
		{stored: 100000, want: 100000},
		{stored: 100001, want: 100000},
		{stored: 20000, want: 20000},
	} {
		raw := `{"default_fetch_limit":` + strconv.Itoa(tc.stored) + `,"last_topic":{}}`
		if err := os.WriteFile(filepath.Join(dir, prefsName), []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		data, err := st.Load()
		if err != nil {
			t.Fatalf("Load limit=%d: %v", tc.stored, err)
		}
		if data.Preferences.DefaultFetchLimit != tc.want {
			t.Errorf("stored %d loaded as %d, want %d", tc.stored, data.Preferences.DefaultFetchLimit, tc.want)
		}
	}
}

func TestUpdateTokenIsolatedAndPreserved(t *testing.T) {
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SaveUpdateToken("ghp_secret_token"); err != nil {
		t.Fatal(err)
	}
	// Saving profiles must keep the token.
	if err := st.SaveProfiles([]kafka.ClusterProfile{testProfile()}); err != nil {
		t.Fatal(err)
	}
	credPath := filepath.Join(dir, credentialsName)
	info, err := os.Stat(credPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("credentials.json mode = %o, want 600", info.Mode().Perm())
	}
	credRaw, _ := os.ReadFile(credPath)
	if !strings.Contains(string(credRaw), "ghp_secret_token") {
		t.Errorf("credentials.json missing update token: %s", credRaw)
	}
	connRaw, _ := os.ReadFile(filepath.Join(dir, connectionsName))
	if strings.Contains(string(connRaw), "ghp_secret_token") {
		t.Errorf("connections.json leaked update token: %s", connRaw)
	}
	data, err := st.Load()
	if err != nil {
		t.Fatal(err)
	}
	if data.UpdateToken != "ghp_secret_token" {
		t.Errorf("loaded token = %q", data.UpdateToken)
	}
	if len(data.Profiles) != 1 || data.Profiles[0].SASLPassword != "s3cret" {
		t.Errorf("profiles lost after token save: %+v", data.Profiles)
	}
	// Clearing the token keeps passwords intact.
	if err := st.SaveUpdateToken(""); err != nil {
		t.Fatal(err)
	}
	data, err = st.Load()
	if err != nil {
		t.Fatal(err)
	}
	if data.UpdateToken != "" || data.Profiles[0].SASLPassword != "s3cret" {
		t.Errorf("after clearing token: token=%q profiles=%+v", data.UpdateToken, data.Profiles)
	}
}

func TestLoadMissingFilesAndCorruptFile(t *testing.T) {
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	data, err := st.Load()
	if err != nil {
		t.Fatalf("empty dir should load cleanly: %v", err)
	}
	if len(data.Profiles) != 0 || data.Preferences.LastTopic == nil {
		t.Errorf("empty load = %+v", data)
	}
	if err := os.WriteFile(filepath.Join(dir, connectionsName), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Load(); err == nil || !strings.Contains(err.Error(), connectionsName) {
		t.Errorf("corrupt file error = %v", err)
	}
}

func TestPreferencesRoundTrip(t *testing.T) {
	st, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	prefs := Preferences{
		ActiveProfileID: "conn-1",
		SidebarWidth:    260,
		Theme:           "dark",
		LastTopic:       map[string]string{"conn-1": "orders"},
		LastTab:         "messages",
	}
	if err := st.SavePreferences(prefs); err != nil {
		t.Fatal(err)
	}
	data, err := st.Load()
	if err != nil {
		t.Fatal(err)
	}
	if data.Preferences.ActiveProfileID != "conn-1" || data.Preferences.SidebarWidth != 260 ||
		data.Preferences.LastTopic["conn-1"] != "orders" || data.Preferences.Theme != "dark" {
		t.Errorf("prefs = %+v", data.Preferences)
	}
}

func TestExportImport(t *testing.T) {
	p := testProfile()
	redacted, err := Export([]kafka.ClusterProfile{p}, true)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(redacted), "s3cret") {
		t.Error("redacted export contains password")
	}
	full, err := Export([]kafka.ClusterProfile{p}, false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(full), "s3cret") {
		t.Error("full export should contain password")
	}
	imported, err := Import(full)
	if err != nil {
		t.Fatal(err)
	}
	if len(imported) != 1 || imported[0].SASLPassword != "s3cret" || imported[0].ClientID != "kafkaduo-ops" {
		t.Errorf("imported = %+v", imported)
	}
	// Duplicate / empty IDs get fresh unique IDs.
	dup := `[{"id":"same","name":"a"},{"id":"same","name":"b"},{"name":"c"}]`
	items, err := Import([]byte(dup))
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	for _, it := range items {
		if it.ID == "" || ids[it.ID] {
			t.Errorf("duplicate/empty id in %+v", items)
		}
		ids[it.ID] = true
	}
	// Plain array with a profile missing name gets a fallback name.
	if items[2].Name == "" {
		t.Error("missing name not filled")
	}
	if _, err := Import([]byte("   ")); err == nil {
		t.Error("expected error for empty import")
	}
	if _, err := Import([]byte(`{"connections":[]}`)); err == nil {
		t.Error("expected error for empty connections")
	}
}

func TestExportedJSONShape(t *testing.T) {
	raw, err := Export([]kafka.ClusterProfile{testProfile()}, true)
	if err != nil {
		t.Fatal(err)
	}
	var shape map[string]any
	if err := json.Unmarshal(raw, &shape); err != nil {
		t.Fatal(err)
	}
	if shape["version"] == nil || shape["connections"] == nil {
		t.Errorf("export shape = %v", shape)
	}
}

func TestLoadTightensLooseCredentialsPermissions(t *testing.T) {
	dir := t.TempDir()
	st, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	credPath := filepath.Join(dir, credentialsName)
	if err := os.WriteFile(credPath, []byte(`{"version":1,"passwords":{"conn-1":"s3cret"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(credPath, 0o644); err != nil {
		t.Fatal(err)
	}
	data, err := st.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if data.AppLockSalt != "" || data.UpdateToken != "" {
		t.Errorf("unexpected credentials: %+v", data)
	}
	info, err := os.Stat(credPath)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("credentials.json mode after Load = %o, want 600", got)
	}
}
