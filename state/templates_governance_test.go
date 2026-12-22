// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

func governanceTemplateBytes(t *testing.T, folders []string, profiles ...kafka.ClusterProfile) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"version":     1,
		"kind":        storage.TemplateKind,
		"exported_at": "2026-12-22T00:00:00Z",
		"folders":     folders,
		"connections": profiles,
	})
	if err != nil {
		t.Fatalf("marshal template: %v", err)
	}
	return raw
}

func governanceProfile(id, name, folder string) kafka.ClusterProfile {
	p := kafka.NewProfile()
	p.ID = id
	p.Name = name
	p.Folder = folder
	p.BootstrapServers = "10.0.0.1:9092"
	p.ClientID = "kafkaduo-" + id
	return p
}

func TestExportTemplateStripsEveryCredential(t *testing.T) {
	p := governanceProfile("tpl-1", "支付生产", "生产/支付")
	p.Env = kafka.EnvProd
	p.ReadOnly = true
	p.SecurityProtocol = kafka.SecuritySASLSSL
	p.SASLMechanism = kafka.SASLPlain
	p.SASLUsername = "svc-payments"
	p.SASLPassword = "super-secret-sasl-password"
	p.KSQLDBURL = "https://ksqldb.example.com"
	p.KSQLDBUsername = "ksqldb-user"
	p.KSQLDBPassword = "super-secret-ksql-password"
	p.ExtraProperties = []kafka.ExtraPropItem{
		{Key: "sasl.jaas.config", Value: "org.apache.kafka.common.security.plain.PlainLoginModule required password=\"jaas-secret\";"},
		{Key: "ssl.keystore.password", Value: "keystore-secret"},
		{Key: "ssl.key.password", Value: "key-secret"},
		{Key: "sasl.oauthbearer.token.endpoint.url", Value: "https://token.internal/oauth/token?token=oauth-secret"},
		{Key: "custom.auth.header", Value: "Bearer header-secret"},
		{Key: "fetch.max.bytes", Value: "52428800"},
	}
	st := New(nil)
	st.Profiles.Set([]kafka.ClusterProfile{p})

	raw, err := st.ExportTemplateBundle(st.Profiles.Peek())
	if err != nil {
		t.Fatalf("ExportTemplateBundle: %v", err)
	}
	text := string(raw)
	for _, secret := range []string{
		"super-secret-sasl-password", "super-secret-ksql-password",
		"jaas-secret", "keystore-secret", "key-secret", "oauth-secret", "header-secret",
		"sasl_password", "ksqldb_password",
	} {
		if strings.Contains(text, secret) {
			t.Errorf("exported template leaked %q:\n%s", secret, text)
		}
	}
	if !strings.Contains(text, "fetch.max.bytes") {
		t.Errorf("non-sensitive extra property dropped from template:\n%s", text)
	}
	if !strings.Contains(text, "生产/支付") || !strings.Contains(text, "支付生产") {
		t.Errorf("template missing folder/name metadata:\n%s", text)
	}
	// Re-importing the exported template yields a clean profile.
	conns, folders, err := storage.ImportTemplates(raw)
	if err != nil {
		t.Fatalf("ImportTemplates: %v", err)
	}
	if len(conns) != 1 || len(folders) != 2 {
		t.Fatalf("imported template conns=%d folders=%v", len(conns), folders)
	}
	if conns[0].SASLPassword != "" || conns[0].KSQLDBPassword != "" {
		t.Errorf("imported template carried passwords: %+v", conns[0])
	}
	for _, item := range conns[0].ExtraProperties {
		if item.Key == "sasl.jaas.config" || strings.Contains(item.Key, "password") || strings.Contains(item.Key, "token") {
			t.Errorf("imported template carried sensitive extra %+v", item)
		}
	}
}

func TestTemplateImportStripsEmbeddedCredentials(t *testing.T) {
	p := governanceProfile("tpl-secret", "带凭据模板", "")
	p.SASLPassword = "smuggled-password"
	p.KSQLDBPassword = "smuggled-ksql"
	p.ExtraProperties = []kafka.ExtraPropItem{{Key: "sasl.jaas.config", Value: "smuggled-jaas"}}
	raw := governanceTemplateBytes(t, nil, p)
	st := New(nil)
	res, err := st.ApplyTemplateBundle(nil, raw, TemplateSkip)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if res.Added != 1 || len(st.Profiles.Peek()) != 1 {
		t.Fatalf("result=%+v profiles=%d", res, len(st.Profiles.Peek()))
	}
	got := st.Profiles.Peek()[0]
	if got.SASLPassword != "" || got.KSQLDBPassword != "" {
		t.Errorf("imported profile kept credentials: %+v", got)
	}
	for _, item := range got.ExtraProperties {
		if item.Key == "sasl.jaas.config" || strings.Contains(item.Value, "smuggled") {
			t.Errorf("imported profile kept sensitive extra %+v", item)
		}
	}
}

func TestTemplateFolderDepthAndCycleValidation(t *testing.T) {
	deep := governanceProfile("deep", "深层", "a/b/c/d")
	st := New(nil)
	if _, err := st.ApplyTemplateBundle(nil, governanceTemplateBytes(t, nil, deep), TemplateSkip); err == nil {
		t.Fatal("template deeper than 3 levels must be rejected")
	} else if !strings.Contains(err.Error(), "3") {
		t.Errorf("unexpected depth error: %v", err)
	}

	dotdot := governanceProfile("dotdot", "异常路径", "a/../b")
	if _, err := ParseTemplateBundle(governanceTemplateBytes(t, nil, dotdot)); err == nil {
		t.Fatal("template containing '..' folder segment must be rejected")
	}

	// Explicit parent link cycles are rejected by the graph guard.
	if folderGraphHasCycle(map[string]string{"A": "B", "B": "A"}) != true {
		t.Error("A<->B parent cycle not detected")
	}
	if folderGraphHasCycle(map[string]string{"A": "A"}) != true {
		t.Error("self-parent cycle not detected")
	}
	if folderGraphHasCycle(map[string]string{"A": "", "A/B": "A", "A/B/C": "A/B"}) {
		t.Error("valid tree reported as cycle")
	}

	// The folder cap is enforced while validating the template's folders.
	var folders []string
	for i := 0; i <= MaxFolders; i++ {
		folders = append(folders, fmt.Sprintf("f%d", i))
	}
	raw := governanceTemplateBytes(t, folders, governanceProfile("cap", "上限", ""))
	if _, err := ParseTemplateBundle(raw); !errors.Is(err, ErrTooManyFolders) {
		t.Fatalf("expected ErrTooManyFolders, got %v", err)
	}
}

func TestTemplateImportConnectionCap(t *testing.T) {
	st := New(nil)
	full := make([]kafka.ClusterProfile, MaxConnections)
	for i := range full {
		full[i] = governanceProfile(fmt.Sprintf("existing-%d", i), fmt.Sprintf("连接 %d", i), "")
	}
	st.Profiles.Set(full)
	raw := governanceTemplateBytes(t, nil, governanceProfile("new", "新增连接", ""))
	if _, err := st.ApplyTemplateBundle(nil, raw, TemplateSkip); !errors.Is(err, ErrTooManyConnections) {
		t.Fatalf("expected ErrTooManyConnections, got %v", err)
	}
	if len(st.Profiles.Peek()) != MaxConnections {
		t.Errorf("profiles mutated on rejected import: %d", len(st.Profiles.Peek()))
	}
	// Merge does not add a connection, so it stays allowed at the cap.
	mergeProfile := governanceProfile("dup", "连接 5", "")
	mergeProfile.BootstrapServers = "10.9.9.9:9092"
	if _, err := st.ApplyTemplateBundle(nil, governanceTemplateBytes(t, nil, mergeProfile), TemplateMerge); err != nil {
		t.Fatalf("merge at cap: %v", err)
	}
}

func TestTemplateConflictStrategies(t *testing.T) {
	mkTemplate := func() []byte {
		tpl := governanceProfile("tpl-1", "支付集群", "生产/支付")
		tpl.BootstrapServers = "10.20.30.40:9092"
		tpl.ExtraProperties = []kafka.ExtraPropItem{{Key: "fetch.max.bytes", Value: "10485760"}}
		return governanceTemplateBytes(t, []string{"生产/支付"}, tpl)
	}

	t.Run("skip", func(t *testing.T) {
		existing := governanceProfile("keep", "支付集群", "生产/支付")
		st, _ := newV016State(t, existing)
		res, err := st.ApplyTemplateBundle(nil, mkTemplate(), TemplateSkip)
		if err != nil {
			t.Fatalf("apply: %v", err)
		}
		if res.Skipped != 1 || res.Added != 0 || len(st.Profiles.Peek()) != 1 {
			t.Fatalf("result=%+v profiles=%d", res, len(st.Profiles.Peek()))
		}
		if st.Profiles.Peek()[0].BootstrapServers != existing.BootstrapServers {
			t.Error("skip must not modify the existing connection")
		}
	})

	t.Run("rename", func(t *testing.T) {
		existing := governanceProfile("keep", "支付集群", "生产/支付")
		st, _ := newV016State(t, existing)
		res, err := st.ApplyTemplateBundle(nil, mkTemplate(), TemplateRename)
		if err != nil {
			t.Fatalf("apply: %v", err)
		}
		if res.Added != 1 || len(st.Profiles.Peek()) != 2 {
			t.Fatalf("result=%+v profiles=%d", res, len(st.Profiles.Peek()))
		}
		added := st.Profiles.Peek()[1]
		if added.Name != "支付集群 (2)" {
			t.Errorf("renamed to %q", added.Name)
		}
		if added.ID == existing.ID || added.ClientID == existing.ClientID {
			t.Errorf("renamed connection reused identity: %+v", added)
		}
		if added.Folder != "生产/支付" || added.BootstrapServers != "10.20.30.40:9092" {
			t.Errorf("renamed connection shape wrong: %+v", added)
		}
	})

	t.Run("merge keeps identity and credentials", func(t *testing.T) {
		existing := governanceProfile("keep", "支付集群", "生产/支付")
		existing.Env = kafka.EnvProd
		existing.ReadOnly = true
		existing.SASLPassword = "existing-secret"
		existing.KSQLDBPassword = "existing-ksql-secret"
		existing.ExtraProperties = []kafka.ExtraPropItem{
			{Key: "sasl.jaas.config", Value: "jaas-secret-config"},
			{Key: "old.prop", Value: "old"},
		}
		st, store := newV016State(t, existing)
		// Simulate loaded secrets (newV016State saved them separately).
		loaded, err := store.Load()
		if err != nil {
			t.Fatalf("store load: %v", err)
		}
		st.Profiles.Set(loaded.Profiles)

		res, err := st.ApplyTemplateBundle(nil, mkTemplate(), TemplateMerge)
		if err != nil {
			t.Fatalf("apply: %v", err)
		}
		if res.Merged != 1 || len(st.Profiles.Peek()) != 1 {
			t.Fatalf("result=%+v profiles=%d", res, len(st.Profiles.Peek()))
		}
		got := st.Profiles.Peek()[0]
		if got.ID != "keep" || got.Name != "支付集群" || got.Folder != "生产/支付" {
			t.Errorf("merge changed identity: %+v", got)
		}
		if got.Env != kafka.EnvProd || !got.ReadOnly {
			t.Errorf("merge changed env/read-only safety flags: env=%q readonly=%v", got.Env, got.ReadOnly)
		}
		if got.BootstrapServers != "10.20.30.40:9092" {
			t.Errorf("merge did not apply template shape: %q", got.BootstrapServers)
		}
		if got.SASLPassword != "existing-secret" || got.KSQLDBPassword != "existing-ksql-secret" {
			t.Errorf("merge lost stored credentials: sasl=%q ksql=%q", got.SASLPassword, got.KSQLDBPassword)
		}
		hasJaas, hasFetch := false, false
		for _, item := range got.ExtraProperties {
			if item.Key == "sasl.jaas.config" && item.Value == "jaas-secret-config" {
				hasJaas = true
			}
			if item.Key == "fetch.max.bytes" && item.Value == "10485760" {
				hasFetch = true
			}
		}
		if !hasJaas || !hasFetch {
			t.Errorf("merge extras wrong: %+v", got.ExtraProperties)
		}
		// Persisted form still holds the secrets (isolated in credentials.json).
		reloaded, err := store.Load()
		if err != nil {
			t.Fatalf("reload: %v", err)
		}
		if len(reloaded.Profiles) != 1 || reloaded.Profiles[0].SASLPassword != "existing-secret" {
			t.Errorf("persisted merge lost password: %+v", reloaded.Profiles)
		}
	})
}

func TestTemplateImportIntoBaseFolder(t *testing.T) {
	tpl := governanceProfile("tpl", "子连接", "支付/核心")
	raw := governanceTemplateBytes(t, []string{"支付/核心"}, tpl)
	st := New(nil)
	st.Prefs.Set(storage.Preferences{ConnectionFolders: []string{"生产", "生产/支付"}})

	preview, err := st.PreviewTemplateImport(mustParseTemplate(t, raw), "生产")
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	if preview.Total != 1 || preview.Conflicts != 0 || len(preview.FoldersToCreate) != 1 {
		t.Errorf("unexpected preview: %+v", preview)
	}
	res, err := st.ApplyTemplateBundleAt(nil, raw, TemplateSkip, "生产")
	if err != nil {
		t.Fatalf("apply at folder: %v", err)
	}
	if res.Added != 1 {
		t.Fatalf("result=%+v", res)
	}
	got := st.Profiles.Peek()[0]
	if got.Folder != "生产/支付/核心" {
		t.Errorf("rebased folder = %q", got.Folder)
	}
	for _, want := range []string{"生产/支付/核心", "生产/支付/核心"} {
		found := false
		for _, f := range st.FolderList() {
			if f == want {
				found = true
			}
		}
		if !found {
			t.Errorf("folder %q missing after import: %v", want, st.FolderList())
		}
	}

	// Rebasing under a depth-2 folder would exceed the 3-level cap.
	if _, err := st.ApplyTemplateBundleAt(nil, raw, TemplateSkip, "生产/支付"); err == nil {
		t.Fatal("over-depth rebased import must be rejected")
	}
	// Importing into a folder that does not exist is rejected.
	if _, err := st.ApplyTemplateBundleAt(nil, raw, TemplateSkip, "不存在/目录"); err == nil {
		t.Fatal("missing target folder must be rejected")
	}
}

func mustParseTemplate(t *testing.T, raw []byte) *TemplateBundle {
	t.Helper()
	b, err := ParseTemplateBundle(raw)
	if err != nil {
		t.Fatalf("ParseTemplateBundle: %v", err)
	}
	return b
}

func TestCorruptTemplateTolerance(t *testing.T) {
	st, store := newV016State(t, governanceProfile("keep", "保留", ""))
	before := len(st.Profiles.Peek())
	cases := []struct {
		name string
		raw  []byte
	}{
		{"empty", []byte("   ")},
		{"garbage", []byte("not json at all")},
		{"truncated", []byte(`{"kind":"kafkaduo-connection-template","connections":[{"name":"x"`)},
		{"wrong-kind", []byte(`{"kind":"some-other-app","connections":[{"name":"x","bootstrap_servers":"a:1"}]}`)},
		{"empty-connections", []byte(`{"kind":"kafkaduo-connection-template","connections":[]}`)},
		{"no-connections-field", []byte(`{"kind":"kafkaduo-connection-template"}`)},
		{"duplicate-name", governanceTemplateBytes(t, nil,
			governanceProfile("a", "同名", ""), governanceProfile("b", "同名", ""))},
		{"invalid-env", func() []byte {
			p := governanceProfile("bad-env", "坏环境", "")
			p.Env = "moon"
			return governanceTemplateBytes(t, nil, p)
		}()},
		{"invalid-json-types", []byte(`{"kind":"kafkaduo-connection-template","connections":"oops"}`)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := st.ApplyTemplateBundle(nil, tc.raw, TemplateSkip); err == nil {
				t.Fatalf("corrupt template %q should be rejected", tc.name)
			}
			if len(st.Profiles.Peek()) != before {
				t.Fatalf("corrupt template mutated profiles")
			}
			if _, err := store.Load(); err != nil {
				t.Fatalf("store damaged by corrupt template: %v", err)
			}
		})
	}

	// A plain array of connections is tolerated for hand-written templates.
	raw := []byte(`[{"name":"手写连接","bootstrap_servers":"10.0.0.5:9092","client_id":"manual-1"}]`)
	b, err := ParseTemplateBundle(raw)
	if err != nil {
		t.Fatalf("plain array template: %v", err)
	}
	if len(b.Connections) != 1 || b.Connections[0].Name != "手写连接" {
		t.Errorf("plain array parsed wrong: %+v", b.Connections)
	}
}
