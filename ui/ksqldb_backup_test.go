// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

// ksqlUI mock server: enough of the ksqlDB REST API for the UI tests.
func newKSQLUIServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/info":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"KsqlServerInfo":{"version":"7.4.0","kafkaClusterId":"lkc-ui","ksqlServiceId":"sr-ui","serverStatus":"RUNNING"}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/ksql":
			var body struct {
				Ksql string `json:"ksql"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			w.Header().Set("Content-Type", "application/vnd.ksql.v1+json; charset=utf-8")
			switch strings.TrimSpace(body.Ksql) {
			case "SHOW STREAMS;":
				_, _ = w.Write([]byte(`[{"@type":"streams","streams":[{"name":"ORDERS","topic":"orders","keyFormat":"KAFKA","valueFormat":"JSON"},{"name":"EVENTS","topic":"events","keyFormat":"KAFKA","valueFormat":"AVRO","isWindowed":true}]}]`))
			case "SHOW TABLES;":
				_, _ = w.Write([]byte(`[{"@type":"tables","tables":[{"name":"USERS","topic":"users","keyFormat":"KAFKA","valueFormat":"JSON"}]}]`))
			case "SHOW QUERIES;":
				_, _ = w.Write([]byte(`[{"@type":"queries","queries":[{"id":"CTAS_USERS_1","queryString":"CREATE TABLE USERS AS SELECT * FROM RAW_USERS EMIT CHANGES;","sinks":["USERS"],"state":"RUNNING","queryType":"PERSISTENT"}]}]`))
			case "SHOW TOPICS;":
				_, _ = w.Write([]byte(`[{"@type":"topics","topics":[{"name":"orders","description":"Orders topic","partitions":3,"replicas":1}]}]`))
			case "DESCRIBE ORDERS;":
				_, _ = w.Write([]byte(`[{"@type":"sourceDescription","sourceDescription":{"name":"ORDERS","type":"STREAM","topic":"orders","keyFormat":"KAFKA","valueFormat":"JSON","extended":true,"fields":[{"name":"ORDER_ID","type":"BIGINT"},{"name":"AMOUNT","type":"DOUBLE"}],"readQueries":["SELECT * FROM ORDERS EMIT CHANGES;"]}}]`))
			case "DESCRIBE USERS;":
				_, _ = w.Write([]byte(`[{"@type":"sourceDescription","sourceDescription":{"name":"USERS","type":"TABLE","topic":"users","keyFormat":"KAFKA","valueFormat":"JSON","fields":[{"name":"USER_ID","type":"BIGINT"}]}}]`))
			default:
				_, _ = w.Write([]byte(`[]`))
			}
		case r.Method == http.MethodPost && r.URL.Path == "/query":
			w.Header().Set("Content-Type", "application/vnd.ksql.v1+json; charset=utf-8")
			_, _ = w.Write([]byte(`{"header":{"queryId":"Q1","schema":"` + "`ROWKEY` STRING, `ID` BIGINT, `NAME` STRING" + `"}}` + "\n"))
			_, _ = w.Write([]byte(`{"row":{"columns":["k1", 1, "alice"]}}` + "\n"))
			_, _ = w.Write([]byte(`{"row":{"columns":["k2", 2, "bob"]}}` + "\n"))
			_, _ = w.Write([]byte(`{"finalMessage":"Query terminated"}` + "\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestBackupDialogPlaintextAndEncrypted drives the sidebar 备份 button: with no
// key the backup is plaintext JSON, after configuring a key the new backup is
// post-quantum encrypted and listed as such.
func TestBackupDialogPlaintextAndEncrypted(t *testing.T) {
	st := newTestState(t, sampleProfile())
	// Keep the automatic scheduler from creating a backup mid-test.
	prefs := st.Prefs.Peek()
	disabled := false
	prefs.BackupAuto = &disabled
	st.Prefs.Set(prefs)

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if tt.HasText("备份") || tt.HasText("恢复") {
		t.Errorf("sidebar should no longer host 备份/恢复, they moved to settings; texts=%q", tt.Texts())
	}
	if tt.HasText("导入") || tt.HasText("导出") {
		t.Errorf("legacy 导入/导出 buttons should be gone; texts=%q", tt.Texts())
	}
	openBackupFromSettings := func() {
		t.Helper()
		if err := tt.Click("打开设置"); err != nil {
			t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if err := tt.Click("通用"); err != nil {
			t.Fatalf("open general category: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		scrollSettingsTo(t, tt, "立即备份")
		if err := tt.Click("备份"); err != nil {
			t.Fatalf("open backup dialog from settings: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
	}
	openBackupFromSettings()
	for _, want := range []string{"最近备份", "未配置备份密钥", "自动备份：已关闭 · 间隔 24 小时 · 保留 7 份", "立即备份", "另存为 JSON…", "打开备份目录", "备份目录"} {
		if !tt.HasText(want) {
			t.Errorf("backup dialog missing %q; texts=%q", want, tt.Texts())
		}
	}

	if err := tt.Click("立即备份"); err != nil {
		t.Fatalf("click 立即备份: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "plaintext backup created", func() bool {
		list, err := st.Store.ListBackups()
		return err == nil && len(list) == 1
	})
	list, err := st.Store.ListBackups()
	if err != nil {
		t.Fatal(err)
	}
	if list[0].Encrypted {
		t.Errorf("backup without key should be plaintext: %+v", list[0])
	}
	raw, err := os.ReadFile(list[0].Path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "127.0.0.1:9092") {
		t.Errorf("plaintext backup missing profile data: %s", raw)
	}
	waitFor(t, tt, "plaintext backup notice", func() bool {
		return tt.HasText("已备份到") && tt.HasText("明文")
	})

	if err := tt.Click("关闭"); err != nil {
		t.Fatalf("close backup dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	// Configure a backup key and open the dialog again.
	st.SetBackupKey(nil, "ui-post-quantum-key")
	tt.Frame()
	openBackupFromSettings()
	if !tt.HasText("✓ 已配置备份密钥：敏感内容使用 ML-KEM-768 + AES-256-GCM 后量子加密保存") {
		t.Errorf("backup dialog missing configured-key notice; texts=%q", tt.Texts())
	}
	if err := tt.Click("立即备份"); err != nil {
		t.Fatalf("click 立即备份 (encrypted): %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "encrypted backup created", func() bool {
		latest, ok := st.Store.LatestBackup()
		return ok && latest.Encrypted
	})
	latest, _ := st.Store.LatestBackup()
	raw, err = os.ReadFile(latest.Path)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"127.0.0.1:9092", "ui-post-quantum-key"} {
		if strings.Contains(string(raw), secret) {
			t.Errorf("encrypted backup leaked %q", secret)
		}
	}
	waitFor(t, tt, "encrypted backup label", func() bool {
		return tt.HasText("后量子加密") && tt.HasText("明文")
	})
	checkClean(t, tt)
}

// TestRestoreDialogReplacesConnections restores a pasted backup JSON through
// the 恢复 dialog and verifies the workspace switches to the restored data
// without auto-connecting.
func TestRestoreDialogReplacesConnections(t *testing.T) {
	st := newTestState(t, sampleProfile())
	prefs := st.Prefs.Peek()
	prefs.ActiveProfileID = "conn-test"
	disabled := false
	prefs.BackupAuto = &disabled
	st.Prefs.Set(prefs)

	restored := kafka.NewProfile()
	restored.ID = "restored-ui"
	restored.Name = "恢复集群"
	restored.BootstrapServers = "10.1.2.3:9092"
	restored.ClientID = "kafkaduo-restored"
	restored.SASLPassword = "restored-secret"
	raw, err := storage.CreateBackup(storage.BackupData{
		Profiles: []kafka.ClusterProfile{restored},
		Preferences: storage.Preferences{
			ActiveProfileID: "restored-ui",
			AutoConnect:     true,
			Theme:           "dark",
			LastTopic:       map[string]string{},
		},
	}, "", "0.1.1", time.Now())
	if err != nil {
		t.Fatal(err)
	}

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("通用"); err != nil {
		t.Fatalf("open general category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "立即备份")
	if err := tt.Click("恢复"); err != nil {
		t.Fatalf("open restore dialog from settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"恢复备份", "备份 JSON", "备份解密密钥", "从文件选择…", "恢复并覆盖当前配置"} {
		if !tt.HasText(want) {
			t.Errorf("restore dialog missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Focus("备份 JSON"); err != nil {
		t.Fatalf("focus backup JSON: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type(string(raw))
	tt.Frame()
	if err := tt.Click("恢复并覆盖当前配置"); err != nil {
		t.Fatalf("click restore: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "profiles restored", func() bool {
		got := st.Profiles.Peek()
		return len(got) == 1 && got[0].ID == "restored-ui"
	})
	got := st.Profiles.Peek()[0]
	if got.Name != "恢复集群" || got.SASLPassword != "restored-secret" {
		t.Errorf("restored profile = %+v", got)
	}
	if st.ActiveProfileID.Peek() != "restored-ui" {
		t.Errorf("active profile = %q, want restored-ui", st.ActiveProfileID.Peek())
	}
	if st.Prefs.Peek().AutoConnect {
		t.Error("AutoConnect should be forced off after restoring a backup")
	}
	if st.Prefs.Peek().Theme != "dark" {
		t.Errorf("theme after restore = %q, want dark", st.Prefs.Peek().Theme)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Profiles) != 1 || loaded.Profiles[0].SASLPassword != "restored-secret" {
		t.Errorf("persisted restored profile = %+v", loaded.Profiles)
	}
	// Dialog closes after a successful restore.
	tt.Frame()
	if tt.HasText("恢复并覆盖当前配置") {
		t.Errorf("restore dialog still open after restore; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestSettingsStartupAndBackupSection edits the new 启动行为 / 备份与恢复
// settings and verifies they persist and drive an encrypted backup.
func TestSettingsStartupAndBackupSection(t *testing.T) {
	st := newTestState(t, sampleProfile())
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("通用"); err != nil {
		t.Fatalf("open general category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"启动行为", "启动时自动连接上次活跃连接（默认关闭）", "侧边栏隐藏内部 Topic（如 __consumer_offsets）"} {
		if !tt.HasText(want) {
			t.Errorf("settings missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("消费者与 Topics"); err != nil {
		t.Fatalf("open topics category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "默认分区数")
	for _, want := range []string{"创建 Topic 默认值", "默认分区数", "默认副本因子"} {
		if !tt.HasText(want) {
			t.Errorf("settings missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("通用"); err != nil {
		t.Fatalf("reopen general category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	// Defaults: auto-connect off, auto-backup on.
	if st.Prefs.Peek().AutoConnect || !st.Prefs.Peek().BackupAutoEnabled() {
		t.Fatalf("unexpected defaults: %+v", st.Prefs.Peek())
	}

	scrollSettingsTo(t, tt, "启动时自动连接上次活跃连接（默认关闭）")
	if err := tt.Click("启动时自动连接上次活跃连接（默认关闭）"); err != nil {
		t.Fatalf("toggle auto connect: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "自动备份间隔")
	for _, want := range []string{"自动备份间隔（小时）", "备份保留份数", "启用自动备份（默认开启）", "备份加密密钥"} {
		if !tt.HasText(want) {
			t.Errorf("backup settings missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("自动备份间隔"); err != nil {
		t.Fatalf("focus backup interval: %v (texts=%q)", err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("12")
	tt.Frame()
	scrollSettingsTo(t, tt, "备份保留份数")
	if err := tt.Click("备份保留份数"); err != nil {
		t.Fatalf("focus backup keep: %v (texts=%q)", err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("5")
	scrollSettingsTo(t, tt, "备份加密密钥")
	if err := tt.Click("备份加密密钥"); err != nil {
		t.Fatalf("focus backup key: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("settings-ui-key")
	tt.Frame()
	scrollSettingsTo(t, tt, "立即备份")
	if err := tt.Click("立即备份"); err != nil {
		t.Fatalf("click 立即备份 in settings: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "backup created from settings", func() bool {
		latest, ok := st.Store.LatestBackup()
		return ok && latest.Encrypted
	})
	if !tt.HasText("已备份到") {
		t.Errorf("settings backup notice missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	prefs := st.Prefs.Peek()
	if !prefs.AutoConnect || prefs.BackupIntervalHours != 12 || prefs.BackupKeep != 5 {
		t.Errorf("prefs = %+v", prefs)
	}
	if got := st.BackupKey.Peek(); got != "settings-ui-key" {
		t.Errorf("backup key = %q", got)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if loaded.BackupKey != "settings-ui-key" || !loaded.Preferences.AutoConnect || loaded.Preferences.BackupIntervalHours != 12 || loaded.Preferences.BackupKeep != 5 {
		t.Errorf("persisted prefs = %+v key=%q", loaded.Preferences, loaded.BackupKey)
	}
	// The encrypted backup decrypts with the configured key and carries the profile.
	latest, _ := st.Store.LatestBackup()
	raw, err := os.ReadFile(latest.Path)
	if err != nil {
		t.Fatal(err)
	}
	_, data, err := storage.ParseBackup(raw, "settings-ui-key")
	if err != nil {
		t.Fatalf("decrypt settings backup: %v", err)
	}
	if len(data.Profiles) != 1 || data.Profiles[0].ID != "conn-test" {
		t.Errorf("backup profiles = %+v", data.Profiles)
	}
	checkClean(t, tt)
}

// TestKSQLDBViewBrowseConsoleHistory exercises the ksqlDB tab end to end
// against a mock ksqlDB REST server: browse streams/tables/queries/topics,
// inspect details, run SQL (table + streaming), and review/clear history.
func TestKSQLDBViewBrowseConsoleHistory(t *testing.T) {
	srv := newKSQLUIServer(t)

	p := sampleProfile()
	p.KSQLDBURL = srv.URL
	p.KSQLDBUsername = "ksql-user"
	p.KSQLDBPassword = "ksql-pass"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if !tt.HasText("对象浏览") {
		t.Fatalf("sidebar missing ksqlDB row; texts=%q", tt.Texts())
	}
	if err := tt.Click("对象浏览"); err != nil {
		t.Fatalf("open ksqlDB tab: %v (texts=%q)", err, tt.Texts())
	}
	krt := st.KSQLDBFor(p.ID)
	waitFor(t, tt, "ksqlDB objects loaded", func() bool {
		return krt.Loaded.Peek() && !krt.Loading.Peek() && len(krt.Streams.Peek()) == 2 && len(krt.Tables.Peek()) == 1 && len(krt.Queries.Peek()) == 1 && len(krt.Topics.Peek()) == 1
	})
	if !tt.HasText("2 Streams · 1 Tables · 1 Queries") {
		t.Errorf("sidebar ksqlDB summary missing; texts=%q", tt.Texts())
	}
	if !tt.HasText("ORDERS") || !tt.HasText("EVENTS") {
		t.Errorf("streams list missing; texts=%q", tt.Texts())
	}
	if !tt.HasText("v7.4.0") || !tt.HasText("RUNNING") {
		t.Errorf("ksqlDB info missing; texts=%q", tt.Texts())
	}

	// Stream detail (DESCRIBE).
	if err := tt.Click("ORDERS"); err != nil {
		t.Fatalf("select stream ORDERS: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "stream detail loaded", func() bool {
		return krt.Detail.Peek() != nil && krt.Detail.Peek().Name == "ORDERS"
	})
	tt.Frame()
	for _, want := range []string{"字段（2）", "ORDER_ID", "BIGINT", "AMOUNT", "DOUBLE", "读取查询（1）"} {
		if !tt.HasText(want) {
			t.Errorf("stream detail missing %q; texts=%q", want, tt.Texts())
		}
	}

	// Tables list + detail.
	if err := tt.Click("Tables"); err != nil {
		t.Fatalf("switch to Tables: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("USERS") {
		t.Errorf("tables list missing USERS; texts=%q", tt.Texts())
	}
	if err := tt.Click("USERS"); err != nil {
		t.Fatalf("select table USERS: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "table detail loaded", func() bool {
		return krt.Detail.Peek() != nil && krt.Detail.Peek().Name == "USERS"
	})
	tt.Frame()
	if !tt.HasText("USER_ID") || !tt.HasText("字段（1）") {
		t.Errorf("table detail missing; texts=%q", tt.Texts())
	}

	// Queries list + detail.
	if err := tt.Click("Queries"); err != nil {
		t.Fatalf("switch to Queries: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("CTAS_USERS_1") {
		t.Errorf("queries list missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("CTAS_USERS_1"); err != nil {
		t.Fatalf("select query: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"Query CTAS_USERS_1", "PERSISTENT", "CREATE TABLE USERS AS SELECT * FROM RAW_USERS EMIT CHANGES;"} {
		if !tt.HasText(want) {
			t.Errorf("query detail missing %q; texts=%q", want, tt.Texts())
		}
	}

	// Topics list + detail.
	if err := tt.Click("Topics"); err != nil {
		t.Fatalf("switch to Topics: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("orders") {
		t.Errorf("topics list missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("select topic: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"打开 Topic 标签页", "分区数", "副本数", "Orders topic"} {
		if !tt.HasText(want) {
			t.Errorf("topic detail missing %q; texts=%q", want, tt.Texts())
		}
	}

	// SQL console: non-streaming SHOW STREAMS; returns a table.
	if err := tt.Click("SQL 控制台"); err != nil {
		t.Fatalf("switch to SQL console: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Focus("ksqlDB SQL"); err != nil {
		t.Fatalf("focus SQL editor: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("SHOW STREAMS;")
	if err := tt.Click("运行"); err != nil {
		t.Fatalf("run SHOW STREAMS: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "SHOW STREAMS result", func() bool {
		return !krt.Running.Peek() && len(krt.Rows.Peek()) == 2 && len(krt.Columns.Peek()) == 5
	})
	tt.Frame()
	if !tt.HasText("执行成功") || !tt.HasText("ORDERS") {
		t.Errorf("SHOW STREAMS result missing; texts=%q", tt.Texts())
	}
	hist := st.KSQLHistory.Peek()
	if len(hist) != 1 || hist[0].Status != state.KSQLStatusSuccess || hist[0].Rows != 2 || hist[0].SQL != "SHOW STREAMS;" {
		t.Errorf("history after SHOW STREAMS = %+v", hist)
	}

	// Streaming SELECT goes through /query and appends rows live.
	if err := tt.Focus("ksqlDB SQL"); err != nil {
		t.Fatalf("focus SQL editor again: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("SELECT * FROM ORDERS EMIT CHANGES;")
	if err := tt.Click("运行"); err != nil {
		t.Fatalf("run streaming SELECT: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "streaming result rows", func() bool {
		return !krt.Running.Peek() && len(krt.Rows.Peek()) == 2 && krt.QueryID.Peek() == "Q1"
	})
	tt.Frame()
	if cols := krt.Columns.Peek(); len(cols) != 3 || cols[0] != "ROWKEY" || cols[2] != "NAME" {
		t.Errorf("streaming columns = %q", cols)
	}
	if rows := krt.Rows.Peek(); rows[0].Values[2] != "alice" || rows[1].Values[2] != "bob" {
		t.Errorf("streaming rows = %+v", rows)
	}
	if !tt.HasText("queryId: Q1") || !tt.HasText("alice") || !tt.HasText("bob") {
		t.Errorf("streaming result UI missing; texts=%q", tt.Texts())
	}
	if !tt.HasText("查询日志") {
		t.Errorf("query log panel missing; texts=%q", tt.Texts())
	}
	waitFor(t, tt, "streaming history recorded", func() bool {
		hist := st.KSQLHistory.Peek()
		return len(hist) == 2 && hist[0].Status == state.KSQLStatusSuccess && hist[0].Rows == 2
	})
	hist = st.KSQLHistory.Peek()
	if hist[0].SQL != "SELECT * FROM ORDERS EMIT CHANGES;" {
		t.Errorf("streaming history SQL = %q", hist[0].SQL)
	}
	// History is persisted to the config directory.
	persisted, err := st.Store.LoadKSQLHistory()
	if err != nil || len(persisted) != 2 {
		t.Errorf("persisted ksql history = %d err=%v", len(persisted), err)
	}

	// History & logs pane.
	if err := tt.Click("历史与日志"); err != nil {
		t.Fatalf("switch to history: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"最近 2 条查询记录", "载入到控制台", "成功", "SELECT * FROM ORDERS EMIT CHANGES;", "SHOW STREAMS;"} {
		if !tt.HasText(want) {
			t.Errorf("history pane missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("清空历史"); err != nil {
		t.Fatalf("clear history: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "history cleared", func() bool {
		return len(st.KSQLHistory.Peek()) == 0
	})
	tt.Frame()
	if !tt.HasText("暂无查询历史") {
		t.Errorf("history empty hint missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestKSQLDBReadOnlyBlocksWriteInConsole verifies a read-only connection
// shows the read-only badge in the ksqlDB tab and cannot run mutating SQL
// from the console, while read-only queries still work.
func TestKSQLDBReadOnlyBlocksWriteInConsole(t *testing.T) {
	srv := newKSQLUIServer(t)
	p := sampleProfile()
	p.ReadOnly = true
	p.KSQLDBURL = srv.URL
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	if err := tt.Click("对象浏览"); err != nil {
		t.Fatalf("open ksqlDB tab: %v (texts=%q)", err, tt.Texts())
	}
	krt := st.KSQLDBFor(p.ID)
	waitFor(t, tt, "ksqlDB objects loaded", func() bool {
		return krt.Loaded.Peek() && !krt.Loading.Peek()
	})
	if !tt.HasText("只读") {
		t.Errorf("read-only badge missing in ksqlDB header; texts=%q", tt.Texts())
	}
	if err := tt.Click("SQL 控制台"); err != nil {
		t.Fatalf("switch to SQL console: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	const hint = "只读模式已开启：仅允许 SELECT / SHOW / DESCRIBE / EXPLAIN 等只读查询，写命令已禁用"
	if !tt.HasText(hint) {
		t.Fatalf("read-only console hint missing; texts=%q", tt.Texts())
	}
	if err := tt.Focus("ksqlDB SQL"); err != nil {
		t.Fatalf("focus SQL editor: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("DROP STREAM ORDERS;")
	tt.Frame()
	if err := tt.Click("运行"); err != nil {
		t.Fatalf("click disabled run: %v", err)
	}
	tt.Frame()
	if krt.Running.Peek() || len(krt.Rows.Peek()) != 0 || len(st.KSQLHistory.Peek()) != 0 {
		t.Fatalf("read-only write SQL ran: running=%v rows=%d history=%d",
			krt.Running.Peek(), len(krt.Rows.Peek()), len(st.KSQLHistory.Peek()))
	}

	// Read-only query is still allowed.
	if err := tt.Focus("ksqlDB SQL"); err != nil {
		t.Fatalf("refocus SQL editor: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Type("SHOW STREAMS;")
	tt.Frame()
	if err := tt.Click("运行"); err != nil {
		t.Fatalf("run SHOW STREAMS: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "SHOW STREAMS result", func() bool {
		return !krt.Running.Peek() && len(krt.Rows.Peek()) == 2
	})
	tt.Frame()
	if !tt.HasText("执行成功") || !tt.HasText("ORDERS") {
		t.Errorf("SHOW STREAMS result missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}
