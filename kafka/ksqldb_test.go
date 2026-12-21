// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestValidateKSQLDBURL(t *testing.T) {
	valid := []string{
		"http://localhost:8088",
		"https://ksqldb.example.com:8088",
		"http://127.0.0.1:8088/",
		" https://ksql.internal ",
	}
	for _, raw := range valid {
		if err := ValidateKSQLDBURL(raw); err != nil {
			t.Errorf("ValidateKSQLDBURL(%q) = %v, want nil", raw, err)
		}
	}
	invalid := []string{
		"",
		"localhost:8088",
		"ftp://localhost:8088",
		"http://",
		"http://:8088",
		"not a url",
	}
	for _, raw := range invalid {
		if err := ValidateKSQLDBURL(raw); err == nil {
			t.Errorf("ValidateKSQLDBURL(%q) = nil, want error", raw)
		}
	}
}

func TestClusterProfileKSQLDBConfig(t *testing.T) {
	p := NewProfile()
	p.Name = "ksql 测试"
	p.BootstrapServers = "127.0.0.1:9092"
	p.KSQLDBURL = "  http://localhost:8088/  "
	p.KSQLDBUsername = " alice "
	p.KSQLDBPassword = "secret"
	p.KSQLDBInsecureSkipVerify = true
	if !p.HasKSQLDB() {
		t.Fatal("HasKSQLDB() = false, want true")
	}
	p.Normalize()
	if p.KSQLDBURL != "http://localhost:8088" || p.KSQLDBUsername != "alice" {
		t.Errorf("normalized profile ksql fields = %q / %q", p.KSQLDBURL, p.KSQLDBUsername)
	}
	cfg := p.KSQLDBConfig()
	if cfg.URL != "http://localhost:8088" || cfg.Username != "alice" || cfg.Password != "secret" || !cfg.InsecureSkipVerify {
		t.Errorf("KSQLDBConfig() = %+v", cfg)
	}
	if err := p.Validate(); err != nil {
		t.Errorf("Validate() = %v, want nil", err)
	}
	p.KSQLDBURL = "ftp://localhost:8088"
	if err := p.Validate(); err == nil {
		t.Error("Validate() with bad ksqlDB URL = nil, want error")
	}
	empty := NewProfile()
	if empty.HasKSQLDB() {
		t.Error("empty profile HasKSQLDB() = true")
	}
}

// ksqlMockServer emulates the ksqlDB REST endpoints used by KafkaDuo.
type ksqlMockServer struct {
	t        *testing.T
	user     string
	pass     string
	mu       sync.Mutex
	requests []string
	srv      *httptest.Server
}

func newKsqlMockServer(t *testing.T, user, pass string) *ksqlMockServer {
	t.Helper()
	m := &ksqlMockServer{t: t, user: user, pass: pass}
	m.srv = httptest.NewServer(http.HandlerFunc(m.handle))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *ksqlMockServer) recorded() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.requests...)
}

func (m *ksqlMockServer) handle(w http.ResponseWriter, r *http.Request) {
	if m.user != "" || m.pass != "" {
		u, p, ok := r.BasicAuth()
		if !ok || u != m.user || p != m.pass {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"message":"Unauthorized"}`))
			return
		}
	}
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/info":
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"KsqlServerInfo":{"version":"7.4.0","kafkaClusterId":"lkc-123","ksqlServiceId":"sr-456","serverStatus":"RUNNING"}}`))
	case r.Method == http.MethodGet && r.URL.Path == "/healthcheck":
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"isHealthy":true}`))
	case r.Method == http.MethodPost && r.URL.Path == "/ksql":
		if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/vnd.ksql.v1+json") {
			m.t.Errorf("POST /ksql Content-Type = %q", r.Header.Get("Content-Type"))
		}
		var body struct {
			Ksql              string            `json:"ksql"`
			StreamsProperties map[string]string `json:"streamsProperties"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			m.t.Errorf("decode /ksql body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		m.mu.Lock()
		m.requests = append(m.requests, body.Ksql)
		m.mu.Unlock()
		w.Header().Set("Content-Type", "application/vnd.ksql.v1+json; charset=utf-8")
		_, _ = w.Write([]byte(m.ksqlResponse(body.Ksql)))
	case r.Method == http.MethodPost && r.URL.Path == "/query":
		m.mu.Lock()
		var body struct {
			Ksql string `json:"ksql"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.requests = append(m.requests, body.Ksql)
		m.mu.Unlock()
		w.Header().Set("Content-Type", "application/vnd.ksql.v1+json; charset=utf-8")
		flusher, _ := w.(http.Flusher)
		lines := []string{
			`{"header":{"queryId":"Q1","schema":"` + "`ROWKEY` STRING, `ID` BIGINT, `NAME` STRING" + `"}}`,
			`{"row":{"columns":["k1", 1, "alice"]}}`,
			`{"row":{"columns":["k2", 2, "bob"]}}`,
			`{"finalMessage":"Query terminated"}`,
		}
		for _, ln := range lines {
			_, _ = w.Write([]byte(ln + "\n"))
			if flusher != nil {
				flusher.Flush()
			}
		}
	default:
		http.NotFound(w, r)
	}
}

func (m *ksqlMockServer) ksqlResponse(sql string) string {
	switch strings.TrimSpace(sql) {
	case "SHOW STREAMS;":
		return `[{"@type":"streams","streams":[{"name":"ORDERS","topic":"orders","keyFormat":"KAFKA","valueFormat":"JSON","isWindowed":false},{"name":"EVENTS","topic":"events","keyFormat":"KAFKA","valueFormat":"AVRO","isWindowed":true}]}]`
	case "SHOW TABLES;":
		return `[{"@type":"tables","tables":[{"name":"USERS","topic":"users","keyFormat":"KAFKA","valueFormat":"JSON","isWindowed":false}]}]`
	case "SHOW QUERIES;":
		return `[{"@type":"queries","queries":[{"id":"CTAS_USERS_1","queryString":"CREATE TABLE USERS AS SELECT * FROM RAW_USERS EMIT CHANGES;","sinks":["USERS"],"state":"RUNNING","queryType":"PERSISTENT","schema":"` + "`ROWTIME` BIGINT, `ROWKEY` STRING" + `","statusCount":{"RUNNING":1},"stats":"running"}]}]`
	case "SHOW TOPICS;":
		return `[{"@type":"topics","topics":[{"name":"orders","description":"Orders topic","partitions":3,"replicas":1}]}]`
	case "DESCRIBE ORDERS;":
		return `[{"@type":"sourceDescription","sourceDescription":{"name":"ORDERS","type":"STREAM","topic":"orders","keyFormat":"KAFKA","valueFormat":"JSON","timestamp":"","statistics":"","extended":true,"fields":[{"name":"ORDER_ID","type":"BIGINT","schema":{}},{"name":"AMOUNT","type":"DOUBLE","schema":{"type":"DOUBLE"}}],"readQueries":[{"queryString":"SELECT * FROM ORDERS EMIT CHANGES;"}],"writeQueries":["CSAS_ORDERS_1"]}}]`
	case "DESCRIBE `my table`;":
		return `[{"@type":"sourceDescription","sourceDescription":{"name":"my-table","type":"TABLE","topic":"my-table-topic","keyFormat":"KAFKA","valueFormat":"JSON","fields":[]}}]`
	case "SHOW PROPERTIES;":
		return `[{"@type":"properties","properties":[{"name":"ksql.streams.auto.offset.reset","scope":"SERVER","value":"earliest"}]}]`
	case "CREATE STREAM FOO (ID BIGINT) WITH (KAFKA_TOPIC='foo', VALUE_FORMAT='JSON');":
		return `[{"@type":"currentStatus","statementText":"CREATE STREAM FOO","commandStatus":{"status":"SUCCESS","message":"Stream created and running","queryId":null}}]`
	case "BAD SQL;":
		return `[{"@type":"error","error_code":40001,"message":"Line 1:1: syntax error at 'BAD'"}]`
	default:
		return `[]`
	}
}

func TestKSQLDBClientInfoHealthAndAuth(t *testing.T) {
	mock := newKsqlMockServer(t, "alice", "s3cret")
	client, err := NewKSQLDBClient(KSQLDBConfig{
		URL:      mock.srv.URL + "/",
		Username: "alice",
		Password: "s3cret",
	})
	if err != nil {
		t.Fatal(err)
	}
	if client.BaseURL() != mock.srv.URL {
		t.Errorf("BaseURL() = %q, want %q", client.BaseURL(), mock.srv.URL)
	}
	info, err := client.Info(context.Background())
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	if info.Version != "7.4.0" || info.KafkaClusterID != "lkc-123" || info.KSQLServiceID != "sr-456" || info.ServerStatus != "RUNNING" {
		t.Errorf("Info = %+v", info)
	}
	healthy, err := client.Health(context.Background())
	if err != nil || !healthy {
		t.Fatalf("Health = %v, %v", healthy, err)
	}

	bad, err := NewKSQLDBClient(KSQLDBConfig{URL: mock.srv.URL, Username: "alice", Password: "wrong"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bad.Info(context.Background()); err == nil || !strings.Contains(err.Error(), "认证失败") {
		t.Fatalf("Info with wrong password err = %v, want auth failure", err)
	}
	if _, err := NewKSQLDBClient(KSQLDBConfig{URL: "ftp://x"}); err == nil {
		t.Fatal("NewKSQLDBClient(ftp) = nil error")
	}
}

func TestKSQLDBClientListsAndDescribe(t *testing.T) {
	mock := newKsqlMockServer(t, "", "")
	client, err := NewKSQLDBClient(KSQLDBConfig{URL: mock.srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	streams, err := client.ListStreams(ctx)
	if err != nil {
		t.Fatalf("ListStreams: %v", err)
	}
	if len(streams) != 2 || streams[0].Name != "ORDERS" || streams[0].Topic != "orders" || streams[0].Kind != "STREAM" || streams[0].ValueFormat != "JSON" || streams[0].IsWindowed || !streams[1].IsWindowed {
		t.Errorf("streams = %+v", streams)
	}
	tables, err := client.ListTables(ctx)
	if err != nil {
		t.Fatalf("ListTables: %v", err)
	}
	if len(tables) != 1 || tables[0].Name != "USERS" || tables[0].Kind != "TABLE" {
		t.Errorf("tables = %+v", tables)
	}
	queries, err := client.ListQueries(ctx)
	if err != nil {
		t.Fatalf("ListQueries: %v", err)
	}
	if len(queries) != 1 || queries[0].ID != "CTAS_USERS_1" || queries[0].State != "RUNNING" || queries[0].QueryType != "PERSISTENT" || len(queries[0].Sinks) != 1 || queries[0].Sinks[0] != "USERS" || queries[0].StatusCount["RUNNING"] != 1 {
		t.Errorf("queries = %+v", queries)
	}
	topics, err := client.ListTopics(ctx)
	if err != nil {
		t.Fatalf("ListTopics: %v", err)
	}
	if len(topics) != 1 || topics[0].Name != "orders" || topics[0].Partitions != 3 || topics[0].Replicas != 1 || topics[0].Description != "Orders topic" {
		t.Errorf("topics = %+v", topics)
	}

	detail, err := client.Describe(ctx, "STREAM", "ORDERS")
	if err != nil {
		t.Fatalf("Describe ORDERS: %v", err)
	}
	if detail.Name != "ORDERS" || detail.Kind != "STREAM" || detail.Topic != "orders" || detail.ValueFormat != "JSON" || !detail.Extended {
		t.Errorf("detail = %+v", detail)
	}
	if len(detail.Fields) != 2 || detail.Fields[0].Name != "ORDER_ID" || detail.Fields[1].Type != "DOUBLE" || detail.Fields[1].Schema == "" {
		t.Errorf("detail fields = %+v", detail.Fields)
	}
	if len(detail.ReadQueries) != 1 || len(detail.WriteQueries) != 1 {
		t.Errorf("detail queries = %+v / %+v", detail.ReadQueries, detail.WriteQueries)
	}

	// Names with special characters are backtick quoted.
	if _, err := client.Describe(ctx, "TABLE", "my table"); err != nil {
		t.Fatalf("Describe my-table: %v", err)
	}
	if _, err := client.Describe(ctx, "STREAM", "  "); err == nil {
		t.Error("Describe with empty name = nil error")
	}

	reqs := mock.recorded()
	want := []string{"SHOW STREAMS;", "SHOW TABLES;", "SHOW QUERIES;", "SHOW TOPICS;", "DESCRIBE ORDERS;", "DESCRIBE `my table`;"}
	if len(reqs) != len(want) {
		t.Fatalf("recorded SQL = %q, want %q", reqs, want)
	}
	for i := range want {
		if reqs[i] != want[i] {
			t.Errorf("request[%d] = %q, want %q", i, reqs[i], want[i])
		}
	}
}

func TestKSQLDBClientExecuteResults(t *testing.T) {
	mock := newKsqlMockServer(t, "", "")
	client, err := NewKSQLDBClient(KSQLDBConfig{URL: mock.srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	res, err := client.Execute(ctx, "SHOW STREAMS;")
	if err != nil {
		t.Fatalf("Execute SHOW STREAMS: %v", err)
	}
	if len(res) != 1 || len(res[0].Columns) != 5 || len(res[0].Rows) != 2 || res[0].Rows[0][0] != "ORDERS" || res[0].Rows[0][4] != "否" || res[0].Rows[1][4] != "是" {
		t.Errorf("SHOW STREAMS result = %+v", res)
	}

	res, err = client.Execute(ctx, "CREATE STREAM FOO (ID BIGINT) WITH (KAFKA_TOPIC='foo', VALUE_FORMAT='JSON');")
	if err != nil {
		t.Fatalf("Execute CREATE STREAM: %v", err)
	}
	if len(res) != 1 || res[0].Message != "Stream created and running" {
		t.Errorf("CREATE STREAM result = %+v", res)
	}

	res, err = client.Execute(ctx, "SHOW PROPERTIES;")
	if err != nil {
		t.Fatalf("Execute SHOW PROPERTIES: %v", err)
	}
	if len(res) != 1 || len(res[0].Rows) != 1 || res[0].Rows[0][0] != "ksql.streams.auto.offset.reset" || res[0].Rows[0][2] != "earliest" {
		t.Errorf("SHOW PROPERTIES result = %+v", res)
	}

	if _, err := client.Execute(ctx, "BAD SQL;"); err == nil || !strings.Contains(err.Error(), "syntax error") {
		t.Fatalf("Execute BAD SQL err = %v, want syntax error", err)
	}
	if _, err := client.Execute(ctx, "   "); err == nil {
		t.Error("Execute empty SQL = nil error")
	}
}

func TestKSQLDBClientQueryStreaming(t *testing.T) {
	mock := newKsqlMockServer(t, "alice", "s3cret")
	client, err := NewKSQLDBClient(KSQLDBConfig{URL: mock.srv.URL, Username: "alice", Password: "s3cret"})
	if err != nil {
		t.Fatal(err)
	}
	var gotID string
	var gotCols []string
	var gotRows [][]string
	qid, err := client.Query(context.Background(), "SELECT * FROM ORDERS EMIT CHANGES;", func(queryID string, columns []string) {
		gotID = queryID
		gotCols = columns
	}, func(values []string) {
		gotRows = append(gotRows, values)
	})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if qid != "Q1" || gotID != "Q1" {
		t.Errorf("queryId = %q / %q, want Q1", qid, gotID)
	}
	if len(gotCols) != 3 || gotCols[0] != "ROWKEY" || gotCols[1] != "ID" || gotCols[2] != "NAME" {
		t.Errorf("columns = %q", gotCols)
	}
	if len(gotRows) != 2 || gotRows[0][0] != "k1" || gotRows[0][1] != "1" || gotRows[0][2] != "alice" || gotRows[1][1] != "2" {
		t.Errorf("rows = %q", gotRows)
	}
	if _, err := client.Query(context.Background(), "  ", nil, nil); err == nil {
		t.Error("Query empty SQL = nil error")
	}
}

func TestKSQLDBClientQueryErrorAndCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/query" {
			http.NotFound(w, r)
			return
		}
		var body struct {
			Ksql string `json:"ksql"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(http.StatusOK)
		if strings.Contains(body.Ksql, "NOPE") {
			_, _ = w.Write([]byte(`{"@type":"error","error_code":40001,"message":"Line 1:8: no such stream"}` + "\n"))
			return
		}
		_, _ = w.Write([]byte(`{"header":{"queryId":"Q2","schema":"` + "`A` STRING" + `"}}` + "\n"))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
	}))
	defer srv.Close()

	client, err := NewKSQLDBClient(KSQLDBConfig{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	// Embedded error object in the stream becomes an error.
	if _, err := client.Query(context.Background(), "SELECT * FROM NOPE;", nil, nil); err == nil || !strings.Contains(err.Error(), "no such stream") {
		t.Errorf("Query error payload = %v, want no such stream", err)
	}
	if msg := mapErrorMessage(map[string]any{"@type": "error", "message": "boom"}); msg != "boom" {
		t.Errorf("mapErrorMessage = %q", msg)
	}
	if _, err := parseKSQLResponse([]byte(`[{"@type":"error","error_code":40001,"message":"bad query"}]`)); err == nil || !strings.Contains(err.Error(), "bad query") {
		t.Errorf("parseKSQLResponse error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	qid, err := client.Query(ctx, "SELECT * FROM ORDERS EMIT CHANGES;", func(queryID string, columns []string) {
		if queryID != "Q2" || len(columns) != 1 || columns[0] != "A" {
			t.Errorf("header = %q %q", queryID, columns)
		}
	}, nil)
	if err == nil {
		t.Fatal("Query cancelled context = nil error")
	}
	if qid != "Q2" {
		t.Errorf("queryId after cancel = %q, want Q2", qid)
	}
	if time.Since(start) > 3*time.Second {
		t.Errorf("Query cancellation took too long: %v", time.Since(start))
	}
}

func TestParseKSQLSchema(t *testing.T) {
	cases := []struct {
		in   string
		want []string
	}{
		{"", nil},
		{"`ROWKEY` STRING, `ID` BIGINT", []string{"ROWKEY", "ID"}},
		{"A STRING, B STRUCT<X INT, Y ARRAY<STRING>>, C MAP<STRING, INT>", []string{"A", "B", "C"}},
		{"`weird name` STRING, PLAIN VARCHAR", []string{"weird name", "PLAIN"}},
		{"`A` INT,`B` INT", []string{"A", "B"}},
	}
	for _, tc := range cases {
		got := parseKSQLSchema(tc.in)
		if len(got) != len(tc.want) {
			t.Errorf("parseKSQLSchema(%q) = %q, want %q", tc.in, got, tc.want)
			continue
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Errorf("parseKSQLSchema(%q)[%d] = %q, want %q", tc.in, i, got[i], tc.want[i])
			}
		}
	}
}

func TestKSQLIdentifier(t *testing.T) {
	cases := map[string]string{
		"orders":        "orders",
		"orders_v2":     "orders_v2",
		"a-b.c":         "a-b.c",
		"`already`":     "`already`",
		"weird name":    "`weird name`",
		"tick`name":     "`tick``name`",
		"":              "",
		"  spaced   ":   "spaced",
		"UPPER_1-2.3_x": "UPPER_1-2.3_x",
	}
	for in, want := range cases {
		if got := ksqlIdentifier(in); got != want {
			t.Errorf("ksqlIdentifier(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestKSQLIsWriteClassification(t *testing.T) {
	readOnly := []string{
		"SELECT * FROM ORDERS EMIT CHANGES;",
		"WITH x AS (SELECT 1) SELECT * FROM x;",
		"SHOW STREAMS;",
		"  show tables",
		"DESCRIBE ORDERS;",
		"DESC ORDERS;",
		"EXPLAIN SELECT * FROM ORDERS;",
		"LIST STREAMS;",
		"PRINT 'orders';",
		"-- leading comment\n  SELECT 1;",
		"/* block */ SELECT 'a;b' FROM ORDERS;",
		"",
	}
	for _, sql := range readOnly {
		if KSQLIsWrite(sql) {
			t.Errorf("KSQLIsWrite(%q) = true, want false", sql)
		}
	}
	writes := []string{
		"CREATE STREAM FOO (ID BIGINT) WITH (KAFKA_TOPIC='foo', VALUE_FORMAT='JSON');",
		"CREATE TABLE T AS SELECT * FROM ORDERS EMIT CHANGES;",
		"DROP STREAM FOO;",
		"INSERT INTO FOO VALUES (1);",
		"TERMINATE CTAS_USERS_1;",
		"ALTER TABLE USERS ADD COLUMN AGE INT;",
		"RUN SCRIPT 'DROP STREAM FOO;';",
		"SELECT 1; DROP STREAM FOO;",
		"-- comment\nCREATE STREAM X (ID INT) WITH (KAFKA_TOPIC='x');",
		"SET 'auto.offset.reset'='earliest';",
	}
	for _, sql := range writes {
		if !KSQLIsWrite(sql) {
			t.Errorf("KSQLIsWrite(%q) = false, want true", sql)
		}
	}
}

func TestKSQLDBReadOnlyGuard(t *testing.T) {
	mock := newKsqlMockServer(t, "", "")
	ctx := context.Background()

	ro, err := NewKSQLDBClient(KSQLDBConfig{URL: mock.srv.URL, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ro.Execute(ctx, "CREATE STREAM FOO (ID BIGINT) WITH (KAFKA_TOPIC='foo', VALUE_FORMAT='JSON');"); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only Execute CREATE error = %v, want ErrReadOnly", err)
	}
	if _, err := ro.Execute(ctx, "DROP STREAM ORDERS;"); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only Execute DROP error = %v, want ErrReadOnly", err)
	}
	if _, err := ro.Query(ctx, "INSERT INTO ORDERS VALUES (1);", nil, nil); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only Query INSERT error = %v, want ErrReadOnly", err)
	}
	if reqs := mock.recorded(); len(reqs) != 0 {
		t.Fatalf("blocked ksqlDB writes reached the server: %v", reqs)
	}

	// Read-only statements still work on a read-only client.
	if _, err := ro.Execute(ctx, "SHOW STREAMS;"); err != nil {
		t.Errorf("read-only Execute SHOW STREAMS: %v", err)
	}
	if _, err := ro.Query(ctx, "SELECT * FROM ORDERS EMIT CHANGES;", nil, nil); err != nil {
		t.Errorf("read-only Query SELECT: %v", err)
	}

	// A writable client is not blocked.
	rw, err := NewKSQLDBClient(KSQLDBConfig{URL: mock.srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rw.Execute(ctx, "CREATE STREAM FOO (ID BIGINT) WITH (KAFKA_TOPIC='foo', VALUE_FORMAT='JSON');"); err != nil {
		t.Errorf("writable Execute CREATE: %v", err)
	}
	if got := len(mock.recorded()); got != 3 {
		t.Errorf("recorded requests = %d, want 3: %v", got, mock.recorded())
	}
}
