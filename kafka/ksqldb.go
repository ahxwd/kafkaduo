// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ksqlDB REST endpoint paths.
const (
	ksqlDBPathInfo        = "/info"
	ksqlDBPathHealth      = "/healthcheck"
	ksqlDBPathKSQL        = "/ksql"
	ksqlDBPathQuery       = "/query"
	ksqlDBDefaultTimeout  = 30 * time.Second
	ksqlDBContentType     = "application/vnd.ksql.v1+json; charset=utf-8"
	ksqlDBMaxResponseSize = 16 << 20
)

// KSQLDBConfig describes how to reach one ksqlDB server over HTTP(S).
type KSQLDBConfig struct {
	URL                string
	Username           string
	Password           string
	InsecureSkipVerify bool
	// ReadOnly mirrors ClusterProfile.ReadOnly so the ksqlDB client also
	// rejects mutating SQL statements as a last line of defence.
	ReadOnly bool
}

// KSQLDBConfig returns the ksqlDB endpoint configuration of a profile.
func (p ClusterProfile) KSQLDBConfig() KSQLDBConfig {
	return KSQLDBConfig{
		URL:                strings.TrimSpace(p.KSQLDBURL),
		Username:           strings.TrimSpace(p.KSQLDBUsername),
		Password:           p.KSQLDBPassword,
		InsecureSkipVerify: p.KSQLDBInsecureSkipVerify,
		ReadOnly:           p.ReadOnly,
	}
}

// HasKSQLDB reports whether the profile has a ksqlDB endpoint configured.
func (p ClusterProfile) HasKSQLDB() bool {
	return strings.TrimSpace(p.KSQLDBURL) != ""
}

// ValidateKSQLDBURL checks that raw is an absolute http(s) URL.
func ValidateKSQLDBURL(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return errors.New("ksqlDB 地址不能为空")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return errors.New("需要以 http:// 或 https:// 开头的完整地址，例如 http://localhost:8088")
	}
	if u.User != nil {
		return errors.New("ksqlDB 地址不应包含用户名或密码，请使用独立的用户名/密码字段")
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
	default:
		return fmt.Errorf("仅支持 http / https 协议，收到 %q", u.Scheme)
	}
	if strings.TrimSpace(u.Hostname()) == "" {
		return errors.New("地址缺少主机名")
	}
	return nil
}

// KSQLDBInfo is the subset of GET /info KafkaDuo displays.
type KSQLDBInfo struct {
	Version        string
	KafkaClusterID string
	KSQLServiceID  string
	ServerStatus   string
}

// KSQLDBSource is one stream or table returned by SHOW STREAMS / SHOW TABLES.
type KSQLDBSource struct {
	Name        string
	Topic       string
	KeyFormat   string
	ValueFormat string
	IsWindowed  bool
	Kind        string // "STREAM" or "TABLE"
}

// KSQLDBQuery is one row of SHOW QUERIES.
type KSQLDBQuery struct {
	ID          string
	QueryString string
	Sinks       []string
	State       string
	QueryType   string
	Schema      string
	StatusCount map[string]int
	Stats       string
}

// KSQLDBTopic is one row of SHOW TOPICS.
type KSQLDBTopic struct {
	Name        string
	Description string
	Partitions  int
	Replicas    int
}

// KSQLDBField is one column of a stream or table (DESCRIBE).
type KSQLDBField struct {
	Name   string
	Type   string
	Schema string
}

// KSQLDBSourceDetail is the DESCRIBE result of a stream or table.
type KSQLDBSourceDetail struct {
	Name         string
	Kind         string // STREAM / TABLE
	Topic        string
	KeyFormat    string
	ValueFormat  string
	Timestamp    string
	Fields       []KSQLDBField
	ReadQueries  []string
	WriteQueries []string
	Statistics   string
	Extended     bool
}

// KSQLDBResult is one statement result returned by POST /ksql. Tabular
// results (SHOW STREAMS, SHOW QUERIES, DESCRIBE, ...) carry Columns/Rows;
// commands such as CREATE STREAM carry a human readable Message.
type KSQLDBResult struct {
	Type    string
	Message string
	Columns []string
	Rows    [][]string
}

// KSQLDBClient talks to a ksqlDB REST server.
type KSQLDBClient struct {
	baseURL  string
	username string
	password string
	http     *http.Client
	readOnly bool
}

// NewKSQLDBClient validates cfg and builds a client. Streaming queries keep
// the response open until their context is cancelled, so the client itself
// has no overall timeout; non-streaming calls apply per-request deadlines.
func NewKSQLDBClient(cfg KSQLDBConfig) (*KSQLDBClient, error) {
	if err := ValidateKSQLDBURL(cfg.URL); err != nil {
		return nil, err
	}
	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: cfg.InsecureSkipVerify, //nolint:gosec // explicit user opt-in for self-signed ksqlDB
		},
	}
	return &KSQLDBClient{
		baseURL:  strings.TrimRight(strings.TrimSpace(cfg.URL), "/"),
		username: strings.TrimSpace(cfg.Username),
		password: cfg.Password,
		http:     &http.Client{Transport: tr, CheckRedirect: sameOriginRedirectPolicy},
		readOnly: cfg.ReadOnly,
	}, nil
}

// BaseURL returns the normalized endpoint.
func (c *KSQLDBClient) BaseURL() string { return c.baseURL }

func (c *KSQLDBClient) newRequest(ctx context.Context, method, path string, body []byte) (*http.Request, error) {
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, rdr)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.ksql.v1+json, application/json")
	if body != nil {
		req.Header.Set("Content-Type", ksqlDBContentType)
	}
	if c.username != "" || c.password != "" {
		req.SetBasicAuth(c.username, c.password)
	}
	return req, nil
}

func (c *KSQLDBClient) wrapTransportErr(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return fmt.Errorf("无法连接 ksqlDB %s：%w", c.baseURL, err)
}

func (c *KSQLDBClient) do(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	req, err := c.newRequest(ctx, method, path, body)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, c.wrapTransportErr(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, ksqlDBMaxResponseSize))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, ksqlDBErrorFromBody(resp.StatusCode, raw)
	}
	return raw, nil
}

// ksqlDBErrorFromBody turns a ksqlDB error payload into a readable error.
func ksqlDBErrorFromBody(status int, body []byte) error {
	var env struct {
		Message   string `json:"message"`
		ErrorCode int    `json:"error_code"`
		Error     *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	msg := ""
	if json.Unmarshal(body, &env) == nil {
		msg = strings.TrimSpace(env.Message)
		if msg == "" && env.Error != nil {
			msg = strings.TrimSpace(env.Error.Message)
		}
	}
	if msg == "" {
		msg = strings.TrimSpace(string(body))
		if len(msg) > 300 {
			msg = msg[:300] + "…"
		}
	}
	if msg == "" {
		msg = http.StatusText(status)
	}
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return fmt.Errorf("ksqlDB 认证失败（HTTP %d）：%s", status, msg)
	default:
		return fmt.Errorf("ksqlDB 错误：%s", msg)
	}
}

// Info fetches GET /info.
func (c *KSQLDBClient) Info(ctx context.Context) (*KSQLDBInfo, error) {
	ctx, cancel := withTimeout(ctx, 10*time.Second)
	defer cancel()
	raw, err := c.do(ctx, http.MethodGet, ksqlDBPathInfo, nil)
	if err != nil {
		return nil, err
	}
	var env struct {
		KsqlServerInfo *struct {
			Version        string `json:"version"`
			KafkaClusterID string `json:"kafkaClusterId"`
			KsqlServiceID  string `json:"ksqlServiceId"`
			ServerStatus   string `json:"serverStatus"`
		} `json:"KsqlServerInfo"`
		Version        string `json:"version"`
		KafkaClusterID string `json:"kafkaClusterId"`
		KsqlServiceID  string `json:"ksqlServiceId"`
		ServerStatus   string `json:"serverStatus"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("解析 ksqlDB /info 响应失败：%w", err)
	}
	info := &KSQLDBInfo{
		Version: env.Version, KafkaClusterID: env.KafkaClusterID,
		KSQLServiceID: env.KsqlServiceID, ServerStatus: env.ServerStatus,
	}
	if env.KsqlServerInfo != nil {
		info.Version = env.KsqlServerInfo.Version
		info.KafkaClusterID = env.KsqlServerInfo.KafkaClusterID
		info.KSQLServiceID = env.KsqlServerInfo.KsqlServiceID
		info.ServerStatus = env.KsqlServerInfo.ServerStatus
	}
	return info, nil
}

// Health checks GET /healthcheck.
func (c *KSQLDBClient) Health(ctx context.Context) (bool, error) {
	ctx, cancel := withTimeout(ctx, 8*time.Second)
	defer cancel()
	raw, err := c.do(ctx, http.MethodGet, ksqlDBPathHealth, nil)
	if err != nil {
		return false, err
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return true, nil
	}
	var env struct {
		IsHealthy bool `json:"isHealthy"`
		Healthy   bool `json:"healthy"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return false, nil
	}
	return env.IsHealthy || env.Healthy, nil
}

func (c *KSQLDBClient) postKSQL(ctx context.Context, sql string) ([]byte, error) {
	ctx, cancel := withTimeout(ctx, ksqlDBDefaultTimeout)
	defer cancel()
	payload, err := json.Marshal(map[string]any{
		"ksql":              sql,
		"streamsProperties": map[string]string{},
	})
	if err != nil {
		return nil, err
	}
	return c.do(ctx, http.MethodPost, ksqlDBPathKSQL, payload)
}

// parseKSQLResponse decodes the JSON array returned by POST /ksql and turns
// embedded error objects into errors.
func parseKSQLResponse(body []byte) ([]map[string]any, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil, nil
	}
	var arr []map[string]any
	if err := json.Unmarshal(trimmed, &arr); err != nil {
		var obj map[string]any
		if err2 := json.Unmarshal(trimmed, &obj); err2 != nil {
			return nil, fmt.Errorf("解析 ksqlDB 响应失败：%w", err)
		}
		arr = []map[string]any{obj}
	}
	for _, el := range arr {
		if msg := mapErrorMessage(el); msg != "" {
			return nil, fmt.Errorf("ksqlDB 错误：%s", msg)
		}
	}
	return arr, nil
}

func mapErrorMessage(m map[string]any) string {
	if m == nil {
		return ""
	}
	isErr := false
	if t, ok := m["@type"].(string); ok && strings.EqualFold(t, "error") {
		isErr = true
	}
	if _, ok := m["error_code"]; ok {
		isErr = true
	}
	if e, ok := m["error"].(map[string]any); ok {
		isErr = true
		if msg := strings.TrimSpace(anyString(e["message"])); msg != "" {
			return msg
		}
	}
	if !isErr {
		return ""
	}
	if msg := strings.TrimSpace(anyString(m["message"])); msg != "" {
		return msg
	}
	return "未知错误"
}

func anyString(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return t
	case json.Number:
		return t.String()
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(t)
	case map[string]any, []any:
		b, err := json.Marshal(t)
		if err != nil {
			return fmt.Sprint(t)
		}
		return string(b)
	default:
		return fmt.Sprint(t)
	}
}

func mapInt(v any) int {
	switch t := v.(type) {
	case json.Number:
		n, _ := t.Int64()
		return int(n)
	case float64:
		return int(t)
	case int:
		return t
	case string:
		n, _ := strconv.Atoi(strings.TrimSpace(t))
		return n
	default:
		return 0
	}
}

func mapBool(v any) bool {
	switch t := v.(type) {
	case bool:
		return t
	case string:
		b, _ := strconv.ParseBool(strings.TrimSpace(t))
		return b
	default:
		return false
	}
}

func anyMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func anyList(v any) []any {
	l, _ := v.([]any)
	return l
}

// ListStreams runs SHOW STREAMS;.
func (c *KSQLDBClient) ListStreams(ctx context.Context) ([]KSQLDBSource, error) {
	return c.listSources(ctx, "SHOW STREAMS;", "streams", "STREAM")
}

// ListTables runs SHOW TABLES;.
func (c *KSQLDBClient) ListTables(ctx context.Context) ([]KSQLDBSource, error) {
	return c.listSources(ctx, "SHOW TABLES;", "tables", "TABLE")
}

func (c *KSQLDBClient) listSources(ctx context.Context, sql, key, kind string) ([]KSQLDBSource, error) {
	body, err := c.postKSQL(ctx, sql)
	if err != nil {
		return nil, err
	}
	arr, err := parseKSQLResponse(body)
	if err != nil {
		return nil, err
	}
	out := []KSQLDBSource{}
	for _, el := range arr {
		for _, item := range anyList(el[key]) {
			m := anyMap(item)
			if m == nil {
				continue
			}
			out = append(out, KSQLDBSource{
				Name:        strings.TrimSpace(anyString(m["name"])),
				Topic:       strings.TrimSpace(anyString(m["topic"])),
				KeyFormat:   strings.TrimSpace(anyString(m["keyFormat"])),
				ValueFormat: strings.TrimSpace(anyString(m["valueFormat"])),
				IsWindowed:  mapBool(m["isWindowed"]),
				Kind:        kind,
			})
		}
	}
	return out, nil
}

// ListQueries runs SHOW QUERIES;.
func (c *KSQLDBClient) ListQueries(ctx context.Context) ([]KSQLDBQuery, error) {
	body, err := c.postKSQL(ctx, "SHOW QUERIES;")
	if err != nil {
		return nil, err
	}
	arr, err := parseKSQLResponse(body)
	if err != nil {
		return nil, err
	}
	out := []KSQLDBQuery{}
	for _, el := range arr {
		for _, item := range anyList(el["queries"]) {
			m := anyMap(item)
			if m == nil {
				continue
			}
			q := KSQLDBQuery{
				ID:          strings.TrimSpace(anyString(m["id"])),
				QueryString: strings.TrimSpace(anyString(m["queryString"])),
				State:       strings.TrimSpace(anyString(m["state"])),
				QueryType:   strings.TrimSpace(anyString(m["queryType"])),
				Schema:      strings.TrimSpace(anyString(m["schema"])),
				Stats:       strings.TrimSpace(anyString(m["stats"])),
			}
			for _, s := range anyList(m["sinks"]) {
				if txt := strings.TrimSpace(anyString(s)); txt != "" {
					q.Sinks = append(q.Sinks, txt)
				}
			}
			if sc := anyMap(m["statusCount"]); sc != nil {
				q.StatusCount = map[string]int{}
				for k, v := range sc {
					n := mapInt(v)
					q.StatusCount[k] = n
					if q.State == "" && n > 0 {
						q.State = k
					}
				}
			}
			if q.State == "" {
				// Older servers embed the state under stats.
				if st := anyMap(m["stats"]); st != nil {
					q.State = strings.TrimSpace(anyString(st["state"]))
				}
			}
			out = append(out, q)
		}
	}
	return out, nil
}

// ListTopics runs SHOW TOPICS;.
func (c *KSQLDBClient) ListTopics(ctx context.Context) ([]KSQLDBTopic, error) {
	body, err := c.postKSQL(ctx, "SHOW TOPICS;")
	if err != nil {
		return nil, err
	}
	arr, err := parseKSQLResponse(body)
	if err != nil {
		return nil, err
	}
	out := []KSQLDBTopic{}
	for _, el := range arr {
		for _, item := range anyList(el["topics"]) {
			m := anyMap(item)
			if m == nil {
				continue
			}
			t := KSQLDBTopic{
				Name:        strings.TrimSpace(anyString(m["name"])),
				Description: strings.TrimSpace(anyString(m["description"])),
			}
			if v, ok := m["partitions"]; ok {
				t.Partitions = mapInt(v)
			} else {
				t.Partitions = mapInt(m["partitionsPerTopic"])
			}
			if v, ok := m["replicas"]; ok {
				t.Replicas = mapInt(v)
			} else {
				t.Replicas = mapInt(m["replicasPerTopic"])
			}
			out = append(out, t)
		}
	}
	return out, nil
}

// ksqlIdentifier quotes an identifier with backticks when it contains
// characters outside the bare identifier set.
func ksqlIdentifier(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return name
	}
	if strings.HasPrefix(name, "`") && strings.HasSuffix(name, "`") {
		return name
	}
	bare := true
	for _, r := range name {
		if !(r == '_' || r == '-' || r == '.' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')) {
			bare = false
			break
		}
	}
	if bare {
		return name
	}
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func queryStrings(v any) []string {
	var out []string
	for _, item := range anyList(v) {
		switch t := item.(type) {
		case string:
			if s := strings.TrimSpace(t); s != "" {
				out = append(out, s)
			}
		case map[string]any:
			if s := strings.TrimSpace(anyString(t["queryString"])); s != "" {
				out = append(out, s)
			} else if s := strings.TrimSpace(anyString(t["id"])); s != "" {
				out = append(out, s)
			}
		}
	}
	return out
}

// Describe runs DESCRIBE <name>; and parses the source description.
func (c *KSQLDBClient) Describe(ctx context.Context, kind, name string) (*KSQLDBSourceDetail, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, errors.New("缺少 Stream / Table 名称")
	}
	body, err := c.postKSQL(ctx, "DESCRIBE "+ksqlIdentifier(name)+";")
	if err != nil {
		return nil, err
	}
	arr, err := parseKSQLResponse(body)
	if err != nil {
		return nil, err
	}
	for _, el := range arr {
		m := anyMap(el["sourceDescription"])
		if m == nil {
			continue
		}
		d := &KSQLDBSourceDetail{
			Name:         strings.TrimSpace(anyString(m["name"])),
			Kind:         strings.ToUpper(strings.TrimSpace(anyString(m["type"]))),
			Topic:        strings.TrimSpace(anyString(m["topic"])),
			KeyFormat:    strings.TrimSpace(anyString(m["keyFormat"])),
			ValueFormat:  strings.TrimSpace(anyString(m["valueFormat"])),
			Timestamp:    strings.TrimSpace(anyString(m["timestamp"])),
			Statistics:   strings.TrimSpace(anyString(m["statistics"])),
			Extended:     mapBool(m["extended"]),
			ReadQueries:  queryStrings(m["readQueries"]),
			WriteQueries: queryStrings(m["writeQueries"]),
		}
		if d.Name == "" {
			d.Name = name
		}
		if d.Kind == "" {
			d.Kind = strings.ToUpper(kind)
		}
		for _, fi := range anyList(m["fields"]) {
			fm := anyMap(fi)
			if fm == nil {
				continue
			}
			f := KSQLDBField{
				Name: strings.TrimSpace(anyString(fm["name"])),
				Type: strings.TrimSpace(anyString(fm["type"])),
			}
			if schema, ok := fm["schema"]; ok && schema != nil {
				if b, err := json.Marshal(schema); err == nil && string(b) != "null" && string(b) != "{}" {
					f.Schema = string(b)
				}
			}
			d.Fields = append(d.Fields, f)
		}
		return d, nil
	}
	return nil, fmt.Errorf("ksqlDB 未返回 %s 的描述信息", name)
}

// ksqlReadOnlyKeywords lists the leading keywords of statements that only read
// metadata or data from ksqlDB. Everything else (CREATE, DROP, INSERT,
// TERMINATE, ALTER, RUN SCRIPT, ...) is treated as a write so a read-only
// profile can never mutate the cluster from the SQL console.
var ksqlReadOnlyKeywords = map[string]bool{
	"SELECT": true, "WITH": true, "SHOW": true, "DESCRIBE": true,
	"DESC": true, "EXPLAIN": true, "LIST": true, "PRINT": true,
}

// KSQLIsWrite reports whether sql contains at least one ksqlDB statement that
// is not a read-only query. Comments, quoted strings and backtick-quoted
// identifiers are skipped when splitting statements and reading the leading
// keyword, and every semicolon-separated statement is checked so a write
// cannot hide behind a leading SELECT. Unknown statements default to write.
func KSQLIsWrite(sql string) bool {
	for _, stmt := range splitKSQLStatements(sql) {
		kw := ksqlLeadingKeyword(stmt)
		if kw == "" {
			continue
		}
		if !ksqlReadOnlyKeywords[kw] {
			return true
		}
	}
	return false
}

// splitKSQLStatements splits sql on top-level semicolons, ignoring semicolons
// inside single/double quoted strings, backtick identifiers and comments.
func splitKSQLStatements(sql string) []string {
	var out []string
	start := 0
	var quote byte
	lineComment := false
	blockComment := false
	for i := 0; i < len(sql); i++ {
		c := sql[i]
		if lineComment {
			if c == '\n' {
				lineComment = false
			}
			continue
		}
		if blockComment {
			if c == '*' && i+1 < len(sql) && sql[i+1] == '/' {
				blockComment = false
				i++
			}
			continue
		}
		if quote != 0 {
			if c == quote {
				if i+1 < len(sql) && sql[i+1] == quote {
					i++
					continue
				}
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			quote = c
		case '-':
			if i+1 < len(sql) && sql[i+1] == '-' {
				lineComment = true
				i++
			}
		case '/':
			if i+1 < len(sql) && sql[i+1] == '*' {
				blockComment = true
				i++
			}
		case ';':
			out = append(out, sql[start:i])
			start = i + 1
		}
	}
	if start < len(sql) {
		out = append(out, sql[start:])
	}
	return out
}

// ksqlLeadingKeyword returns the upper-cased leading keyword of one statement
// after skipping whitespace and leading comments, or "" when there is none.
func ksqlLeadingKeyword(stmt string) string {
	s := strings.TrimSpace(stmt)
	for {
		switch {
		case strings.HasPrefix(s, "--"):
			if idx := strings.IndexByte(s, '\n'); idx >= 0 {
				s = strings.TrimSpace(s[idx+1:])
				continue
			}
			return ""
		case strings.HasPrefix(s, "/*"):
			if idx := strings.Index(s, "*/"); idx >= 0 {
				s = strings.TrimSpace(s[idx+2:])
				continue
			}
			return ""
		}
		break
	}
	i := 0
	for i < len(s) {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' {
			i++
			continue
		}
		break
	}
	if i == 0 {
		return ""
	}
	return strings.ToUpper(s[:i])
}

// guardWrite blocks mutating statements on read-only profiles.
func (c *KSQLDBClient) guardWrite(sql string) error {
	if c.readOnly && KSQLIsWrite(sql) {
		return fmt.Errorf("%w：%s", ErrReadOnly, WriteOpLabel(WriteKSQL))
	}
	return nil
}

// Execute runs a non-streaming SQL statement through POST /ksql. It is used
// for SHOW / DESCRIBE / CREATE / DROP / INSERT / TERMINATE statements.
func (c *KSQLDBClient) Execute(ctx context.Context, sql string) ([]KSQLDBResult, error) {
	sql = strings.TrimSpace(sql)
	if sql == "" {
		return nil, errors.New("SQL 不能为空")
	}
	if err := c.guardWrite(sql); err != nil {
		return nil, err
	}
	body, err := c.postKSQL(ctx, sql)
	if err != nil {
		return nil, err
	}
	arr, err := parseKSQLResponse(body)
	if err != nil {
		return nil, err
	}
	out := make([]KSQLDBResult, 0, len(arr))
	for _, el := range arr {
		out = append(out, buildKSQLResult(el))
	}
	return out, nil
}

func buildKSQLResult(el map[string]any) KSQLDBResult {
	res := KSQLDBResult{Type: strings.TrimSpace(anyString(el["@type"]))}
	if res.Type == "" {
		res.Type = strings.TrimSpace(anyString(el["type"]))
	}
	if cs := anyMap(el["commandStatus"]); cs != nil {
		res.Message = strings.TrimSpace(anyString(cs["message"]))
		if res.Message == "" {
			res.Message = strings.TrimSpace(anyString(cs["status"]))
		}
	}
	if res.Message == "" {
		if msg := strings.TrimSpace(anyString(el["message"])); msg != "" {
			res.Message = msg
		}
	}
	switch {
	case el["streams"] != nil:
		res.Columns = []string{"名称", "Topic", "Key 格式", "Value 格式", "窗口化"}
		for _, item := range anyList(el["streams"]) {
			m := anyMap(item)
			res.Rows = append(res.Rows, []string{
				anyString(m["name"]), anyString(m["topic"]), anyString(m["keyFormat"]), anyString(m["valueFormat"]),
				boolLabel(mapBool(m["isWindowed"])),
			})
		}
	case el["tables"] != nil:
		res.Columns = []string{"名称", "Topic", "Key 格式", "Value 格式", "窗口化"}
		for _, item := range anyList(el["tables"]) {
			m := anyMap(item)
			res.Rows = append(res.Rows, []string{
				anyString(m["name"]), anyString(m["topic"]), anyString(m["keyFormat"]), anyString(m["valueFormat"]),
				boolLabel(mapBool(m["isWindowed"])),
			})
		}
	case el["queries"] != nil:
		res.Columns = []string{"查询 ID", "状态", "类型", "Sinks", "SQL"}
		for _, item := range anyList(el["queries"]) {
			m := anyMap(item)
			state := anyString(m["state"])
			if state == "" {
				if sc := anyMap(m["statusCount"]); sc != nil {
					for k, v := range sc {
						if mapInt(v) > 0 {
							state = k
							break
						}
					}
				}
			}
			sinks := queryStrings(m["sinks"])
			res.Rows = append(res.Rows, []string{
				anyString(m["id"]), state, anyString(m["queryType"]), strings.Join(sinks, ", "), anyString(m["queryString"]),
			})
		}
	case el["topics"] != nil:
		res.Columns = []string{"Topic", "分区", "副本", "描述"}
		for _, item := range anyList(el["topics"]) {
			m := anyMap(item)
			parts := mapInt(m["partitions"])
			if _, ok := m["partitions"]; !ok {
				parts = mapInt(m["partitionsPerTopic"])
			}
			reps := mapInt(m["replicas"])
			if _, ok := m["replicas"]; !ok {
				reps = mapInt(m["replicasPerTopic"])
			}
			res.Rows = append(res.Rows, []string{
				anyString(m["name"]), strconv.Itoa(parts), strconv.Itoa(reps), anyString(m["description"]),
			})
		}
	case el["sourceDescription"] != nil:
		m := anyMap(el["sourceDescription"])
		res.Columns = []string{"字段", "类型", "Schema"}
		for _, fi := range anyList(m["fields"]) {
			fm := anyMap(fi)
			schema := ""
			if sc, ok := fm["schema"]; ok && sc != nil {
				if b, err := json.Marshal(sc); err == nil && string(b) != "null" && string(b) != "{}" {
					schema = string(b)
				}
			}
			res.Rows = append(res.Rows, []string{anyString(fm["name"]), anyString(fm["type"]), schema})
		}
		if res.Message == "" {
			res.Message = fmt.Sprintf("%s %s · topic=%s · key=%s · value=%s",
				anyString(m["type"]), anyString(m["name"]), anyString(m["topic"]), anyString(m["keyFormat"]), anyString(m["valueFormat"]))
		}
	case el["properties"] != nil:
		res.Columns = []string{"名称", "作用域", "值"}
		for _, item := range anyList(el["properties"]) {
			m := anyMap(item)
			res.Rows = append(res.Rows, []string{anyString(m["name"]), anyString(m["scope"]), anyString(m["value"])})
		}
	default:
		if res.Message == "" && len(res.Rows) == 0 {
			if b, err := json.Marshal(el); err == nil {
				res.Message = string(b)
			}
		}
	}
	return res
}

func boolLabel(b bool) string {
	if b {
		return "是"
	}
	return "否"
}

// parseKSQLSchema extracts the column names from a ksqlDB streaming header
// schema such as "`ROWKEY` STRING, `ID` BIGINT".
func parseKSQLSchema(schema string) []string {
	schema = strings.TrimSpace(schema)
	if schema == "" {
		return nil
	}
	var fields []string
	depth := 0
	start := 0
	for i := 0; i < len(schema); i++ {
		switch schema[i] {
		case '<', '(', '[':
			depth++
		case '>', ')', ']':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				fields = append(fields, schema[start:i])
				start = i + 1
			}
		}
	}
	fields = append(fields, schema[start:])
	cols := make([]string, 0, len(fields))
	for _, f := range fields {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		name := f
		if strings.HasPrefix(f, "`") {
			if end := strings.Index(f[1:], "`"); end >= 0 {
				name = f[1 : 1+end]
			}
		} else if idx := strings.IndexAny(f, " \t"); idx > 0 {
			name = f[:idx]
		}
		cols = append(cols, strings.TrimSpace(name))
	}
	return cols
}

// Query runs a streaming or pull SELECT through POST /query and invokes the
// callbacks for the header and each row. It blocks until the stream ends,
// ctx is cancelled, or the server reports an error.
func (c *KSQLDBClient) Query(ctx context.Context, sql string, onHeader func(queryID string, columns []string), onRow func(values []string)) (string, error) {
	sql = strings.TrimSpace(sql)
	if sql == "" {
		return "", errors.New("SQL 不能为空")
	}
	if err := c.guardWrite(sql); err != nil {
		return "", err
	}
	payload, err := json.Marshal(map[string]any{
		"ksql":              sql,
		"streamsProperties": map[string]string{},
	})
	if err != nil {
		return "", err
	}
	req, err := c.newRequest(ctx, http.MethodPost, ksqlDBPathQuery, payload)
	if err != nil {
		return "", err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return "", c.wrapTransportErr(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return "", ksqlDBErrorFromBody(resp.StatusCode, raw)
	}

	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), ksqlDBMaxResponseSize)
	queryID := ""
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber()
		var obj map[string]any
		if err := dec.Decode(&obj); err != nil {
			continue
		}
		if msg := mapErrorMessage(obj); msg != "" {
			return queryID, fmt.Errorf("ksqlDB 错误：%s", msg)
		}
		if h := anyMap(obj["header"]); h != nil {
			if id := strings.TrimSpace(anyString(h["queryId"])); id != "" {
				queryID = id
			}
			cols := parseKSQLSchema(anyString(h["schema"]))
			if onHeader != nil {
				onHeader(queryID, cols)
			}
			continue
		}
		if r := anyMap(obj["row"]); r != nil {
			cols := anyList(r["columns"])
			values := make([]string, len(cols))
			for i, v := range cols {
				values[i] = anyString(v)
			}
			if onRow != nil {
				onRow(values)
			}
			continue
		}
		if fm := strings.TrimSpace(anyString(obj["finalMessage"])); fm != "" {
			// Final message ends a stream; nothing else to do.
			continue
		}
	}
	if err := sc.Err(); err != nil {
		if ctx.Err() != nil {
			return queryID, ctx.Err()
		}
		return queryID, c.wrapTransportErr(err)
	}
	if ctx.Err() != nil {
		return queryID, ctx.Err()
	}
	return queryID, nil
}
