// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

// ksqlDB object kinds shown in the ksqlDB tab.
const (
	KSQLKindStreams = iota
	KSQLKindTables
	KSQLKindQueries
	KSQLKindTopics
)

// ksqlDB tab modes.
const (
	KSQLModeObjects = iota
	KSQLModeConsole
	KSQLModeHistory
)

// ksqlDB query history statuses.
const (
	KSQLStatusRunning = "running"
	KSQLStatusSuccess = "success"
	KSQLStatusError   = "error"
	KSQLStatusStopped = "stopped"
)

const (
	ksqlMaxRows = 500
	ksqlMaxLogs = 200
)

// KSQLRow is one live result row with a stable key for ui.For / ui.Table.
type KSQLRow struct {
	ID     int
	Values []string
}

// KSQLDBRuntime is the per-profile ksqlDB state: object lists, detail panel,
// SQL console and live result stream.
type KSQLDBRuntime struct {
	Info    *ui.Signal[*kafka.KSQLDBInfo]
	InfoErr *ui.Signal[string]
	Streams *ui.Signal[[]kafka.KSQLDBSource]
	Tables  *ui.Signal[[]kafka.KSQLDBSource]
	Queries *ui.Signal[[]kafka.KSQLDBQuery]
	Topics  *ui.Signal[[]kafka.KSQLDBTopic]
	Loading *ui.Signal[bool]
	Err     *ui.Signal[string]
	Loaded  *ui.Signal[bool]

	Kind          *ui.Signal[int]
	Selected      *ui.Signal[string]
	Detail        *ui.Signal[*kafka.KSQLDBSourceDetail]
	DetailQuery   *ui.Signal[*kafka.KSQLDBQuery]
	DetailTopic   *ui.Signal[*kafka.KSQLDBTopic]
	DetailLoading *ui.Signal[bool]
	DetailErr     *ui.Signal[string]

	Mode         *ui.Signal[int]
	SQL          *ui.Signal[string]
	Running      *ui.Signal[bool]
	Columns      *ui.Signal[[]string]
	Rows         *ui.Signal[[]KSQLRow]
	ResultStatus *ui.Signal[string]
	ResultErr    *ui.Signal[string]
	Logs         *ui.Signal[[]string]
	QueryID      *ui.Signal[string]

	loadGen    int
	detailGen  int
	ksqlGen    int
	ksqlCancel context.CancelFunc
	rowSeq     int
}

func newKSQLDBRuntime() *KSQLDBRuntime {
	return &KSQLDBRuntime{
		Info:          ui.NewSignal[*kafka.KSQLDBInfo](nil),
		InfoErr:       ui.NewSignal(""),
		Streams:       ui.NewSignalFunc([]kafka.KSQLDBSource{}, nil),
		Tables:        ui.NewSignalFunc([]kafka.KSQLDBSource{}, nil),
		Queries:       ui.NewSignalFunc([]kafka.KSQLDBQuery{}, nil),
		Topics:        ui.NewSignalFunc([]kafka.KSQLDBTopic{}, nil),
		Loading:       ui.NewSignal(false),
		Err:           ui.NewSignal(""),
		Loaded:        ui.NewSignal(false),
		Kind:          ui.NewSignal(KSQLKindStreams),
		Selected:      ui.NewSignal(""),
		Detail:        ui.NewSignal[*kafka.KSQLDBSourceDetail](nil),
		DetailQuery:   ui.NewSignal[*kafka.KSQLDBQuery](nil),
		DetailTopic:   ui.NewSignal[*kafka.KSQLDBTopic](nil),
		DetailLoading: ui.NewSignal(false),
		DetailErr:     ui.NewSignal(""),
		Mode:          ui.NewSignal(KSQLModeObjects),
		SQL:           ui.NewSignal(""),
		Running:       ui.NewSignal(false),
		Columns:       ui.NewSignalFunc([]string{}, slices.Equal),
		Rows:          ui.NewSignalFunc([]KSQLRow{}, nil),
		ResultStatus:  ui.NewSignal(""),
		ResultErr:     ui.NewSignal(""),
		Logs:          ui.NewSignalFunc([]string{}, slices.Equal),
		QueryID:       ui.NewSignal(""),
	}
}

// stop cancels a running query and invalidates pending posts.
func (k *KSQLDBRuntime) stop() {
	if k == nil {
		return
	}
	k.ksqlGen++
	if k.ksqlCancel != nil {
		k.ksqlCancel()
		k.ksqlCancel = nil
	}
	k.Running.Set(false)
}

// resetKSQLRuntime clears one profile's ksqlDB state in place (keeping the
// signal instances so open views stay subscribed).
func resetKSQLRuntime(k *KSQLDBRuntime) {
	if k == nil {
		return
	}
	k.stop()
	k.loadGen++
	k.detailGen++
	k.Info.Set(nil)
	k.InfoErr.Set("")
	k.Streams.Set([]kafka.KSQLDBSource{})
	k.Tables.Set([]kafka.KSQLDBSource{})
	k.Queries.Set([]kafka.KSQLDBQuery{})
	k.Topics.Set([]kafka.KSQLDBTopic{})
	k.Loading.Set(false)
	k.Err.Set("")
	k.Loaded.Set(false)
	k.Selected.Set("")
	k.Detail.Set(nil)
	k.DetailQuery.Set(nil)
	k.DetailTopic.Set(nil)
	k.DetailLoading.Set(false)
	k.DetailErr.Set("")
	k.Columns.Set([]string{})
	k.Rows.Set([]KSQLRow{})
	k.ResultStatus.Set("")
	k.ResultErr.Set("")
	k.Logs.Set([]string{})
	k.QueryID.Set("")
}

// stopKSQLFor stops a profile's running ksqlDB query without clearing data.
func (s *AppState) stopKSQLFor(id string) {
	if rt, ok := s.runtimes[id]; ok && rt.KSQL != nil {
		rt.KSQL.stop()
	}
}

// KSQLDBFor returns the ksqlDB runtime of a profile.
func (s *AppState) KSQLDBFor(id string) *KSQLDBRuntime {
	return s.Runtime(id).KSQL
}

// RefreshKSQLDB loads the ksqlDB info and the streams, tables, queries and
// topics lists of one profile.
func (s *AppState) RefreshKSQLDB(c *ui.Context, profileID string) {
	p, ok := s.Profile(profileID)
	if !ok {
		return
	}
	krt := s.KSQLDBFor(profileID)
	if krt.Loading.Peek() {
		return
	}
	cfg := p.KSQLDBConfig()
	if strings.TrimSpace(cfg.URL) == "" {
		krt.Loaded.Set(false)
		krt.Err.Set(tr("尚未配置 ksqlDB 地址：请在连接配置或 ksqlDB 标签页的“配置 ksqlDB”中填写"))
		return
	}
	client, err := kafka.NewKSQLDBClient(cfg)
	if err != nil {
		krt.Loaded.Set(false)
		krt.Err.Set(err.Error())
		return
	}
	krt.Loading.Set(true)
	krt.Err.Set("")
	krt.loadGen++
	gen := krt.loadGen
	type result struct {
		info    *kafka.KSQLDBInfo
		streams []kafka.KSQLDBSource
		tables  []kafka.KSQLDBSource
		queries []kafka.KSQLDBQuery
		topics  []kafka.KSQLDBTopic
	}
	s.RunProfileAsync(c, profileID, 35*time.Second, func(ctx context.Context) (result, error) {
		var r result
		info, err := client.Info(ctx)
		if err != nil {
			return r, err
		}
		r.info = info
		if r.streams, err = client.ListStreams(ctx); err != nil {
			return r, err
		}
		if r.tables, err = client.ListTables(ctx); err != nil {
			return r, err
		}
		if r.queries, err = client.ListQueries(ctx); err != nil {
			return r, err
		}
		if r.topics, err = client.ListTopics(ctx); err != nil {
			return r, err
		}
		return r, nil
	}, func(res result, err error) {
		if gen != krt.loadGen {
			return
		}
		krt.Loading.Set(false)
		krt.Loaded.Set(true)
		if err != nil {
			msg := kafka.FriendlyError(err)
			krt.Err.Set(msg)
			krt.InfoErr.Set(msg)
			return
		}
		krt.Err.Set("")
		krt.InfoErr.Set("")
		krt.Info.Set(res.info)
		krt.Streams.Set(res.streams)
		krt.Tables.Set(res.tables)
		krt.Queries.Set(res.queries)
		krt.Topics.Set(res.topics)
	})
}

// SelectKSQLObject selects one item of the current ksqlDB list and loads its
// detail (DESCRIBE for streams/tables, cached data for queries/topics).
func (s *AppState) SelectKSQLObject(c *ui.Context, profileID string, kind int, name string) {
	krt := s.KSQLDBFor(profileID)
	krt.Kind.Set(kind)
	krt.Selected.Set(name)
	krt.Detail.Set(nil)
	krt.DetailQuery.Set(nil)
	krt.DetailTopic.Set(nil)
	krt.DetailErr.Set("")
	krt.DetailLoading.Set(false)
	// Invalidate any in-flight DESCRIBE response so a late result from the
	// previously selected object cannot overwrite the new selection.
	krt.detailGen++
	switch kind {
	case KSQLKindStreams, KSQLKindTables:
		s.describeKSQLDB(c, profileID, kind, name)
	case KSQLKindQueries:
		for _, q := range krt.Queries.Peek() {
			if q.ID == name {
				qq := q
				krt.DetailQuery.Set(&qq)
				return
			}
		}
	case KSQLKindTopics:
		for _, t := range krt.Topics.Peek() {
			if t.Name == name {
				tt := t
				krt.DetailTopic.Set(&tt)
				return
			}
		}
	}
}

func (s *AppState) describeKSQLDB(c *ui.Context, profileID string, kind int, name string) {
	p, ok := s.Profile(profileID)
	if !ok || strings.TrimSpace(name) == "" {
		return
	}
	krt := s.KSQLDBFor(profileID)
	client, err := kafka.NewKSQLDBClient(p.KSQLDBConfig())
	if err != nil {
		krt.DetailErr.Set(err.Error())
		return
	}
	kindName := "STREAM"
	if kind == KSQLKindTables {
		kindName = "TABLE"
	}
	krt.detailGen++
	gen := krt.detailGen
	krt.DetailLoading.Set(true)
	s.RunProfileAsync(c, profileID, 20*time.Second, func(ctx context.Context) (*kafka.KSQLDBSourceDetail, error) {
		return client.Describe(ctx, kindName, name)
	}, func(d *kafka.KSQLDBSourceDetail, err error) {
		if gen != krt.detailGen {
			return
		}
		krt.DetailLoading.Set(false)
		if err != nil {
			krt.DetailErr.Set(kafka.FriendlyError(err))
			return
		}
		krt.DetailErr.Set("")
		krt.Detail.Set(d)
	})
}

// SetProfileKSQLDB updates the ksqlDB endpoint configuration of a profile and
// persists it. It is allowed while the Kafka session is live because ksqlDB
// uses its own HTTP endpoint.
func (s *AppState) SetProfileKSQLDB(c *ui.Context, profileID string, cfg kafka.KSQLDBConfig) bool {
	p, ok := s.Profile(profileID)
	if !ok {
		return false
	}
	url := strings.TrimRight(strings.TrimSpace(cfg.URL), "/")
	if url != "" {
		if err := kafka.ValidateKSQLDBURL(url); err != nil {
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("ksqlDB 地址无效"), Description: err.Error(), Type: "error"})
			}
			return false
		}
	}
	p.KSQLDBURL = url
	p.KSQLDBUsername = strings.TrimSpace(cfg.Username)
	p.KSQLDBPassword = cfg.Password
	p.KSQLDBInsecureSkipVerify = cfg.InsecureSkipVerify
	p.Normalize()
	profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
	for i := range profiles {
		if profiles[i].ID == profileID {
			profiles[i] = p
			break
		}
	}
	s.Profiles.Set(profiles)
	s.SaveProfiles(c)

	krt := s.KSQLDBFor(profileID)
	krt.loadGen++
	krt.detailGen++
	krt.Loaded.Set(false)
	krt.Err.Set("")
	krt.Info.Set(nil)
	krt.InfoErr.Set("")
	krt.Streams.Set([]kafka.KSQLDBSource{})
	krt.Tables.Set([]kafka.KSQLDBSource{})
	krt.Queries.Set([]kafka.KSQLDBQuery{})
	krt.Topics.Set([]kafka.KSQLDBTopic{})
	krt.Selected.Set("")
	krt.Detail.Set(nil)
	krt.DetailQuery.Set(nil)
	krt.DetailTopic.Set(nil)
	krt.DetailLoading.Set(false)
	krt.DetailErr.Set("")
	if url != "" && s.ConnStateOf(profileID).Status == StatusConnected {
		s.RefreshKSQLDB(c, profileID)
	}
	s.Debugf("ksqldb", tr("更新连接 %s 的 ksqlDB 地址：%s"), p.Name, url)
	return true
}

// OpenKSQLDBTab opens (or focuses) the ksqlDB tab of the active connected
// profile and loads its objects on first use.
func (s *AppState) OpenKSQLDBTab(c *ui.Context) {
	s.OpenKSQLDBTabFor(c, s.ActiveProfileID.Peek())
}

// OpenKSQLDBTabFor opens (or focuses) the ksqlDB tab of one explicit connected
// profile and loads its objects into that profile's runtime on first use.
func (s *AppState) OpenKSQLDBTabFor(c *ui.Context, profileID string) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先连接集群"), Description: tr("在左侧选择一个连接并点击“连接”")})
		}
		return
	}
	s.ActivateProfile(c, p.ID)
	s.SettingsOpen.Set(false)
	if s.GovernanceOpen != nil {
		s.GovernanceOpen.Set(false)
	}
	s.ensureSingletonTab(TabKSQLDB, p.ID, "ksqldb:"+p.ID, "ksqlDB")
	s.maybeLoadKSQLDB(c, p)
}

func (s *AppState) maybeLoadKSQLDB(c *ui.Context, p kafka.ClusterProfile) {
	if !p.HasKSQLDB() {
		return
	}
	krt := s.KSQLDBFor(p.ID)
	if !krt.Loaded.Peek() && !krt.Loading.Peek() {
		s.RefreshKSQLDB(c, p.ID)
	}
}

func ksqlIsSelect(sql string) bool {
	s := strings.TrimSpace(sql)
	for {
		switch {
		case strings.HasPrefix(s, "--"):
			if idx := strings.IndexByte(s, '\n'); idx >= 0 {
				s = strings.TrimSpace(s[idx+1:])
				continue
			}
			return false
		case strings.HasPrefix(s, "/*"):
			if idx := strings.Index(s, "*/"); idx >= 0 {
				s = strings.TrimSpace(s[idx+2:])
				continue
			}
			return false
		}
		break
	}
	upper := strings.ToUpper(s)
	return strings.HasPrefix(upper, "SELECT") || strings.HasPrefix(upper, "WITH")
}

// RunKSQL executes one ksqlDB SQL statement for a profile. SELECT / WITH
// statements run through the streaming /query endpoint and append rows live;
// other statements go through /ksql and render their tabular result. Every
// run is recorded in the query history and log panel.
func (s *AppState) RunKSQL(c *ui.Context, profileID, sql string) {
	sql = strings.TrimSpace(sql)
	if sql == "" {
		return
	}
	p, ok := s.Profile(profileID)
	if !ok {
		return
	}
	krt := s.KSQLDBFor(profileID)
	if krt.Running.Peek() {
		krt.ResultErr.Set(tr("当前已有查询正在运行，请先停止"))
		return
	}
	if kafka.KSQLIsWrite(sql) && s.writeBlocked(c, p, kafka.WriteKSQL) {
		krt.ResultErr.Set(tr("只读模式已开启，禁止执行 ksqlDB 写命令"))
		krt.ResultStatus.Set(tr("执行失败"))
		return
	}
	cfg := p.KSQLDBConfig()
	if strings.TrimSpace(cfg.URL) == "" {
		krt.ResultErr.Set(tr("尚未配置 ksqlDB 地址，请点击“配置 ksqlDB”填写"))
		return
	}
	client, err := kafka.NewKSQLDBClient(cfg)
	if err != nil {
		krt.ResultErr.Set(err.Error())
		return
	}

	krt.SQL.Set(sql)
	krt.Running.Set(true)
	krt.ResultErr.Set("")
	krt.Columns.Set([]string{})
	krt.Rows.Set([]KSQLRow{})
	krt.Logs.Set([]string{})
	krt.QueryID.Set("")
	krt.ResultStatus.Set(tr("正在执行…"))
	krt.ksqlGen++
	gen := krt.ksqlGen
	parent := s.Runtime(profileID).ctx
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	krt.ksqlCancel = cancel
	entryID := s.beginKSQLHistory(p, sql)
	streaming := ksqlIsSelect(sql)

	postLog := func(line string) {
		c.Post(func() {
			if gen != krt.ksqlGen {
				return
			}
			krt.Logs.Update(func(list []string) []string {
				next := append(append([]string(nil), list...), line)
				if len(next) > ksqlMaxLogs {
					next = next[len(next)-ksqlMaxLogs:]
				}
				return next
			})
		})
	}
	finish := func(status string, rows int, runErr error) {
		c.Post(func() {
			if gen != krt.ksqlGen {
				return
			}
			cancel()
			krt.ksqlCancel = nil
			krt.Running.Set(false)
			errMsg := ""
			switch {
			case runErr != nil && (errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded)):
				if errors.Is(runErr, context.Canceled) {
					status = KSQLStatusStopped
					krt.ResultStatus.Set(tr("查询已停止"))
				} else {
					status = KSQLStatusError
					errMsg = kafka.FriendlyError(runErr)
					krt.ResultErr.Set(errMsg)
					krt.ResultStatus.Set(tr("执行失败"))
				}
			case runErr != nil:
				status = KSQLStatusError
				errMsg = kafka.FriendlyError(runErr)
				krt.ResultErr.Set(errMsg)
				krt.ResultStatus.Set(tr("执行失败"))
			case status == "":
				status = KSQLStatusSuccess
				krt.ResultStatus.Set(tr("查询完成"))
			}
			s.finishKSQLHistory(entryID, status, rows, errMsg, krt.Logs.Peek())
		})
	}

	go func() {
		if streaming {
			rowCount := 0
			truncated := false
			_, qerr := client.Query(ctx, sql, func(queryID string, columns []string) {
				cols := append([]string(nil), columns...)
				c.Post(func() {
					if gen != krt.ksqlGen {
						return
					}
					krt.QueryID.Set(queryID)
					krt.Columns.Set(cols)
					krt.ResultStatus.Set(fmt.Sprintf(tr("流式查询运行中 · 已接收 0 行（%s）"), queryID))
					krt.Logs.Update(func(list []string) []string {
						line := tr("▶ 流式查询已开始")
						if queryID != "" {
							line += "（queryId=" + queryID + "）"
						}
						return appendLogLine(list, line)
					})
				})
			}, func(values []string) {
				rowCount++
				if rowCount <= ksqlMaxRows {
					n := rowCount
					vals := append([]string(nil), values...)
					c.Post(func() {
						if gen != krt.ksqlGen {
							return
						}
						krt.rowSeq++
						id := krt.rowSeq
						krt.Rows.Update(func(rows []KSQLRow) []KSQLRow {
							return append(rows, KSQLRow{ID: id, Values: vals})
						})
						krt.ResultStatus.Set(fmt.Sprintf(tr("流式查询运行中 · 已接收 %d 行"), n))
					})
				} else if !truncated {
					truncated = true
					postLog(fmt.Sprintf(tr("结果超过 %d 行，仅显示前 %d 行（后台继续计数）"), ksqlMaxRows, ksqlMaxRows))
				}
			})
			if qerr != nil {
				if !errors.Is(qerr, context.Canceled) {
					postLog("✗ " + kafka.FriendlyError(qerr))
				}
				finish("", rowCount, qerr)
				return
			}
			postLog(fmt.Sprintf(tr("■ 流式查询结束，共接收 %d 行"), rowCount))
			finish(KSQLStatusSuccess, rowCount, nil)
			return
		}

		results, xerr := client.Execute(ctx, sql)
		if xerr != nil {
			if !errors.Is(xerr, context.Canceled) {
				postLog("✗ " + kafka.FriendlyError(xerr))
			}
			finish("", 0, xerr)
			return
		}
		var cols []string
		var rows []KSQLRow
		var msgs []string
		seq := 0
		for _, res := range results {
			if res.Message != "" {
				msgs = append(msgs, res.Message)
			}
			if len(res.Columns) > 0 {
				cols = append([]string(nil), res.Columns...)
			}
			for _, vals := range res.Rows {
				seq++
				rows = append(rows, KSQLRow{ID: seq, Values: append([]string(nil), vals...)})
			}
		}
		c.Post(func() {
			if gen != krt.ksqlGen {
				return
			}
			krt.Columns.Set(cols)
			krt.Rows.Set(rows)
			status := tr("执行成功")
			if len(msgs) > 0 {
				status = tr("执行成功：") + msgs[0]
			}
			if len(rows) > 0 {
				status += fmt.Sprintf(tr("（%d 行）"), len(rows))
			}
			krt.ResultStatus.Set(status)
			krt.Logs.Update(func(list []string) []string {
				next := list
				for _, m := range msgs {
					next = appendLogLine(next, "✓ "+m)
				}
				if len(msgs) == 0 {
					next = appendLogLine(next, fmt.Sprintf(tr("✓ 执行成功，返回 %d 行"), len(rows)))
				}
				return next
			})
			cancel()
			krt.ksqlCancel = nil
			krt.Running.Set(false)
			s.finishKSQLHistory(entryID, KSQLStatusSuccess, len(rows), "", krt.Logs.Peek())
		})
	}()
}

func appendLogLine(list []string, line string) []string {
	next := append(append([]string(nil), list...), line)
	if len(next) > ksqlMaxLogs {
		next = next[len(next)-ksqlMaxLogs:]
	}
	return next
}

// StopKSQL cancels the running ksqlDB query of a profile.
func (s *AppState) StopKSQL(profileID string) {
	krt := s.KSQLDBFor(profileID)
	if !krt.Running.Peek() {
		return
	}
	krt.ResultStatus.Set(tr("正在停止…"))
	if krt.ksqlCancel != nil {
		krt.ksqlCancel()
	}
}

// beginKSQLHistory prepends a running entry to the persisted query history.
func (s *AppState) beginKSQLHistory(p kafka.ClusterProfile, sql string) string {
	s.ksqlHistoryMu.Lock()
	defer s.ksqlHistoryMu.Unlock()
	id := fmt.Sprintf("ksql-%d", time.Now().UnixNano())
	entry := storage.KSQLHistoryEntry{
		ID:          id,
		ProfileID:   p.ID,
		ProfileName: p.Name,
		SQL:         sql,
		StartedAt:   time.Now().Format(time.RFC3339),
		Status:      KSQLStatusRunning,
	}
	entries := append([]storage.KSQLHistoryEntry{entry}, s.KSQLHistory.Peek()...)
	if len(entries) > storage.MaxKSQLHistory {
		entries = entries[:storage.MaxKSQLHistory]
	}
	s.KSQLHistory.Set(entries)
	s.persistKSQLHistoryLocked(entries)
	return id
}

func (s *AppState) finishKSQLHistory(id, status string, rows int, errMsg string, logs []string) {
	s.ksqlHistoryMu.Lock()
	defer s.ksqlHistoryMu.Unlock()
	entries := append([]storage.KSQLHistoryEntry(nil), s.KSQLHistory.Peek()...)
	for i := range entries {
		if entries[i].ID != id {
			continue
		}
		entries[i].Status = status
		entries[i].Rows = rows
		entries[i].Error = errMsg
		entries[i].Logs = append([]string(nil), logs...)
		if t, err := time.Parse(time.RFC3339, entries[i].StartedAt); err == nil {
			entries[i].DurationMs = time.Since(t).Milliseconds()
		}
		break
	}
	s.KSQLHistory.Set(entries)
	s.persistKSQLHistoryLocked(entries)
}

func (s *AppState) persistKSQLHistoryLocked(entries []storage.KSQLHistoryEntry) {
	if s.Store == nil {
		return
	}
	_ = s.Store.SaveKSQLHistory(entries)
}

// ClearKSQLHistory empties the persisted query history.
func (s *AppState) ClearKSQLHistory(c *ui.Context) {
	s.ksqlHistoryMu.Lock()
	s.KSQLHistory.Set([]storage.KSQLHistoryEntry{})
	s.persistKSQLHistoryLocked([]storage.KSQLHistoryEntry{})
	s.ksqlHistoryMu.Unlock()
	if c != nil {
		c.Toast(tr("ksqlDB 查询历史已清空"))
	}
}
