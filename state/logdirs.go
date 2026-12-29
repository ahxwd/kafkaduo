// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// LogDirsData is the reactive state of the standalone LogDirs drill-down tab.
// Each connection owns its own instance so filtering and sorting one cluster
// never changes another connection's view.
type LogDirsData struct {
	Snapshot *ui.Signal[*kafka.LogDirSnapshot]
	Loading  *ui.Signal[bool]
	Loaded   *ui.Signal[bool]
	Err      *ui.Signal[string]

	// BrokerFilter is "" (all brokers) or a decimal broker ID.
	BrokerFilter *ui.Signal[string]
	// Query filters directories by a case-insensitive path substring.
	Query *ui.Signal[string]
	// Sort is one of kafka.LogDirSort* and SortDesc toggles the direction.
	Sort     *ui.Signal[string]
	SortDesc *ui.Signal[bool]
	// SelectedDir is the key ("broker|dir") of the directory row chosen for
	// the top-topics drill-down; empty when no directory is selected.
	SelectedDir *ui.Signal[string]

	gen int
}

func newLogDirsData() *LogDirsData {
	return &LogDirsData{
		Snapshot:     ui.NewSignal[*kafka.LogDirSnapshot](nil),
		Loading:      ui.NewSignal(false),
		Loaded:       ui.NewSignal(false),
		Err:          ui.NewSignal(""),
		BrokerFilter: ui.NewSignal(""),
		Query:        ui.NewSignal(""),
		Sort:         ui.NewSignal(kafka.LogDirSortUsage),
		SortDesc:     ui.NewSignal(true),
		SelectedDir:  ui.NewSignal(""),
	}
}

func resetLogDirsData(d *LogDirsData) {
	if d == nil {
		return
	}
	d.gen++
	d.Snapshot.Set(nil)
	d.Loading.Set(false)
	d.Loaded.Set(false)
	d.Err.Set("")
	d.BrokerFilter.Set("")
	d.Query.Set("")
	d.Sort.Set(kafka.LogDirSortUsage)
	d.SortDesc.Set(true)
	if d.SelectedDir != nil {
		d.SelectedDir.Set("")
	}
}

// LogDirs returns the LogDirs state of the active profile, falling back to a
// shared instance when no profile is selected.
func (s *AppState) LogDirs() *LogDirsData {
	id := s.ActiveProfileID.Peek()
	if id == "" {
		if s.logDirsData == nil {
			s.logDirsData = newLogDirsData()
		}
		return s.logDirsData
	}
	return s.Runtime(id).LogDirs
}

// OpenLogDirsTab opens (or focuses) the LogDirs drill-down tab of the active
// profile and loads its log directory snapshot.
func (s *AppState) OpenLogDirsTab(c *ui.Context) {
	p, ok := s.connectedActiveProfile()
	if !ok {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先连接集群"), Description: tr("在左侧选择一个连接并点击“连接”")})
		}
		return
	}
	s.OpenLogDirsTabFor(c, p.ID)
}

// OpenLogDirsTabFor opens (or focuses) the LogDirs drill-down tab of one
// connected profile. It is used by the overview disk card and the sidebar so
// the drill-down always belongs to the cluster the card belongs to.
func (s *AppState) OpenLogDirsTabFor(c *ui.Context, profileID string) {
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
	_, created := s.ensureSingletonTab(TabLogDirs, p.ID, "logdirs:"+p.ID, tr("日志目录分析"))
	ld := s.Runtime(p.ID).LogDirs
	if created || (!ld.Loaded.Peek() && !ld.Loading.Peek()) {
		s.LoadLogDirsFor(c, p.ID)
	}
}

// LoadLogDirsFor collects the log directory snapshot of one connected profile
// into that profile's own LogDirs state.
func (s *AppState) LoadLogDirsFor(c *ui.Context, profileID string) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		return
	}
	if c == nil {
		return
	}
	rt := s.Runtime(profileID)
	ld := rt.LogDirs
	ld.gen++
	gen := ld.gen
	ld.Loading.Set(true)
	ld.Err.Set("")
	s.Debugf("logdirs", tr("采集日志目录 %s"), p.Name)
	s.RunProfileAsync(c, profileID, 40*time.Second, func(ctx context.Context) (*kafka.LogDirSnapshot, error) {
		if cl, release, ok := rt.clientPool.borrowShared(); ok {
			defer release()
			return kafka.CollectLogDirsWithClient(ctx, cl)
		}
		return kafka.CollectLogDirs(ctx, p)
	}, func(snap *kafka.LogDirSnapshot, err error) {
		if ld.gen != gen {
			return
		}
		ld.Loading.Set(false)
		if err != nil {
			ld.Err.Set(kafka.FriendlyError(err))
			s.Debugf("logdirs", tr("采集日志目录失败：%s"), kafka.FriendlyError(err))
			return
		}
		ld.Snapshot.Set(snap)
		ld.Loaded.Set(true)
		if snap != nil {
			s.Debugf("logdirs", tr("采集日志目录成功：%d 个目录，失败节点 %d 个"), len(snap.Dirs), len(snap.Failed))
		}
	})
}

// clearLogDirsData releases the snapshot held by one profile's LogDirs tab
// while keeping its filter signals usable for a later reload.
func (s *AppState) clearLogDirsData(profileID string) {
	rt, ok := s.runtimes[profileID]
	if !ok || rt == nil || rt.LogDirs == nil {
		return
	}
	rt.LogDirs.gen++
	rt.LogDirs.Snapshot.Set(nil)
	rt.LogDirs.Loaded.Set(false)
	rt.LogDirs.Loading.Set(false)
	rt.LogDirs.Err.Set("")
}
