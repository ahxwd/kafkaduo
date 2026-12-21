// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// hydrateLagSnapshots loads the persisted snapshot history of one profile into
// its runtime groups state. It is called when the group list or a group detail
// is loaded so snapshots saved in earlier sessions are available again.
func (s *AppState) hydrateLagSnapshots(profileID string, gd *GroupsData) {
	if s == nil || gd == nil || profileID == "" {
		return
	}
	s.lagSnapshotsMu.Lock()
	var hist map[string][]*kafka.GroupLagSnapshot
	if perProfile := s.lagSnapshots[profileID]; len(perProfile) > 0 {
		hist = make(map[string][]*kafka.GroupLagSnapshot, len(perProfile))
		for g, list := range perProfile {
			if len(list) > 0 {
				hist[g] = append([]*kafka.GroupLagSnapshot(nil), list...)
			}
		}
	}
	s.lagSnapshotsMu.Unlock()
	if len(hist) == 0 {
		return
	}
	latest := make(map[string]*kafka.GroupLagSnapshot, len(hist))
	for g, list := range hist {
		latest[g] = list[len(list)-1]
	}
	gd.LagHistory.Set(hist)
	gd.LagSnapshots.Set(latest)
}

// saveLagSnapshots persists the in-memory snapshot map to lag_snapshots.json.
func (s *AppState) saveLagSnapshots(c *ui.Context) {
	if s.Store == nil {
		return
	}
	s.lagSnapshotsMu.Lock()
	cp := make(map[string]map[string][]*kafka.GroupLagSnapshot, len(s.lagSnapshots))
	for pid, groups := range s.lagSnapshots {
		gc := make(map[string][]*kafka.GroupLagSnapshot, len(groups))
		for g, list := range groups {
			if len(list) > 0 {
				gc[g] = append([]*kafka.GroupLagSnapshot(nil), list...)
			}
		}
		if len(gc) > 0 {
			cp[pid] = gc
		}
	}
	s.lagSnapshotsMu.Unlock()
	if err := s.Store.SaveLagSnapshots(cp); err != nil && c != nil {
		c.AddToast(ui.Toast{Title: tr("保存 Lag 快照失败"), Description: err.Error(), Type: "error"})
	}
}

// setGroupSnapshots updates one group's snapshot history in memory and
// returns the new latest snapshot map (nil when empty).
func (s *AppState) setGroupSnapshots(profileID, group string, list []*kafka.GroupLagSnapshot) {
	s.lagSnapshotsMu.Lock()
	if s.lagSnapshots == nil {
		s.lagSnapshots = map[string]map[string][]*kafka.GroupLagSnapshot{}
	}
	if len(list) == 0 {
		if perProfile := s.lagSnapshots[profileID]; perProfile != nil {
			delete(perProfile, group)
			if len(perProfile) == 0 {
				delete(s.lagSnapshots, profileID)
			}
		}
	} else {
		if s.lagSnapshots[profileID] == nil {
			s.lagSnapshots[profileID] = map[string][]*kafka.GroupLagSnapshot{}
		}
		s.lagSnapshots[profileID][group] = append([]*kafka.GroupLagSnapshot(nil), list...)
	}
	s.lagSnapshotsMu.Unlock()
}

// refreshGroupSnapshotSignals mirrors the persisted history of one profile
// into its runtime signals.
func (s *AppState) refreshGroupSnapshotSignals(profileID string, gd *GroupsData) {
	if gd == nil || profileID == "" {
		return
	}
	s.lagSnapshotsMu.Lock()
	var hist map[string][]*kafka.GroupLagSnapshot
	if perProfile := s.lagSnapshots[profileID]; len(perProfile) > 0 {
		hist = make(map[string][]*kafka.GroupLagSnapshot, len(perProfile))
		for g, list := range perProfile {
			if len(list) > 0 {
				hist[g] = append([]*kafka.GroupLagSnapshot(nil), list...)
			}
		}
	}
	s.lagSnapshotsMu.Unlock()
	if len(hist) == 0 {
		gd.LagHistory.Set(nil)
		gd.LagSnapshots.Set(nil)
		return
	}
	latest := make(map[string]*kafka.GroupLagSnapshot, len(hist))
	for g, list := range hist {
		latest[g] = list[len(list)-1]
	}
	gd.LagHistory.Set(hist)
	gd.LagSnapshots.Set(latest)
}

// removeGroupSnapshots drops every saved snapshot of one group of a profile
// and persists the change.
func (s *AppState) removeGroupSnapshots(c *ui.Context, profileID, group string) {
	if profileID == "" || group == "" {
		return
	}
	s.setGroupSnapshots(profileID, group, nil)
	s.saveLagSnapshots(c)
	if rt, ok := s.runtimes[profileID]; ok && rt.Groups != nil {
		s.refreshGroupSnapshotSignals(profileID, rt.Groups)
	}
}

// removeProfileSnapshots drops every saved snapshot of one connection (called
// when the connection is deleted) and persists the change.
func (s *AppState) removeProfileSnapshots(c *ui.Context, profileID string) {
	if profileID == "" {
		return
	}
	s.lagSnapshotsMu.Lock()
	_, existed := s.lagSnapshots[profileID]
	delete(s.lagSnapshots, profileID)
	s.lagSnapshotsMu.Unlock()
	if existed {
		s.saveLagSnapshots(c)
	}
	if rt, ok := s.runtimes[profileID]; ok && rt.Groups != nil {
		s.refreshGroupSnapshotSignals(profileID, rt.Groups)
	}
}

// ApplySnapshotKeep trims every group's snapshot history of every profile to
// keep entries and persists the result. Called when the preference changes.
func (s *AppState) ApplySnapshotKeep(c *ui.Context, keep int) {
	if keep < 1 {
		keep = 1
	}
	s.lagSnapshotsMu.Lock()
	for pid, groups := range s.lagSnapshots {
		for g, list := range groups {
			if len(list) > keep {
				groups[g] = append([]*kafka.GroupLagSnapshot(nil), list[len(list)-keep:]...)
			}
		}
		if len(groups) == 0 {
			delete(s.lagSnapshots, pid)
		}
	}
	s.lagSnapshotsMu.Unlock()
	s.saveLagSnapshots(c)
	for pid, rt := range s.runtimes {
		if rt.Groups != nil {
			s.refreshGroupSnapshotSignals(pid, rt.Groups)
		}
	}
}

// GroupSnapshotHistory returns the saved snapshot history of one group for
// the active profile (oldest to newest).
func (s *AppState) GroupSnapshotHistory(group string) []*kafka.GroupLagSnapshot {
	gd := s.Groups()
	if gd == nil || gd.LagHistory == nil {
		return nil
	}
	list := gd.LagHistory.Peek()[group]
	return append([]*kafka.GroupLagSnapshot(nil), list...)
}
