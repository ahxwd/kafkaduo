// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"errors"
	"fmt"
	"strings"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// Invalid connection cleanup: scan saved connections for broken
// configurations (failed profile validation, illegal folder paths or
// same-folder duplicate names) and remove the selected invalid ones in one
// persisted batch. Connected/connecting sessions are skipped until the user
// disconnects them, and valid connections can never be deleted through this
// path.

// InvalidProfileIssue is one reason a profile is considered invalid.
type InvalidProfileIssue struct {
	// Code is a stable identifier: "validation", "folder" or "duplicate".
	Code    string
	Message string
}

// InvalidProfile is one connection flagged by ScanInvalidProfiles.
type InvalidProfile struct {
	ProfileID string
	Name      string
	Folder    string
	Env       string
	ReadOnly  bool
	Busy      bool
	Issues    []InvalidProfileIssue
}

// InvalidCleanupResult reports what CleanupInvalidProfiles did.
type InvalidCleanupResult struct {
	Deleted      int
	DeletedIDs   []string
	DeletedNames []string
	Skipped      []InvalidProfile
}

// ScanInvalidProfiles returns the saved connections that currently fail
// validation or conflict with another connection in the same folder, in
// sidebar order. It is read-only and never opens a connection.
func (s *AppState) ScanInvalidProfiles() []InvalidProfile {
	profiles := s.Profiles.Peek()
	if len(profiles) == 0 {
		return nil
	}
	// Same-folder duplicate names (case-insensitive, trimmed), like the
	// template conflict key. Empty names are already reported by Validate.
	byKey := make(map[string][]int, len(profiles))
	for i, p := range profiles {
		name := strings.ToLower(strings.TrimSpace(p.Name))
		if name == "" {
			continue
		}
		key := NormalizeFolderPathLenient(p.Folder) + "\x00" + name
		byKey[key] = append(byKey[key], i)
	}

	var out []InvalidProfile
	for i, p := range profiles {
		var issues []InvalidProfileIssue
		for _, problem := range p.Validate() {
			issues = append(issues, InvalidProfileIssue{Code: "validation", Message: problem})
		}
		if strings.TrimSpace(p.Folder) != "" {
			if _, err := NormalizeFolderPath(p.Folder); err != nil {
				issues = append(issues, InvalidProfileIssue{Code: "folder", Message: err.Error()})
			}
		}
		if name := strings.ToLower(strings.TrimSpace(p.Name)); name != "" {
			key := NormalizeFolderPathLenient(p.Folder) + "\x00" + name
			if group := byKey[key]; len(group) > 1 {
				var others []string
				for _, idx := range group {
					if idx == i {
						continue
					}
					other := strings.TrimSpace(profiles[idx].Name)
					if other == "" {
						other = profiles[idx].ID
					}
					others = append(others, other)
				}
				issues = append(issues, InvalidProfileIssue{
					Code:    "duplicate",
					Message: fmt.Sprintf(tr("同文件夹内与其他连接重名：%s"), strings.Join(others, "、")),
				})
			}
		}
		if len(issues) == 0 {
			continue
		}
		out = append(out, InvalidProfile{
			ProfileID: p.ID,
			Name:      p.Name,
			Folder:    p.Folder,
			Env:       p.EffectiveEnv(),
			ReadOnly:  p.ReadOnly,
			Busy:      s.ProfileBusy(p.ID),
			Issues:    issues,
		})
	}
	return out
}

// CleanupInvalidProfiles removes the selected invalid connections in one
// persisted batch. Every requested ID must currently be flagged by
// ScanInvalidProfiles; otherwise the call is rejected before mutating
// anything, so a valid connection can never be deleted through this API.
// Busy (connected/connecting) profiles are skipped and reported in Skipped.
// Deleted profiles lose their stored credentials, runtime state, snapshots
// and workspace tabs, mirroring DeleteProfile.
func (s *AppState) CleanupInvalidProfiles(c *ui.Context, ids []string) (InvalidCleanupResult, error) {
	var result InvalidCleanupResult
	if len(ids) == 0 {
		return result, errors.New(tr("请先选择要清理的无效连接"))
	}
	invalid := s.ScanInvalidProfiles()
	invalidByID := make(map[string]InvalidProfile, len(invalid))
	for _, item := range invalid {
		invalidByID[item.ProfileID] = item
	}
	reqSet := make(map[string]bool, len(ids))
	for _, id := range ids {
		if reqSet[id] {
			continue
		}
		reqSet[id] = true
		if _, ok := invalidByID[id]; !ok {
			return result, errors.New(tr("所选连接不是无效连接，已拒绝清理"))
		}
	}
	delSet := make(map[string]bool, len(reqSet))
	for id := range reqSet {
		item := invalidByID[id]
		if item.Busy {
			result.Skipped = append(result.Skipped, item)
			continue
		}
		delSet[id] = true
	}
	if len(delSet) == 0 {
		return result, nil
	}

	profiles := s.Profiles.Peek()
	kept := make([]kafka.ClusterProfile, 0, len(profiles))
	for _, p := range profiles {
		if delSet[p.ID] {
			continue
		}
		kept = append(kept, p)
	}

	// Tear down per-profile runtime state before dropping the profiles.
	for _, p := range profiles {
		if !delSet[p.ID] {
			continue
		}
		s.cancelFolderJobsForProfile(p.ID)
		s.stopTailsFor(p.ID)
		if rt, ok := s.runtimes[p.ID]; ok && rt.KSQL != nil {
			rt.KSQL.stop()
		}
		s.removeProfileSnapshots(c, p.ID)
		s.MemoryScheduler().Remove(p.ID)
		s.dropRuntime(p.ID)
		result.Deleted++
		result.DeletedIDs = append(result.DeletedIDs, p.ID)
		result.DeletedNames = append(result.DeletedNames, p.Name)
	}
	if result.Deleted == 0 {
		return result, nil
	}

	// One write: SaveProfiles rewrites credentials.json from the remaining
	// profiles, so deleted passwords/ksqlDB passwords/JAAS configs are gone.
	s.Profiles.Set(kept)
	s.SaveProfiles(c)

	connStates := s.ConnStates.Peek()
	nextConn := make(map[string]ConnState, len(connStates))
	for id, cs := range connStates {
		if !delSet[id] {
			nextConn[id] = cs
		}
	}
	s.ConnStates.Set(nextConn)

	wasActive := delSet[s.ActiveProfileID.Peek()]
	if wasActive {
		s.clearActiveView()
		s.ActiveProfileID.Set("")
	}

	var keptTabs []WorkspaceTab
	for _, t := range s.Tabs.Peek() {
		if delSet[t.ProfileID] || (wasActive && !profileExists(kept, t.ProfileID)) {
			s.DropTopicData(t.ID)
			continue
		}
		keptTabs = append(keptTabs, t)
	}
	s.Tabs.Set(keptTabs)
	if wasActive && len(kept) > 0 {
		next := kept[0].ID
		for _, t := range keptTabs {
			if _, ok := s.connectedProfile(t.ProfileID); ok {
				next = t.ProfileID
				break
			}
		}
		s.SetActiveProfile(c, next)
	}
	s.ensureActiveTab()
	s.Debugf("batch", tr("清理无效连接：%d 个（跳过 %d 个）"), result.Deleted, len(result.Skipped))
	return result, nil
}
