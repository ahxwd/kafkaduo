// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"strings"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// PinnedColumnsPreferenceKey returns the preferences map key for one
// connection's Topic message-column pin list.
func PinnedColumnsPreferenceKey(profileID, topic string) string {
	return strings.TrimSpace(profileID) + "|" + topic
}

// SetTopicPinnedColumns updates one Topic tab's pinned message columns and
// persists the choice in preferences so reopening the tab or app preserves it.
func (s *AppState) SetTopicPinnedColumns(c *ui.Context, tabID string, cols []kafka.MessageColumn) {
	if s == nil {
		return
	}
	clean := make([]kafka.MessageColumn, 0, len(cols))
	seen := map[string]bool{}
	for _, col := range cols {
		col.Source = strings.TrimSpace(col.Source)
		col.Key = strings.TrimSpace(col.Key)
		if !col.Valid() || seen[col.ID()] {
			continue
		}
		seen[col.ID()] = true
		clean = append(clean, col)
	}
	if d := s.topicData[tabID]; d != nil && d.PinnedColumns != nil {
		d.PinnedColumns.Set(clean)
	}
	if s.Store == nil {
		return
	}
	tab, ok := s.TabByID(tabID)
	if !ok {
		return
	}
	key := PinnedColumnsPreferenceKey(tab.ProfileID, tab.Topic)
	prefs := s.Prefs.Peek()
	if len(clean) == 0 {
		if len(prefs.PinnedMessageColumns) == 0 {
			return
		}
		delete(prefs.PinnedMessageColumns, key)
	} else {
		if prefs.PinnedMessageColumns == nil {
			prefs.PinnedMessageColumns = map[string][]kafka.MessageColumn{}
		}
		prefs.PinnedMessageColumns[key] = append([]kafka.MessageColumn(nil), clean...)
	}
	s.Prefs.Set(prefs)
	s.SavePrefs(c)
}

// forgetPinnedColumnsForProfile removes stored message column pins belonging
// to a deleted connection profile.
func (s *AppState) forgetPinnedColumnsForProfile(c *ui.Context, profileID string) {
	if s == nil || s.Store == nil || strings.TrimSpace(profileID) == "" {
		return
	}
	prefs := s.Prefs.Peek()
	if len(prefs.PinnedMessageColumns) == 0 {
		return
	}
	prefix := profileID + "|"
	changed := false
	for key := range prefs.PinnedMessageColumns {
		if strings.HasPrefix(key, prefix) {
			delete(prefs.PinnedMessageColumns, key)
			changed = true
		}
	}
	if !changed {
		return
	}
	s.Prefs.Set(prefs)
	s.SavePrefs(c)
}
