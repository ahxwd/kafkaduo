// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
)

const (
	// KSQLHistoryName is the file holding recent ksqlDB queries.
	KSQLHistoryName = "ksqldb_history.json"
	// MaxKSQLHistory caps how many history entries are kept.
	MaxKSQLHistory = 100
)

// KSQLHistoryEntry is one executed ksqlDB SQL statement shown in the query
// history and log panel.
type KSQLHistoryEntry struct {
	ID          string   `json:"id"`
	ProfileID   string   `json:"profile_id"`
	ProfileName string   `json:"profile_name,omitempty"`
	SQL         string   `json:"sql"`
	StartedAt   string   `json:"started_at"`
	DurationMs  int64    `json:"duration_ms"`
	Status      string   `json:"status"` // running | success | error | stopped
	Rows        int      `json:"rows"`
	Error       string   `json:"error,omitempty"`
	Logs        []string `json:"logs,omitempty"`
}

// LoadKSQLHistory reads the persisted ksqlDB query history. A missing file
// returns an empty slice; a corrupt file returns an error.
func (s *Store) LoadKSQLHistory() ([]KSQLHistoryEntry, error) {
	raw, err := os.ReadFile(s.path(KSQLHistoryName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []KSQLHistoryEntry{}, nil
		}
		return nil, fmt.Errorf("读取 %s 失败：%w", KSQLHistoryName, err)
	}
	if strings.TrimSpace(string(raw)) == "" {
		return []KSQLHistoryEntry{}, nil
	}
	var entries []KSQLHistoryEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, fmt.Errorf("解析 %s 失败：%w", KSQLHistoryName, err)
	}
	if len(entries) > MaxKSQLHistory {
		entries = entries[:MaxKSQLHistory]
	}
	return entries, nil
}

// SaveKSQLHistory atomically writes the query history (0600).
func (s *Store) SaveKSQLHistory(entries []KSQLHistoryEntry) error {
	if len(entries) > MaxKSQLHistory {
		entries = entries[:MaxKSQLHistory]
	}
	if entries == nil {
		entries = []KSQLHistoryEntry{}
	}
	raw, err := json.MarshalIndent(entries, "", "  ")
	if err != nil {
		return err
	}
	if err := writeFileAtomic(s.path(KSQLHistoryName), raw, 0o600); err != nil {
		return fmt.Errorf("写入 %s 失败：%w", KSQLHistoryName, err)
	}
	return nil
}
