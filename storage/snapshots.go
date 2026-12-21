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

	"mygo-kafkatool/kafka"
)

const lagSnapshotsName = "lag_snapshots.json"

// LagSnapshotFile is the persisted layout of lag_snapshots.json. Snapshots are
// keyed by profile ID and consumer group, ordered oldest to newest.
type LagSnapshotFile struct {
	Version  int                                             `json:"version"`
	Profiles map[string]map[string][]*kafka.GroupLagSnapshot `json:"profiles"`
}

// LoadLagSnapshots reads the persisted lag snapshot history. A missing file
// yields an empty map; a corrupt file returns a descriptive error.
func (s *Store) LoadLagSnapshots() (map[string]map[string][]*kafka.GroupLagSnapshot, error) {
	raw, err := os.ReadFile(s.path(lagSnapshotsName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]map[string][]*kafka.GroupLagSnapshot{}, nil
		}
		return nil, fmt.Errorf("读取 %s 失败：%w", lagSnapshotsName, err)
	}
	var file LagSnapshotFile
	if err := json.Unmarshal(raw, &file); err != nil {
		return nil, fmt.Errorf("解析 %s 失败：%w", lagSnapshotsName, err)
	}
	if file.Profiles == nil {
		file.Profiles = map[string]map[string][]*kafka.GroupLagSnapshot{}
	}
	return file.Profiles, nil
}

// SaveLagSnapshots atomically writes the lag snapshot history.
func (s *Store) SaveLagSnapshots(profiles map[string]map[string][]*kafka.GroupLagSnapshot) error {
	if profiles == nil {
		profiles = map[string]map[string][]*kafka.GroupLagSnapshot{}
	}
	file := LagSnapshotFile{Version: fileVersion, Profiles: profiles}
	raw, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return err
	}
	if err := writeFileAtomic(s.path(lagSnapshotsName), raw, 0o600); err != nil {
		return fmt.Errorf("写入 %s 失败：%w", lagSnapshotsName, err)
	}
	return nil
}
