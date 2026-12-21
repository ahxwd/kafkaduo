// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"encoding/json"
	"errors"
	"fmt"

	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

// settingsExportKind identifies a KafkaDuo settings export file.
const settingsExportKind = "kafkaduo-settings"

// maxSettingsImportBytes caps the settings file handed to importSettingsJSON
// before it is parsed. A real settings document is a few kilobytes; the cap
// only stops a hostile or mistaken file selection from spiking memory.
const maxSettingsImportBytes = 16 << 20 // 16 MiB

// settingsExport is the JSON envelope written by "导出设置". Preferences
// never contain secrets (passwords, app lock hash, backup key and update
// token live in credentials.json), so the export is safe to share.
type settingsExport struct {
	App         string              `json:"app"`
	Kind        string              `json:"kind"`
	Version     int                 `json:"version"`
	ExportedAt  string              `json:"exported_at,omitempty"`
	Preferences storage.Preferences `json:"preferences"`
}

// exportSettingsJSON encodes the user-facing preferences as a settings file.
// Per-install state (active profile, last topic per tab) is dropped.
func exportSettingsJSON(p storage.Preferences, exportedAt string) ([]byte, error) {
	p.ActiveProfileID = ""
	p.LastTopic = nil
	// Keep the export within the same folder depth/count limits the runtime
	// enforces so re-importing an exported file always succeeds.
	p.ConnectionFolders = func() []string {
		clean, err := state.NormalizeFolderSet(p.ConnectionFolders)
		if err != nil {
			return state.SanitizeFolderSet(p.ConnectionFolders)
		}
		return clean
	}()
	env := settingsExport{
		App:         "KafkaDuo",
		Kind:        settingsExportKind,
		Version:     1,
		ExportedAt:  exportedAt,
		Preferences: p,
	}
	return json.MarshalIndent(env, "", "  ")
}

// importSettingsJSON parses a settings file written by exportSettingsJSON,
// also accepting a bare preferences object. Files beyond
// maxSettingsImportBytes are rejected before parsing.
func importSettingsJSON(data []byte) (storage.Preferences, error) {
	if len(data) > maxSettingsImportBytes {
		return storage.Preferences{}, fmt.Errorf("设置文件超过 %d MB 上限", maxSettingsImportBytes>>20)
	}
	var probe struct {
		Kind        *string              `json:"kind"`
		Preferences *storage.Preferences `json:"preferences"`
	}
	if err := json.Unmarshal(data, &probe); err != nil {
		return storage.Preferences{}, err
	}
	if probe.Kind != nil {
		if *probe.Kind != settingsExportKind {
			return storage.Preferences{}, errors.New("unsupported settings kind: " + *probe.Kind)
		}
		if probe.Preferences == nil {
			return storage.Preferences{}, errors.New("settings file has no preferences object")
		}
	}
	var p storage.Preferences
	if probe.Preferences != nil {
		p = *probe.Preferences
	} else if err := json.Unmarshal(data, &p); err != nil {
		return storage.Preferences{}, err
	}
	folders, err := state.NormalizeFolderSet(p.ConnectionFolders)
	if err != nil {
		return storage.Preferences{}, fmt.Errorf("设置文件中的文件夹不符合限制：%v", err)
	}
	p.ConnectionFolders = folders
	return p, nil
}
