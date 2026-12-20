package uiapp

import (
	"encoding/json"
	"errors"

	"mygo-kafkatool/storage"
)

// settingsExportKind identifies a KafkaDuo settings export file.
const settingsExportKind = "kafkaduo-settings"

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
// also accepting a bare preferences object.
func importSettingsJSON(data []byte) (storage.Preferences, error) {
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
		return *probe.Preferences, nil
	}
	if probe.Preferences != nil {
		return *probe.Preferences, nil
	}
	var p storage.Preferences
	if err := json.Unmarshal(data, &p); err != nil {
		return storage.Preferences{}, err
	}
	return p, nil
}
