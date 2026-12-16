// Package storage persists connection profiles and preferences locally with
// atomic writes and keeps SASL passwords in a separate 0600 file.
package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mygo-kafkatool/kafka"
)

const (
	fileVersion     = 1
	connectionsName = "connections.json"
	credentialsName = "credentials.json"
	prefsName       = "preferences.json"
)

// Preferences holds app-level settings that survive restarts.
type Preferences struct {
	ActiveProfileID string            `json:"active_profile_id,omitempty"`
	SidebarWidth    float32           `json:"sidebar_width,omitempty"`
	Theme           string            `json:"theme,omitempty"` // "system" | "light" | "dark"
	LastTopic       map[string]string `json:"last_topic,omitempty"`
	LastTab         string            `json:"last_tab,omitempty"`
}

// Data is everything Load returns.
type Data struct {
	Profiles    []kafka.ClusterProfile
	Preferences Preferences
}

type connectionsFile struct {
	Version     int                    `json:"version"`
	UpdatedAt   string                 `json:"updated_at"`
	Connections []kafka.ClusterProfile `json:"connections"`
}

type credentialsFile struct {
	Version   int               `json:"version"`
	Passwords map[string]string `json:"passwords"`
}

// Store is rooted at a directory holding the JSON files.
type Store struct {
	Dir string
}

// DefaultStore opens the per-user configuration directory:
// macOS ~/Library/Application Support/KafkaDuo, Linux $XDG_CONFIG_HOME or
// ~/.config/KafkaDuo, Windows %AppData%\KafkaDuo. KAFKADUO_HOME overrides it.
func DefaultStore() (*Store, error) {
	if dir := strings.TrimSpace(os.Getenv("KAFKADUO_HOME")); dir != "" {
		return New(dir)
	}
	base, err := os.UserConfigDir()
	if err != nil || base == "" {
		home, herr := os.UserHomeDir()
		if herr != nil {
			return nil, fmt.Errorf("无法定位用户配置目录：%w", herr)
		}
		base = filepath.Join(home, ".config")
	}
	return New(filepath.Join(base, "KafkaDuo"))
}

// New returns a Store rooted at dir, creating the directory if needed.
func New(dir string) (*Store, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("配置目录不能为空")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("创建配置目录 %s 失败：%w", dir, err)
	}
	return &Store{Dir: dir}, nil
}

func (s *Store) path(name string) string { return filepath.Join(s.Dir, name) }

// Load reads connections, merges the isolated passwords and reads preferences.
// Missing files are not errors; corrupt files return a descriptive error.
func (s *Store) Load() (*Data, error) {
	data := &Data{Profiles: []kafka.ClusterProfile{}}

	if raw, err := os.ReadFile(s.path(connectionsName)); err == nil {
		var cf connectionsFile
		if err := json.Unmarshal(raw, &cf); err != nil {
			return nil, fmt.Errorf("解析 %s 失败：%w", connectionsName, err)
		}
		data.Profiles = cf.Connections
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("读取 %s 失败：%w", connectionsName, err)
	}

	if raw, err := os.ReadFile(s.path(credentialsName)); err == nil {
		var creds credentialsFile
		if err := json.Unmarshal(raw, &creds); err != nil {
			return nil, fmt.Errorf("解析 %s 失败：%w", credentialsName, err)
		}
		for i := range data.Profiles {
			if pw, ok := creds.Passwords[data.Profiles[i].ID]; ok {
				data.Profiles[i].SASLPassword = pw
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("读取 %s 失败：%w", credentialsName, err)
	}

	if raw, err := os.ReadFile(s.path(prefsName)); err == nil {
		if err := json.Unmarshal(raw, &data.Preferences); err != nil {
			return nil, fmt.Errorf("解析 %s 失败：%w", prefsName, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("读取 %s 失败：%w", prefsName, err)
	}
	if data.Preferences.LastTopic == nil {
		data.Preferences.LastTopic = map[string]string{}
	}
	return data, nil
}

// SaveProfiles writes connections.json without passwords and credentials.json
// (0600) with them. Both writes are atomic: temp file, fsync, rename.
func (s *Store) SaveProfiles(profiles []kafka.ClusterProfile) error {
	sanitized := make([]kafka.ClusterProfile, len(profiles))
	passwords := make(map[string]string)
	for i, p := range profiles {
		c := p.Clone()
		if c.SASLPassword != "" {
			passwords[c.ID] = c.SASLPassword
		}
		c.SASLPassword = ""
		sanitized[i] = c
	}
	cf := connectionsFile{
		Version:     fileVersion,
		UpdatedAt:   time.Now().Format(time.RFC3339),
		Connections: sanitized,
	}
	raw, err := json.MarshalIndent(cf, "", "  ")
	if err != nil {
		return err
	}
	if err := writeFileAtomic(s.path(connectionsName), raw, 0o600); err != nil {
		return fmt.Errorf("写入 %s 失败：%w", connectionsName, err)
	}
	creds := credentialsFile{Version: fileVersion, Passwords: passwords}
	craw, err := json.MarshalIndent(creds, "", "  ")
	if err != nil {
		return err
	}
	if err := writeFileAtomic(s.path(credentialsName), craw, 0o600); err != nil {
		return fmt.Errorf("写入 %s 失败：%w", credentialsName, err)
	}
	return nil
}

// SavePreferences writes preferences.json atomically.
func (s *Store) SavePreferences(prefs Preferences) error {
	if prefs.LastTopic == nil {
		prefs.LastTopic = map[string]string{}
	}
	raw, err := json.MarshalIndent(prefs, "", "  ")
	if err != nil {
		return err
	}
	if err := writeFileAtomic(s.path(prefsName), raw, 0o600); err != nil {
		return fmt.Errorf("写入 %s 失败：%w", prefsName, err)
	}
	return nil
}

// writeFileAtomic writes data to path via a temp file in the same directory,
// fsyncs it, renames it over path and fsyncs the directory.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(perm); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// exportFile is the JSON shape of an exported connection bundle.
type exportFile struct {
	Version     int                    `json:"version"`
	ExportedAt  string                 `json:"exported_at"`
	Redacted    bool                   `json:"redacted"`
	Connections []kafka.ClusterProfile `json:"connections"`
}

// Export renders the given profiles as an indented JSON bundle. When redact
// is true, passwords are cleared.
func Export(profiles []kafka.ClusterProfile, redact bool) ([]byte, error) {
	out := make([]kafka.ClusterProfile, len(profiles))
	for i, p := range profiles {
		c := p.Clone()
		c.Normalize()
		if redact {
			c.SASLPassword = ""
		}
		out[i] = c
	}
	return json.MarshalIndent(exportFile{
		Version:     fileVersion,
		ExportedAt:  time.Now().Format(time.RFC3339),
		Redacted:    redact,
		Connections: out,
	}, "", "  ")
}

// Import parses an exported bundle or a plain array of profiles, normalises
// each one and guarantees unique IDs.
func Import(raw []byte) ([]kafka.ClusterProfile, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, errors.New("导入内容为空")
	}
	var profiles []kafka.ClusterProfile
	if strings.HasPrefix(trimmed, "[") {
		if err := json.Unmarshal([]byte(trimmed), &profiles); err != nil {
			return nil, fmt.Errorf("解析连接数组失败：%w", err)
		}
	} else {
		var ef exportFile
		if err := json.Unmarshal([]byte(trimmed), &ef); err != nil {
			return nil, fmt.Errorf("解析连接配置失败：%w", err)
		}
		profiles = ef.Connections
	}
	if len(profiles) == 0 {
		return nil, errors.New("导入内容里没有连接配置")
	}
	seen := map[string]bool{}
	for i := range profiles {
		profiles[i].Normalize()
		if profiles[i].ID == "" || seen[profiles[i].ID] {
			profiles[i].ID = kafka.NewID()
		}
		seen[profiles[i].ID] = true
		if strings.TrimSpace(profiles[i].Name) == "" {
			profiles[i].Name = fmt.Sprintf("导入连接 %d", i+1)
		}
	}
	return profiles, nil
}
