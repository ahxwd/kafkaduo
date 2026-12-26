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
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

// autoBackupCheckInterval is how often the auto-backup scheduler checks
// whether a new backup is due. The user-configured interval is measured in
// hours; this ticker only decides when to look.
const autoBackupCheckInterval = 30 * time.Second

// SetBackupKey stores the optional backup encryption passphrase (0600
// credentials.json). An empty key means backups are written as plaintext.
func (s *AppState) SetBackupKey(c *ui.Context, key string) {
	key = strings.TrimSpace(key)
	if s.BackupKey.Peek() == key {
		return
	}
	s.BackupKey.Set(key)
	if s.Store == nil {
		return
	}
	if err := s.Store.SaveBackupKey(key); err != nil && c != nil {
		c.AddToast(ui.Toast{Title: tr("保存备份密钥失败"), Description: err.Error(), Type: "error"})
	}
}

// BackupData snapshots everything a backup carries: connections with their
// isolated passwords / JAAS / ksqlDB credentials, preferences and the update
// token.
func (s *AppState) BackupData() storage.BackupData {
	src := s.Profiles.Peek()
	profiles := make([]kafka.ClusterProfile, len(src))
	for i, p := range src {
		profiles[i] = p.Clone()
	}
	prefs := s.Prefs.Peek()
	if prefs.LastTopic == nil {
		prefs.LastTopic = map[string]string{}
	}
	return storage.BackupData{
		Profiles:    profiles,
		Preferences: prefs,
		UpdateToken: s.UpdateToken.Peek(),
	}
}

// BuildBackup renders the current state as a backup JSON document. When a
// backup key is configured the payload is encrypted with ML-KEM-768 +
// AES-256-GCM; otherwise it is plaintext.
func (s *AppState) BuildBackup() ([]byte, error) {
	return storage.CreateBackup(s.BackupData(), s.BackupKey.Peek(), s.CurrentVersion(), time.Now())
}

// BackupNow writes a backup into <config dir>/backups and prunes older files
// beyond the configured keep count.
func (s *AppState) BackupNow(c *ui.Context) (string, error) {
	if s.Store == nil {
		return "", errors.New(tr("未初始化配置目录"))
	}
	raw, err := s.BuildBackup()
	if err != nil {
		return "", err
	}
	prefs := s.Prefs.Peek()
	now := time.Now()
	path, err := s.Store.SaveBackup(raw, prefs.EffectiveBackupKeep(), now)
	if err != nil {
		return "", err
	}
	s.BackupLast.Set(path)
	s.BackupLastAt.Set(now.Format("2006-01-02 15:04:05"))
	s.Debugf("backup", tr("已创建备份 %s（加密=%v，保留=%d 份）"), path, strings.TrimSpace(s.BackupKey.Peek()) != "", prefs.EffectiveBackupKeep())
	return path, nil
}

// AutoBackupIfDue creates a backup when automatic backups are enabled and the
// newest backup is older than the configured interval (or none exists).
func (s *AppState) AutoBackupIfDue(c *ui.Context) bool {
	if s.Store == nil {
		return false
	}
	prefs := s.Prefs.Peek()
	if !prefs.BackupAutoEnabled() {
		return false
	}
	if latest, ok := s.Store.LatestBackupTime(); ok {
		interval := time.Duration(prefs.EffectiveBackupIntervalHours()) * time.Hour
		if time.Since(latest) < interval {
			return false
		}
	}
	if _, err := s.BackupNow(c); err != nil {
		s.Debugf("backup", tr("自动备份失败：%v"), err)
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("自动备份失败"), Description: err.Error(), Type: "error"})
		}
		return false
	}
	return true
}

// StartAutoBackup starts the automatic backup scheduler once. The first check
// runs shortly after the window opens and then every 30 seconds.
func (s *AppState) StartAutoBackup(c *ui.Context) {
	if s.Store == nil {
		return
	}
	s.autoBackupOnce.Do(func() {
		c.After(2*time.Second, func() {
			s.AutoBackupIfDue(c)
			c.After(autoBackupCheckInterval, func() { s.autoBackupTick(c) })
		})
	})
}

func (s *AppState) autoBackupTick(c *ui.Context) {
	s.AutoBackupIfDue(c)
	c.After(autoBackupCheckInterval, func() { s.autoBackupTick(c) })
}

// RestoreBackup decodes a backup document (using passphrase, falling back to
// the configured backup key) and replaces the local connections, credentials
// and preferences with its contents. Every live session is disconnected and
// all tabs are closed before the replacement. It returns the parsed metadata.
func (s *AppState) RestoreBackup(c *ui.Context, raw []byte, passphrase string) (*storage.BackupFile, error) {
	if len(raw) > MaxBackupBytes {
		return nil, fmt.Errorf(tr("备份文件过大（%d MB），已拒绝恢复，上限 %d MB"), len(raw)>>20, MaxBackupBytes>>20)
	}
	pass := strings.TrimSpace(passphrase)
	if pass == "" {
		pass = s.BackupKey.Peek()
	}
	bf, data, err := storage.ParseBackup(raw, pass)
	if err != nil {
		return nil, err
	}
	if len(data.Profiles) > MaxConnections {
		return nil, fmt.Errorf(tr("备份包含 %d 个连接，超过上限 %d 个，已拒绝恢复"), len(data.Profiles), MaxConnections)
	}

	// Validate and normalize every profile and folder before touching any
	// live state: a malformed backup must leave the current workspace intact.
	profiles := make([]kafka.ClusterProfile, 0, len(data.Profiles))
	seen := map[string]bool{}
	seenClientIDs := map[string]bool{}
	for i, p := range data.Profiles {
		p.Normalize()
		if p.ID == "" || seen[p.ID] {
			p.ID = kafka.NewID()
		}
		seen[p.ID] = true
		if seenClientIDs[p.ClientID] {
			p.ClientID = kafka.NewClientID()
		}
		seenClientIDs[p.ClientID] = true
		if strings.TrimSpace(p.Name) == "" {
			p.Name = fmt.Sprintf(tr("连接 %d"), i+1)
		}
		profiles = append(profiles, p)
	}
	prefs := data.Preferences
	// Nested folder paths restored from a backup must stay within the 3-level
	// and 200-folder limits; invalid backups are rejected before anything
	// is swapped in.
	allFolderPaths := append([]string(nil), prefs.ConnectionFolders...)
	for i := range profiles {
		cleanFolder, ferr := NormalizeFolderPath(profiles[i].Folder)
		if ferr != nil {
			return nil, fmt.Errorf(tr("备份中的文件夹超出限制：%v"), ferr)
		}
		profiles[i].Folder = cleanFolder
		allFolderPaths = append(allFolderPaths, cleanFolder)
	}
	cleanFolders, err := NormalizeFolderSet(allFolderPaths)
	if err != nil {
		return nil, fmt.Errorf(tr("备份中的文件夹超出限制：%v"), err)
	}
	prefs.ConnectionFolders = cleanFolders
	if prefs.LastTopic == nil {
		prefs.LastTopic = map[string]string{}
	}
	active := ""
	if wanted := prefs.ActiveProfileID; wanted != "" {
		for _, p := range profiles {
			if p.ID == wanted {
				active = wanted
				break
			}
		}
	}
	if active == "" && len(profiles) > 0 {
		active = profiles[0].ID
	}
	// Never auto-connect straight after restoring a backup.
	prefs.AutoConnect = false
	prefs.ActiveProfileID = active

	// Validation passed: tear down every live session, close warmed session
	// clients, release per-connection visualization rings, message caches and
	// saved lag snapshots, then swap in the restored configuration.
	s.stopAllTails()
	for _, t := range s.Tabs.Peek() {
		s.DropTopicData(t.ID)
	}
	for id := range s.runtimes {
		s.dropRuntime(id)
	}
	if sched := s.MemoryScheduler(); sched != nil {
		for _, p := range s.Profiles.Peek() {
			sched.Remove(p.ID)
		}
	}
	s.VizStore().ClearAll()
	s.lagSnapshotsMu.Lock()
	s.lagSnapshots = map[string]map[string][]*kafka.GroupLagSnapshot{}
	s.lagSnapshotsMu.Unlock()
	if s.Store != nil {
		_ = s.Store.SaveLagSnapshots(nil)
	}
	s.ConnStates.Set(map[string]ConnState{})
	s.Tabs.Set([]WorkspaceTab{})
	s.ActiveTabID.Set("")
	s.runtimes = map[string]*ProfileRuntime{}
	s.topicData = map[string]*TopicData{}
	s.groupsData = newGroupsData()
	s.aclData = newACLData()
	s.logDirsData = newLogDirsData()
	s.reassignData = newReassignData()

	s.Profiles.Set(profiles)
	s.Prefs.Set(prefs)
	s.ActiveProfileID.Set(active)
	s.UpdateToken.Set(data.UpdateToken)
	s.syncActiveView(active)

	if s.Store != nil {
		s.SaveProfiles(c)
		s.SavePrefs(c)
		if err := s.Store.SaveUpdateToken(data.UpdateToken); err != nil && c != nil {
			c.AddToast(ui.Toast{Title: tr("保存更新令牌失败"), Description: err.Error(), Type: "error"})
		}
	}
	if s.Debug != nil {
		s.Debug.Enabled.Set(prefs.DebugMode)
		s.Debug.SetEnabled(prefs.DebugMode)
	}
	s.Debugf("backup", tr("已从备份恢复 %d 个连接（加密=%v，创建时间=%s）"), len(profiles), bf.Encrypted, bf.CreatedAt)
	return bf, nil
}
