// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"errors"
	"strings"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// FolderList returns the user-created sidebar folders in display order,
// including folders that only exist in preferences and folders referenced by
// connections (for imported / older configs).
func (s *AppState) FolderList() []string {
	seen := map[string]bool{}
	var out []string
	add := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		out = append(out, name)
	}
	if s == nil {
		return nil
	}
	for _, name := range s.Prefs.Peek().ConnectionFolders {
		add(name)
	}
	for _, p := range s.Profiles.Peek() {
		add(p.Folder)
	}
	return out
}

func validateFolderName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", errors.New(tr("文件夹名称不能为空"))
	}
	if len([]rune(name)) > 40 {
		return "", errors.New(tr("文件夹名称不能超过 40 个字符"))
	}
	return name, nil
}

func (s *AppState) saveFolderPrefs(c *ui.Context, folders []string) {
	prefs := s.Prefs.Peek()
	prefs.ConnectionFolders = append([]string(nil), folders...)
	s.UpdatePrefs(c, prefs)
}

// CreateFolder adds a new sidebar folder and persists it.
func (s *AppState) CreateFolder(c *ui.Context, name string) error {
	clean, err := validateFolderName(name)
	if err != nil {
		return err
	}
	folders := s.FolderList()
	if len(folders) >= MaxFolders {
		return ErrTooManyFolders
	}
	for _, f := range folders {
		if strings.EqualFold(f, clean) {
			return errors.New(tr("已存在同名文件夹"))
		}
	}
	folders = append(folders, clean)
	s.saveFolderPrefs(c, folders)
	s.Debugf("folder", tr("创建连接文件夹：%s"), clean)
	return nil
}

// RenameFolder renames a folder and reassigns every connection inside it.
func (s *AppState) RenameFolder(c *ui.Context, oldName, newName string) error {
	oldName = strings.TrimSpace(oldName)
	clean, err := validateFolderName(newName)
	if err != nil {
		return err
	}
	if oldName == clean {
		return nil
	}
	folders := s.FolderList()
	found := false
	for _, f := range folders {
		if f == oldName {
			found = true
			break
		}
	}
	if !found {
		return errors.New(tr("文件夹不存在"))
	}
	for _, f := range folders {
		if f != oldName && strings.EqualFold(f, clean) {
			return errors.New(tr("已存在同名文件夹"))
		}
	}
	for i, f := range folders {
		if f == oldName {
			folders[i] = clean
			break
		}
	}
	s.saveFolderPrefs(c, folders)
	s.moveProfilesFolder(c, oldName, clean)
	s.Debugf("folder", tr("重命名连接文件夹：%s → %s"), oldName, clean)
	return nil
}

// DeleteFolder removes a folder and moves its connections back to the top
// level. Connections themselves are never deleted.
func (s *AppState) DeleteFolder(c *ui.Context, name string) {
	name = strings.TrimSpace(name)
	if name == "" {
		return
	}
	folders := s.FolderList()
	kept := make([]string, 0, len(folders))
	for _, f := range folders {
		if f != name {
			kept = append(kept, f)
		}
	}
	s.saveFolderPrefs(c, kept)
	s.moveProfilesFolder(c, name, "")
	s.Debugf("folder", tr("删除连接文件夹：%s"), name)
}

// moveProfilesFolder rewrites the Folder field of every profile currently in
// fromFolder to toFolder and persists connections.json.
func (s *AppState) moveProfilesFolder(c *ui.Context, fromFolder, toFolder string) {
	profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
	changed := false
	for i := range profiles {
		if profiles[i].Folder == fromFolder {
			profiles[i].Folder = toFolder
			changed = true
		}
	}
	if !changed {
		return
	}
	s.Profiles.Set(profiles)
	s.SaveProfiles(c)
}

// MoveProfileToFolder assigns a connection to a folder ("" moves it back to
// the top level) and persists connections.json. Moving does not change the
// connection configuration and works even while connected.
func (s *AppState) MoveProfileToFolder(c *ui.Context, profileID, folder string) {
	folder = strings.TrimSpace(folder)
	if folder != "" {
		ok := false
		for _, f := range s.FolderList() {
			if f == folder {
				ok = true
				break
			}
		}
		if !ok {
			return
		}
	}
	profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
	changed := false
	for i := range profiles {
		if profiles[i].ID == profileID {
			if profiles[i].Folder == folder {
				return
			}
			profiles[i].Folder = folder
			changed = true
			break
		}
	}
	if !changed {
		return
	}
	s.Profiles.Set(profiles)
	s.SaveProfiles(c)
	s.Debugf("folder", tr("移动连接 %s 到文件夹：%s"), profileID, folder)
}
