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

// Sidebar folders are stored as "/"-joined paths ("生产/支付/A"). A top-level
// folder has depth 1; at most MaxFolderDepth levels are allowed. Existing
// flat folder names keep working unchanged because a single segment is just
// a depth-1 path.

// SplitFolderPath splits a folder path into trimmed segments, dropping empty
// boundary segments but preserving interior emptiness for validation.
func SplitFolderPath(path string) []string {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil
	}
	path = strings.Trim(path, "/")
	if path == "" {
		return nil
	}
	parts := strings.Split(path, "/")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		out = append(out, strings.TrimSpace(part))
	}
	return out
}

// FolderDepth returns the nesting depth of a folder path (0 for "").
func FolderDepth(path string) int {
	return len(SplitFolderPath(path))
}

// FolderParent returns the parent folder path of path, or "" for the root.
func FolderParent(path string) string {
	parts := SplitFolderPath(path)
	if len(parts) <= 1 {
		return ""
	}
	return strings.Join(parts[:len(parts)-1], "/")
}

// FolderBase returns the leaf name of a folder path.
func FolderBase(path string) string {
	parts := SplitFolderPath(path)
	if len(parts) == 0 {
		return ""
	}
	return parts[len(parts)-1]
}

// JoinFolderPath joins a parent folder and a child name/path.
func JoinFolderPath(parent, child string) string {
	parent = strings.Trim(strings.TrimSpace(parent), "/")
	child = strings.Trim(strings.TrimSpace(child), "/")
	switch {
	case parent == "":
		return child
	case child == "":
		return parent
	default:
		return parent + "/" + child
	}
}

// NormalizeFolderPath trims whitespace around segments and enforces the
// maximum depth and per-segment name rules. It returns "" for an empty path.
func NormalizeFolderPath(path string) (string, error) {
	raw := strings.TrimSpace(path)
	if raw == "" {
		return "", nil
	}
	raw = strings.Trim(raw, "/")
	if raw == "" {
		return "", nil
	}
	parts := strings.Split(raw, "/")
	if len(parts) > MaxFolderDepth {
		return "", ErrFolderDepth
	}
	clean := make([]string, 0, len(parts))
	for _, part := range parts {
		name, err := validateFolderName(part)
		if err != nil {
			return "", err
		}
		clean = append(clean, name)
	}
	return strings.Join(clean, "/"), nil
}

// normalizeFolderPathLenient normalizes a stored path without rejecting old
// data: empty segments are dropped and depth beyond the current cap is
// truncated. It is used when reading legacy preferences.
func normalizeFolderPathLenient(path string) string {
	var parts []string
	for _, part := range strings.Split(strings.TrimSpace(path), "/") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		parts = append(parts, part)
	}
	if len(parts) > MaxFolderDepth {
		parts = parts[:MaxFolderDepth]
	}
	return strings.Join(parts, "/")
}

// NormalizeFolderPathLenient normalizes a stored folder path without rejecting
// legacy data: empty segments are dropped and depth beyond MaxFolderDepth is
// truncated. Views use it so old/deep values never break the folder tree.
func NormalizeFolderPathLenient(path string) string {
	return normalizeFolderPathLenient(path)
}

// FolderList returns the user-created sidebar folders in display order
// (parents before their children), including folders that only exist in
// preferences and folders referenced by connections (for imported / older
// configs). Implicit ancestors of nested paths are included automatically.
func (s *AppState) FolderList() []string {
	if s == nil {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	addWithAncestors := func(name string) {
		name = normalizeFolderPathLenient(name)
		if name == "" {
			return
		}
		parts := SplitFolderPath(name)
		for i := 1; i <= len(parts); i++ {
			prefix := strings.Join(parts[:i], "/")
			if seen[prefix] {
				continue
			}
			seen[prefix] = true
			out = append(out, prefix)
		}
	}
	for _, name := range s.Prefs.Peek().ConnectionFolders {
		addWithAncestors(name)
	}
	for _, p := range s.Profiles.Peek() {
		addWithAncestors(p.Folder)
	}
	return out
}

// FolderChildren returns the direct child folder paths of parent ("" for the
// top level), in FolderList order.
func (s *AppState) FolderChildren(parent string) []string {
	parent = strings.Trim(strings.TrimSpace(parent), "/")
	var out []string
	for _, f := range s.FolderList() {
		if FolderParent(f) == parent {
			out = append(out, f)
		}
	}
	return out
}

// FolderExists reports whether the exact folder path exists.
func (s *AppState) FolderExists(path string) bool {
	path = normalizeFolderPathLenient(path)
	if path == "" {
		return false
	}
	for _, f := range s.FolderList() {
		if f == path {
			return true
		}
	}
	return false
}

// FolderProfiles returns every profile in folder or one of its descendant
// folders (deep search), preserving profile order.
func (s *AppState) FolderProfiles(folder string) []kafka.ClusterProfile {
	folder = normalizeFolderPathLenient(folder)
	if folder == "" {
		return nil
	}
	var out []kafka.ClusterProfile
	for _, p := range s.Profiles.Peek() {
		f := normalizeFolderPathLenient(p.Folder)
		if f == folder || strings.HasPrefix(f, folder+"/") {
			out = append(out, p)
		}
	}
	return out
}

// NormalizeFolderSet validates a list of folder paths from an import or a
// backup restore: every path must be within MaxFolderDepth and the expanded
// list (including implicit ancestors) must not exceed MaxFolders. Duplicates
// and empty entries are dropped.
func NormalizeFolderSet(paths []string) ([]string, error) {
	seen := map[string]bool{}
	out := make([]string, 0, len(paths))
	for _, raw := range paths {
		clean, err := NormalizeFolderPath(raw)
		if err != nil {
			return nil, err
		}
		if clean == "" {
			continue
		}
		parts := SplitFolderPath(clean)
		for i := 1; i <= len(parts); i++ {
			prefix := strings.Join(parts[:i], "/")
			if seen[prefix] {
				continue
			}
			if len(out) >= MaxFolders {
				return nil, ErrTooManyFolders
			}
			seen[prefix] = true
			out = append(out, prefix)
		}
	}
	return out, nil
}

// SanitizeFolderSet drops over-depth and over-cap folders from a list that is
// already persisted/imported (lenient: bad entries are truncated or dropped
// instead of failing the whole load).
func SanitizeFolderSet(paths []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(paths))
	for _, raw := range paths {
		clean := normalizeFolderPathLenient(raw)
		if clean == "" {
			continue
		}
		parts := SplitFolderPath(clean)
		for i := 1; i <= len(parts); i++ {
			prefix := strings.Join(parts[:i], "/")
			if seen[prefix] {
				continue
			}
			if len(out) >= MaxFolders {
				return out
			}
			seen[prefix] = true
			out = append(out, prefix)
		}
	}
	return out
}

func validateFolderName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", errors.New(tr("文件夹名称不能为空"))
	}
	if name == "." || name == ".." {
		return "", errors.New(tr("文件夹名称不能为 . 或 .."))
	}
	if strings.Contains(name, "/") {
		return "", errors.New(tr("文件夹名称不能包含 /"))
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

// CreateFolder adds a new sidebar folder (a simple name or a "/"-joined path
// up to MaxFolderDepth) and persists it. Missing ancestor folders are created
// as well and count toward MaxFolders.
func (s *AppState) CreateFolder(c *ui.Context, name string) error {
	clean, err := NormalizeFolderPath(name)
	if err != nil {
		return err
	}
	if clean == "" {
		return errors.New(tr("文件夹名称不能为空"))
	}
	folders := s.FolderList()
	for _, f := range folders {
		if strings.EqualFold(f, clean) {
			return errors.New(tr("已存在同名文件夹"))
		}
	}
	// Add every missing ancestor before the leaf so the tree always has a
	// complete path chain.
	missing := make([]string, 0, MaxFolderDepth)
	parts := SplitFolderPath(clean)
	for i := 1; i <= len(parts); i++ {
		prefix := strings.Join(parts[:i], "/")
		if !s.folderListContains(folders, prefix) && !sliceContainsFold(missing, prefix) {
			missing = append(missing, prefix)
		}
	}
	if len(folders)+len(missing) > MaxFolders {
		return ErrTooManyFolders
	}
	folders = append(folders, missing...)
	s.saveFolderPrefs(c, folders)
	s.Debugf("folder", tr("创建连接文件夹：%s"), clean)
	return nil
}

// CreateSubFolder creates a child folder under parent.
func (s *AppState) CreateSubFolder(c *ui.Context, parent, name string) error {
	parent, err := NormalizeFolderPath(parent)
	if err != nil {
		return err
	}
	if parent != "" && !s.FolderExists(parent) {
		return errors.New(tr("父文件夹不存在"))
	}
	name, err = validateFolderName(name)
	if err != nil {
		return err
	}
	return s.CreateFolder(c, JoinFolderPath(parent, name))
}

func (s *AppState) folderListContains(list []string, path string) bool {
	for _, f := range list {
		if f == path {
			return true
		}
	}
	return false
}

func sliceContainsFold(list []string, value string) bool {
	for _, v := range list {
		if strings.EqualFold(v, value) {
			return true
		}
	}
	return false
}

// RenameFolder renames or moves a folder. If newName contains "/" it is
// treated as the full target path; otherwise the leaf name changes under the
// current parent. All descendant folders and connections move with it. Cycles
// (moving a folder into itself or one of its descendants) are rejected.
func (s *AppState) RenameFolder(c *ui.Context, oldName, newName string) error {
	oldPath := normalizeFolderPathLenient(oldName)
	if oldPath == "" {
		return errors.New(tr("文件夹不存在"))
	}
	if strings.TrimSpace(newName) == "" {
		_, err := validateFolderName(newName)
		return err
	}
	folders := s.FolderList()
	found := false
	for _, f := range folders {
		if f == oldPath {
			found = true
			break
		}
	}
	if !found {
		return errors.New(tr("文件夹不存在"))
	}
	var target string
	var err error
	if strings.Contains(strings.TrimSpace(newName), "/") {
		target, err = NormalizeFolderPath(newName)
	} else {
		name, nerr := validateFolderName(newName)
		err = nerr
		if err == nil {
			target = JoinFolderPath(FolderParent(oldPath), name)
		}
	}
	if err != nil {
		return err
	}
	if target == "" {
		return errors.New(tr("文件夹名称不能为空"))
	}
	if target == oldPath {
		return nil
	}
	// Cycle protection: the target must not live under the folder being moved.
	if strings.HasPrefix(target, oldPath+"/") {
		return errors.New(tr("不能将文件夹移动到自身或其子文件夹"))
	}
	for _, f := range folders {
		if f != oldPath && strings.EqualFold(f, target) {
			return errors.New(tr("已存在同名文件夹"))
		}
	}
	renamed := make([]string, 0, len(folders))
	seen := map[string]bool{}
	for _, f := range folders {
		newPath := f
		if f == oldPath || strings.HasPrefix(f, oldPath+"/") {
			newPath = target + strings.TrimPrefix(f, oldPath)
		}
		if !seen[newPath] {
			seen[newPath] = true
			renamed = append(renamed, newPath)
		}
	}
	s.saveFolderPrefs(c, renamed)
	s.rewriteProfilesFolderPrefix(c, oldPath, target)
	s.Debugf("folder", tr("重命名连接文件夹：%s → %s"), oldPath, target)
	return nil
}

// MoveFolder moves a folder under newParent ("" for the top level). It uses
// RenameFolder's cycle and depth checks.
func (s *AppState) MoveFolder(c *ui.Context, path, newParent string) error {
	path = normalizeFolderPathLenient(path)
	if path == "" {
		return errors.New(tr("文件夹不存在"))
	}
	parent, err := NormalizeFolderPath(newParent)
	if err != nil {
		return err
	}
	if parent != "" && !s.FolderExists(parent) {
		return errors.New(tr("父文件夹不存在"))
	}
	target := JoinFolderPath(parent, FolderBase(path))
	return s.RenameFolder(c, path, target)
}

// DeleteFolder removes a folder. Connections and child folders inside it move
// up one level to its parent (or to the top level when a top-level folder is
// deleted). Connections themselves are never deleted.
func (s *AppState) DeleteFolder(c *ui.Context, name string) {
	name = normalizeFolderPathLenient(name)
	if name == "" {
		return
	}
	parent := FolderParent(name)
	folders := s.FolderList()
	kept := make([]string, 0, len(folders))
	seen := map[string]bool{}
	add := func(f string) {
		if f != "" && !seen[f] {
			seen[f] = true
			kept = append(kept, f)
		}
	}
	for _, f := range folders {
		if f == name {
			continue
		}
		if strings.HasPrefix(f, name+"/") {
			child := strings.TrimPrefix(f, name+"/")
			add(JoinFolderPath(parent, child))
			continue
		}
		add(f)
	}
	s.saveFolderPrefs(c, kept)
	s.rewriteProfilesFolderPrefix(c, name, parent)
	s.Debugf("folder", tr("删除连接文件夹：%s"), name)
}

// rewriteProfilesFolderPrefix rewrites every profile whose Folder is from or
// lives under from so it points at the equivalent path under to. When to is
// empty, the remainder becomes a top-level folder.
func (s *AppState) rewriteProfilesFolderPrefix(c *ui.Context, from, to string) {
	profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
	changed := false
	for i := range profiles {
		f := normalizeFolderPathLenient(profiles[i].Folder)
		if f != from && !strings.HasPrefix(f, from+"/") {
			continue
		}
		rest := strings.TrimPrefix(f, from)
		next := to + rest
		if to == "" {
			// Deleting a top-level folder promotes its descendants to the
			// top level; drop the leftover separator so the stored path stays
			// canonical ("核心", not "/核心").
			next = strings.TrimPrefix(rest, "/")
		}
		if profiles[i].Folder == next {
			continue
		}
		profiles[i].Folder = next
		changed = true
	}
	if !changed {
		return
	}
	s.Profiles.Set(profiles)
	s.SaveProfiles(c)
}

// MoveProfileToFolder assigns one connection to a folder ("" moves it back to
// the top level) and persists connections.json. Moving does not change the
// connection configuration and works even while connected.
func (s *AppState) MoveProfileToFolder(c *ui.Context, profileID, folder string) {
	s.MoveProfilesToFolder(c, []string{profileID}, folder)
}

// MoveProfilesToFolder assigns a batch of connections to folder in one atomic
// profiles update and persistence write. Unknown folder paths and empty ID
// lists are ignored; duplicate IDs and connections already in the target
// folder are skipped. Only Folder fields change, so live sessions, runtimes
// and tabs of every connection (including other clusters) stay untouched.
func (s *AppState) MoveProfilesToFolder(c *ui.Context, profileIDs []string, folder string) {
	folder = normalizeFolderPathLenient(folder)
	if folder != "" && !s.FolderExists(folder) {
		return
	}
	if len(profileIDs) == 0 {
		return
	}
	wanted := make(map[string]bool, len(profileIDs))
	for _, id := range profileIDs {
		if id != "" {
			wanted[id] = true
		}
	}
	if len(wanted) == 0 {
		return
	}
	profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
	changed := false
	moved := make([]string, 0, len(wanted))
	for i := range profiles {
		if !wanted[profiles[i].ID] {
			continue
		}
		if normalizeFolderPathLenient(profiles[i].Folder) == folder {
			continue
		}
		profiles[i].Folder = folder
		changed = true
		moved = append(moved, profiles[i].ID)
	}
	if !changed {
		return
	}
	s.Profiles.Set(profiles)
	s.SaveProfiles(c)
	s.Debugf("folder", tr("移动 %d 个连接到文件夹：%s（%s）"), len(moved), folder, strings.Join(moved, ", "))
}

// ValidateFolderAssignment checks that a profile folder entered by the user is
// within the depth/name limits and exists (or can be created). It returns the
// normalized path.
func ValidateFolderAssignment(path string) (string, error) {
	clean, err := NormalizeFolderPath(path)
	if err != nil {
		return "", err
	}
	if FolderDepth(clean) > MaxFolderDepth {
		return "", fmt.Errorf("%s", tr("文件夹嵌套最多支持 3 层"))
	}
	return clean, nil
}
