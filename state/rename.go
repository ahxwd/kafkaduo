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
	"unicode/utf8"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// Batch connection rename: build a preview of every selected connection's
// new name from one rule (literal find/replace, prefix, suffix or numbered
// pattern), validate the result against empty/overlong names and same-folder
// collisions, then persist all renames in a single write. Renaming never
// touches connection runtime state or credentials.

// Rename mode identifiers shared by the state layer and the workspace page.
const (
	RenameModeReplace  = "replace"
	RenameModePrefix   = "prefix"
	RenameModeSuffix   = "suffix"
	RenameModeSequence = "sequence"
)

// BatchRenameRule describes how new names are derived from the old ones.
// Only the fields relevant to Mode are read.
type BatchRenameRule struct {
	Mode string
	// Find/Replace/CaseSensitive apply to RenameModeReplace.
	Find          string
	Replace       string
	CaseSensitive bool
	// Prefix/Suffix apply to RenameModePrefix / RenameModeSuffix.
	Prefix string
	Suffix string
	// Pattern/Start/Digits/Step apply to RenameModeSequence. Pattern must
	// contain the "{n}" placeholder, which is replaced by the zero-padded
	// running number.
	Pattern string
	Start   int
	Digits  int
	Step    int
}

// RenamePreviewRow is the per-connection outcome of a rename rule.
type RenamePreviewRow struct {
	ProfileID string
	OldName   string
	NewName   string
	Folder    string
	Env       string
	ReadOnly  bool
	Changed   bool
	// Conflict is a non-empty human-readable reason when this row cannot be
	// applied (empty name, overlong name or same-folder name collision).
	Conflict string
}

// EffectiveRenameDigits clamps the zero-padding width to a sane range.
func EffectiveRenameDigits(n int) int {
	if n <= 0 {
		return 2
	}
	if n > 6 {
		return 6
	}
	return n
}

// EffectiveRenameStep makes a zero step advance by one per connection.
func EffectiveRenameStep(n int) int {
	if n == 0 {
		return 1
	}
	return n
}

// validateRenameRule rejects rules that cannot produce meaningful names.
func validateRenameRule(rule BatchRenameRule) error {
	switch rule.Mode {
	case "", RenameModeReplace:
		if rule.Find == "" {
			return errors.New(tr("查找内容不能为空"))
		}
	case RenameModePrefix:
		if rule.Prefix == "" {
			return errors.New(tr("前缀不能为空"))
		}
	case RenameModeSuffix:
		if rule.Suffix == "" {
			return errors.New(tr("后缀不能为空"))
		}
	case RenameModeSequence:
		if !strings.Contains(rule.Pattern, "{n}") {
			return errors.New(tr("序号模板需包含 {n} 占位符"))
		}
	default:
		return fmt.Errorf("%s：%s", tr("未知的重命名方式"), rule.Mode)
	}
	return nil
}

// replaceAllFold performs a literal case-insensitive replacement while
// preserving the original casing of untouched text. It works on runes so
// lowercasing runes with multi-byte case mappings cannot desynchronise the
// indices.
func replaceAllFold(s, old, new string) string {
	if old == "" {
		return s
	}
	src := []rune(s)
	pat := []rune(strings.ToLower(old))
	if len(pat) == 0 {
		return s
	}
	var b strings.Builder
	i := 0
	for i < len(src) {
		matched := i+len(pat) <= len(src)
		if matched {
			for k := range pat {
				if strings.ToLower(string(src[i+k])) != strings.ToLower(string(pat[k])) {
					matched = false
					break
				}
			}
		}
		if matched {
			b.WriteString(new)
			i += len(pat)
			continue
		}
		b.WriteRune(src[i])
		i++
	}
	return b.String()
}

// renamedValue applies the rule to one old name. seq is the zero-based
// position of the connection in the selected list (used by sequence mode).
func renamedValue(oldName string, rule BatchRenameRule, seq int) string {
	switch rule.Mode {
	case RenameModePrefix:
		return rule.Prefix + oldName
	case RenameModeSuffix:
		return oldName + rule.Suffix
	case RenameModeSequence:
		start := rule.Start
		if start == 0 {
			start = 1
		}
		n := start + seq*EffectiveRenameStep(rule.Step)
		num := fmt.Sprintf("%0*d", EffectiveRenameDigits(rule.Digits), n)
		return strings.ReplaceAll(rule.Pattern, "{n}", num)
	default:
		if rule.CaseSensitive {
			return strings.ReplaceAll(oldName, rule.Find, rule.Replace)
		}
		return replaceAllFold(oldName, rule.Find, rule.Replace)
	}
}

// PreviewBatchRename computes the new names for the selected IDs in sidebar
// order without mutating any state. Rows whose derived name is empty,
// overlong or collides with another connection in the same folder carry a
// Conflict reason; BatchRenameProfiles refuses to apply such a preview.
func (s *AppState) PreviewBatchRename(ids []string, rule BatchRenameRule) ([]RenamePreviewRow, error) {
	if rule.Mode == "" {
		rule.Mode = RenameModeReplace
	}
	if err := validateRenameRule(rule); err != nil {
		return nil, err
	}
	idSet := make(map[string]bool, len(ids))
	for _, id := range ids {
		idSet[id] = true
	}
	profiles := s.Profiles.Peek()
	selected := make([]bool, len(profiles))
	seq := 0
	var rows []RenamePreviewRow
	rowIndex := make([]int, len(profiles))
	for i := range rowIndex {
		rowIndex[i] = -1
	}
	for i, p := range profiles {
		if !idSet[p.ID] {
			continue
		}
		selected[i] = true
		newName := strings.TrimSpace(renamedValue(p.Name, rule, seq))
		seq++
		row := RenamePreviewRow{
			ProfileID: p.ID,
			OldName:   p.Name,
			NewName:   newName,
			Folder:    NormalizeFolderPathLenient(p.Folder),
			Env:       p.EffectiveEnv(),
			ReadOnly:  p.ReadOnly,
			Changed:   newName != strings.TrimSpace(p.Name),
		}
		if newName == "" {
			row.Conflict = tr("名称不能为空")
		} else if utf8.RuneCountInString(newName) > kafka.MaxProfileNameRunes {
			row.Conflict = fmt.Sprintf(tr("名称过长（最多 %d 个字符）"), kafka.MaxProfileNameRunes)
		}
		rowIndex[i] = len(rows)
		rows = append(rows, row)
	}

	// Collision check across the final state: every profile keeps its old
	// name unless selected and changed; any changed row sharing a folder+name
	// key (case-insensitive, like the template conflict key) conflicts.
	owners := make(map[string][]int, len(profiles))
	for i, p := range profiles {
		name := strings.TrimSpace(p.Name)
		if selected[i] {
			if r := rowIndex[i]; r >= 0 && rows[r].NewName != "" {
				name = rows[r].NewName
			}
		}
		key := templateKey(p.Folder, name)
		owners[key] = append(owners[key], i)
	}
	for i := range profiles {
		if !selected[i] {
			continue
		}
		r := rowIndex[i]
		if r < 0 || rows[r].Conflict != "" || !rows[r].Changed {
			continue
		}
		if rows[r].NewName == strings.TrimSpace(profiles[i].Name) {
			continue
		}
		key := templateKey(profiles[i].Folder, rows[r].NewName)
		for _, j := range owners[key] {
			if j == i {
				continue
			}
			otherName := strings.TrimSpace(profiles[j].Name)
			if selected[j] {
				if rr := rowIndex[j]; rr >= 0 && rows[rr].NewName != "" {
					otherName = rows[rr].NewName
				}
			}
			rows[r].Conflict = fmt.Sprintf(tr("同文件夹内与“%s”重名"), otherName)
			break
		}
	}
	return rows, nil
}

// BatchRenameProfiles applies a rename rule to the selected connections in
// one persisted write. It returns the number of renamed connections (rows
// whose name did not change are skipped). Any conflict aborts the whole
// batch without writing anything.
func (s *AppState) BatchRenameProfiles(c *ui.Context, ids []string, rule BatchRenameRule) (int, error) {
	rows, err := s.PreviewBatchRename(ids, rule)
	if err != nil {
		return 0, err
	}
	conflicts := 0
	for _, r := range rows {
		if r.Conflict != "" {
			conflicts++
		}
	}
	if conflicts > 0 {
		return 0, fmt.Errorf(tr("存在 %d 个重名或无效名称，请调整规则后重试"), conflicts)
	}
	newNames := make(map[string]string, len(rows))
	changed := 0
	for _, r := range rows {
		if r.Changed {
			newNames[r.ProfileID] = r.NewName
			changed++
		}
	}
	if changed == 0 {
		return 0, nil
	}
	profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
	applied := 0
	for i := range profiles {
		if name, ok := newNames[profiles[i].ID]; ok {
			if name != profiles[i].Name {
				profiles[i].Name = name
				applied++
			}
		}
	}
	if applied == 0 {
		return 0, nil
	}
	// One write, in the standard persistence order (credentials first).
	s.Profiles.Set(profiles)
	s.SaveProfiles(c)
	s.Debugf("batch", tr("批量重命名连接：%d 个"), applied)
	return applied, nil
}
