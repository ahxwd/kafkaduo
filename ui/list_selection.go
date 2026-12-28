// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import "github.com/egoist/mygo/ui"

// listSelection implements the checkbox selection model shared by the
// all-Topics and all-consumer-groups lists: plain click toggles one row,
// the platform primary modifier click (Cmd on macOS, Ctrl on Windows/Linux)
// toggles one row, Shift-click selects a contiguous range from the anchor,
// primary-modifier+Shift-click adds a range, and select-all/clear operate on
// the visible (filtered) rows.
type listSelection struct {
	set    *ui.Set[string]
	anchor *ui.Signal[string]
}

func newListSelection(set *ui.Set[string]) *listSelection {
	if set == nil {
		set = ui.NewSet[string]()
	}
	return &listSelection{set: set, anchor: ui.NewSignal("")}
}

func (s *listSelection) click(visible []string, name string, mods ui.Modifiers) {
	if mods&ui.Shift != 0 {
		add := mods&ui.Cmd != 0
		s.selectRange(visible, name, add)
		s.anchor.Set(name)
		return
	}
	s.set.Toggle(name)
	s.anchor.Set(name)
}

func (s *listSelection) selectRange(visible []string, target string, add bool) {
	from, to := -1, -1
	anchor := s.anchor.Peek()
	for i, name := range visible {
		if name == anchor {
			from = i
		}
		if name == target {
			to = i
		}
	}
	if from < 0 || to < 0 {
		if add {
			s.set.Add(target)
		} else {
			s.set.Replace(target)
		}
		return
	}
	if from > to {
		from, to = to, from
	}
	keys := append([]string(nil), visible[from:to+1]...)
	if add {
		for _, key := range keys {
			s.set.Add(key)
		}
		return
	}
	s.set.Replace(keys...)
}

func (s *listSelection) allSelected(visible []string) bool {
	if len(visible) == 0 {
		return false
	}
	for _, name := range visible {
		if !s.set.Has(name) {
			return false
		}
	}
	return true
}

func (s *listSelection) someSelected(visible []string) bool {
	for _, name := range visible {
		if s.set.Has(name) {
			return true
		}
	}
	return false
}

func (s *listSelection) selectAll(visible []string) {
	for _, name := range visible {
		s.set.Add(name)
	}
	if len(visible) > 0 {
		s.anchor.Set(visible[len(visible)-1])
	}
}

func (s *listSelection) toggleAll(visible []string) {
	if s.allSelected(visible) {
		for _, name := range visible {
			s.set.Delete(name)
		}
		s.anchor.Set("")
		return
	}
	s.selectAll(visible)
}

func (s *listSelection) clear() {
	s.set.Clear()
	s.anchor.Set("")
}
