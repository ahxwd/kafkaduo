// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"testing"

	"github.com/egoist/mygo/ui"
)

// testMenu returns the labels of the menu currently showing, whether the
// window draws it in the themed popover presentation or hands it to the
// system menu API.
func testMenu(tt *ui.Tester) []string {
	if tt.SystemMenu() != nil {
		return tt.Menu()
	}
	var out []string
	for _, a := range tt.AccessAll() {
		if a.Role == ui.RoleMenuItem && a.Bounds.W > 0 && a.Bounds.H > 0 && !a.Offscreen {
			out = append(out, a.Name)
		}
	}
	return out
}

func findTestMenuItem(tt *ui.Tester, label string) (ui.AccessInfo, bool) {
	for _, a := range tt.AccessAll() {
		if a.Role == ui.RoleMenuItem && a.Name == label && a.Bounds.W > 0 && a.Bounds.H > 0 && !a.Offscreen {
			return a, true
		}
	}
	return ui.AccessInfo{}, false
}

// chooseTestMenu chooses an item path in the showing menu, supporting both
// the drawn themed menu and the system menu in headless tests.
func chooseTestMenu(t *testing.T, tt *ui.Tester, path ...string) error {
	t.Helper()
	if tt.SystemMenu() != nil {
		return tt.ChooseMenuItem(path...)
	}
	for i, label := range path {
		info, ok := findTestMenuItem(tt, label)
		if !ok {
			return fmt.Errorf("ui: no menu item %q (menu=%q)", label, testMenu(tt))
		}
		if info.Disabled {
			return fmt.Errorf("ui: menu item %q is disabled", label)
		}
		if i < len(path)-1 {
			tt.MoveTo(info.Bounds.Center())
			tt.Frame()
			continue
		}
		tt.ClickAt(info.Bounds.Center())
		tt.Frame()
	}
	return nil
}

func closeTestMenu(tt *ui.Tester) {
	if tt.SystemMenu() != nil {
		tt.CloseMenu()
		return
	}
	tt.Key(0, ui.KeyEscape)
	tt.Frame()
}
