// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"testing"

	"github.com/egoist/mygo/ui"
)

// TestSidebarContextAndMoreMenusUseSameDrawnPresentation verifies both the
// right-click connection menu and the row ⋯ menu are drawn in the window with
// the active app theme instead of one using the system menu and the other the
// theme popover.
func TestSidebarContextAndMoreMenusUseSameDrawnPresentation(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	tt := ui.NewTester(func() { Root(st) }, 1280, 760)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.RightClick("展开或收起 " + p.Name); err != nil {
		t.Fatalf("right-click connection: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if menu := tt.SystemMenu(); menu != nil {
		t.Fatalf("right-click menu used the system presentation: %v", menu)
	}
	if _, ok := tt.AccessByRole(ui.RoleMenu, ""); !ok {
		t.Fatalf("right-click menu was not drawn as a themed menu; texts=%q", tt.Texts())
	}
	closeTestMenu(tt)
	tt.Frame()

	if err := tt.Click("更多操作 " + p.Name); err != nil {
		t.Fatalf("click row ⋯ menu: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if menu := tt.SystemMenu(); menu != nil {
		t.Fatalf("row ⋯ menu used the system presentation: %v", menu)
	}
	if _, ok := tt.AccessByRole(ui.RoleMenu, ""); !ok {
		t.Fatalf("row ⋯ menu was not drawn as a themed menu; texts=%q", tt.Texts())
	}
	closeTestMenu(tt)
	checkClean(t, tt)
}
