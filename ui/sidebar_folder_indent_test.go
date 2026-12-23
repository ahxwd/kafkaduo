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

// TestSidebarExpandedSectionsStayIndentedInsideNestedFolders guards the
// sidebar alignment fix: a connected profile living in a three-level folder
// must keep its expanded child sections (cluster / Topics / consumer groups)
// indented at or right of the connection row, never pushed to the left of it.
func TestSidebarExpandedSectionsStayIndentedInsideNestedFolders(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	if err := st.CreateFolder(nil, "A/B/C"); err != nil {
		t.Fatalf("CreateFolder A/B/C: %v", err)
	}
	st.MoveProfileToFolder(nil, p.ID, "A/B/C")
	moved := false
	for _, prof := range st.Profiles.Peek() {
		if prof.ID == p.ID && prof.Folder == "A/B/C" {
			moved = true
		}
	}
	if !moved {
		t.Fatal("profile was not moved into A/B/C")
	}

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if !tt.HasText("展开或收起文件夹 A/B/C") {
		t.Fatalf("nested folder row missing; texts=%q", tt.Texts())
	}
	// The active connection may start expanded; toggle only when needed.
	if _, ok := tt.Find("收起或展开集群"); !ok {
		for i := 0; i < 2; i++ {
			if err := tt.Click("展开或收起 " + p.Name); err != nil {
				t.Fatalf("toggle nested connection: %v (texts=%q)", err, tt.Texts())
			}
			tt.Frame()
			if _, ok := tt.Find("收起或展开集群"); ok {
				break
			}
		}
	}

	conn, ok := tt.Find("展开或收起 " + p.Name)
	if !ok {
		t.Fatalf("nested connection row missing; texts=%q", tt.Texts())
	}
	for _, label := range []string{"收起或展开集群", "收起或展开 ACL", "收起或展开 Topics", "收起或展开消费组"} {
		sec, ok := tt.Find(label)
		if !ok {
			t.Fatalf("expanded section %q missing; texts=%q", label, tt.Texts())
		}
		if sec.X < conn.X {
			t.Errorf("section %q is left of its nested connection: section.X=%.1f connection.X=%.1f", label, sec.X, conn.X)
		}
		if sec.X > conn.X+float32(treeIndent)*2 {
			t.Errorf("section %q drifts too far right: section.X=%.1f connection.X=%.1f", label, sec.X, conn.X)
		}
	}
	checkClean(t, tt)
}
