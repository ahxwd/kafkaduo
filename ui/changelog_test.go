// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/egoist/mygo/ui"
)

// TestEmbeddedChangelogMatchesRoot guards the bundled changelog copy against
// drifting from the repository's CHANGELOG.md shown by the About page.
func TestEmbeddedChangelogMatchesRoot(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "CHANGELOG.md"))
	if err != nil {
		t.Fatalf("read root changelog: %v", err)
	}
	if !changelogInSync(string(data)) {
		t.Error("ui/changelog.md is out of sync with CHANGELOG.md; copy CHANGELOG.md to ui/changelog.md")
	}
	if changelogMarkdown() == "" {
		t.Error("embedded changelog is empty")
	}
	text := changelogMarkdown()
	if !strings.Contains(text, "## v0.2.2 (2026-12-29)") {
		t.Errorf("changelog should contain the current release; got %q", text)
	}
	for _, older := range []string{"## v0.2.1", "## v0.2.0", "## v0.1.9", "## v0.1.8", "## v0.1.6", "## v0.1.5", "## v0.1.4", "## v0.1.3", "## v0.1.2", "## v0.1.0"} {
		if strings.Contains(text, older) {
			t.Errorf("changelog should only publish the current release, found %q", older)
		}
	}
}

// TestChangelogLocalDialog verifies the About page's changelog button opens
// the bundled changelog inside the app instead of navigating to GitHub.
func TestChangelogLocalDialog(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("关于"); err != nil {
		t.Fatalf("open about category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("更新日志"); err != nil {
		t.Fatalf("open local changelog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"KafkaDuo Changelog", "v0.2.2 (2026-12-29)", "English", "中文"} {
		if !tt.HasText(want) {
			t.Errorf("local changelog missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("关闭更新日志"); err != nil {
		t.Fatalf("close local changelog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("KafkaDuo Changelog") {
		t.Errorf("local changelog should close; texts=%q", tt.Texts())
	}
	if !st.SettingsOpen.Peek() {
		t.Error("closing the changelog should keep the settings dialog open")
	}
	checkClean(t, tt)
}
