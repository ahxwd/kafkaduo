package uiapp

import (
	"os"
	"path/filepath"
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
	for _, want := range []string{"KafkaDuo Changelog", "v0.1.3 (2026-12-21)", "English", "中文"} {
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
