// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	_ "embed"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/state"
)

// embeddedChangelog is a copy of the repository CHANGELOG.md (kept in sync by
// TestEmbeddedChangelogMatchesRoot) so the About page can show the release
// notes locally instead of opening GitHub in a browser.
//
//go:embed changelog.md
var embeddedChangelog string

// changelogMarkdown returns the bundled changelog text.
func changelogMarkdown() string { return embeddedChangelog }

// cleanChangelogInline removes simple inline Markdown markers so the text
// reads cleanly inside the native viewer.
func cleanChangelogInline(line string) string {
	line = strings.ReplaceAll(line, "**", "")
	line = strings.ReplaceAll(line, "`", "")
	return line
}

// changelogDialog shows the bundled changelog in a scrollable local dialog.
// It is a modal layer above the settings dialog, opened from the About page.
func changelogDialog(st *state.AppState, open *ui.Signal[bool]) {
	appDialog(open, st, func(panel ui.Element) {
		panel.Label(tr("更新日志"))
		panel.Style(s.Width(800), s.MaxWidth(920), s.Height(680), s.MaxHeight(780), s.Padding(0), s.Overflow(s.Clip))
		ui.Column().Style(fillCol).Children(func() {
			ui.Row().Style(
				s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(14, 18),
				s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border),
			).Children(func() {
				ui.Text(tr("更新日志")).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
				ui.Spacer()
				ui.Button(tr("关闭")).Label(tr("关闭更新日志")).Style(ghostBtn).OnClick(func() { open.Set(false) })
			})
			ui.ScrollView().Style(
				s.Grow(1), s.Height(s.Fill), s.MinHeight(0), s.Width(s.Fill),
				s.Direction(s.Vertical), s.Align(s.Start), s.Justify(s.Start),
				s.Padding(14, 22), s.Gap(4),
			).Children(func() {
				ui.Column().Style(s.Width(s.Fill), s.Gap(5)).Children(func() {
					for _, raw := range strings.Split(strings.TrimRight(changelogMarkdown(), "\n"), "\n") {
						line := strings.TrimRight(raw, " \t\r")
						switch {
						case strings.TrimSpace(line) == "":
							ui.Box().Style(s.Width(s.Fill), s.Height(5))
						case strings.HasPrefix(line, "# "):
							ui.Text(cleanChangelogInline(strings.TrimPrefix(line, "# "))).
								Style(s.FontSize(fs(19)), s.FontWeight(s.Bold))
						case strings.HasPrefix(line, "## "):
							ui.Text(cleanChangelogInline(strings.TrimPrefix(line, "## "))).
								Style(s.FontSize(fs(15)), s.FontWeight(s.Bold), s.TextColor(s.Palette.Accent), s.Padding(8, 0, 0, 0))
						case strings.HasPrefix(line, "### "):
							ui.Text(cleanChangelogInline(strings.TrimPrefix(line, "### "))).
								Style(s.FontSize(fs(13)), s.FontWeight(s.Bold), s.Padding(4, 0, 0, 0))
						case strings.HasPrefix(line, "#### "):
							ui.Text(cleanChangelogInline(strings.TrimPrefix(line, "#### "))).
								Style(s.FontSize(fs(12)), s.FontWeight(s.Medium), s.Padding(2, 0, 0, 0))
						case strings.HasPrefix(line, "- "):
							ui.Row().Style(s.Align(s.Start), s.Gap(6)).Children(func() {
								ui.Text("•").Style(s.FontSize(fs(12)), s.TextColor(s.Palette.Accent), s.NoShrink(true))
								ui.Text(cleanChangelogInline(strings.TrimPrefix(line, "- "))).
									Style(s.FontSize(fs(12)), s.LineHeight(1.55), s.TextColor(s.Palette.Text), s.Grow(1), s.Wrap(true))
							})
						default:
							ui.Text(cleanChangelogInline(line)).
								Style(s.FontSize(fs(12)), s.LineHeight(1.55), s.TextColor(s.Palette.TextMuted), s.Width(s.Fill), s.Wrap(true))
						}
					}
				})
			})
		})
	})
}

// changelogInSync reports whether the embedded copy matches the repository
// changelog passed in (used by tests).
func changelogInSync(root string) bool {
	return strings.TrimRight(embeddedChangelog, "\n") == strings.TrimRight(root, "\n")
}
