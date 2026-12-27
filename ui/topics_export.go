// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"context"
	"fmt"
	"time"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// selectionBox renders a themed checkbox whose checked/mixed states follow
// reactive predicates. onClick receives the click with its current modifiers so
// callers can implement click/Ctrl/Shift range selection.
func selectionBox(checked, mixed func() bool, label string, onClick func()) ui.Element {
	isMixed := func() bool { return mixed != nil && mixed() }
	box := ui.Box().Role(ui.RoleCheckBox).Focusable().
		Label(label).
		Checked(checked).
		AccessMixed(isMixed).
		OnClick(onClick).
		Style(
			s.Width(17), s.Height(17), s.NoShrink(true),
			s.Align(s.Center), s.Justify(s.Center),
			s.BorderWidth(1), s.Radius(4), s.Cursor(s.CursorPointer),
			s.Dynamic(func() s.Attr {
				if checked() || isMixed() {
					return s.Of(s.Background(s.Palette.Accent), s.BorderColor(s.Palette.Accent))
				}
				return s.Of(s.Background(s.Palette.Background), s.BorderColor(s.Palette.BorderStrong))
			}),
		).Children(func() {
		ui.Show(checked, func() {
			ui.Text("✓").Style(s.FontSize(12), s.FontWeight(s.Bold), s.LineHeight(1), s.TextColor(s.Palette.AccentText))
		})
		ui.Show(func() bool { return !checked() && isMixed() }, func() {
			ui.Text("–").Style(s.FontSize(12), s.FontWeight(s.Bold), s.LineHeight(1), s.TextColor(s.Palette.AccentText))
		})
	})
	return box
}

func selectionCheckbox(selected *ui.Set[string], label, name string, onClick func()) ui.Element {
	return selectionBox(func() bool { return selected.Has(name) }, nil, label, onClick)
}

func selectedTopicsFor(st *state.AppState, profileID string, selected *ui.Set[string]) []kafka.TopicSummary {
	if selected == nil {
		return nil
	}
	all := topicsForProfile(st, profileID)
	out := make([]kafka.TopicSummary, 0, len(all))
	for _, t := range all {
		if selected.PeekHas(t.Name) {
			out = append(out, t)
		}
	}
	return out
}

func exportTopicsXLSX(st *state.AppState, c *ui.Context, profileID string, topics []kafka.TopicSummary, scope string, exporting *ui.Signal[bool]) {
	if c == nil || st == nil {
		return
	}
	if len(topics) == 0 {
		c.Toast(tr("没有可导出的 Topic"))
		return
	}
	if exporting != nil {
		if exporting.Peek() {
			return
		}
		exporting.Set(true)
	}
	p, _ := st.Profile(profileID)
	base := sanitizeFilename(p.Name)
	if base == "" {
		base = "topics"
	}
	defaultName := fmt.Sprintf("%s-topics-%s-%s.xlsx", base, scope, time.Now().Format("20060102-150405"))
	snapshot := append([]kafka.TopicSummary(nil), topics...)
	go func() {
		path, derr := saveExportDialogPath(mygo.SaveDialogOptions{
			Title:       tr("导出 Topic 列表"),
			DefaultPath: defaultName,
			Filters: []mygo.FileFilter{
				{Name: "XLSX", Extensions: []string{"xlsx"}},
				{Name: tr("所有文件"), Extensions: []string{"*"}},
			},
		})
		if derr != nil || path == "" {
			c.Post(func() {
				if exporting != nil {
					exporting.Set(false)
				}
			})
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		rows, err := st.BuildTopicExportRows(ctx, profileID, snapshot)
		cancel()
		if err == nil {
			data, xerr := state.TopicListXLSX(rows)
			if xerr != nil {
				err = xerr
			} else {
				err = writePrivateFile(path, data)
			}
		}
		c.Post(func() {
			if exporting != nil {
				exporting.Set(false)
			}
			if err != nil {
				c.AddToast(ui.Toast{Title: tr("导出 Topic 列表失败"), Description: err.Error(), Type: "error"})
				return
			}
			st.Debugf("topics", tr("已导出 Topic 列表：%d 个 Topic → %s"), len(rows), path)
			c.Toast(fmt.Sprintf(tr("已导出 %d 个 Topic 到 %s"), len(rows), path))
		})
	}()
}
