// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"time"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

func selectedGroupsFor(gd *state.GroupsData, profileID string, selected *ui.Set[string]) []kafka.GroupSummary {
	if selected == nil {
		return nil
	}
	all := groupsFor(gd, profileID)
	out := make([]kafka.GroupSummary, 0, len(all))
	for _, g := range all {
		if selected.PeekHas(g.Group) {
			out = append(out, g)
		}
	}
	return out
}

func exportGroupsXLSX(st *state.AppState, c *ui.Context, profileID string, groups []kafka.GroupSummary, scope string, exporting *ui.Signal[bool]) {
	if c == nil || st == nil {
		return
	}
	if len(groups) == 0 {
		c.Toast(tr("没有可导出的消费组"))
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
		base = "groups"
	}
	defaultName := fmt.Sprintf("%s-groups-%s-%s.xlsx", base, scope, time.Now().Format("20060102-150405"))
	rows := state.BuildGroupExportRows(groups)
	go func() {
		path, derr := saveExportDialogPath(mygo.SaveDialogOptions{
			Title:       tr("导出消费组列表"),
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
		data, err := state.GroupListXLSX(rows)
		if err == nil {
			err = writePrivateFile(path, data)
		}
		c.Post(func() {
			if exporting != nil {
				exporting.Set(false)
			}
			if err != nil {
				c.AddToast(ui.Toast{Title: tr("导出消费组列表失败"), Description: err.Error(), Type: "error"})
				return
			}
			st.Debugf("groups", tr("已导出消费组列表：%d 个消费组 → %s"), len(rows), path)
			c.Toast(fmt.Sprintf(tr("已导出 %d 个消费组到 %s"), len(rows), path))
		})
	}()
}
