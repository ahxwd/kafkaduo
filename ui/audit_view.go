// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"strings"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

func auditOperationLabel(op string) string {
	switch op {
	case string(kafka.WriteAlterTopicConfig):
		return tr("修改 Topic 配置")
	case string(kafka.WriteCreateTopic):
		return tr("创建 Topic")
	case string(kafka.WriteDeleteTopic):
		return tr("删除 Topic")
	case string(kafka.WriteAddPartitions):
		return tr("增加分区")
	case string(kafka.WriteDeleteRecords):
		return tr("删除消息记录")
	case string(kafka.WriteResetGroupOffsets):
		return tr("修改消费组 Offset")
	case string(kafka.WriteDeleteGroup):
		return tr("删除消费组")
	case "create_acl":
		return tr("添加 ACL")
	case "delete_acl":
		return tr("撤销 ACL")
	case string(kafka.WriteReassignPartitions):
		return tr("副本重分配")
	case "cancel_reassign":
		return tr("取消副本重分配")
	case string(kafka.WriteSendMessage):
		return tr("发送消息")
	case string(kafka.WriteModifyACL):
		return tr("修改 ACL 权限")
	case string(kafka.WriteKSQL):
		return tr("执行 ksqlDB 写命令")
	default:
		return op
	}
}

func auditResultLabelTone(result string) (string, string) {
	switch result {
	case state.AuditResultOK:
		return tr("成功"), "success"
	case state.AuditResultFailed:
		return tr("失败"), "danger"
	case state.AuditResultDenied:
		return tr("已阻止"), "warning"
	default:
		return result, ""
	}
}

// auditDialog renders the local append-only audit ledger as a read-only list.
// There are no edit, delete or clear actions by design.
func auditDialog(st *state.AppState, open *ui.Signal[bool]) {
	appDialog(open, st, func(panel ui.Element) {
		panel.Label(tr("变更审计账本"))
		panel.Style(s.Width(940), s.MaxWidth(1040), s.Height(660), s.MaxHeight(780), s.Padding(0), s.Overflow(s.Clip))
		ui.Column().Style(fillCol).Children(func() {
			ui.Row().Style(
				s.Align(s.Center), s.Gap(space2), s.Padding(space3, space4),
				s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border),
			).Children(func() {
				ui.Text(tr("变更审计账本")).Style(pageTitle)
				ui.Text(tr("本地只读 JSONL 账本")).Style(tiny, muted)
				ui.Spacer()
				ui.Button(tr("打开账本目录")).Style(secondaryBtn).OnClick(func() {
					if st.Store == nil {
						return
					}
					if err := mygo.Shell.OpenPath(st.Store.Dir); err != nil && ui.Current() != nil {
						ui.Current().AddToast(ui.Toast{Title: tr("无法打开配置目录"), Description: err.Error(), Type: "error"})
					}
				})
				ui.Button(tr("关闭")).Label(tr("关闭审计账本")).Style(ghostBtn).OnClick(func() { open.Set(false) })
			})
			if st.Audit != nil {
				ui.Row().Style(s.Padding(space1, space4), s.Gap(space2), s.Align(s.Center)).Children(func() {
					ui.Text(st.Audit.Path()).Style(tiny, muted, s.SingleLine(true)).Tooltip(st.Audit.Path())
					ui.Spacer()
					pill(tr("只读 · 仅记录写操作"), "")
				})
			}
			ui.Dynamic(func() {
				var entries []state.AuditEntry
				if st.Audit != nil {
					entries = st.Audit.Entries.Get()
				}
				if len(entries) == 0 {
					ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center), s.Padding(space4)).Children(func() {
						ui.Text(tr("暂无审计记录。执行修改配置、删除 Topic、修改 Offset、编辑 ACL 或副本重分配后会记录在这里。")).Style(hintStyle)
					})
					return
				}
				ui.ScrollView().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Padding(space1, space4), s.Gap(space1)).Children(func() {
					for i := len(entries) - 1; i >= 0; i-- {
						entry := entries[i]
						label, tone := auditResultLabelTone(entry.Result)
						ui.Column().Style(
							s.Width(s.Fill), s.Padding(space2, space3), s.Gap(space0),
							s.Radius(radiusMd), s.Background(s.Palette.Surface),
							s.BorderWidth(1), s.BorderColor(s.Palette.Border),
						).Children(func() {
							ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
								ui.Text(entry.Time.Local().Format("2006-01-02 15:04:05")).Style(monoStyle, s.NoWrap(true))
								pill(label, tone)
								ui.Text(auditOperationLabel(entry.Operation)).Style(small, s.FontWeight(s.Medium), s.NoWrap(true))
								ui.Text(entry.Connection).Style(small, muted, s.SingleLine(true))
								pill(envLabel(entry.Environment), envTone(entry.Environment))
								ui.Text(entry.Resource).Style(small, s.FontWeight(s.Medium), s.SingleLine(true)).Tooltip(entry.ResourceType + " " + entry.Resource)
							})
							var detail []string
							if strings.TrimSpace(entry.Detail) != "" {
								detail = append(detail, entry.Detail)
							}
							if strings.TrimSpace(entry.Error) != "" {
								detail = append(detail, tr("错误：")+entry.Error)
							}
							if len(detail) > 0 {
								ui.Text(strings.Join(detail, " · ")).Style(tiny, muted, s.Width(s.Fill), s.Wrap(true))
							}
						})
					}
				})
			})
		})
	})
}

// auditSummary returns a compact count string for settings cards/tests.
func auditSummary(st *state.AppState) string {
	if st == nil || st.Audit == nil {
		return ""
	}
	return fmt.Sprintf(tr("%d 条审计记录"), len(st.Audit.Entries.Get()))
}
