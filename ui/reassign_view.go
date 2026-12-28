// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"slices"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// reassignConfirm is the payload of the confirmation dialog for executing or
// cancelling partition reassignments. Capturing the summary at click time
// keeps the dialog rendering free of extra signal reads.
type reassignConfirm struct {
	kind        string // "execute" | "cancel"
	topic       string
	partitions  []int32
	changeCount int
	rf          int
}

// ReassignView renders the high-risk partition reassignment workspace: Topic
// context selector, replica distribution matrix, change preview, execute /
// cancel confirmation gates (read-only guard and production typed confirm) and
// live progress polling. All state lives on the tab's profile runtime, so
// switching connections, tabs or letting WSClock evict idle caches keeps
// profiles isolated.
func ReassignView(st *state.AppState, tab state.WorkspaceTab) {
	p, ok := st.Profile(tab.ProfileID)
	if !ok {
		ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
			ui.Text(tr("连接配置已被删除")).Style(hintStyle)
		})
		return
	}
	profileID := tab.ProfileID
	rd := st.Runtime(profileID).Reassign
	readOnly := p.ReadOnly
	needTyped := p.RequiresTypedConfirm(kafka.WriteReassignPartitions)

	confirmExec := ui.NewSignal[*reassignConfirm](nil)
	typed := ui.NewSignal("")
	ui.Watch(confirmExec.Get, func(pend, _ *reassignConfirm) {
		if pend != nil {
			typed.Set("")
		}
	})
	// Changing the Topic selector loads that topic's plan with the tab's
	// profile. The state layer ignores no-op switches while the same topic is
	// already loading. The first watch callback is the initial value (the
	// topic may already be loaded by the opener), so it is skipped.
	topicWatchArmed := false
	ui.Watch(rd.Topic.Get, func(topic, prev string) {
		if !topicWatchArmed {
			topicWatchArmed = true
			return
		}
		t := strings.TrimSpace(topic)
		if t == "" || t == prev {
			return
		}
		st.SetReassignTopic(ui.Current(), profileID, t)
	})

	execTip := tr("把预览中的副本分配提交到集群")
	if readOnly {
		execTip = tr("只读模式已开启，禁止执行副本重分配")
	}
	cancelTip := tr("取消进行中的副本重分配")
	if readOnly {
		cancelTip = tr("只读模式已开启，禁止取消副本重分配")
	}

	ui.Column().Style(fillCol).Children(func() {
		// ---- Top bar ----
		ui.Row().Style(topBar).Children(func() {
			ui.Text(tr("分区副本重分配")).Style(pageTitle, s.NoShrink(true)).Tooltip(tr("调整分区副本在 Broker 间的分布 · 预览确认后提交"))
			ui.Text(profileTopTitle(st, p)).Style(small, muted, s.SingleLine(true), s.MaxWidth(220)).Tooltip(profileTooltipText(p))
			envBadge(p)
			if readOnly {
				readOnlyBadge()
			}
			ui.Spacer()
			ui.Button(tr("刷新")).Style(secondaryBtn).Disabled(func() bool {
				return rd.Loading.Get() || rd.Executing.Get() || rd.Canceling.Get()
			}).OnClick(func() { st.ReloadReassign(ui.Current(), profileID) })
		})

		ui.ScrollView().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Padding(0, space4, space3, space4), s.Gap(space3)).Children(func() {
			errorBanner(func() string { return rd.Err.Get() })
			ui.Dynamic(func() {
				if r := rd.Result.Get(); r != "" {
					infoBanner(r, "success")
				}
			})

			// ---- Topic context selector ----
			ui.Column().Style(cardCol).Children(func() {
				ui.Row().Style(s.Align(s.End), s.Gap(space2), s.Wrap(true)).Children(func() {
					ui.Dynamic(func() {
						topics := topicsForProfile(st, profileID)
						current := strings.TrimSpace(rd.Topic.Get())
						opts := []string{""}
						seen := map[string]bool{}
						if current != "" {
							opts = append(opts, current)
							seen[current] = true
						}
						for _, t := range topics {
							if seen[t.Name] {
								continue
							}
							seen[t.Name] = true
							opts = append(opts, t.Name)
						}
						ui.Column().Style(s.Width(300), s.Gap(space1)).Children(func() {
							ui.Text(tr("Topic")).Style(fieldLabelStyle)
							ui.SelectNamed(rd.Topic, opts, func(v string) string {
								if v == "" {
									return tr("请选择 Topic")
								}
								return v
							}).Label(tr("选择重分配 Topic")).Style(s.Width(s.Fill)).
								Disabled(func() bool { return rd.Executing.Get() || rd.Canceling.Get() })
						})
					})
					ui.Text(tr("点击矩阵单元格增删目标副本；副本因子保持不变，变更先进入预览，确认后才会提交到 Broker。")).Style(hintStyle)
				})
			})

			// ---- Replica distribution matrix ----
			ui.Dynamic(func() {
				topic := strings.TrimSpace(rd.Topic.Get())
				plan := rd.Plan.Get()
				loading := rd.Loading.Get()
				if topic == "" {
					ui.Text(tr("请选择 Topic 开始规划副本分布")).Style(hintStyle)
					return
				}
				if loading && plan == nil {
					ui.Row().Style(s.Gap(space2), s.Align(s.Center), s.Padding(space2)).Children(func() {
						ui.Spinner().Style(s.Width(14), s.Height(14))
						ui.Text(tr("正在加载重分配计划…")).Style(hintStyle)
					})
					return
				}
				if plan == nil {
					return
				}
				targets := rd.Targets.Get()
				busy := rd.Executing.Get() || rd.Canceling.Get()
				rf := 0
				if len(plan.Partitions) > 0 {
					rf = len(plan.Partitions[0].Replicas)
					for _, pa := range plan.Partitions[1:] {
						if len(pa.Replicas) != rf {
							rf = 0
							break
						}
					}
				}
				rfLabel := tr("副本因子不统一")
				if rf > 0 {
					rfLabel = fmt.Sprintf(tr("副本因子 %d"), rf)
				}
				ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
					pill(fmt.Sprintf(tr("%d 个分区"), len(plan.Partitions)), "")
					pill(rfLabel, "")
					pill(fmt.Sprintf(tr("%d 个 Broker"), len(plan.Brokers)), "")
					if len(plan.Active) > 0 {
						pill(fmt.Sprintf(tr("%d 个进行中"), len(plan.Active)), "warning")
					}
					if loading {
						ui.Spinner().Style(s.Width(12), s.Height(12))
					}
				})
				if plan.ActiveErr != "" {
					infoBanner(fmt.Sprintf(tr("进行中的重分配列表不可用：%s"), plan.ActiveErr), "info")
				}
				ui.Column().Style(cardCol).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
						ui.Text(tr("分布矩阵")).Style(cardTitle).Tooltip(tr("行是分区，列是 Broker；Leader / 副本 / 新增 / 移除 表示目标与当前状态"))
						ui.Text(tr("行 = 分区 · 列 = Broker")).Style(hintStyle)
					})
					cellW := float32(86)
					labelW := float32(92)
					totalW := labelW + float32(len(plan.Brokers))*cellW + float32(len(plan.Brokers))*space1
					ui.Box().Style(s.Width(s.Fill), s.Overflow(s.ScrollX)).Children(func() {
						ui.Column().Style(s.Gap(space1), s.Width(totalW), s.MinWidth(totalW)).Children(func() {
							// Header row.
							ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1)).Children(func() {
								ui.Text(tr("分区")).Style(tiny, muted, s.Width(labelW), s.NoShrink(true))
								for _, b := range plan.Brokers {
									ui.Text(fmt.Sprintf("Broker %d", b.ID)).Style(tiny, muted, s.Width(cellW), s.NoShrink(true), s.NoWrap(true))
								}
							})
							for _, pa := range plan.Partitions {
								part := pa.Partition
								pa := pa
								activeProg, active := plan.ActiveFor(part)
								target := pa.Replicas
								if t, ok := targets[part]; ok {
									target = t
								}
								ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1)).Children(func() {
									ui.Row().Style(s.Width(labelW), s.NoShrink(true), s.Align(s.Center), s.Gap(space1)).Children(func() {
										ui.Text(fmt.Sprintf("P%d", part)).Style(small, s.FontWeight(s.Medium), s.NoWrap(true))
										if active {
											pill(tr("重分配中"), "warning")
										}
									})
									for _, b := range plan.Brokers {
										broker := b.ID
										inTarget := slices.Contains(target, broker)
										isLeader := pa.Leader == broker
										adding := active && slices.Contains(activeProg.Adding, broker)
										removing := active && slices.Contains(activeProg.Removing, broker)
										text := "+"
										base := s.Of(
											s.Width(cellW), s.Height(26), s.MinHeight(26), s.Padding(0), s.Radius(radiusSm),
											s.BorderWidth(1), s.BorderColor(s.Palette.Border), s.Background(s.Palette.Surface),
											s.TextColor(s.Palette.TextMuted), s.FontSize(fs(fontCaption)), s.NoShrink(true),
											s.Justify(s.Center),
										)
										switch {
										case removing:
											text = "-"
											base = s.Of(base, s.Background(s.Palette.Danger.Alpha(0.14)), s.BorderColor(s.Palette.Danger.Alpha(0.5)), s.TextColor(s.Palette.Danger))
										case adding:
											text = "+"
											base = s.Of(base, s.Background(s.Palette.Success.Alpha(0.14)), s.BorderColor(s.Palette.Success.Alpha(0.5)), s.TextColor(s.Palette.Success))
										case inTarget && isLeader:
											text = "Leader"
											// Filled accent marks the leader; replicas below stay
											// outlined so the two roles differ by shape/weight,
											// not only by fill tint.
											base = s.Of(base, s.Background(s.Palette.Accent), s.BorderColor(s.Palette.AccentPressed), s.TextColor(s.Palette.AccentText), s.FontWeight(s.Semibold))
										case inTarget:
											text = tr("副本")
											base = s.Of(base, s.Background(s.Palette.Surface), s.BorderColor(s.Palette.Accent.Alpha(0.65)), s.TextColor(s.Palette.Accent))
										}
										tip := fmt.Sprintf(tr("分区 %d · Broker %d：点击切换目标副本"), part, broker)
										if active {
											tip = tr("分区正在进行重分配，不能修改目标副本")
										}
										ui.Button(text).Label(fmt.Sprintf(tr("分区 %d · Broker %d"), part, broker)).Tooltip(tip).
											Style(base).Disabled(func() bool {
											return active || busy
										}).OnClick(func() {
											st.ToggleReassignTarget(profileID, part, broker)
										})
									}
								})
							}
						})
					})
				})
			})

			// ---- Change preview and commit actions ----
			ui.Dynamic(func() {
				plan := rd.Plan.Get()
				if plan == nil {
					return
				}
				pv := rd.Preview.Get()
				pe := rd.PreviewErr.Get()
				executing := rd.Executing.Get()
				canceling := rd.Canceling.Get()
				topic := strings.TrimSpace(rd.Topic.Get())
				hasChanges := pv != nil && pv.HasChanges()
				ui.Column().Style(cardCol).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						ui.Text(tr("变更预览")).Style(cardTitle)
						if pv != nil {
							rfText := tr("副本因子不统一")
							if pv.RF > 0 {
								rfText = fmt.Sprintf(tr("副本因子 %d"), pv.RF)
							}
							ui.Text(fmt.Sprintf(tr("%d 个分区将变更 · %s · %d 个未变"), len(pv.Changes), rfText, pv.Unchanged)).Style(hintStyle)
						}
						ui.Spacer()
						ui.Button(tr("重置草稿")).Style(ghostBtn).Disabled(!hasChanges || executing || canceling).OnClick(func() {
							st.ResetReassignTargets(profileID)
						})
						ui.Button(tr("执行重分配…")).Label(tr("执行重分配")).Style(primaryDanger).
							Tooltip(execTip).Disabled(readOnly || executing || canceling || !hasChanges).OnClick(func() {
							if readOnly {
								return
							}
							changeCount, rf := 0, 0
							if pv := rd.Preview.Peek(); pv != nil {
								changeCount, rf = len(pv.Changes), pv.RF
							}
							confirmExec.Set(&reassignConfirm{kind: "execute", topic: topic, changeCount: changeCount, rf: rf})
						})
					})
					if pe != "" {
						infoBanner(pe, "danger")
					}
					if !hasChanges {
						ui.Text(tr("尚未修改任何分区副本；点击矩阵单元格调整目标副本后在此预览")).Style(hintStyle)
						return
					}
					for _, ch := range pv.Changes {
						ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(space1, 0)).Children(func() {
							ui.Text(fmt.Sprintf("P%d", ch.Partition)).Style(small, s.FontWeight(s.Medium), s.Width(44), s.NoShrink(true))
							ui.Text(joinInts(ch.From)).Style(small, muted, s.NoWrap(true))
							ui.Text("→").Style(small, muted, s.NoShrink(true))
							ui.Text(joinInts(ch.To)).Style(small, s.FontWeight(s.Medium), s.NoWrap(true))
							if len(ch.Adding) > 0 {
								pill("+"+joinInts(ch.Adding), "success")
							}
							if len(ch.Removing) > 0 {
								pill("-"+joinInts(ch.Removing), "danger")
							}
						})
					}
				})
			})

			// ---- In-flight progress and cancel ----
			ui.Dynamic(func() {
				prog := rd.Progress.Get()
				perr := rd.ProgressErr.Get()
				polling := rd.Polling.Get()
				canceling := rd.Canceling.Get()
				executing := rd.Executing.Get()
				if len(prog) == 0 && perr == "" && !polling {
					return
				}
				ui.Column().Style(cardCol).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						ui.Text(tr("重分配进度")).Style(cardTitle)
						if polling {
							ui.Spinner().Style(s.Width(12), s.Height(12))
							ui.Text(tr("轮询进度中…")).Style(hintStyle)
						}
						ui.Spacer()
						if len(prog) > 0 {
							parts := make([]int32, 0, len(prog))
							for _, pg := range prog {
								parts = append(parts, pg.Partition)
							}
							ui.Button(tr("取消重分配…")).Label(tr("取消重分配")).Style(dangerBtn).
								Tooltip(cancelTip).Disabled(readOnly || canceling || executing).OnClick(func() {
								if readOnly {
									return
								}
								confirmExec.Set(&reassignConfirm{kind: "cancel", topic: strings.TrimSpace(rd.Topic.Peek()), partitions: append([]int32(nil), parts...)})
							})
						}
					})
					if perr != "" {
						infoBanner(perr, "warning")
					}
					for _, pg := range prog {
						ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(space1, 0)).Children(func() {
							ui.Text(fmt.Sprintf("P%d", pg.Partition)).Style(small, s.FontWeight(s.Medium), s.Width(44), s.NoShrink(true))
							ui.Text(joinInts(pg.Replicas)).Style(small, muted, s.NoWrap(true))
							if len(pg.Adding) > 0 {
								pill("+"+joinInts(pg.Adding), "success")
							}
							if len(pg.Removing) > 0 {
								pill("-"+joinInts(pg.Removing), "danger")
							}
							pill(tr("重分配中"), "warning")
						})
					}
				})
			})
		})
	})

	// ---- Confirmation dialog (read-only guard + production typed confirm) ----
	appDialogFor(confirmExec, st, func(pend *reassignConfirm, panel ui.Element) {
		title := tr("确认执行副本重分配")
		confirmLabel := tr("确认执行")
		if pend.kind == "cancel" {
			title = tr("确认取消副本重分配")
			confirmLabel = tr("确认取消")
		}
		panel.Label(title)
		panel.Style(s.Width(540), s.Padding(space4), s.Gap(space3))
		ui.Text(title).Style(pageTitle)
		if pend.kind == "cancel" {
			ui.Text(tr("取消进行中的重分配，相关分区将停止副本迁移")).Style(hintStyle)
			kvRow(tr("Topic"), pend.topic)
			kvRow(tr("分区"), joinInts(pend.partitions))
		} else {
			ui.Text(tr("写入 Broker · 将立即提交副本重分配")).Style(hintStyle)
			kvRow(tr("Topic"), pend.topic)
			kvRow(tr("变更分区"), fmt.Sprintf(tr("%d 个"), pend.changeCount))
			if pend.rf > 0 {
				kvRow(tr("副本因子"), fmt.Sprintf("%d", pend.rf))
			}
		}
		if readOnly {
			roMsg := tr("只读模式已开启，禁止执行副本重分配")
			if pend.kind == "cancel" {
				roMsg = tr("只读模式已开启，禁止取消副本重分配")
			}
			infoBanner(roMsg, "danger")
		}
		if needTyped {
			prodConfirmField(typed, "Topic", pend.topic)
		}
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { confirmExec.Set(nil) })
			btnStyle := primaryDanger
			ui.Button(confirmLabel).Label(confirmLabel).Style(btnStyle).Disabled(func() bool {
				return readOnly || (needTyped && !typedConfirmOK(typed, pend.topic))
			}).OnClick(func() {
				if readOnly || (needTyped && !typedConfirmOK(typed, pend.topic)) {
					return
				}
				cur := pend
				typedVal := strings.TrimSpace(typed.Peek())
				confirmExec.Set(nil)
				if cur.kind == "cancel" {
					st.CancelReassign(ui.Current(), profileID, cur.partitions, typedVal)
				} else {
					st.ExecuteReassign(ui.Current(), profileID, typedVal)
				}
			})
		})
	})
}
