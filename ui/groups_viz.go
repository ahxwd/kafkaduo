// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

const (
	// vizGroupRankTop is the number of lag ranking rows shown before the
	// "show more" toggle.
	vizGroupRankTop  = 3
	vizGroupRankMaxH = 132
	vizGroupLaneMaxH = 96
)

// consumerStateLabelText renders the coarse consumer state pill text.
func consumerStateLabelText(l kafka.StateLabel) string {
	switch l {
	case kafka.ConsumerStateStable:
		return "Stable"
	case kafka.ConsumerStateRebalancing:
		return "Rebalancing"
	default:
		return "Empty"
	}
}

// consumerStateTone maps a consumer state label to a semantic tone.
func consumerStateTone(l kafka.StateLabel) string {
	switch l {
	case kafka.ConsumerStateStable:
		return "success"
	case kafka.ConsumerStateRebalancing:
		return "warning"
	default:
		return ""
	}
}

// consumerVizDiagnosis localizes the one-line consumer group diagnosis.
func consumerVizDiagnosis(snap kafka.ConsumerVizSnapshot) (string, string) {
	switch snap.DiagnosisCode {
	case kafka.VizDiagEmptyGroup:
		return tr("消费组暂无已提交位点，也没有活跃成员"), ""
	case kafka.VizDiagRebalancing:
		return tr("消费组正在重平衡，Lag 可能短暂波动"), "warning"
	case kafka.VizDiagNoMembers:
		return tr("没有活跃成员，积压不会被消费"), "warning"
	case kafka.VizDiagNoLag:
		return tr("没有积压，消费进度已追平"), "success"
	case kafka.VizDiagLagHigh:
		return tr("总积压超过告警阈值，消费速度可能跟不上生产"), "warning"
	case kafka.VizDiagIdleMembers:
		return fmt.Sprintf(tr("%d 个成员未分配到分区，存在空转"), snap.IdleMembers), "warning"
	case kafka.VizDiagLagNormal:
		return tr("消费进度正常，积压低于告警阈值"), "success"
	default:
		return snap.Diagnosis, ""
	}
}

// vizCapsuleStyle is the compact partition capsule used in the member
// assignment lanes.
func vizCapsuleStyle() s.Attr {
	return s.Of(
		s.Padding(space0, space2), s.Radius(radiusSm), s.FontSize(fs(fontCaption)), s.FontWeight(s.Medium),
		s.NoWrap(true), s.Background(s.Palette.SurfaceHover), s.TextColor(s.Palette.Text),
	)
}

// groupVizCard renders the collapsible consumer group visualization at the
// top of the group detail page: health & progress overview followed by a
// full-width equal-height two-column grid (partition lag ranking beside the
// member assignment lanes).
func groupVizCard(st *state.AppState, gd *state.GroupsData, detail *kafka.GroupDetail, open, expand *ui.Signal[bool]) {
	if detail == nil {
		return
	}
	ui.Dynamic(func() {
		openNow := open.Get()
		expandNow := expand.Get()
		snaps := gd.LagSnapshots.Get()
		threshold := st.Prefs.Get().EffectiveLagMonitorThreshold()
		var baseline *kafka.GroupLagSnapshot
		if snaps != nil {
			baseline = snaps[detail.Group]
		}
		snap := kafka.BuildConsumerVizSnapshot(detail, baseline, threshold)

		// Collapsed: keep only the slim header row, trimming card padding and
		// the body gap so the folded card reads as one line.
		cardStyle := collapsibleCardStyle(openNow)
		ui.Column().Style(cardStyle).Label("card:group-viz").Children(func() {
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.Text(tr("消费组可视化")).Style(cardTitle, s.NoWrap(true))
				collapseToggle(open, tr("收起或展开消费组可视化"), tr("收起或展开消费组可视化"))
				pill(consumerStateLabelText(snap.StateLabel), consumerStateTone(snap.StateLabel))
				ui.Text(fmt.Sprintf(tr("%d 个成员 · %d 个分区"), snap.Members, snap.TotalPartitions)).Style(hintStyle, s.NoWrap(true))
			})
			if !openNow {
				return
			}

			diagText, diagTone := consumerVizDiagnosis(snap)
			ui.Text(diagText).Style(s.Width(s.Fill), s.FontSize(fs(fontBody)), s.TextColor(vizTextColor(diagTone)), s.LineHeight(1.4))

			// Overview strip: total lag (highlighted above the warning
			// threshold), committed / Log End progress bar, member coverage
			// and lag delta (— when there is no baseline snapshot), spread
			// across the full card width.
			ui.Row().Style(s.Width(s.Fill), s.Gap(space4), s.Wrap(true), s.Align(s.End)).Children(func() {
				lagTone := ""
				if snap.LagWarnThreshold > 0 && snap.TotalLag >= snap.LagWarnThreshold {
					lagTone = "warning"
				}
				vizKPI(tr("总积压 Lag"), formatCount(snap.TotalLag), "", lagTone)

				ui.Column().Style(s.Gap(space0), s.Grow(1), s.MinWidth(190), s.NoShrink(true)).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
						ui.Text(tr("已提交 / Log End")).Style(hintStyle, s.NoWrap(true))
						ui.Text(fmt.Sprintf("%.1f%%", snap.ProgressPct)).Style(tiny, s.FontWeight(s.Medium), s.NoWrap(true))
					})
					ui.Box().Style(
						s.Width(s.Fill), s.Height(8), s.Radius(radiusSm),
						s.Background(s.Palette.SurfaceHover), s.Overflow(s.Clip),
					).Children(func() {
						if snap.ProgressPct <= 0 {
							return
						}
						fill := s.Of(
							s.Width(s.Percent(float32(snap.ProgressPct))), s.Height(8), s.Radius(radiusSm),
							s.Background(s.Palette.Accent),
						)
						if snap.ProgressPct > 0 {
							fill = s.Of(fill, s.MinWidth(2))
						}
						ui.Box().Style(fill)
					})
					ui.Text(fmt.Sprintf("%s / %s", formatCount(snap.CommittedTotal), formatCount(snap.LogEndTotal))).Style(tiny, muted, s.NoWrap(true))
				})

				coverageTone := ""
				if snap.TotalPartitions > 0 && snap.CoveredPartitions < snap.TotalPartitions {
					coverageTone = "warning"
				}
				coverageText := fmt.Sprintf(tr("%d / %d 分区已覆盖"), snap.CoveredPartitions, snap.TotalPartitions)
				if snap.TotalPartitions == 0 {
					coverageText = fmt.Sprintf(tr("%d / %d 分区已覆盖"), 0, 0)
				}
				vizKPI(tr("成员覆盖率"), coverageText, "", coverageTone)

				deltaText := "—"
				deltaTone := ""
				if snap.HasBaseline {
					deltaText = fmt.Sprintf("%+d", snap.DeltaLag)
					deltaTone = lagDeltaTone(snap.DeltaLag)
				}
				vizKPI(tr("Lag Δ"), deltaText, "", deltaTone)
			})

			// Equal-height two-column grid: lag ranking on the left, member
			// assignment lanes filling the right half.
			ui.Row().Style(s.Width(s.Fill), s.Gap(space3), s.Wrap(true), s.Align(s.Stretch)).Children(func() {
				groupLagRanking(snap, gd, expandNow, expand)
				groupMemberSwimlanes(snap)
			})
		})
	})
}

// groupLagRanking renders the partition lag ranking (descending, top N with a
// show-more toggle). Each row names the bound Client ID or Unassigned and
// clicking it selects and scrolls to the matching row in the lag table below.
func groupLagRanking(snap kafka.ConsumerVizSnapshot, gd *state.GroupsData, expandedNow bool, expand *ui.Signal[bool]) {
	lagged := make([]kafka.PartitionLagBar, 0, len(snap.LagBars))
	for _, bar := range snap.LagBars {
		if bar.Lag > 0 {
			lagged = append(lagged, bar)
		}
	}
	ui.Column().Style(vizPanel).Label(tr("分区 Lag 排行面板")).Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("分区 Lag 排行")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.NoWrap(true))
			ui.Text(tr("点击排行条可定位下方积压表对应分区")).Style(hintStyle, s.Grow(1), s.MinWidth(140))
			if len(lagged) > vizGroupRankTop {
				if expandedNow {
					ui.Button(tr("收起排行")).Style(ghostBtn).OnClick(func() { expand.Set(false) })
				} else {
					ui.Button(fmt.Sprintf(tr("展开其余 %d 个"), len(lagged)-vizGroupRankTop)).Style(ghostBtn).OnClick(func() { expand.Set(true) })
				}
			}
		})
		if len(lagged) == 0 {
			ui.Text(tr("所有分区均无积压")).Style(hintStyle)
			return
		}
		shown := lagged
		expanded := expandedNow && len(shown) > vizGroupRankTop
		if !expandedNow && len(shown) > vizGroupRankTop {
			shown = shown[:vizGroupRankTop]
		}
		maxLag := shown[0].Lag
		if maxLag <= 0 {
			maxLag = 1
		}
		body := func() {
			for _, bar := range shown {
				key := fmt.Sprintf("%s-%d", bar.Topic, bar.Partition)
				label := fmt.Sprintf(tr("定位积压 %s 分区 %d"), bar.Topic, bar.Partition)
				color := s.Palette.Accent
				lagTone := ""
				if bar.ExceedsThreshold {
					color = s.Palette.Warning
					lagTone = "warning"
				}
				member := bar.ClientID
				if member == "" {
					member = tr("未分配")
				}
				ui.Row().Style(
					s.Width(s.Fill), s.Align(s.Center), s.Gap(space1), s.Padding(space0, space0), s.Radius(radiusSm),
					s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)),
				).Label(label).Tooltip(label).OnClick(func() {
					if gd.LagSelected != nil {
						gd.LagSelected.Set(key)
					}
				}).Children(func() {
					ui.Text(fmt.Sprintf("%s-%d", bar.Topic, bar.Partition)).Style(tiny, s.Grow(1), s.MinWidth(90), s.SingleLine(true)).Tooltip(bar.Topic)
					ui.Box().Style(
						s.Grow(1), s.MinWidth(48), s.Height(8), s.Radius(radiusSm),
						s.Background(s.Palette.SurfaceHover), s.Overflow(s.Clip),
					).Children(func() {
						w := float32(float64(bar.Lag) / float64(maxLag) * 100)
						if w <= 0 {
							return
						}
						fill := s.Of(
							s.Width(s.Percent(w)), s.Height(8), s.Radius(radiusSm), s.Background(color), s.MinWidth(2),
						)
						ui.Box().Style(fill)
					})
					ui.Text(formatCount(bar.Lag)).Style(tiny, s.FontWeight(s.Medium), s.Width(48), s.NoShrink(true), s.NoWrap(true), s.TextColor(vizTextColor(lagTone)))
					ui.Text(fmt.Sprintf("%.1f%%", bar.SharePct)).Style(tiny, muted, s.Width(42), s.NoShrink(true), s.NoWrap(true))
					ui.Text(member).Style(tiny, muted, s.Width(78), s.NoShrink(true), s.SingleLine(true)).Tooltip(member)
				})
			}
		}
		if expanded {
			ui.ScrollView().Style(s.Width(s.Fill), s.Height(vizGroupRankMaxH), s.Gap(space0)).Children(body)
		} else {
			ui.Column().Style(s.Width(s.Fill), s.Gap(space0)).Children(body)
		}
	})
}

// groupMemberSwimlanes renders one lane per consumer member with compact
// capsules for the partitions it owns, making uneven assignments and idle
// members obvious at a glance. It grows to fill the right half of the
// equal-height two-column grid.
func groupMemberSwimlanes(snap kafka.ConsumerVizSnapshot) {
	ui.Column().Style(vizPanel).Label(tr("成员分配泳道面板")).Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("成员分配泳道")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.NoWrap(true))
			if snap.IdleMembers > 0 {
				pill(fmt.Sprintf(tr("%d 个空闲成员"), snap.IdleMembers), "warning")
			}
		})
		if len(snap.AssignmentRows) == 0 {
			ui.Text(tr("当前没有活跃成员")).Style(hintStyle)
			return
		}
		body := func() {
			for _, row := range snap.AssignmentRows {
				name := row.ClientID
				if name == "" {
					name = row.MemberID
				}
				if name == "" {
					name = "-"
				}
				ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space1), s.Padding(1, 0)).Children(func() {
					ui.Text(name).Style(tiny, s.FontWeight(s.Medium), s.Width(104), s.NoShrink(true), s.SingleLine(true)).Tooltip(name)
					if len(row.Partitions) == 0 {
						pill(tr("未分配"), "warning")
						return
					}
					ui.Row().Style(s.Gap(space1), s.Wrap(true), s.Grow(1)).Children(func() {
						for _, part := range row.Partitions {
							ui.Text(fmt.Sprintf("P%d", part)).Style(vizCapsuleStyle())
						}
					})
				})
			}
		}
		if len(snap.AssignmentRows) > 3 {
			ui.ScrollView().Style(s.Width(s.Fill), s.Height(vizGroupLaneMaxH), s.Gap(space0)).Children(body)
		} else {
			ui.Column().Style(s.Width(s.Fill), s.Gap(space0)).Children(body)
		}
	})
}
