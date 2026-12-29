// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"strconv"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

const (
	// vizMatrixMaxPartitions caps the columns of the Broker × Partition
	// matrix so a topic with hundreds of partitions stays a compact map
	// that fits in its half of the two-column grid.
	vizMatrixMaxPartitions = 24
)

// skewLevelLabel returns the localized label of a topic skew level.
func skewLevelLabel(level kafka.SkewLevel) string {
	switch level {
	case kafka.SkewLevelMild:
		return tr("轻度倾斜")
	case kafka.SkewLevelSevere:
		return tr("明显倾斜")
	default:
		return tr("分布均衡")
	}
}

// skewLevelShortLabel returns the compact KPI suffix of a skew level.
func skewLevelShortLabel(level kafka.SkewLevel) string {
	switch level {
	case kafka.SkewLevelMild:
		return tr("轻度")
	case kafka.SkewLevelSevere:
		return tr("明显")
	default:
		return tr("均衡")
	}
}

// skewLevelTone maps a skew level to a semantic tone.
func skewLevelTone(level kafka.SkewLevel) string {
	switch level {
	case kafka.SkewLevelMild:
		return "warning"
	case kafka.SkewLevelSevere:
		return "danger"
	default:
		return "success"
	}
}

// vizTextColor maps a semantic tone to a readable palette text color.
func vizTextColor(tone string) s.Color {
	switch tone {
	case "accent":
		return s.Palette.Accent
	case "success":
		return s.Palette.Success
	case "warning":
		return s.Palette.Warning
	case "danger":
		return s.Palette.Danger
	default:
		return s.Palette.Text
	}
}

// vizRoleColor maps a broker × partition matrix role to a theme token.
func vizRoleColor(role string) s.Color {
	switch role {
	case kafka.VizRoleLeader:
		return s.Palette.Accent
	case kafka.VizRoleISR:
		return s.Palette.Success.Alpha(0.8)
	case kafka.VizRoleFollower:
		return s.Palette.Warning.Alpha(0.85)
	default:
		return s.Palette.Border
	}
}

// vizKPI renders one compact KPI block: a muted no-wrap label above a bold
// no-wrap value with an optional suffix. Growing and a fixed minimum width
// spread the KPIs across the full card width while keeping neighbouring
// labels and numbers from wrapping into each other.
func vizKPI(label, value, sub, tone string) {
	ui.Column().Style(s.Gap(space0), s.Grow(1), s.MinWidth(110), s.NoShrink(true)).Children(func() {
		ui.Text(label).Style(hintStyle, s.NoWrap(true))
		ui.Row().Style(s.Gap(space1), s.Align(s.End)).Children(func() {
			ui.Text(value).Style(pageTitle, s.NoWrap(true), s.TextColor(vizTextColor(tone)))
			if sub != "" {
				ui.Text(sub).Style(s.FontSize(fs(fontCaption)), s.FontWeight(s.Medium), s.NoWrap(true), s.TextColor(vizTextColor(tone)))
			}
		})
	})
}

// vizFact renders one compact label/value fact inside the skew summary panel.
func vizFact(label, value string) {
	ui.Column().Style(s.Gap(space0), s.Grow(1), s.MinWidth(96), s.NoShrink(true)).Children(func() {
		ui.Text(label).Style(hintStyle, s.NoWrap(true))
		ui.Text(value).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.NoWrap(true))
	})
}

// topicVizDiagnosis localizes the one-line topic diagnosis.
func topicVizDiagnosis(snap kafka.TopicVizSnapshot) (string, string) {
	switch snap.DiagnosisCode {
	case kafka.VizDiagNoPartitions:
		return tr("暂无分区信息"), ""
	case kafka.VizDiagNoLeader:
		return fmt.Sprintf(tr("分区 %d 无 Leader，请检查 Broker 状态"), snap.DiagnosisPartition), "danger"
	case kafka.VizDiagOffline:
		return fmt.Sprintf(tr("有 %d 个分区存在离线副本，请检查 Broker 状态"), snap.OfflinePartitions), "danger"
	case kafka.VizDiagUnderReplicated:
		return fmt.Sprintf(tr("有 %d 个分区 ISR 不足（副本未同步）"), snap.UnderReplicated), "warning"
	case kafka.VizDiagSevereSkew:
		return fmt.Sprintf(tr("分区 %d 消息占比 %.1f%%，存在明显倾斜"), snap.DiagnosisPartition, snap.DiagnosisSharePct), "danger"
	case kafka.VizDiagMildSkew:
		return fmt.Sprintf(tr("分区 %d 消息占比 %.1f%%，略有倾斜"), snap.DiagnosisPartition, snap.DiagnosisSharePct), "warning"
	case kafka.VizDiagTinyVolume:
		return fmt.Sprintf(tr("消息量较少（%d 条），暂不评估分布倾斜"), snap.TotalMessages), ""
	case kafka.VizDiagNoMessages:
		return tr("Topic 暂无消息"), ""
	case kafka.VizDiagBalanced:
		return tr("各分区消息分布均衡"), "success"
	default:
		return snap.Diagnosis, ""
	}
}

// topicVizCard renders the read-only Topic visualization at the top of the
// Partitions page: a full-width 4-KPI strip, a two-column grid (Broker ×
// Partition matrix beside the skew summary with the throughput curve) and a
// full-width per-partition message volume bar chart. Clicking a matrix cell
// or a bar jumps to the message preview with that partition preselected.
func topicVizCard(st *state.AppState, tab state.WorkspaceTab, d *state.TopicData) {
	ui.Dynamic(func() {
		parts := d.Partitions.Get()
		if len(parts) == 0 {
			return
		}
		prev := d.VizPrevTotal.Get()
		snap := kafka.BuildTopicVizSnapshot(d.Topic, parts, prev, prev >= 0)
		samples := d.VizSamples.Get()
		jump := func(part int32) {
			d.FetchPartition.Set(strconv.Itoa(int(part)))
			d.SubTab.Set(subTabMessages)
		}

		ui.Column().Style(cardCol, s.Gap(space3)).Children(func() {
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.Text(tr("分区分布可视化")).Style(cardTitle, s.NoWrap(true))
				pill(skewLevelLabel(snap.SkewLevel), skewLevelTone(snap.SkewLevel))
				ui.Text(tr("点击色块或条形查看分区消息")).Style(hintStyle, s.Grow(1), s.MinWidth(120)).Tooltip(tr("基于分区水位估算，点击色块或条形可跳转到该分区的消息预览"))
			})

			// KPI top bar: estimated total (+delta), balance score, ISR
			// health and watermark span, spread across the full width.
			ui.Row().Style(s.Width(s.Fill), s.Gap(space4), s.Wrap(true), s.Align(s.End)).Children(func() {
				ui.Column().Style(s.Gap(space0), s.Grow(1), s.MinWidth(120), s.NoShrink(true)).Children(func() {
					ui.Text(tr("估算总量")).Style(hintStyle, s.NoWrap(true))
					ui.Row().Style(s.Gap(space1), s.Align(s.End)).Children(func() {
						ui.Text(formatExact(snap.TotalMessages)).Style(pageTitle, s.NoWrap(true))
						if snap.HasDelta {
							tone := "accent"
							if snap.DeltaMessages < 0 {
								tone = "warning"
							}
							ui.Text(fmt.Sprintf("%+d", snap.DeltaMessages)).Style(s.FontSize(fs(fontCaption)), s.FontWeight(s.Medium), s.NoWrap(true), s.TextColor(vizTextColor(tone)))
						} else {
							ui.Text("—").Style(tiny, muted, s.NoWrap(true))
						}
					})
				})
				balanceSub := "/ 100"
				if snap.SkewLevel != kafka.SkewLevelBalanced {
					balanceSub = "/ 100 · " + skewLevelShortLabel(snap.SkewLevel)
				}
				vizKPI(tr("均衡度"), fmt.Sprintf("%d", snap.SkewScore), balanceSub, skewLevelTone(snap.SkewLevel))
				isrTone := "success"
				switch {
				case snap.OfflinePartitions > 0:
					isrTone = "danger"
				case snap.UnderReplicated > 0 || snap.HealthyPartitions < snap.PartitionCount:
					isrTone = "warning"
				}
				vizKPI(tr("ISR 健康"), fmt.Sprintf("%d/%d", snap.HealthyPartitions, snap.PartitionCount), "", isrTone)
				vizKPI(tr("水位跨度"), formatCount(snap.WatermarkSpan), "", "")
			})

			// Two-column grid: Broker × Partition matrix on the left and
			// the skew summary (diagnosis + throughput) on the right.
			ui.Row().Style(s.Width(s.Fill), s.Gap(space3), s.Wrap(true), s.Align(s.Stretch)).Children(func() {
				topicBrokerMatrix(snap, jump)
				topicSkewSummary(snap, samples)
			})

			topicPartitionBars(snap, jump)
		})
	})
}

// topicBrokerMatrix renders the Broker × Partition map: one row per broker,
// one small cell per partition coloured by role (leader / in-sync replica /
// lagging replica / missing). Hovering shows details and clicking jumps to
// the partition's message preview.
func topicBrokerMatrix(snap kafka.TopicVizSnapshot, jump func(int32)) {
	ui.Column().Style(vizPanel).Label(tr("Broker 矩阵面板")).Children(func() {
		if len(snap.BrokerIDs) == 0 || len(snap.PartitionBars) == 0 {
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Baseline), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.Text(tr("Broker × Partition 分布")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.NoWrap(true))
				ui.Text(tr("Leader / ISR 副本 / 落后副本 / 缺失")).Style(hintStyle)
			})
			ui.Text(tr("暂无 Broker 副本信息")).Style(hintStyle)
			return
		}
		roles := make(map[[2]int32]string, len(snap.BrokerMatrix))
		for _, c := range snap.BrokerMatrix {
			roles[[2]int32{c.BrokerID, c.PartitionID}] = c.Role
		}
		cols := snap.PartitionBars
		truncated := 0
		if len(cols) > vizMatrixMaxPartitions {
			truncated = len(cols) - vizMatrixMaxPartitions
			cols = cols[:vizMatrixMaxPartitions]
		}
		// Count the roles of every rendered cell for the legend so the
		// matrix explains its sizes at a glance instead of only naming the
		// four colors.
		roleCounts := map[string]int{}
		for _, broker := range snap.BrokerIDs {
			for _, bar := range cols {
				role := roles[[2]int32{broker, bar.PartitionID}]
				if role == "" {
					role = kafka.VizRoleMissing
				}
				roleCounts[role]++
			}
		}
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Baseline), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("Broker × Partition 分布")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.NoWrap(true))
		})
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			for _, item := range []struct {
				role, label string
			}{
				{kafka.VizRoleLeader, "Leader"},
				{kafka.VizRoleISR, tr("ISR 副本")},
				{kafka.VizRoleFollower, tr("落后副本")},
				{kafka.VizRoleMissing, tr("缺失")},
			} {
				legendLabel := fmt.Sprintf("%s %d", item.label, roleCounts[item.role])
				ui.Row().Style(s.Align(s.Center), s.Gap(space0), s.NoShrink(true)).Tooltip(fmt.Sprintf(tr("%s：%d 个单元格"), item.label, roleCounts[item.role])).Children(func() {
					ui.Box().Style(s.Width(8), s.Height(8), s.Radius(2), s.NoShrink(true), s.Background(vizRoleColor(item.role)))
					ui.Text(legendLabel).Style(tiny, muted, s.NoWrap(true))
				})
			}
		})
		for _, broker := range snap.BrokerIDs {
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space0)).Children(func() {
				ui.Text(fmt.Sprintf("B%d", broker)).Style(tiny, muted, s.Width(30), s.NoShrink(true), s.NoWrap(true))
				for _, bar := range cols {
					part := bar.PartitionID
					role := roles[[2]int32{broker, part}]
					roleLabel := tr("缺失")
					switch role {
					case kafka.VizRoleLeader:
						roleLabel = "Leader"
					case kafka.VizRoleISR:
						roleLabel = tr("ISR 副本")
					case kafka.VizRoleFollower:
						roleLabel = tr("落后副本")
					}
					label := fmt.Sprintf(tr("Broker %d · 分区 %d · %s"), broker, part, roleLabel)
					cellStyle := []s.Attr{
						s.Width(iconMd + 2), s.Height(iconMd + 2), s.Radius(radiusSm), s.NoShrink(true),
						s.Background(vizRoleColor(role)),
						s.Cursor(s.CursorPointer),
						s.Hover(s.BorderWidth(1), s.BorderColor(s.Palette.Text)),
						s.FocusVisible(s.BorderWidth(1), s.BorderColor(s.Palette.Accent)),
					}
					if role == kafka.VizRoleLeader {
						cellStyle = append(cellStyle, s.BorderWidth(1), s.BorderColor(s.Palette.AccentPressed), s.FontWeight(s.Bold))
					} else if role == kafka.VizRoleISR {
						cellStyle = append(cellStyle, s.BorderWidth(1), s.BorderColor(s.Palette.Surface), s.BorderColor(s.Palette.Border))
					}
					cell := ui.Box().Style(cellStyle...).Label(label).Tooltip(label).Focusable().OnClick(func() { jump(part) })
					if role == kafka.VizRoleLeader || role == kafka.VizRoleISR {
						cell.Children(func() {
							glyph := "L"
							if role == kafka.VizRoleISR {
								glyph = "I"
							}
							ui.Text(glyph).Style(s.FontSize(fs(fontCaption)), s.FontWeight(s.Bold), s.LineHeight(1), s.TextColor(s.Palette.AccentText), s.Align(s.Center))
						})
					}
				}
			})
		}
		if truncated > 0 {
			ui.Text(fmt.Sprintf(tr("仅显示前 %d 个分区（其余 %d 个见下方条形图）"), vizMatrixMaxPartitions, truncated)).Style(hintStyle)
		}
	})
}

// topicSkewSummary renders the right column of the Topic visualization grid:
// the one-sentence skew diagnosis, the hottest partition / average share /
// skewed partitions facts, and the throughput mini curve.
func topicSkewSummary(snap kafka.TopicVizSnapshot, samples []kafka.SamplePoint) {
	diagText, diagTone := topicVizDiagnosis(snap)
	avgPct := 0.0
	if snap.PartitionCount > 0 {
		avgPct = 100.0 / float64(snap.PartitionCount)
	}
	hotPart := int32(-1)
	hotShare := 0.0
	hotCount := int64(-1)
	var skewed []int32
	for _, bar := range snap.PartitionBars {
		if bar.Count > hotCount {
			hotCount = bar.Count
			hotPart = bar.PartitionID
			hotShare = bar.SharePct
		}
		if bar.Skewed {
			skewed = append(skewed, bar.PartitionID)
		}
	}
	hotText := "—"
	if hotPart >= 0 {
		hotText = fmt.Sprintf("P%d · %.1f%%", hotPart, hotShare)
	}
	skewText := tr("无")
	if len(skewed) > 0 {
		skewText = joinInts(skewed)
	}
	ui.Column().Style(vizPanel).Label(tr("倾斜摘要面板")).Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("倾斜摘要")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.NoWrap(true))
			pill(skewLevelLabel(snap.SkewLevel), skewLevelTone(snap.SkewLevel))
		})
		ui.Text(diagText).Style(s.Width(s.Fill), s.FontSize(fs(fontBody)), s.TextColor(vizTextColor(diagTone)), s.LineHeight(1.4))
		ui.Row().Style(s.Width(s.Fill), s.Gap(space4), s.Wrap(true), s.Align(s.Start)).Children(func() {
			vizFact(tr("最高分区"), hotText)
			vizFact(tr("平均占比"), fmt.Sprintf("%.1f%%", avgPct))
			vizFact(tr("倾斜分区"), skewText)
		})
		hDivider()
		topicThroughputCurve(samples)
	})
}

// topicPartitionBars renders one full-width horizontal bar per partition
// with its share of the topic's messages. Partitions clearly above the
// average line are highlighted; clicking a row jumps to that partition's
// message preview.
func topicPartitionBars(snap kafka.TopicVizSnapshot, jump func(int32)) {
	avgPct := 0.0
	if snap.PartitionCount > 0 {
		avgPct = 100.0 / float64(snap.PartitionCount)
	}
	ui.Column().Style(vizPanelFull).Label(tr("分区消息量面板")).Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Baseline), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("分区消息量")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.NoWrap(true))
			ui.Text(fmt.Sprintf(tr("共 %d 个分区 · 平均占比 %.1f%% · 显著高于平均线的分区会高亮"), snap.PartitionCount, avgPct)).Style(hintStyle, s.Grow(1), s.MinWidth(120), s.LineHeight(1.4))
		})
		ui.Column().Style(s.Width(s.Fill), s.Gap(space0)).Children(func() {
			for _, bar := range snap.PartitionBars {
				part := bar.PartitionID
				label := fmt.Sprintf(tr("查看分区 %d 消息"), part)
				color := s.Palette.Accent
				if bar.Skewed {
					color = s.Palette.Warning
				}
				tip := fmt.Sprintf(tr("分区 %d：%s 条消息，占比 %.1f%%"), part, formatExact(bar.Count), bar.SharePct)
				if bar.Skewed {
					tip += tr("（明显高于平均线）")
				}
				ui.Row().Style(
					s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Padding(space0, space0), s.Radius(radiusSm),
					s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)),
				).Label(label).Tooltip(tip).OnClick(func() { jump(part) }).Children(func() {
					ui.Text(fmt.Sprintf("P%d", part)).Style(tiny, monoStyle, s.Width(44), s.NoShrink(true), s.NoWrap(true))
					ui.Box().Style(
						s.Grow(1), s.MinWidth(120), s.Height(8), s.Radius(radiusSm),
						s.Background(s.Palette.SurfaceHover), s.Overflow(s.Clip),
					).Children(func() {
						if bar.SharePct <= 0 {
							return
						}
						fill := s.Of(
							s.Width(s.Percent(float32(bar.SharePct))), s.Height(8), s.Radius(radiusSm), s.Background(color),
						)
						if bar.Count > 0 {
							fill = s.Of(fill, s.MinWidth(2))
						}
						ui.Box().Style(fill)
					})
					ui.Text(fmt.Sprintf("%.1f%%", bar.SharePct)).Style(tiny, s.Width(48), s.NoShrink(true), s.NoWrap(true))
					ui.Text(formatCount(bar.Count)).Style(tiny, muted, s.Width(56), s.NoShrink(true), s.NoWrap(true))
					if bar.Skewed {
						pill(tr("倾斜"), "warning")
					}
					if !bar.Healthy {
						pill(tr("ISR 异常"), "danger")
					}
				})
			}
		})
	})
}

// topicThroughputCurve renders the throughput mini curve from the bounded
// sample ring. Fewer than two samples render a single-line empty state and
// never a blank chart frame.
func topicThroughputCurve(samples []kafka.SamplePoint) {
	ui.Column().Style(s.Width(s.Fill), s.Gap(space1)).Children(func() {
		if len(samples) < 2 {
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Baseline), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.Text(tr("吞吐（实时消费）")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.NoWrap(true))
				ui.Text(tr("采样中：实时消费或刷新后积累 2 个以上采样点自动绘制吞吐曲线")).Style(hintStyle, s.Grow(1), s.MinWidth(120), s.LineHeight(1.4))
			})
			return
		}
		vals := make([]float64, 0, len(samples))
		for _, p := range samples {
			vals = append(vals, p.MsgPerSec)
		}
		latest := samples[len(samples)-1]
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("吞吐（实时消费）")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.NoWrap(true))
			ui.Text(fmt.Sprintf(tr("最新 %.1f 条/秒"), latest.MsgPerSec)).Style(small, s.NoWrap(true))
			ui.Text(fmt.Sprintf(tr("样本 %d 个"), len(samples))).Style(hintStyle, s.NoWrap(true))
		})
		ui.Box().Style(
			s.Width(s.Fill), s.Height(46), s.Radius(radiusSm),
			s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
		).Draw(func(p *ui.Painter, r ui.Rect) {
			inner := ui.Rect{X: r.X + 6, Y: r.Y + 5, W: r.W - 12, H: r.H - 10}
			drawSparkline(p, inner, vals, s.Palette.Accent)
		})
	})
}
