// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"bufio"
	"context"
	"fmt"
	"maps"
	"os"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

var (
	startModes = []string{
		string(kafka.StartLatest), string(kafka.StartEarliest),
		string(kafka.StartOffset), string(kafka.StartTimestamp),
	}
	encodeModes    = []string{string(kafka.EncodingText), string(kafka.EncodingJSON), string(kafka.EncodingHex), string(kafka.EncodingBase64)}
	keyEncodeModes = []string{string(kafka.EncodingText), string(kafka.EncodingHex), string(kafka.EncodingBase64)}
	decodeModes    = []kafka.DecodeMode{kafka.DecodeText, kafka.DecodeJSON, kafka.DecodeHex, kafka.DecodeBase64, kafka.DecodeXML, kafka.DecodeAuto}
	// fetchLimitPresets are the daily troubleshooting presets for the fetch /
	// scan count; the hard cap is 100000.
	fetchLimitPresets = []string{"100", "500", "1000", "5000", "20000", "100000"}
)

func startModeLabel(v string) string {
	switch kafka.StartMode(v) {
	case kafka.StartEarliest:
		return tr("Earliest（最早）")
	case kafka.StartOffset:
		return tr("指定 Offset")
	case kafka.StartTimestamp:
		return tr("指定 Timestamp")
	default:
		return tr("Latest（最新 N 条）")
	}
}

func encodeModeLabel(v string) string {
	switch kafka.InputEncoding(v) {
	case kafka.EncodingJSON:
		return "JSON"
	case kafka.EncodingHex:
		return "Hex"
	case kafka.EncodingBase64:
		return "Base64"
	default:
		return "Text"
	}
}

const (
	subTabPartitions = state.SubTabPartitions
	subTabConfigs    = state.SubTabConfigs
	subTabMessages   = state.SubTabMessages
	subTabSend       = state.SubTabSend
)

// configDiff is the payload of the "compare before save" dialog. A pointer is
// used because ui.DialogFor requires a comparable payload.
type configDiff struct {
	Topic   string
	Changes []kafka.TopicConfigChange
}

func configSourceTone(c kafka.TopicConfig) string {
	switch {
	case c.IsCustom:
		return "accent"
	case c.ReadOnly:
		return "warning"
	case c.IsDefault:
		return ""
	default:
		return ""
	}
}

func decodeModeLabel(mode kafka.DecodeMode) string {
	switch mode {
	case kafka.DecodeHex:
		return "Hex"
	case kafka.DecodeBase64:
		return "Base64"
	case kafka.DecodeJSON:
		return "JSON"
	case kafka.DecodeXML:
		return "XML"
	case kafka.DecodeAuto:
		return tr("智能")
	default:
		return "Text"
	}
}

func healthTone(h kafka.PartitionHealth) string {
	if h.Healthy {
		return "success"
	}
	return "danger"
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func partitionOptions(d *state.TopicData) func() []string {
	return func() []string {
		out := []string{""}
		for _, p := range d.Partitions.Get() {
			out = append(out, strconv.Itoa(int(p.Partition)))
		}
		return out
	}
}

func partitionLabel(all string) func(string) string {
	return func(v string) string {
		if v == "" {
			return all
		}
		return tr("分区 ") + v
	}
}

// TopicView renders one topic tab: partition watermarks, read-only message
// browsing with a decoding inspector, and the message composer.
func TopicView(st *state.AppState, tab state.WorkspaceTab) {
	d := st.TopicDataFor(tab.ID, tab.Topic)
	c := ui.Current()
	p, _ := st.Profile(tab.ProfileID)
	readOnly := p.ReadOnly
	confirmDelete := ui.NewSignal(false)
	confirmConfig := ui.NewSignal[*configDiff](nil)
	detailHeight := ui.NewSignal[float32](300)

	// Typed confirmations for production connections and the maintenance
	// dialogs (add partitions / delete records).
	deleteTyped := ui.NewSignal("")
	configTyped := ui.NewSignal("")
	addPartOpen := ui.NewSignal(false)
	addPartInput := ui.NewSignal("")
	addPartTyped := ui.NewSignal("")
	addPartErr := ui.NewSignal("")
	deleteRecordsOpen := ui.NewSignal(false)
	deleteRecordsPart := ui.NewSignal("")
	deleteRecordsBefore := ui.NewSignal("")
	deleteRecordsTyped := ui.NewSignal("")
	deleteRecordsErr := ui.NewSignal("")

	ui.Watch(confirmDelete.Get, func(open, _ bool) {
		if open {
			deleteTyped.Set("")
		}
	})
	ui.Watch(confirmConfig.Get, func(diff, _ *configDiff) {
		if diff != nil {
			configTyped.Set("")
		}
	})
	ui.Watch(addPartOpen.Get, func(open, _ bool) {
		if open {
			addPartTyped.Set("")
			addPartErr.Set("")
			addPartInput.Set(strconv.Itoa(len(d.Partitions.Peek()) + 1))
		}
	})
	ui.Watch(deleteRecordsOpen.Get, func(open, _ bool) {
		if open {
			deleteRecordsTyped.Set("")
			deleteRecordsErr.Set("")
			deleteRecordsPart.Set("")
			deleteRecordsBefore.Set("")
		}
	})

	// Load configs the first time the Configs sub-tab is opened.
	ui.Watch(d.SubTab.Get, func(v, prev int) {
		if v != subTabConfigs || d.ConfigLoaded.Peek() || d.ConfigLoading.Peek() {
			return
		}
		st.LoadTopicConfigs(c, tab.ID)
	})

	deleteTip := tr("删除 Topic")
	if readOnly {
		deleteTip = tr("只读模式已开启，禁止删除 Topic")
	}

	ui.Column().Style(fillCol).Children(func() {
		// Header.
		ui.Row().Style(topBar).Children(func() {
			ui.Text(tab.Topic).Style(pageTitle, s.SingleLine(true)).Selectable()
			connectionContext(st, p)
			ui.Text(func() string {
				return fmt.Sprintf(tr("%d 分区 · %s 条消息"), len(d.Partitions.Get()), formatExact(topicTotal(d)))
			}).Style(hintStyle)
			ui.Spacer()
			ui.Button(tr("刷新水位")).Style(secondaryBtn).OnClick(func() { st.RefreshTopicsFor(ui.Current(), tab.ProfileID) })
			ui.Button(tr("删除 Topic")).Style(dangerBtn).Disabled(readOnly).Tooltip(deleteTip).OnClick(func() { confirmDelete.Set(true) })
		})

		// Sub view switch.
		ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(space2, space4), s.Wrap(true)).Children(func() {
			segmented(d.SubTab, tr("分区"), tr("配置"), tr("浏览消息"), tr("发送消息")).Label(tr("Topic 视图"))
			ui.Text(func() string {
				switch d.SubTab.Get() {
				case subTabPartitions:
					return tr("分区表展示 Leader、副本与 ISR 健康度、Start/End Offset 与消息数。")
				case subTabConfigs:
					return tr("配置页支持搜索、行内编辑与恢复默认；保存前会展示变更对比。")
				case subTabSend:
					return tr("发送消息会真实写入 Kafka；请谨慎填写目标分区与条数。")
				default:
					return tr("浏览为只读预览：使用直接分区分配、不加入消费组、不提交任何 Offset。")
				}
			}).Style(hintStyle)
			if readOnly {
				readOnlyBadge()
			}
		})

		ui.Show(func() bool { return d.SubTab.Get() == subTabPartitions }, func() {
			partitionsPane(st, tab, d, addPartOpen, deleteRecordsOpen)
		})
		ui.Show(func() bool { return d.SubTab.Get() == subTabConfigs }, func() {
			configPane(st, tab, d, confirmConfig, readOnly)
		})
		ui.Show(func() bool { return d.SubTab.Get() == subTabMessages }, func() {
			browsePane(st, tab, d, detailHeight)
		})
		ui.Show(func() bool { return d.SubTab.Get() == subTabSend }, func() {
			sendPane(st, tab, d)
		})
	})

	// Delete confirmation: non-production connections require typing the
	// confirmation word; production connections require the exact Topic name.
	// The target profile is bound to the tab, never re-resolved from whichever
	// connection happens to be active when the dialog closes.
	needDeleteTyped := p.RequiresTypedConfirm(kafka.WriteDeleteTopic)
	deleteAllowed := func() bool {
		if needDeleteTyped {
			return typedConfirmOK(deleteTyped, tab.Topic)
		}
		return deleteConfirmOK(deleteTyped)
	}
	appDialog(confirmDelete, st, func(panel ui.Element) {
		panel.Label(tr("删除 Topic"))
		panel.Style(s.Width(440), s.Padding(space4), s.Gap(space3))
		ui.Text(tr("删除 Topic")).Style(pageTitle)
		ui.Text(fmt.Sprintf(tr("确定要删除 Topic “%s” 吗？"), tab.Topic)).
			Style(s.FontSize(fs(fontSection)), s.TextColor(s.Palette.Danger)).
			Tooltip(tr("该操作不可恢复，Topic 中的所有消息与消费进度都会被清除。"))
		if needDeleteTyped {
			prodConfirmField(deleteTyped, "Topic", tab.Topic)
		} else {
			deleteConfirmField(deleteTyped, "Topic", tab.Topic)
		}
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { confirmDelete.Set(false) })
			ui.Button(tr("确认删除")).Style(primaryDanger).Disabled(func() bool {
				return !deleteAllowed()
			}).OnClick(func() {
				if !deleteAllowed() {
					return
				}
				confirmDelete.Set(false)
				st.DeleteTopicFor(c, tab.ProfileID, tab.Topic)
			})
		})
	})

	// Config changes confirmation.
	needConfigTyped := p.RequiresTypedConfirm(kafka.WriteAlterTopicConfig)
	appDialogFor(confirmConfig, st, func(diff *configDiff, panel ui.Element) {
		panel.Label(tr("确认修改 Topic 配置"))
		panel.Style(s.Width(560), s.Padding(space4), s.Gap(space3))
		ui.Text(tr("确认保存配置变更")).Style(pageTitle)
		ui.Text(tr("以下变更会立即写入 Broker；请确认目标值与来源后再继续。")).Style(hintStyle)
		kvRow("Topic", diff.Topic)
		ui.Box().Style(s.Width(s.Fill), s.Padding(space2, space3), s.Radius(radiusMd), s.Background(s.Palette.Background)).Children(func() {
			ui.For(func() []kafka.TopicConfigChange { return diff.Changes }, func(ch kafka.TopicConfigChange) string {
				return ch.Name
			}, func(ch kafka.TopicConfigChange) {
				ui.Column().Style(s.Gap(space0), s.Padding(4, 0)).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
						ui.Text(ch.Name).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.Width(220), s.NoShrink(true))
						pill(ch.OldSource, "")
						if ch.Remove {
							pill(tr("移除自定义覆盖"), "warning")
						} else {
							pill(tr("设置新值"), "accent")
						}
					})
					old := ch.OldValue
					if old == "" {
						old = tr("（空）")
					}
					if ch.Remove {
						fallback := ch.NewValue
						if fallback == "" {
							fallback = tr("（Broker 默认值）")
						}
						ui.Text(fmt.Sprintf(tr("%s  →  恢复默认：%s"), old, fallback)).Style(small)
					} else {
						ui.Text(fmt.Sprintf("%s  →  %s", old, ch.NewValue)).Style(small)
					}
				})
			})
		})
		if needConfigTyped {
			prodConfirmField(configTyped, "Topic", diff.Topic)
		}
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { confirmConfig.Set(nil) })
			ui.PrimaryButton(tr("确认保存")).Label(tr("确认保存配置变更")).Style(smallBtn).Disabled(func() bool {
				return needConfigTyped && !typedConfirmOK(configTyped, diff.Topic)
			}).OnClick(func() {
				if needConfigTyped && !typedConfirmOK(configTyped, diff.Topic) {
					return
				}
				changes := diff.Changes
				confirmConfig.Set(nil)
				st.SaveTopicConfigs(c, tab.ID, changes)
			})
		})
	})

	// Add partitions dialog.
	needAddPartTyped := p.RequiresTypedConfirm(kafka.WriteAddPartitions)
	appDialog(addPartOpen, st, func(panel ui.Element) {
		panel.Label(tr("增加分区"))
		panel.Style(s.Width(460), s.Padding(space4), s.Gap(space3))
		ui.Text(tr("增加分区")).Style(pageTitle)
		ui.Text(func() string {
			return fmt.Sprintf(tr("当前分区数：%d；新分区数必须大于当前值，Kafka 不支持减少分区。"), len(d.Partitions.Get()))
		}).Style(hintStyle)
		ui.Column().Style(s.Gap(space1)).Children(func() {
			ui.Text(tr("新的分区总数")).Style(fieldLabelStyle)
			ui.TextInput(addPartInput).Placeholder(tr("例如 6")).Label(tr("新的分区总数")).Style(s.Width(s.Fill))
		})
		if needAddPartTyped {
			prodConfirmField(addPartTyped, "Topic", tab.Topic)
		}
		errorBanner(func() string { return addPartErr.Get() })
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { addPartOpen.Set(false) })
			ui.Button(tr("确认增加")).Style(secondaryBtn).Disabled(func() bool {
				return needAddPartTyped && !typedConfirmOK(addPartTyped, tab.Topic)
			}).OnClick(func() {
				if needAddPartTyped && !typedConfirmOK(addPartTyped, tab.Topic) {
					return
				}
				total, err := strconv.Atoi(strings.TrimSpace(addPartInput.Peek()))
				if err != nil || total <= 0 {
					addPartErr.Set(tr("分区总数必须为正整数"))
					return
				}
				if total <= len(d.Partitions.Peek()) {
					addPartErr.Set(fmt.Sprintf(tr("新的分区总数必须大于当前分区数 %d"), len(d.Partitions.Peek())))
					return
				}
				addPartOpen.Set(false)
				st.AddPartitions(c, tab.ID, total)
			})
		})
	})

	// Delete records dialog.
	needDelRecTyped := p.RequiresTypedConfirm(kafka.WriteDeleteRecords)
	appDialog(deleteRecordsOpen, st, func(panel ui.Element) {
		panel.Label(tr("删除记录"))
		panel.Style(s.Width(500), s.Padding(space4), s.Gap(space3))
		ui.Text(tr("删除记录")).Style(pageTitle)
		ui.Text(tr("推进 Log Start Offset · 不可恢复")).Style(hintStyle).
			Tooltip(tr("删除 Offset 小于指定位点的记录，删除后的消息无法再被消费。"))
		ui.Row().Style(s.Gap(space3), s.Align(s.End), s.Wrap(true)).Children(func() {
			ui.Column().Style(s.Gap(space1)).Children(func() {
				ui.Text(tr("目标分区")).Style(fieldLabelStyle)
				ui.SelectNamed(deleteRecordsPart, partitionOptions(d), partitionLabel(tr("全部分区"))).Label(tr("删除记录分区")).Style(s.Width(150))
			})
			ui.Column().Style(s.Grow(1), s.MinWidth(200), s.Gap(space1)).Children(func() {
				ui.Text(tr("删除 Offset 小于")).Style(fieldLabelStyle)
				ui.TextInput(deleteRecordsBefore).Placeholder(tr("非负整数，例如 1000")).Label(tr("删除位点")).Style(s.Width(s.Fill))
			})
		})
		ui.Text(tr("超过 Log End 时按 Log End 处理")).Style(hintStyle).
			Tooltip(tr("位点超过分区 Log End 时按 Log End 处理（即清空该分区全部记录）。"))
		if needDelRecTyped {
			prodConfirmField(deleteRecordsTyped, "Topic", tab.Topic)
		}
		errorBanner(func() string { return deleteRecordsErr.Get() })
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { deleteRecordsOpen.Set(false) })
			ui.Button(tr("确认删除")).Style(primaryDanger).Disabled(func() bool {
				return needDelRecTyped && !typedConfirmOK(deleteRecordsTyped, tab.Topic)
			}).OnClick(func() {
				if needDelRecTyped && !typedConfirmOK(deleteRecordsTyped, tab.Topic) {
					return
				}
				raw := strings.TrimSpace(deleteRecordsBefore.Peek())
				before, err := strconv.ParseInt(raw, 10, 64)
				if err != nil || before < 0 {
					deleteRecordsErr.Set(tr("删除位点需要填写非负整数"))
					return
				}
				part := int32(-1)
				if ps := strings.TrimSpace(deleteRecordsPart.Peek()); ps != "" {
					p, perr := state.ParsePartition(ps)
					if perr != nil {
						deleteRecordsErr.Set(tr("分区选择无效"))
						return
					}
					part = p
				}
				deleteRecordsOpen.Set(false)
				st.DeleteRecords(c, tab.ID, part, before)
			})
		})
	})
}

func topicTotal(d *state.TopicData) int64 {
	var total int64
	for _, p := range d.Partitions.Get() {
		if p.Count > 0 {
			total += p.Count
		}
	}
	return total
}

// formatExact renders an integer with thousands separators so message counts
// are shown precisely instead of abbreviated.
func formatExact(n int64) string {
	if n < 0 {
		return "-"
	}
	digits := strconv.FormatInt(n, 10)
	if len(digits) <= 3 {
		return digits
	}
	var b strings.Builder
	first := len(digits) % 3
	if first == 0 {
		first = 3
	}
	b.WriteString(digits[:first])
	for i := first; i < len(digits); i += 3 {
		b.WriteByte(',')
		b.WriteString(digits[i : i+3])
	}
	return b.String()
}

// partitionsPane shows per-partition replicas, ISR health and watermarks,
// plus the guarded maintenance actions (add partitions / delete records).
func partitionsPane(st *state.AppState, tab state.WorkspaceTab, d *state.TopicData, addPartOpen, deleteRecordsOpen *ui.Signal[bool]) {
	p, _ := st.Profile(tab.ProfileID)
	readOnly := p.ReadOnly
	addTip := tr("增加 Topic 分区数（只支持增加）")
	if readOnly {
		addTip = tr("只读模式已开启，禁止增加分区")
	}
	delRecTip := tr("删除指定位点之前的记录（推进 Log Start Offset）")
	if readOnly {
		delRecTip = tr("只读模式已开启，禁止删除记录")
	}
	reassignTip := tr("打开该 Topic 的分区副本重分配工作区")
	if readOnly {
		reassignTip = tr("只读模式已开启，禁止重分配副本")
	}
	// Flat page layout: the visualization, skew report and full partition
	// table stack at their natural heights and the page scrolls, so the
	// partition table is never squeezed or clipped when the skew report
	// appears.
	ui.ScrollView().Style(s.Width(s.Fill), s.Grow(1), s.MinHeight(0),
		s.Padding(0, space4, space3, space4), s.Gap(space3)).Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("分区（Partitions）")).Style(cardTitle)
			ui.Text(func() string {
				if len(d.Partitions.Get()) == 0 {
					return tr("暂无分区")
				}
				unhealthy := 0
				for _, p := range d.Partitions.Get() {
					if !kafka.EvaluatePartitionHealth(p).Healthy {
						unhealthy++
					}
				}
				if unhealthy > 0 {
					return fmt.Sprintf(tr("共 %d 个分区 · %d 个异常"), len(d.Partitions.Get()), unhealthy)
				}
				return fmt.Sprintf(tr("共 %d 个分区"), len(d.Partitions.Get()))
			}).Style(hintStyle)
			ui.Spacer()
			ui.Button(tr("增加分区")).Style(chipBtn).Disabled(readOnly).Tooltip(addTip).OnClick(func() {
				addPartOpen.Set(true)
			})
			ui.Button(tr("删除记录…")).Style(s.Of(chipBtn, chipDangerBtn)).Disabled(readOnly).Tooltip(delRecTip).OnClick(func() {
				deleteRecordsOpen.Set(true)
			})
			ui.Button(tr("重分配副本…")).Label(tr("重分配副本")).Style(chipBtn).Disabled(readOnly).Tooltip(reassignTip).OnClick(func() {
				if readOnly {
					return
				}
				st.OpenReassignTabFor(ui.Current(), tab.ProfileID, tab.Topic)
			})
			ui.Button(tr("倾斜诊断")).Style(chipBtn).Tooltip(tr("统计各分区消息条数与磁盘大小分布，发现数据倾斜并提示可能的 Key 分布问题")).Disabled(func() bool { return d.SkewLoading.Get() }).OnClick(func() {
				st.DiagnoseTopicSkew(ui.Current(), tab.ID)
			})
			ui.Show(d.SkewLoading, func() { ui.Spinner().Style(s.Width(iconMd), s.Height(iconMd)) })
		})
		topicVizCard(st, tab, d)
		errorBanner(func() string { return d.SkewErr.Get() })
		skewReportCard(d)
		ui.Dynamic(func() {
			parts := d.Partitions.Get()
			if len(parts) == 0 {
				return
			}
			// Height tracks the partition count and caps at the detail row cap;
			// long partition lists scroll inside the table instead of pushing
			// the rest of the page far down.
			height := fitTableHeight(len(parts), 30, 1, fitCap(detailTableMaxRows, detailTableMaxRowsNarrow))
			ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(height)).Children(func() {
				cols := []ui.TableColumn{
					{Title: "Partition", Width: 88, MinWidth: 84, Align: s.End},
					{Title: "Leader", Width: 74, MinWidth: 66, Align: s.End},
					{Title: "Replicas", Width: 96, MinWidth: 88},
					{Title: "ISR", Width: 96, MinWidth: 88},
					{Title: tr("ISR 健康状态"), Width: 124, MinWidth: 112},
					{Title: "Start Offset", Width: 114, MinWidth: 104, Align: s.End},
					{Title: "End Offset", Width: 114, MinWidth: 104, Align: s.End},
					{Title: tr("消息数"), Width: 0, Align: s.End},
				}
				tbl := ui.Table(d.Partitions, func(p kafka.PartitionWatermark) int32 { return p.Partition }, cols, func(p kafka.PartitionWatermark, col int) {
					switch col {
					case 0:
						ui.Textf("%d", p.Partition).Style(small, s.NoWrap(true))
					case 1:
						ui.Textf("%d", p.Leader).Style(small, s.NoWrap(true))
					case 2:
						ui.Text(joinInts(p.Replicas)).Style(small, s.NoWrap(true))
					case 3:
						ui.Text(joinInts(p.ISR)).Style(small, s.NoWrap(true))
					case 4:
						h := kafka.EvaluatePartitionHealth(p)
						pill(tr(h.Status), healthTone(h))
						ui.Text(h.Detail).Style(tiny, muted)
					case 5:
						ui.Text(formatCount(p.Start)).Style(small, s.NoWrap(true))
					case 6:
						ui.Text(formatCount(p.End)).Style(small, s.NoWrap(true))
					case 7:
						ui.Text(formatCount(p.Count)).Style(small, s.NoWrap(true))
					}
				}).RowHeight(30).Label(tr("分区水位")).Style(s.Grow(1), s.MinHeight(0))
				tbl.Rows.Selectable()
			})
		})
	})
}

// skewReportCard renders the result of the one-click partition skew
// diagnosis: severity, a plain-language hint (hot key vs large messages) and a
// compact per-partition table with warning-colored skewed rows.
func skewReportCard(d *state.TopicData) {
	ui.Dynamic(func() {
		rep := d.SkewReport.Get()
		if rep == nil {
			return
		}
		tone := "success"
		label := tr("分布均衡")
		switch rep.Severity {
		case kafka.SkewWarning:
			tone = "warning"
			label = tr("存在分区倾斜")
		case kafka.SkewCritical:
			tone = "danger"
			label = tr("严重分区倾斜")
		}
		ui.Column().Style(cardCol, s.Gap(space2)).Children(func() {
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.Text(tr("分区倾斜诊断")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold))
				pill(label, tone)
				ui.Text(fmt.Sprintf(tr("总消息 %s · 总大小 %s · 阈值 %.1f×"),
					formatExact(rep.TotalCount), formatBytes(rep.TotalBytes), rep.Threshold)).Style(hintStyle)
				if len(rep.Skewed) > 0 {
					pill(fmt.Sprintf(tr("倾斜分区：%s"), joinInts(rep.Skewed)), tone)
				}
				ui.Spacer()
				ui.Text(fmt.Sprintf(tr("诊断时间 %s · 依据 %s"), formatTime(rep.CheckedAt.UnixMilli()), rep.DiagnosisBasis)).Style(hintStyle)
			})
			hint := ""
			switch rep.Hint {
			case kafka.SkewHintKey:
				hint = tr("消息条数分布不均：很可能是 Key 分布问题（热点 Key 集中在少数分区）。建议检查生产端消息 Key 的基数与分区策略，必要时使用自定义 Partitioner。")
			case kafka.SkewHintSize:
				hint = tr("消息字节量分布不均但条数接近：可能存在大消息集中在少数分区，建议检查消息大小差异与 Key 分布。")
			case kafka.SkewHintMixed:
				hint = tr("消息条数与字节量都明显倾斜：可能是 Key 分布问题叠加超大消息，建议同时检查 Key 分布与单条消息大小。")
			}
			if hint != "" {
				short := tr("分布不均")
				switch rep.Hint {
				case kafka.SkewHintKey:
					short = tr("Key 分布问题")
				case kafka.SkewHintSize:
					short = tr("大消息集中")
				case kafka.SkewHintMixed:
					short = tr("Key 与大消息叠加")
				}
				ui.Text(short).Style(s.Width(s.Fill), s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Warning)).Tooltip(hint)
			}
			if rep.BytesError != "" {
				ui.Text(tr("未能获取分区磁盘大小，以下仅按消息条数诊断：") + rep.BytesError).Style(hintStyle)
			}
			rows := rep.Partitions
			height := fitTableHeight(len(rows), 26, 1, fitCap(10, 6))
			ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(height)).Children(func() {
				cols := []ui.TableColumn{
					{Title: "Partition", Width: 92, MinWidth: 92, Align: s.End},
					{Title: tr("消息条数"), Width: 0, MinWidth: 96, Align: s.End},
					{Title: tr("条数占比"), Width: 86, MinWidth: 86, Align: s.End},
					{Title: tr("磁盘大小"), Width: 96, MinWidth: 96, Align: s.End},
					{Title: tr("大小占比"), Width: 86, MinWidth: 86, Align: s.End},
					{Title: tr("状态"), Width: 150, MinWidth: 120},
				}
				rowColor := func(it kafka.PartitionSkewItem) s.Color {
					if !it.Skewed {
						return s.Palette.Text
					}
					if rep.Severity == kafka.SkewCritical {
						return s.Palette.Danger
					}
					return s.Palette.Warning
				}
				tbl := ui.Table(func() []kafka.PartitionSkewItem { return rows }, func(it kafka.PartitionSkewItem) string {
					return fmt.Sprintf("%d", it.Partition)
				}, cols, func(it kafka.PartitionSkewItem, col int) {
					colStyle := s.Of(small, s.NoWrap(true), s.TextColor(rowColor(it)))
					switch col {
					case 0:
						ui.Textf("%d", it.Partition).Style(colStyle)
					case 1:
						ui.Textf("%d", it.Count).Style(colStyle)
					case 2:
						ui.Text(kafka.SharePercent(it.CountShare)).Style(colStyle)
					case 3:
						if it.HasBytes {
							ui.Text(formatBytes(it.Bytes)).Style(colStyle)
						} else {
							ui.Text("-").Style(small, muted)
						}
					case 4:
						if it.HasBytes {
							ui.Text(kafka.SharePercent(it.BytesShare)).Style(colStyle)
						} else {
							ui.Text("-").Style(small, muted)
						}
					case 5:
						switch {
						case it.SkewCount && it.SkewBytes:
							pill(tr("条数与大小倾斜"), tone)
						case it.SkewCount:
							pill(tr("条数倾斜"), tone)
						case it.SkewBytes:
							pill(tr("大小倾斜"), tone)
						default:
							ui.Text(tr("正常")).Style(small, muted)
						}
					}
				}).RowHeight(26).Label(tr("分区倾斜明细")).Style(s.Grow(1), s.MinHeight(0))
				tbl.Rows.Selectable()
			})
		})
	})
}

// configPane renders topic configuration entries with search, inline editing
// and "restore default". Saving goes through a diff confirmation dialog.
func configPane(st *state.AppState, tab state.WorkspaceTab, d *state.TopicData, confirm *ui.Signal[*configDiff], readOnly bool) {
	filtered := ui.NewMemoFunc(func() []kafka.TopicConfig {
		all := d.Configs.Get()
		q := strings.ToLower(strings.TrimSpace(d.ConfigFilter.Get()))
		if q == "" {
			return all
		}
		out := make([]kafka.TopicConfig, 0, len(all))
		for _, cfg := range all {
			if strings.Contains(strings.ToLower(cfg.Name), q) ||
				strings.Contains(strings.ToLower(cfg.Value), q) ||
				strings.Contains(strings.ToLower(cfg.SourceLabel), q) {
				out = append(out, cfg)
			}
		}
		return out
	}, nil)

	ui.Column().Style(s.Width(s.Fill), s.Grow(1), s.MinHeight(0), s.Gap(space2), s.Padding(0, space4, space4, space4)).Children(func() {
		ui.Column().Style(cardCol).Children(func() {
			ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.Text(tr("配置（Configs）")).Style(cardTitle)
				ui.Text(func() string {
					return fmt.Sprintf(tr("共 %d 项配置"), len(d.Configs.Get()))
				}).Style(hintStyle)
				ui.Spacer()
				ui.Show(d.ConfigLoading, func() {
					ui.Row().Style(s.Gap(space2), s.Align(s.Center)).Children(func() {
						ui.Spinner().Style(s.Width(14), s.Height(14))
						ui.Text(tr("加载中…")).Style(hintStyle)
					})
				})
				ui.Button(tr("刷新配置")).Style(secondaryBtn).Disabled(d.ConfigLoading).OnClick(func() {
					d.ConfigResult.Set("")
					st.LoadTopicConfigs(ui.Current(), tab.ID)
				})
				ui.Button(tr("保存变更")).Label(tr("保存配置变更")).Style(secondaryBtn).Disabled(func() bool {
					return d.ConfigSaving.Get() || readOnly
				}).
					OnClick(func() {
						changes := state.BuildConfigChanges(d)
						if len(changes) == 0 {
							ui.Current().Toast(tr("没有需要保存的配置变更"))
							return
						}
						confirm.Set(&configDiff{Topic: tab.Topic, Changes: changes})
					})
			})
			ui.Show(func() bool { return readOnly }, func() {
				ui.Text(tr("只读模式已开启：配置编辑与保存已禁用")).Style(hintStyle)
			})
			ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.TextInput(d.ConfigFilter).Placeholder(tr("搜索配置项名称、值或来源…")).Label(tr("搜索配置")).Style(s.Width(320))
				ui.Text(tr("来源：Topic 表示 Topic 级覆盖；Default 表示 Broker 默认值；ReadOnly 项不可修改。")).Style(hintStyle)
			})
			errorBanner(func() string { return d.ConfigErr.Get() })
			ui.Show(func() bool { return d.ConfigResult.Get() != "" }, func() {
				ui.Text(func() string { return d.ConfigResult.Get() }).Style(small, s.TextColor(s.Palette.Success))
			})
		})

		ui.Box().Style(tableBox, s.Grow(1), s.MinHeight(0)).Children(func() {
			ui.Show(func() bool {
				return d.ConfigLoaded.Get() && len(filtered.Get()) == 0 && !d.ConfigLoading.Get()
			}, func() {
				ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center), s.Padding(space4)).Children(func() {
					ui.Text(tr("没有匹配的配置项")).Style(hintStyle)
				})
			})
			ui.ScrollView().Style(s.Width(s.Fill), s.Grow(1), s.MinHeight(0), s.Gap(space0), s.Padding(space2)).Children(func() {
				ui.For(filtered, func(cfg kafka.TopicConfig) string { return cfg.Name }, func(cfg kafka.TopicConfig) {
					input, ok := d.ConfigInputs[cfg.Name]
					if !ok {
						return
					}
					ui.Column().Style(s.Gap(space0), s.Padding(space2, 10), s.Radius(radiusMd), s.Hover(s.Background(s.Palette.SurfaceHover))).Children(func() {
						ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
							ui.Text(cfg.Name).Style(s.Width(240), s.NoShrink(true), s.FontSize(fs(fontBody)), s.FontWeight(s.Medium))
							pill(cfg.SourceLabel, configSourceTone(cfg))
							if cfg.ReadOnly {
								pill("ReadOnly", "warning")
							}
							if cfg.Sensitive {
								pill(tr("敏感"), "danger")
							}
							ui.Spacer()
							if cfg.IsCustom {
								ui.Button(tr("恢复默认")).Label(tr("恢复默认 ") + cfg.Name).Style(secondaryBtn).Disabled(readOnly).OnClick(func() {
									d.ConfigRemoved.Update(func(m map[string]bool) map[string]bool {
										cp := maps.Clone(m)
										if cp == nil {
											cp = map[string]bool{}
										}
										cp[cfg.Name] = true
										return cp
									})
									if fb := state.TopicConfigFallback(cfg); fb != "" {
										input.Set(fb)
									}
									d.ConfigEdit.Set("")
								})
							}
							ui.Button(tr("编辑")).Label(tr("编辑配置 ") + cfg.Name).Style(secondaryBtn).Disabled(readOnly).OnClick(func() {
								if d.ConfigEdit.Peek() == cfg.Name {
									d.ConfigEdit.Set("")
									return
								}
								d.ConfigEdit.Set(cfg.Name)
							})
						})
						ui.Show(func() bool { return d.ConfigEdit.Get() == cfg.Name }, func() {
							ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
								ui.TextInput(input).Placeholder(tr("输入新值")).Label(tr("配置值 ") + cfg.Name).Style(s.Width(420))
								ui.Text(func() string {
									if fb := state.TopicConfigFallback(cfg); fb != "" {
										return tr("恢复默认后：") + fb
									}
									return tr("恢复默认后使用 Broker 默认值")
								}).Style(hintStyle)
								ui.Button(tr("撤销")).Label(tr("撤销修改 ") + cfg.Name).Style(secondaryBtn).OnClick(func() {
									input.Set(state.TopicConfigValue(cfg))
									d.ConfigRemoved.Update(func(m map[string]bool) map[string]bool {
										cp := maps.Clone(m)
										if cp == nil {
											cp = map[string]bool{}
										}
										delete(cp, cfg.Name)
										return cp
									})
									d.ConfigEdit.Set("")
								})
							})
						}, func() {
							ui.Text(func() string {
								val := input.Get()
								if d.ConfigRemoved.Get()[cfg.Name] {
									if fb := state.TopicConfigFallback(cfg); fb != "" {
										return tr("恢复默认：") + fb
									}
									return tr("恢复默认（Broker 默认值）")
								}
								if val == "" {
									return tr("（空）")
								}
								return val
							}).Style(s.FontSize(fs(fontBody)), s.Width(s.Fill), s.BreakAll(true))
						})
						if cfg.Documentation != "" {
							ui.Text(cfg.Documentation).Style(tiny, muted, s.BreakAll(true))
						}
					})
				})
			})
		})
	})
}

var filterModes = []string{state.FilterKeyword, state.FilterRegex}

func filterModeLabel(v string) string {
	if v == state.FilterRegex {
		return tr("正则")
	}
	return tr("关键字")
}

// Windows larger than this are filtered off the UI thread with cancellation;
// smaller windows stay synchronous so quick filters update in the same frame.
const asyncMessageFilterThreshold = 4096

type messageFilterKey struct {
	mode     string
	expr     string
	revision int
	count    int
}

type messageFilterRequest struct {
	key  messageFilterKey
	msgs []kafka.MessageRecord
}

type messageFilterOutcome struct {
	key  messageFilterKey
	msgs []kafka.MessageRecord
}

func browsePane(st *state.AppState, tab state.WorkspaceTab, d *state.TopicData, detailHeight *ui.Signal[float32]) {
	c := ui.Current()
	filterErr := ui.NewMemoFunc(func() string {
		_, err := state.CompileFilter(d.MessageFilter.Get(), d.FilterMode.Get())
		if err != nil {
			return err.Error()
		}
		return ""
	}, nil)
	filterBusy := ui.NewSignal(false)
	filterResult := ui.NewSignal[*messageFilterOutcome](nil)
	var filterSeq int
	var filterCancel context.CancelFunc
	filterAlive := true
	ui.OnCleanup(func() {
		filterAlive = false
		if filterCancel != nil {
			filterCancel()
			filterCancel = nil
		}
	})
	ui.WatchFunc(func() messageFilterRequest {
		msgs := d.Messages.Get()
		expr := strings.TrimSpace(d.MessageFilter.Get())
		mode := d.FilterMode.Get()
		if len(msgs) <= asyncMessageFilterThreshold || d.TailRunning.Get() {
			return messageFilterRequest{}
		}
		if _, err := state.CompileFilter(expr, mode); err != nil {
			return messageFilterRequest{}
		}
		return messageFilterRequest{
			key:  messageFilterKey{mode: mode, expr: expr, revision: d.MessagesRevision(), count: len(msgs)},
			msgs: msgs,
		}
	}, func(req, _ messageFilterRequest) {
		if filterCancel != nil {
			filterCancel()
			filterCancel = nil
		}
		if req.key == (messageFilterKey{}) {
			filterBusy.Set(false)
			filterResult.Set(nil)
			return
		}
		filterSeq++
		seq := filterSeq
		ctx, cancel := context.WithCancel(context.Background())
		filterCancel = cancel
		filterBusy.Set(true)
		go func() {
			out, err := state.FilterMessagesModeContext(ctx, req.msgs, req.key.expr, req.key.mode)
			if ctx.Err() != nil {
				return
			}
			c.Post(func() {
				if !filterAlive || seq != filterSeq {
					return
				}
				filterCancel = nil
				if err != nil {
					filterResult.Set(nil)
					filterBusy.Set(false)
					return
				}
				filterResult.Set(&messageFilterOutcome{key: req.key, msgs: out})
				filterBusy.Set(false)
			})
		}()
	}, func(a, b messageFilterRequest) bool { return a.key == b.key })
	filteredMessages := ui.NewMemoFunc(func() []kafka.MessageRecord {
		msgs := d.Messages.Get()
		expr := d.MessageFilter.Get()
		mode := d.FilterMode.Get()
		trimmedExpr := strings.TrimSpace(expr)
		if len(msgs) > asyncMessageFilterThreshold && !d.TailRunning.Get() {
			if _, err := state.CompileFilter(expr, mode); err == nil {
				busy := filterBusy.Get()
				if res := filterResult.Get(); res != nil {
					if res.key.mode == mode && res.key.expr == trimmedExpr &&
						res.key.revision == d.MessagesRevision() && res.key.count == len(msgs) {
						return res.msgs
					}
					// Keep the previous result visible while the new one is
					// computed; the status line reports the pending filter.
					if busy {
						return res.msgs
					}
				}
				if busy {
					return nil
				}
				// If the async result was cleared, fall through to the
				// synchronous path so the view is never stuck empty.
			}
		}
		out, _, err := state.FilterMessagesMode(msgs, expr, mode)
		if err != nil {
			return msgs
		}
		return out
	}, nil)
	statusText := ui.NewMemoFunc(func() string {
		if e := filterErr.Get(); e != "" {
			return e
		}
		if filterBusy.Get() {
			return tr("正在过滤…")
		}
		if !d.Fetched.Get() {
			return tr("尚未拉取。Latest 显示最新 N 条消息。")
		}
		total := len(d.Messages.Get())
		shown := len(filteredMessages.Get())
		filtered := strings.TrimSpace(d.MessageFilter.Get()) != ""
		if d.TailRunning.Get() {
			received := d.TailReceived.Get()
			if filtered {
				return fmt.Sprintf(tr("实时消费中，匹配 %d / %d 条 · 已接收 %d 条（不提交 Offset）"), shown, total, received)
			}
			return fmt.Sprintf(tr("实时消费中，已接收 %d 条 · 保留最近 %d 条（不提交 Offset）"), received, total)
		}
		if filtered {
			return fmt.Sprintf(tr("匹配 %d / %d 条（导出仅包含匹配结果，不提交 Offset）"), shown, total)
		}
		if received := d.TailReceived.Get(); received > 0 {
			return fmt.Sprintf(tr("实时消费已停止，共接收 %d 条 · 保留最近 %d 条（不提交 Offset）"), received, total)
		}
		if total == 0 {
			return tr("没有可显示的消息：该范围可能已到最新位点，或分区为空。")
		}
		return fmt.Sprintf(tr("已拉取 %d 条消息（只读预览，不提交 Offset）"), total)
	}, nil)
	progressText := ui.NewMemoFunc(func() string {
		pr := d.ScanProgress.Get()
		if pr.Scanned == 0 && !pr.Done && pr.ElapsedMs >= 3000 {
			return fmt.Sprintf(tr("仍在等待 Broker 响应…（已等待 %d 秒）"), pr.ElapsedMs/1000)
		}
		return fmt.Sprintf(tr("扫描中：已扫描 %d 条 · 匹配 %d 条 · 保留 %d 条 · 读取 %s"), pr.Scanned, pr.Matched, pr.Kept, formatBytes(pr.ScannedBytes))
	}, nil)

	// ---- Toolbar: fetch controls and filter/export actions, two aligned groups ----
	ui.Column().Style(s.Width(s.Fill), s.Padding(0, space4, space2, space4)).Children(func() {
		ui.Column().Style(cardCol, s.Gap(space2)).Children(func() {
			// Group 1: fetch controls. Both group labels share a fixed width so
			// the controls of the two rows start on the same vertical line.
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Wrap(true), s.MinHeight(30)).Children(func() {
				ui.Text(tr("拉取控制")).Style(toolbarGroupLabel)
				vDivider()
				ui.Text(tr("分区")).Style(fieldLabelStyle)
				ui.SelectNamed(d.FetchPartition, partitionOptions(d), partitionLabel(tr("全部分区"))).Label(tr("分区")).Style(s.Width(110), s.Height(36))
				ui.Text(tr("起始")).Style(fieldLabelStyle)
				ui.SelectNamed(d.FetchStart, startModes, startModeLabel).Label(tr("起始位置")).Style(s.Width(190), s.Height(36))
				ui.Show(func() bool { return d.FetchStart.Get() == string(kafka.StartOffset) }, func() {
					ui.TextInput(d.FetchOffset).Placeholder(tr("Offset，如 1000")).Label(tr("指定 Offset")).Style(s.Width(130))
				})
				ui.Show(func() bool { return d.FetchStart.Get() == string(kafka.StartTimestamp) }, func() {
					ui.TextInput(d.FetchTimestamp).Placeholder(tr("毫秒时间戳 或 2026-01-02 15:04:05")).Label(tr("指定 Timestamp")).Style(s.Width(250))
				})
				ui.Text(tr("条数")).Style(fieldLabelStyle)
				ui.SelectNamed(d.FetchLimit, fetchLimitPresets, func(v string) string { return v }).Label(tr("拉取条数")).
					Tooltip(tr("单次最多拉取 100000 条（48 MiB 载荷预算）；关键字 / 正则在拉取时同步匹配并统计命中；实时消费时同时作为保留的最新消息条数")).
					Style(s.Width(160), s.Height(36))
				ui.PrimaryButton(tr("拉取消息")).Style(smallBtn).Disabled(func() bool { return d.Loading.Get() || d.TailRunning.Get() || d.ScanRunning.Get() }).OnClick(func() {
					st.FetchMessages(ui.Current(), tab.ID)
				})
				// Live tail follows new records from the current end offset.
				ui.Show(func() bool { return !d.TailRunning.Get() }, func() {
					ui.Button(tr("实时消费")).Style(secondaryBtn).Disabled(d.Loading).Tooltip(tr("从当前位点开始持续消费新消息，仅保留最近“条数”条，不提交 Offset")).OnClick(func() {
						st.StartTail(ui.Current(), tab.ID)
					})
				})
				ui.Show(d.TailRunning, func() {
					ui.Row().Style(s.Gap(space2), s.Align(s.Center)).Children(func() {
						ui.Spinner().Style(s.Width(14), s.Height(14))
						pill(tr("实时消费中"), "success")
						ui.Button(tr("停止")).Style(dangerBtn).OnClick(func() { st.StopTail(tab.ID) })
					})
				})
			})
			errorBanner(func() string { return d.Err.Get() })
			errorBanner(func() string { return d.TailErr.Get() })
			// Dedicated single-line helper/status strip: the usage hint sits on
			// the left, while the fetched/match count or live scan progress sits
			// on the right in the same fixed-height row. Both ellipsize with a
			// tooltip so live progress updates never wrap, stack, or shift the
			// toolbar while a fetch runs.
			hintText := tr("提示：优先使用 Offset / Timestamp 缩小范围；单次拉取上限 100000 条、载荷预算 48 MiB。")
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.MinHeight(30), s.Width(s.Fill)).Children(func() {
				ui.Text(hintText).Style(hintStyle, s.Grow(1), s.MinWidth(0), s.SingleLine(true)).Tooltip(hintText)
				ui.Box().Style(s.Width(14), s.Height(14), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
					ui.Show(d.ScanRunning, func() {
						ui.Spinner().Style(s.Width(14), s.Height(14))
					})
				})
				ui.Show(d.ScanRunning, func() {
					ui.Text(progressText).Style(hintStyle, s.SingleLine(true), s.MaxWidth(380), s.NoShrink(true)).Tooltip(progressText)
					ui.Button(tr("停止扫描")).Style(dangerBtn).OnClick(func() { st.StopScan(tab.ID) })
				}, func() {
					ui.Text(statusText).Style(hintStyle, s.SingleLine(true), s.MaxWidth(420), s.NoShrink(true)).Tooltip(statusText)
				})
			})
			ui.Show(func() bool { return d.ScanSummary.Get() != nil }, func() {
				ui.Dynamic(func() {
					sum := d.ScanSummary.Get()
					if sum == nil {
						return
					}
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						pill(tr("扫描结果"), "accent")
						ui.Text(fmt.Sprintf(tr("已扫描 %d 条 · 匹配 %d 条 · 保留 %d 条（%s） · 读取 %s · 耗时 %dms"),
							sum.Scanned, sum.Matched, sum.Kept, formatBytes(int64(sum.KeptBytes)), formatBytes(sum.ScannedBytes), sum.ElapsedMs)).Style(hintStyle)
						if sum.LatestWindowed {
							pill(fmt.Sprintf(tr("Latest 仅显示最新窗口（保留 %d 条）"), sum.Kept), "accent")
						} else if sum.LimitReached {
							pill(tr("已达扫描上限"), "warning")
						}
						if sum.KeepTruncated {
							pill(fmt.Sprintf(tr("已达 48 MiB 载荷预算，仅保留 %d 条"), sum.Kept), "warning")
						}
						if sum.Canceled {
							pill(tr("已手动停止"), "warning")
						}
					})
				})
			})
			hDivider()
			// Group 2: filter controls and export / detail actions. The status
			// line above carries the match count separately so long counts can
			// never wrap into or overlap these controls.
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1), s.Wrap(true), s.MinHeight(30)).Children(func() {
				ui.Text(tr("过滤与导出")).Style(toolbarGroupLabel)
				vDivider()
				ui.Text(tr("过滤")).Style(fieldLabelStyle)
				ui.SelectNamed(d.FilterMode, filterModes, filterModeLabel).Label(tr("过滤模式")).Style(s.Width(92), s.Height(36))
				ui.TextInput(d.MessageFilter).Placeholder(tr("过滤 key、value、headers、正则…")).Label(tr("消息关键字过滤")).Style(s.Width(260))
				pinnedLabel := func() string {
					if n := len(d.PinnedColumns.Get()); n > 0 {
						return fmt.Sprintf(tr("固定列 %d"), n)
					}
					return tr("固定列")
				}
				ui.Button("").Label(pinnedLabel).Tooltip(tr("从消息 Headers 或 JSON 字段中固定自定义列，仅影响列表预览")).
					Style(s.Of(chipBtn, s.Height(36), s.Padding(0, space2), s.Gap(space1), s.FontSize(fs(fontBody)), s.Background(s.Palette.Surface))).
					PopoverMenuButton(func(m *ui.Menu) {
						m.MaxWidth(360)
						available := kafka.DiscoverMessageColumns(d.Messages.Peek(), 200)
						pinned := d.PinnedColumns.Peek()
						pinnedSet := map[string]bool{}
						for _, col := range pinned {
							pinnedSet[col.ID()] = true
						}
						if len(available) == 0 {
							m.Item(tr("暂无可固定字段（需 Headers 或 JSON 消息）")).Disabled(true)
						}
						for _, col := range available {
							c := col
							label := "JSON · " + c.Key
							if c.Source == kafka.MessageColumnHeader {
								label = "Headers · " + c.Key
							}
							m.Item(label).ID(c.ID()).Checked(pinnedSet[c.ID()]).OnClick(func() {
								togglePinnedColumn(st, ui.Current(), tab, d, c)
							})
						}
						if len(pinned) > 0 {
							m.Separator()
							m.Item(tr("清除固定列")).OnClick(func() {
								st.SetTopicPinnedColumns(ui.Current(), tab.ID, nil)
							})
						}
					}, ui.PopoverMenuButtonOptions{Panel: s.MinWidth(210)}).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space1), s.NoShrink(true)).Children(func() {
						ui.Icon(iconPin).Style(s.Width(13), s.Height(13), s.NoShrink(true))
						ui.Text(pinnedLabel).Style(s.FontSize(fs(fontBody)), s.NoShrink(true))
						ui.Icon(iconChevronDown).Style(s.Width(12), s.Height(12), s.NoShrink(true), s.TextColor(s.Palette.TextMuted))
					})
				})
				ui.Spacer()
				ui.Row().Style(s.Align(s.Center), s.Gap(space1), s.NoShrink(true)).Children(func() {
					ui.Button(func() string {
						if d.DetailVisible.Get() {
							return tr("隐藏详情")
						}
						return tr("显示详情")
					}).Style(ghostBtn).OnClick(func() { d.DetailVisible.Set(!d.DetailVisible.Peek()) })
					ui.Button(func() string {
						if strings.TrimSpace(d.MessageFilter.Get()) != "" {
							return tr("导出过滤 JSON")
						}
						return tr("导出 JSON")
					}).Style(ghostBtn).Tooltip(tr("仅导出每条消息的 Value（每行一条）；未设置过滤时导出全部已拉取消息")).
						Disabled(func() bool { return filterBusy.Get() || len(filteredMessages.Get()) == 0 }).
						OnClick(func() { exportMessages(ui.Current(), tab.Topic, d, "json") })
					ui.Button(func() string {
						if strings.TrimSpace(d.MessageFilter.Get()) != "" {
							return tr("导出过滤 CSV")
						}
						return tr("导出 CSV")
					}).Style(ghostBtn).Tooltip(tr("仅导出每条消息的 Value（每行一条）；未设置过滤时导出全部已拉取消息")).
						Disabled(func() bool { return filterBusy.Get() || len(filteredMessages.Get()) == 0 }).
						OnClick(func() { exportMessages(ui.Current(), tab.Topic, d, "csv") })
				})
			})
		})
	})

	// ---- Messages table + collapsible detail inspector ----
	ui.Box().Style(s.Grow(1), s.MinHeight(0), s.Padding(0, space4, space3, space4)).Children(func() {
		ui.Show(d.DetailVisible, func() {
			ui.SplitVertical(detailHeight, func() {
				messagesArea(d, filteredMessages, filterBusy)
			}, func() {
				detailArea(st, tab, d)
			}).Reset(300).Limits(ui.SplitLimits{FirstMin: 140, SecondMin: 120}).Style(s.Width(s.Fill), s.Height(s.Fill))
		}, func() {
			messagesArea(d, filteredMessages, filterBusy)
		})
	})
}

func messagesArea(d *state.TopicData, filtered *ui.Memo[[]kafka.MessageRecord], filterBusy *ui.Signal[bool]) {
	ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(s.Fill)).Children(func() {
		ui.Show(func() bool { return len(filtered.Get()) == 0 }, func() {
			ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center), s.Padding(space4)).Children(func() {
				ui.Text(func() string {
					if !d.Fetched.Get() {
						return tr("选择分区与起始位置后点击“拉取消息”")
					}
					if filterBusy.Get() {
						return tr("正在过滤…")
					}
					if len(d.Messages.Get()) > 0 && strings.TrimSpace(d.MessageFilter.Get()) != "" {
						return tr("没有匹配关键字的消息")
					}
					return tr("没有可显示的消息")
				}).Style(hintStyle)
			})
		})
		ui.Show(func() bool { return len(filtered.Get()) > 0 }, func() {
			ui.Dynamic(func() {
				pinned := d.PinnedColumns.Get()
				cols := make([]ui.TableColumn, 0, 6+len(pinned))
				cols = append(cols,
					ui.TableColumn{Title: "Partition", Width: 78, Align: s.End},
					ui.TableColumn{Title: "Offset", Width: 92, Align: s.End},
					ui.TableColumn{Title: "Timestamp", Width: 176},
					ui.TableColumn{Title: "Key", Width: 150},
				)
				for _, col := range pinned {
					cols = append(cols, ui.TableColumn{Title: col.Title(), ID: "pin:" + col.ID(), Width: 140, MinWidth: 90})
				}
				valueCol := 4 + len(pinned)
				sizeCol := valueCol + 1
				cols = append(cols,
					ui.TableColumn{Title: "Value", Width: 0},
					ui.TableColumn{Title: tr("大小"), Width: 84, Align: s.End},
				)
				tbl := ui.Table(filtered, state.MessageKey, cols, func(m kafka.MessageRecord, col int) {
					switch {
					case col == 0:
						ui.Textf("%d", m.Partition).Style(small, s.NoWrap(true))
					case col == 1:
						ui.Textf("%d", m.Offset).Style(small, s.NoWrap(true))
					case col == 2:
						ui.Text(formatTime(m.Timestamp)).Style(small, s.NoWrap(true))
					case col == 3:
						ui.Text(m.KeyPreview).Style(small, s.NoWrap(true))
					case col >= 4 && col < valueCol:
						pc := pinned[col-4]
						val := kafka.ExtractMessageColumn(m, pc)
						if val == "" {
							ui.Text("-").Style(small, muted, s.NoWrap(true))
						} else {
							ui.Text(val).Style(small, s.SingleLine(true)).Tooltip(val)
						}
					case col == valueCol:
						ui.Text(m.ValPreview).Style(small, s.SingleLine(true))
					case col == sizeCol:
						ui.Text(fmt.Sprintf("%d B", m.ValueSize)).Style(small, s.NoWrap(true))
					}
				}).Select(d.SelectedKey).SelectMany(d.SelectedMessages).MenuKeepsSelection().
					CellMenu(func(m *ui.Menu, item kafka.MessageRecord, col int) {
						selected := selectedMessageRecords(filtered.Peek(), d.SelectedMessages)
						c := ui.Current()
						m.Submenu(tr("保存选中消息"), func(sm *ui.Menu) {
							sm.Item(tr("导出为文本…")).Disabled(len(selected) == 0).OnClick(func() {
								saveSelectedMessages(c, d.Topic, d, selected, "txt")
							})
							sm.Item(tr("导出为 JSON…")).Disabled(len(selected) == 0).OnClick(func() {
								saveSelectedMessages(c, d.Topic, d, selected, "json")
							})
						})
						m.Submenu(tr("保存单条消息"), func(sm *ui.Menu) {
							sm.Item("Key").OnClick(func() {
								saveSingleMessageField(c, d.Topic, d, item, "key")
							})
							sm.Item("Value").OnClick(func() {
								saveSingleMessageField(c, d.Topic, d, item, "value")
							})
						})
					}).RowHeight(32).Label(tr("消息列表")).Style(s.Grow(1), s.MinHeight(0))
				tbl.Rows.Selectable()
				// A live tail follows the end so newly flushed records stay in
				// view; scrolling up pauses following until the user returns to
				// the end.
				if d.TailRunning.Peek() {
					tbl.Rows.FollowEnd()
				}
			})
		})
	})
}

// togglePinnedColumn adds or removes one message table column and persists
// the resulting column list.
func togglePinnedColumn(st *state.AppState, c *ui.Context, tab state.WorkspaceTab, d *state.TopicData, col kafka.MessageColumn) {
	cur := d.PinnedColumns.Peek()
	out := make([]kafka.MessageColumn, 0, len(cur)+1)
	found := false
	for _, existing := range cur {
		if existing.ID() == col.ID() {
			found = true
			continue
		}
		out = append(out, existing)
	}
	if !found {
		out = append(out, col)
	}
	st.SetTopicPinnedColumns(c, tab.ID, out)
}

// detailArea renders the selected message as a Key / Headers / Message tab
// switch. The decode format selector only appears on the Message tab, since
// keys and headers are always shown as plain text. Oversized bodies collapse
// with an expand toggle and can be saved to a file; the selected record can
// also be cloned into the composer or resent to its original partition.
func detailArea(st *state.AppState, tab state.WorkspaceTab, d *state.TopicData) {
	selMsg := ui.NewMemoFunc(func() *kafka.MessageRecord {
		key := d.SelectedKey.Get()
		if key == "" {
			return nil
		}
		msgs := d.Messages.Get()
		for i := range msgs {
			if state.MessageKey(msgs[i]) == key {
				m := msgs[i]
				return &m
			}
		}
		return nil
	}, nil)
	// Full decoding (JSON / XML / Auto multi-layer decoding) is generated
	// lazily for the selected record only and memoized per selection / decode
	// mode, so it is never stored in the message list model and is not redone
	// for every render pass of the detail inspector.
	msgMode := ui.NewMemoFunc(func() kafka.DecodeMode {
		return decodeModes[clampInt(d.DecodeMode.Get(), 0, len(decodeModes)-1)]
	}, nil)
	keyText := ui.NewMemoFunc(func() string {
		m := selMsg.Get()
		if m == nil {
			return ""
		}
		return kafka.DecodeBytes(m.Key, kafka.DecodeText)
	}, nil)
	msgText := ui.NewMemoFunc(func() string {
		m := selMsg.Get()
		if m == nil {
			return ""
		}
		return kafka.DecodeBytes(m.Value, msgMode.Get())
	}, nil)
	// Preview-only JSON formatting: the original message bytes and the
	// decoded raw text stay untouched; only the displayed text changes.
	type prettyJSONText struct {
		text string
		ok   bool
	}
	jsonFormat := ui.NewSignal(false)
	prettyJSON := ui.NewMemoFunc(func() prettyJSONText {
		out, err := kafka.FormatJSONInput(msgText.Get())
		return prettyJSONText{text: out, ok: err == nil}
	}, nil)
	displayMsgText := ui.NewMemoFunc(func() string {
		if jsonFormat.Get() {
			if pretty := prettyJSON.Get(); pretty.ok {
				return pretty.text
			}
		}
		return msgText.Get()
	}, nil)
	// detailContent returns the filename and text of the currently viewed
	// detail tab, shared by the copy and save-as actions.
	detailContent := func() (string, string) {
		m := selMsg.Peek()
		if m == nil {
			return "", ""
		}
		base := fmt.Sprintf("%s-p%d-o%d", sanitizeFilename(d.Topic), m.Partition, m.Offset)
		switch d.DetailTab.Peek() {
		case state.DetailTabKey:
			return base + "-key.txt", keyText.Peek()
		case state.DetailTabHeaders:
			var b strings.Builder
			for _, h := range m.Headers {
				fmt.Fprintf(&b, "%s=%s\n", h.Key, kafka.DecodeBytes(h.Value, kafka.DecodeText))
			}
			return base + "-headers.txt", b.String()
		default:
			return base + "-value" + detailSaveExt(msgMode.Peek()), displayMsgText.Peek()
		}
	}

	c := ui.Current()
	// Find-in-detail state: every visible body text (Key / Headers / Message)
	// is highlighted for the query and the current match is revealed by the
	// TextHighlight as the index changes.
	findCount := ui.NewSignal(0)
	// expanded controls the collapse/expand toggle of oversized detail bodies
	// and resets whenever the selected record changes.
	expanded := ui.NewSignal(false)
	ui.Watch(d.SelectedKey.Get, func(key, prev string) {
		if key != prev {
			expanded.Set(false)
			jsonFormat.Set(false)
		}
	})
	ui.Watch(d.DecodeMode.Get, func(mode, prev int) {
		if mode != prev {
			jsonFormat.Set(false)
		}
	})
	highlight := &ui.TextHighlight{
		Terms: func() []string {
			q := strings.TrimSpace(d.DetailFindQuery.Get())
			if q == "" {
				return nil
			}
			return []string{q}
		},
		Current: d.DetailFindIndex.Get,
	}
	ui.Watch(d.DetailFindQuery.Get, func(q, prev string) {
		if q != prev {
			d.DetailFindIndex.Set(0)
		}
	})
	ui.Watch(highlight.Count, func(n, prev int) {
		findCount.Set(n)
		if n <= 0 {
			if d.DetailFindIndex.Peek() != 0 {
				d.DetailFindIndex.Set(0)
			}
			return
		}
		if cur := d.DetailFindIndex.Peek(); cur < 0 || cur >= n {
			d.DetailFindIndex.Set(0)
		}
	})
	stepFind := func(delta int) {
		n := findCount.Peek()
		if n <= 0 {
			return
		}
		cur := d.DetailFindIndex.Peek()
		d.DetailFindIndex.Set((cur + delta + n) % n)
	}
	ui.Column().Style(s.Width(s.Fill), s.Height(s.Fill),
		s.Radius(radiusLg), s.Background(s.Palette.Surface), s.Overflow(s.Clip)).Children(func() {
		// Inspector header: tab switch on the left, format switch (Message
		// only) and copy action on the right.
		ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(6, space3)).Children(func() {
			ui.Text(tr("消息详情")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Semibold), muted)
			segmented(d.DetailTab, "Key", "Headers", "Message").Label(tr("详情分区"))
			ui.Spacer()
			// The format selector is only meaningful for the message body.
			ui.Show(func() bool { return d.DetailTab.Get() == state.DetailTabMessage }, func() {
				segmented(d.DecodeMode, "Text", "JSON", "Hex", "Base64", "XML", "Auto").Label(tr("解码方式"))
				ui.Show(func() bool { return msgMode.Get() == kafka.DecodeText }, func() {
					ui.Dynamic(func() {
						if !prettyJSON.Get().ok {
							return
						}
						label := tr("格式化 JSON")
						if jsonFormat.Get() {
							label = tr("还原 JSON")
						}
						ui.Button(label).Style(ghostBtn).
							Tooltip(tr("仅格式化预览，不修改消息原始字节")).OnClick(func() {
							jsonFormat.Set(!jsonFormat.Peek())
						})
					})
				})
			})
			ui.Button(tr("克隆到发送区")).Style(ghostBtn).Tooltip(tr("把 Key / Headers / Value 与编码带入发送区，目标分区自动")).Disabled(func() bool { return selMsg.Get() == nil }).OnClick(func() {
				m := selMsg.Peek()
				if m == nil {
					return
				}
				st.CloneMessageToComposer(c, tab.ID, *m, false)
			})
			ui.Button(tr("复制")).Style(ghostBtn).Tooltip(tr("复制当前内容")).Disabled(func() bool { return selMsg.Get() == nil }).OnClick(func() {
				if selMsg.Peek() == nil {
					return
				}
				_, text := detailContent()
				c.WriteClipboard(text)
				c.Toast(tr("已复制当前内容"))
			})
			ui.Button(tr("另存为…")).Tooltip(tr("将当前查看的内容保存为文件")).Style(ghostBtn).Disabled(func() bool { return selMsg.Get() == nil }).OnClick(func() {
				if selMsg.Peek() == nil {
					return
				}
				name, text := detailContent()
				saveDetailText(c, name, text)
			})
		})
		ui.Dynamic(func() {
			m := selMsg.Get()
			if m == nil {
				ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center), s.Padding(space3)).Children(func() {
					ui.Text(tr("在消息列表中选择一条消息，查看完整 Key / Headers / Message")).Style(hintStyle)
				})
				return
			}
			ui.Column().Style(s.Width(s.Fill), s.Grow(1), s.MinHeight(0)).Children(func() {
				// Meta strip, shared by all tabs.
				ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(space1, space3), s.Wrap(true),
					s.Background(s.Palette.Background)).Children(func() {
					pill(fmt.Sprintf("partition %d", m.Partition), "accent")
					pill(fmt.Sprintf("offset %d", m.Offset), "")
					ui.Text(formatTime(m.Timestamp)).Style(hintStyle, s.NoWrap(true))
					ui.Text(fmt.Sprintf("key %d B · value %d B", m.KeySize, m.ValueSize)).Style(hintStyle, s.NoWrap(true))
					if m.Tombstone {
						pill(tr("tombstone（空值）"), "warning")
					}
					if m.PartitionEnd > 0 {
						ui.Text(fmt.Sprintf(tr("分区水位 %d → %d"), m.PartitionStart, m.PartitionEnd)).Style(hintStyle, s.NoWrap(true))
					}
				})
				// Find row: search visible detail text, jump between matches;
				// matches are highlighted and the current one scrolls into view.
				ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(space1, space3)).Children(func() {
					ui.Text(tr("搜索")).Style(fieldLabelStyle)
					ui.TextInput(d.DetailFindQuery).Placeholder(tr("在消息详情中搜索定位…")).OnSubmit(func() { stepFind(1) }).
						Label(tr("搜索消息详情")).Style(s.Width(220), s.FontSize(fs(fontBody)))
					ui.Button(tr("上一个")).Label(tr("上一个匹配")).Tooltip(tr("上一个匹配")).Style(ghostBtn).
						Disabled(func() bool { return findCount.Get() == 0 }).
						OnClick(func() { stepFind(-1) })
					ui.Button(tr("下一个")).Label(tr("下一个匹配")).Tooltip(tr("下一个匹配")).Style(ghostBtn).
						Disabled(func() bool { return findCount.Get() == 0 }).
						OnClick(func() { stepFind(1) })
					ui.Text(func() string {
						q := strings.TrimSpace(d.DetailFindQuery.Get())
						if q == "" {
							return tr("输入关键字定位并高亮匹配字符")
						}
						n := findCount.Get()
						if n == 0 {
							return tr("无匹配")
						}
						cur := d.DetailFindIndex.Get()
						if cur < 0 || cur >= n {
							cur = 0
						}
						return fmt.Sprintf(tr("%d / %d 个匹配"), cur+1, n)
					}).Style(hintStyle)
					ui.Spacer()
					ui.Text(tr("仅搜索当前详情标签内容")).Style(hintStyle)
				})
				body := ui.ScrollView().Style(s.Grow(1), s.MinHeight(0), s.Padding(space3, space4), s.Gap(space2)).Selectable().Children(func() {
					ui.Show(func() bool { return d.DetailTab.Get() == state.DetailTabKey }, func() {
						detailText("Key", "accent", func() string { return fmt.Sprintf("%d B · Text", m.KeySize) }, func() string {
							return keyText.Get()
						}, tr("（空 Key）"), expanded)
					})
					ui.Show(func() bool { return d.DetailTab.Get() == state.DetailTabHeaders }, func() {
						detailHeaders(m)
					})
					ui.Show(func() bool { return d.DetailTab.Get() == state.DetailTabMessage }, func() {
						detailText("Message", "success", func() string {
							return fmt.Sprintf("%d B · %s", m.ValueSize, decodeModeLabel(msgMode.Get()))
						}, func() string {
							return displayMsgText.Get()
						}, tr("（空 / tombstone）"), expanded)
					})
				})
				body.HighlightText(highlight)
			})
		})
	})
}

// Thresholds for collapsing oversized single-message detail bodies.
const (
	detailCollapseThreshold = 64 * 1024
	detailCollapsePreview   = 16 * 1024
)

// detailText renders one labelled, read-only text block. Bodies larger than
// detailCollapseThreshold start collapsed and can be expanded inline or saved
// to a file in full from the inspector header.
func detailText(title, tone string, summary func() string, text func() string, empty string,
	expanded *ui.Signal[bool]) {
	ui.Column().Style(s.Width(s.Fill), s.Radius(radiusMd),
		s.Background(s.Palette.Background), s.Overflow(s.Clip)).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Padding(6, space3), s.Wrap(true)).Children(func() {
			toneDot(tone)
			ui.Text(title).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold))
			ui.Show(func() bool { return len(text()) > detailCollapseThreshold }, func() {
				ui.Button(func() string {
					if expanded.Get() {
						return tr("折叠全文")
					}
					return tr("展开全文")
				}).Label(tr("展开或折叠全文")).Style(ghostBtn).OnClick(func() {
					expanded.Set(!expanded.Peek())
				})
			})
			ui.Spacer()
			ui.Text(summary).Style(hintStyle)
		})
		ui.Box().Style(s.Width(s.Fill), s.Padding(space3, space4)).Children(func() {
			ui.Text(func() string {
				v := text()
				if v == "" {
					return empty
				}
				if len(v) > detailCollapseThreshold && !expanded.Get() {
					return truncateUTF8(v, detailCollapsePreview) +
						fmt.Sprintf(tr("\n\n… 已折叠其余 %d 字节，点击“展开全文”查看完整内容，或使用“另存为…”保存完整文本。"), len(v)-detailCollapsePreview)
				}
				return v
			}).Style(monoStyle, s.Width(s.Fill), s.BreakAll(true))
		})
	})
}

// truncateUTF8 cuts s to at most maxBytes without splitting a UTF-8 rune.
func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// detailSaveExt picks a file extension matching the decoded body format.
func detailSaveExt(mode kafka.DecodeMode) string {
	switch mode {
	case kafka.DecodeJSON:
		return ".json"
	case kafka.DecodeXML:
		return ".xml"
	default:
		return ".txt"
	}
}

// saveDetailText asks for a destination and writes the full detail body there
// without blocking the UI thread.
func saveDetailText(c *ui.Context, defaultName, content string) {
	saveTextFile(c, tr("另存为"), defaultName, content)
}

// saveTextFile asks for a destination and writes content there with private
// (0600) permissions without blocking the UI thread.
func saveTextFile(c *ui.Context, title, defaultName, content string) {
	go func() {
		path, derr := saveExportDialogPath(mygo.SaveDialogOptions{
			Title:       title,
			DefaultPath: defaultName,
		})
		if derr != nil || path == "" {
			return
		}
		werr := writePrivateFile(path, []byte(content))
		c.Post(func() {
			state.MaybeScheduleMemoryTrim(int64(len(content)))
			if werr != nil {
				c.AddToast(ui.Toast{Title: tr("保存失败"), Description: werr.Error(), Type: "error"})
				return
			}
			c.Toast(fmt.Sprintf(tr("已保存到 %s"), path))
		})
	}()
}

func detailHeaders(m *kafka.MessageRecord) {
	ui.Column().Style(s.Width(s.Fill), s.Radius(radiusMd),
		s.Background(s.Palette.Background), s.Overflow(s.Clip)).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Padding(6, space3)).Children(func() {
			toneDot("warning")
			ui.Text("Headers").Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold))
			ui.Spacer()
			ui.Text(fmt.Sprintf(tr("%d 项 · Text"), len(m.Headers))).Style(hintStyle)
		})
		ui.Box().Style(s.Width(s.Fill), s.Padding(space3, space4)).Children(func() {
			if len(m.Headers) == 0 {
				ui.Text(tr("（无 Header）")).Style(hintStyle)
			}
			for _, h := range m.Headers {
				hv := kafka.DecodeBytes(h.Value, kafka.DecodeText)
				if hv == "" {
					hv = tr("(空)")
				}
				ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Start), s.Gap(space2), s.Padding(space1, 0)).Children(func() {
					ui.Text(h.Key).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.Width(160), s.NoShrink(true))
					ui.Text(hv).Style(s.FontSize(fs(fontBody)), muted, s.Grow(1), s.BreakAll(true), s.LineHeight(1.5))
				})
			}
		})
	})
}

func exportMessages(c *ui.Context, topic string, d *state.TopicData, format string) {
	filtered := strings.TrimSpace(d.MessageFilter.Peek()) != ""
	msgs, _, err := state.FilterMessagesMode(d.Messages.Peek(), d.MessageFilter.Peek(), d.FilterMode.Peek())
	if err != nil || len(msgs) == 0 {
		if err != nil {
			c.AddToast(ui.Toast{Title: tr("过滤表达式无效"), Description: err.Error(), Type: "error"})
			return
		}
		c.Toast(tr("当前没有可导出的消息"))
		return
	}
	mode := decodeModes[clampInt(d.DecodeMode.Peek(), 0, len(decodeModes)-1)]
	// A running live tail mutates and trims its window buffer in place, so
	// only then copy the record headers before leaving the UI thread. A
	// settled preview slice is stable and is exported without duplicating it.
	exportMsgs := msgs
	if d.TailRunning.Peek() {
		exportMsgs = append([]kafka.MessageRecord(nil), msgs...)
	}
	suffix := "messages"
	if filtered {
		suffix = "filtered-messages"
	}
	go func() {
		path, derr := saveExportDialogPath(mygo.SaveDialogOptions{
			Title:       tr("导出消息"),
			DefaultPath: fmt.Sprintf("%s-%s.%s", sanitizeFilename(topic), suffix, format),
		})
		if derr != nil || path == "" {
			return
		}
		// Encode only after the destination is chosen and stream the JSON/CSV
		// chunks straight to the file: neither the whole document nor a second
		// copy of the record slice is held in memory.
		eerr := writeMessagesFile(path, exportMsgs, format, mode)
		var released int64
		for i := range exportMsgs {
			released += int64(len(exportMsgs[i].Key) + len(exportMsgs[i].Value))
		}
		c.Post(func() {
			state.MaybeScheduleMemoryTrim(released)
			if eerr != nil {
				c.AddToast(ui.Toast{Title: tr("导出失败"), Description: eerr.Error(), Type: "error"})
				return
			}
			if filtered {
				c.Toast(fmt.Sprintf(tr("已导出 %d 条过滤结果到 %s"), len(exportMsgs), path))
				return
			}
			c.Toast(fmt.Sprintf(tr("已导出 %d 条消息到 %s"), len(exportMsgs), path))
		})
	}()
}

// writeMessagesFile streams the export to path through a buffered writer and
// removes the partial file when encoding or flushing fails.
func writeMessagesFile(path string, msgs []kafka.MessageRecord, format string, mode kafka.DecodeMode) error {
	f, err := openPrivateFile(path)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(f, 256*1024)
	if err := kafka.ExportMessagesTo(bw, msgs, format, mode); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return err
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return err
	}
	return nil
}

func sanitizeFilename(s string) string {
	r := strings.NewReplacer("/", "_", "\\", "_", ":", "_", " ", "_")
	return r.Replace(s)
}

// sendPane renders the message composer for the tab's topic. The composer
// card fills the workspace: target settings span two equal columns, the
// encode selectors align to the right edge of the Key/Value sections, and the
// Value editor grows to use the full right-hand area on resize / maximize.
func sendPane(st *state.AppState, tab state.WorkspaceTab, d *state.TopicData) {
	p, _ := st.Profile(tab.ProfileID)
	readOnly := p.ReadOnly
	ui.Column().Style(s.Width(s.Fill), s.Grow(1), s.MinHeight(0), s.Direction(s.Vertical), s.Padding(space4)).Children(func() {
		ui.Column().Style(cardCol, s.Grow(1), s.MinHeight(0), s.Gap(space3)).Children(func() {
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.Text(tr("发送消息")).Style(cardTitle)
				ui.Text(tr("目标 Topic：") + tab.Topic).Style(hintStyle)
				if readOnly {
					readOnlyBadge()
				}
			})
			ui.Show(func() bool { return readOnly }, func() {
				ui.Text(tr("只读模式已开启：发送已禁用，仍可查看或克隆消息内容")).Style(hintStyle)
			})

			// Target settings: two equal columns span the full composer width.
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Start), s.Gap(space4), s.Wrap(true)).Children(func() {
				ui.Column().Style(s.Grow(1), s.MinWidth(220), s.Gap(space1)).Children(func() {
					ui.Text(tr("目标分区")).Style(fieldLabelStyle)
					ui.SelectNamed(d.SendPartition, partitionOptions(d), partitionLabel(tr("自动分区"))).Label(tr("目标分区")).Style(s.Width(s.Fill))
					ui.Text(tr("自动分区：由客户端分区器根据 Key 选择；指定分区：固定写入该分区。")).Style(hintStyle)
				})
				ui.Column().Style(s.Grow(1), s.MinWidth(220), s.Gap(space1)).Children(func() {
					ui.Text(tr("发送条数")).Style(fieldLabelStyle)
					ui.TextInput(d.SendCount).Label(tr("发送条数")).Style(s.Width(s.Fill))
					ui.Text(tr("1–1000；批量时 Key / Value / Header 中的 {i} 会替换为 1..N 序号，便于造数。")).Style(hintStyle)
				})
			})

			// Key: the encoding selector aligns with the right edge of the rows.
			ui.Column().Style(s.Width(s.Fill), s.Gap(space1)).Children(func() {
				ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2)).Children(func() {
					ui.Text("Key").Style(fieldLabelStyle)
					ui.Spacer()
					ui.Text(tr("编码")).Style(fieldLabelStyle)
					ui.SelectNamed(d.SendKeyEnc, keyEncodeModes, encodeModeLabel).Label(tr("Key 编码")).Style(s.Width(120), s.FontSize(fs(fontBody)))
				})
				ui.TextInput(d.SendKey).Placeholder(tr("Key（可空）；Hex 形如 0xdeadbeef；Base64 形如 aGVsbG8=")).Label("Key").Style(s.Width(s.Fill))
			})

			// Value: grows to take the remaining card height. JSON mode
			// validates the value before sending and offers one-click formatting.
			ui.Column().Style(s.Width(s.Fill), s.Gap(space1), s.Grow(1), s.MinHeight(0)).Children(func() {
				ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2)).Children(func() {
					ui.Text("Value").Style(fieldLabelStyle)
					ui.Spacer()
					ui.Show(func() bool { return d.SendValueEnc.Get() == string(kafka.EncodingJSON) }, func() {
						ui.Button(tr("格式化 JSON")).Label(tr("格式化 JSON")).Tooltip(tr("校验并按 2 空格缩进格式化 Value JSON")).Style(ghostBtn).OnClick(func() {
							pretty, err := kafka.FormatJSONInput(d.SendValue.Peek())
							if err != nil {
								d.SendResult.Set(tr("JSON 格式错误：") + err.Error())
								return
							}
							d.SendValue.Set(pretty)
							d.SendResult.Set(tr("已格式化 Value JSON"))
						})
					})
					ui.Text(tr("编码")).Style(fieldLabelStyle)
					ui.SelectNamed(d.SendValueEnc, encodeModes, encodeModeLabel).Label(tr("Value 编码")).Style(s.Width(120), s.FontSize(fs(fontBody)))
				})
				ui.TextArea(d.SendValue).Placeholder(`{"orderId": 1001, "status": "PAID"}`).Lines(4, 12).Label("Value").
					Style(s.Width(s.Fill), s.Grow(1), s.MinHeight(80))
				ui.Show(func() bool { return d.SendValueEnc.Get() == string(kafka.EncodingJSON) }, func() {
					ui.Text(func() string {
						raw := strings.TrimSpace(d.SendValue.Get())
						if raw == "" {
							return tr("JSON 模式：留空发送空值；填写 JSON 后将校验格式")
						}
						if _, err := kafka.FormatJSONInput(raw); err != nil {
							return tr("JSON 格式错误：") + err.Error()
						}
						return tr("JSON 格式有效；发送时按原始文本字节写入")
					}).Style(hintStyle)
				})
			})

			// Headers.
			ui.Column().Style(s.Width(s.Fill), s.Gap(space2)).Children(func() {
				ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
					ui.Text("Headers").Style(fieldLabelStyle)
					ui.Text(tr("可添加多组 Key/Value；Header 值使用 Value 的编码（JSON 仅作用于 Value）。")).Style(hintStyle, s.Grow(1), s.MinWidth(0), s.SingleLine(true)).
						Tooltip(tr("可添加多组 Key/Value；Header 值使用 Value 的编码（JSON 仅作用于 Value）。"))
					ui.Button(tr("＋ 添加 Header")).Style(secondaryBtn).OnClick(func() {
						d.SendHeaders.Update(func(list []state.HeaderRow) []state.HeaderRow {
							return append(list, d.NewHeaderRow("", ""))
						})
					})
				})
				ui.Show(func() bool { return len(d.SendHeaders.Get()) == 0 }, func() {
					ui.Text(tr("暂无 Header")).Style(hintStyle)
				})
				ui.For(d.SendHeaders, func(h state.HeaderRow) int { return h.ID }, func(h state.HeaderRow) {
					ui.Row().Style(s.Width(s.Fill), s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
						ui.TextInput(h.Key).Placeholder("Header Key").Label("Header Key").Style(s.Width(220))
						ui.TextInput(h.Value).Placeholder("Header Value").Label("Header Value").Style(s.Grow(1))
						ui.Button(tr("删除")).Label(tr("删除 Header")).Style(dangerBtn).OnClick(func() {
							d.SendHeaders.Update(func(list []state.HeaderRow) []state.HeaderRow {
								out := make([]state.HeaderRow, 0, len(list))
								for _, row := range list {
									if row.ID != h.ID {
										out = append(out, row)
									}
								}
								return out
							})
						})
					})
				})
			})

			// Send action bar, aligned to the right edge.
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2)).Children(func() {
				ui.Spacer()
				ui.Show(d.Sending, func() {
					ui.Row().Style(s.Gap(space2), s.Align(s.Center)).Children(func() {
						ui.Spinner().Style(s.Width(14), s.Height(14))
						ui.Text(tr("发送中…")).Style(hintStyle)
					})
				})
				ui.Button(tr("发送")).Style(secondaryBtn).Disabled(func() bool { return d.Sending.Get() || readOnly }).OnClick(func() {
					st.SendMessage(ui.Current(), tab.ID)
				})
			})

			// Result.
			ui.Show(func() bool { return d.SendResult.Get() != "" }, func() {
				ui.Text(func() string { return d.SendResult.Get() }).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.LineHeight(1.5))
			})
		})
	})
}
