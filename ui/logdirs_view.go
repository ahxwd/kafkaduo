// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"sort"
	"strconv"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// logDirSortName returns the localized display name of a LogDirs sort key.
func logDirSortName(v string) string {
	switch v {
	case kafka.LogDirSortLogBytes:
		return tr("日志大小")
	case kafka.LogDirSortPartitions:
		return tr("分区数")
	case kafka.LogDirSortBroker:
		return tr("Broker")
	default:
		return tr("使用率")
	}
}

// logDirBrokerName renders the "all brokers" option and individual broker IDs
// of the Broker filter.
func logDirBrokerName(v string) string {
	if v == "" {
		return tr("全部 Broker")
	}
	return "Broker " + v
}

// logDirRowKey identifies one directory row across snapshot refreshes.
func logDirRowKey(d kafka.DiskDir) string {
	return fmt.Sprintf("%d|%s", d.Broker, d.Dir)
}

// logDirSortedTopics returns a copy of the directory's topic breakdown sorted
// by descending size (ties by topic name).
func logDirSortedTopics(topics []kafka.DiskDirTopic) []kafka.DiskDirTopic {
	out := append([]kafka.DiskDirTopic(nil), topics...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Bytes != out[j].Bytes {
			return out[i].Bytes > out[j].Bytes
		}
		return out[i].Topic < out[j].Topic
	})
	return out
}

// logDirTopicsPanel renders the drill-down for one selected log directory:
// the top topics by bytes occupying it and their share of the directory.
func logDirTopicsPanel(ld *state.LogDirsData, dir kafka.DiskDir) {
	topics := logDirSortedTopics(dir.Topics)
	const maxRows = 8
	shown := topics
	if len(shown) > maxRows {
		shown = shown[:maxRows]
	}
	totalBytes := dir.LogBytes
	if totalBytes <= 0 {
		for _, t := range topics {
			totalBytes += t.Bytes
		}
	}
	ui.Column().Style(cardCol, s.Gap(space2)).Label(tr("目录 Topic 占用面板")).Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("目录 Topic 占用")).Style(cardTitle, s.NoWrap(true))
			pill(fmt.Sprintf("Broker %d", dir.Broker), "accent")
			ui.Text(dir.Dir).Style(small, muted, s.SingleLine(true)).Tooltip(dir.Dir)
			ui.Spacer()
			ui.Text(fmt.Sprintf(tr("%d 个 Topic · %s"), len(topics), formatBytes(totalBytes))).Style(hintStyle)
			ui.Button(tr("收起")).Style(ghostBtn).OnClick(func() { ld.SelectedDir.Set("") })
		})
		if len(topics) == 0 {
			ui.Text(tr("该目录未返回 Topic 明细（旧版本 Broker 仅提供目录汇总）")).Style(hintStyle)
			return
		}
		height := fitTableHeight(len(shown), 30, 1, maxRows)
		ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(height)).Children(func() {
			cols := []ui.TableColumn{
				{Title: "Topic", Width: 0, MinWidth: 140},
				{Title: tr("日志大小"), Width: 120, MinWidth: 100, Align: s.End},
				{Title: tr("目录占比"), Width: 90, MinWidth: 80, Align: s.End},
				{Title: tr("分区"), Width: 84, MinWidth: 72, Align: s.End},
			}
			tbl := ui.Table(func() []kafka.DiskDirTopic { return shown }, func(t kafka.DiskDirTopic) string {
				return t.Topic
			}, cols, func(dt kafka.DiskDirTopic, col int) {
				switch col {
				case 0:
					ui.Text(dt.Topic).Style(small, s.SingleLine(true)).Tooltip(dt.Topic)
				case 1:
					ui.Text(formatBytes(dt.Bytes)).Style(small, s.NoWrap(true))
				case 2:
					share := 0.0
					if totalBytes > 0 {
						share = float64(dt.Bytes) / float64(totalBytes) * 100
					}
					ui.Text(fmt.Sprintf("%.1f%%", share)).Style(small, s.NoWrap(true))
				case 3:
					ui.Textf("%d", dt.Partitions).Style(small, s.NoWrap(true))
				}
			}).RowHeight(30).Label(tr("目录 Topic 占用列表")).Style(s.Grow(1), s.MinHeight(0))
			tbl.Rows.Selectable()
		})
		if rest := len(topics) - len(shown); rest > 0 {
			var restBytes int64
			for _, dt := range topics[len(shown):] {
				restBytes += dt.Bytes
			}
			ui.Text(fmt.Sprintf(tr("仅显示占用最大的 %d 个 Topic（其余 %d 个合计 %s）"), len(shown), rest, formatBytes(restBytes))).Style(hintStyle)
		}
	})
}

// LogDirsView renders the standalone LogDirs drill-down tab: summary tiles,
// failure notices and a dynamically sized table that can be filtered by
// broker, searched by directory path and sorted by usage. Every profile owns
// its own filter/snapshot state, and a partial node failure still shows the
// directories collected from the healthy brokers.
func LogDirsView(st *state.AppState, tab state.WorkspaceTab) {
	p, ok := st.Profile(tab.ProfileID)
	if !ok {
		ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
			ui.Text(tr("连接配置已被删除")).Style(hintStyle)
		})
		return
	}
	ld := st.Runtime(tab.ProfileID).LogDirs

	ui.Column().Style(fillCol).Children(func() {
		ui.Row().Style(topBar).Children(func() {
			ui.Text(tr("日志目录分析")).Style(pageTitle, s.NoShrink(true)).Tooltip(tr("DescribeLogDirs · 按 Broker / 路径过滤并按占用排序"))
			ui.Text(profileTopTitle(st, p)).Style(small, muted, s.SingleLine(true), s.MaxWidth(220)).Tooltip(profileTooltipText(p))
			envBadge(p)
			if p.ReadOnly {
				readOnlyBadge()
			}
			ui.Spacer()
			ui.Dynamic(func() {
				snap := ld.Snapshot.Get()
				if snap == nil {
					return
				}
				ui.Text(dirSummaryText(len(snap.Dirs), snap.Disk.LogBytes)).Style(hintStyle)
			})
			ui.Button(tr("刷新")).Style(secondaryBtn).Disabled(func() bool { return ld.Loading.Get() }).OnClick(func() {
				st.LoadLogDirsFor(ui.Current(), tab.ProfileID)
			})
			ui.Button(tr("返回概览")).Style(secondaryBtn).OnClick(func() {
				if p, ok := st.Profile(tab.ProfileID); ok {
					st.SetActiveProfile(ui.Current(), p.ID)
				}
				st.OpenBrokersTab(ui.Current())
			})
		})

		ui.ScrollView().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Padding(0, space4, space3, space4), s.Gap(space3)).Children(func() {
			// Keep stale directories visible when a refresh fails, but never
			// hide the failure itself: the error banner sits above the table.
			errorBanner(func() string { return ld.Err.Get() })

			// Filter toolbar. The broker options follow the collected snapshot so
			// a partially failed cluster only offers the brokers it reports.
			ui.Column().Style(cardCol).Children(func() {
				ui.Row().Style(s.Align(s.End), s.Gap(space2), s.Wrap(true)).Children(func() {
					ui.Dynamic(func() {
						snap := ld.Snapshot.Get()
						opts := []string{""}
						if snap != nil {
							for _, id := range snap.Brokers {
								opts = append(opts, strconv.Itoa(int(id)))
							}
						}
						ui.Column().Style(s.Width(170), s.Gap(space1)).Children(func() {
							ui.Text(tr("Broker")).Style(fieldLabelStyle)
							ui.SelectNamed(ld.BrokerFilter, opts, logDirBrokerName).Label(tr("按 Broker 过滤")).Style(s.Width(s.Fill))
						})
					})
					ui.Column().Style(s.Grow(1), s.MinWidth(200), s.Gap(space1)).Children(func() {
						ui.Text(tr("路径搜索")).Style(fieldLabelStyle)
						ui.SearchField(ld.Query).Placeholder(tr("搜索目录路径…")).Label(tr("搜索日志目录路径")).Style(s.Width(s.Fill))
					})
					ui.Column().Style(s.Width(150), s.Gap(space1)).Children(func() {
						ui.Text(tr("排序")).Style(fieldLabelStyle)
						ui.SelectNamed(ld.Sort, kafka.LogDirSortOptions, logDirSortName).Label(tr("排序字段")).Style(s.Width(s.Fill))
					})
					ui.Button(func() string {
						if ld.SortDesc.Get() {
							return tr("降序 ↓")
						}
						return tr("升序 ↑")
					}).Label(tr("切换排序方向")).Tooltip(tr("切换升序 / 降序")).Style(secondaryBtn).OnClick(func() {
						ld.SortDesc.Set(!ld.SortDesc.Peek())
					})
				})
			})

			ui.Dynamic(func() {
				snap := ld.Snapshot.Get()
				if snap == nil {
					if ld.Loading.Get() {
						ui.Row().Style(s.Gap(space2), s.Align(s.Center), s.Padding(space2)).Children(func() {
							ui.Spinner().Style(s.Width(14), s.Height(14))
							ui.Text(tr("正在采集日志目录…")).Style(hintStyle)
						})
						return
					}
					if ld.Err.Get() == "" {
						ui.Text(tr("暂无日志目录")).Style(hintStyle)
					}
					return
				}

				// Failure and compatibility notices. A partial failure keeps the
				// healthy brokers' directories visible below the warning.
				if snap.Unsupported {
					infoBanner(tr("当前集群不支持 DescribeLogDirs（Kafka 版本过低或未启用该接口）"), "info")
				} else if snap.Partial {
					infoBanner(fmt.Sprintf(tr("部分 Broker 日志目录采集失败：%s（其余目录仍可查看）"), joinInts(snap.Failed)), "warning")
				} else if snap.Err != "" && len(snap.Dirs) == 0 {
					infoBanner(snap.Err, "danger")
				}

				ui.Row().Style(s.Gap(space2), s.Wrap(true)).Children(func() {
					usageVal, usageSub, usageToneName := "-", tr("容量未知（Kafka < 3.3 或远程存储）"), ""
					usableVal, usableSub := "-", tr("容量未知（Kafka < 3.3 或远程存储）")
					if snap.Disk.CapacityKnown {
						usageVal = fmt.Sprintf("%.1f%%", snap.Disk.Usage*100)
						usageSub = fmt.Sprintf(tr("已用 %s / %s"), formatBytes(snap.Disk.UsedBytes), formatBytes(snap.Disk.TotalBytes))
						usageToneName = usageTone(snap.Disk.Usage)
						usableVal = formatBytes(snap.Disk.UsableBytes)
						usableSub = fmt.Sprintf(tr("卷容量 %s"), formatBytes(snap.Disk.TotalBytes))
					}
					statTile(tr("日志总大小"), formatBytes(snap.Disk.LogBytes),
						fmt.Sprintf(tr("%d 个目录"), len(snap.Dirs)), "")
					statTile(tr("磁盘使用率"), usageVal, usageSub, usageToneName)
					statTile(tr("可用容量"), usableVal, usableSub, "")
					statTile(tr("Broker"), fmt.Sprintf("%d", len(snap.Brokers)),
						fmt.Sprintf(tr("采集失败 %d"), len(snap.Failed)), "")
				})

				rows := kafka.FilterAndSortLogDirs(snap.Dirs, ld.BrokerFilter.Get(), ld.Query.Get(), ld.Sort.Get(), ld.SortDesc.Get())
				ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
					ui.Text(tr("日志目录")).Style(cardTitle)
					ui.Text(fmt.Sprintf(tr("显示 %d / %d 个目录"), len(rows), len(snap.Dirs))).Style(hintStyle)
					ui.Text(tr("点击目录行查看占用最大的 Topic")).Style(hintStyle).Tooltip(tr("目录行可选中，下方列出该目录中按日志大小排序的 Topic"))
				})
				if len(rows) == 0 {
					ui.Text(tr("没有匹配的日志目录")).Style(hintStyle)
					return
				}
				height := fitTableHeight(len(rows), 30, 1, fitCap(detailTableMaxRows, detailTableMaxRowsNarrow))
				ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(height)).Children(func() {
					cols := []ui.TableColumn{
						{Title: "Broker", Width: 66, MinWidth: 60, Align: s.End},
						{Title: tr("目录"), Width: 0},
						{Title: tr("日志大小"), Width: 96, MinWidth: 88, Align: s.End},
						{Title: tr("卷容量"), Width: 132, MinWidth: 112, Align: s.End},
						{Title: tr("可用"), Width: 100, MinWidth: 88, Align: s.End},
						{Title: tr("使用率"), Width: 78, MinWidth: 72, Align: s.End},
						{Title: tr("分区"), Width: 82, MinWidth: 72, Align: s.End},
						{Title: tr("状态"), Width: 64, MinWidth: 60},
					}
					tbl := ui.Table(func() []kafka.DiskDir { return rows }, func(d kafka.DiskDir) string {
						return fmt.Sprintf("%d|%s", d.Broker, d.Dir)
					}, cols, func(d kafka.DiskDir, col int) {
						switch col {
						case 0:
							ui.Textf("%d", d.Broker).Style(small, s.NoWrap(true))
						case 1:
							ui.Text(d.Dir).Style(small, s.SingleLine(true), s.MinWidth(140)).Tooltip(d.Dir)
						case 2:
							ui.Text(formatBytes(d.LogBytes)).Style(small, s.NoWrap(true))
						case 3:
							ui.Text(optBytes(d.TotalBytes)).Style(small, s.NoWrap(true))
						case 4:
							ui.Text(optBytes(d.UsableBytes)).Style(small, s.NoWrap(true))
						case 5:
							usage := "-"
							tone := ""
							if d.Usage >= 0 {
								usage = fmt.Sprintf("%.1f%%", d.Usage*100)
								tone = usageTone(d.Usage)
							}
							ui.Text(usage).Style(small, s.NoWrap(true), s.TextColor(toneColor(tone)))
						case 6:
							ui.Textf("%d", d.Partitions).Style(small, s.NoWrap(true))
						case 7:
							switch {
							case d.Err != "":
								ui.Text(tr("错误")).Style(tiny, s.TextColor(s.Palette.Danger), s.NoWrap(true)).Tooltip(d.Err)
							case d.IsCordoned:
								ui.Text(tr("已隔离")).Style(tiny, s.TextColor(s.Palette.Warning), s.NoWrap(true))
							default:
								ui.Text(tr("正常")).Style(tiny, s.TextColor(s.Palette.Success), s.NoWrap(true))
							}
						}
					}).Select(ld.SelectedDir).RowHeight(30).Label(tr("日志目录列表")).Style(s.Grow(1), s.MinHeight(0))
					tbl.Rows.Selectable()
				})
				ui.Dynamic(func() {
					key := ld.SelectedDir.Get()
					if key == "" {
						return
					}
					for _, d := range rows {
						if logDirRowKey(d) == key {
							selected := d
							logDirTopicsPanel(ld, selected)
							return
						}
					}
				})
			})
		})
	})
}
