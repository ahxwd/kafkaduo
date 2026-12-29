// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

func topicListNames(list []kafka.TopicSummary) []string {
	out := make([]string, 0, len(list))
	for _, t := range list {
		out = append(out, t.Name)
	}
	return out
}

func groupListNames(list []kafka.GroupSummary) []string {
	out := make([]string, 0, len(list))
	for _, g := range list {
		out = append(out, g.Group)
	}
	return out
}

// TopicsListView renders the all-Topics overview of one explicit connection.
// The list reads only that profile's runtime data and every row opens the
// Topic tab for the same connection, so same-named Topics in other clusters
// can never be confused or targeted.
func TopicsListView(st *state.AppState, tab state.WorkspaceTab) {
	profileID := tab.ProfileID
	p, ok := st.Profile(profileID)
	if !ok {
		ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
			ui.Text(tr("连接配置已被删除")).Style(hintStyle)
		})
		return
	}
	rt := st.Runtime(profileID)
	if rt.SelectedTopics == nil {
		rt.SelectedTopics = ui.NewSet[string]()
	}
	selected := rt.SelectedTopics
	sel := newListSelection(selected)
	healthFilter := st.TopicHealthFilterFor(profileID)
	lifecycleFilter := ui.NewSignal("")
	exporting := ui.NewSignal(false)
	query := ui.NewSignal("")
	selectedCount := ui.NewMemoFunc(func() int {
		n := 0
		for _, t := range topicsForProfile(st, profileID) {
			if selected.Has(t.Name) {
				n++
			}
		}
		return n
	}, nil)
	filtered := ui.NewMemoFunc(func() []kafka.TopicSummary {
		all := topicsForProfile(st, profileID)
		if filter := strings.TrimSpace(healthFilter.Get()); filter != "" {
			all = filteredTopicSummaries(all, healthForProfile(st, profileID), filter)
		}
		if filter := strings.TrimSpace(lifecycleFilter.Get()); filter != "" {
			lifecycles := rt.TopicLifecycle.Get()
			kept := make([]kafka.TopicSummary, 0, len(all))
			for _, topic := range all {
				if diag, ok := lifecycles[topic.Name]; ok && diag.MatchesFilter(filter) {
					kept = append(kept, topic)
				}
			}
			all = kept
		}
		q := strings.ToLower(strings.TrimSpace(query.Get()))
		if q == "" {
			return all
		}
		out := make([]kafka.TopicSummary, 0, len(all))
		for _, t := range all {
			if state.ContainsFold(t.Name, q) {
				out = append(out, t)
			}
		}
		return out
	}, nil)
	visibleNames := func() []string { return topicListNames(filtered.Peek()) }
	openTopic := func(name string) {
		c := ui.Current()
		st.OpenTopicTabFor(c, profileID, name)
		requestSidebarLocate(st, profileID, state.TabTopic, name)
	}
	exportSelected := func() {
		exportTopicsXLSX(st, ui.Current(), profileID,
			selectedTopicsFor(st, profileID, selected), "selected", exporting)
	}
	exportAll := func() {
		all := append([]kafka.TopicSummary(nil), topicsForProfile(st, profileID)...)
		exportTopicsXLSX(st, ui.Current(), profileID, all, "all", exporting)
	}
	buildMenu := func(m *ui.Menu, name string) {
		if name != "" {
			m.Item(tr("打开 Topic 详情")).OnClick(func() { openTopic(name) })
			m.Item(tr("复制 Topic 名称")).OnClick(func() {
				c := ui.Current()
				c.WriteClipboard(name)
				c.Toast(tr("已复制 Topic 名称"))
			})
			m.Separator()
		}
		m.Item(tr("全选")).OnClick(func() { sel.selectAll(visibleNames()) })
		m.Item(tr("清空选择")).Disabled(selectedCount.Peek() == 0).OnClick(func() { sel.clear() })
		m.Separator()
		m.Item(tr("导出已选中数据到XLSX")).Disabled(selectedCount.Peek() == 0 || exporting.Peek()).OnClick(exportSelected)
		m.Item(tr("导出全部数据到XLSX")).Disabled(exporting.Peek()).OnClick(exportAll)
	}
	// Cmd/Ctrl+A selects every row currently visible in the list; MyGo skips
	// this shortcut while a text field (such as the search box) takes the key.
	ui.Shortcut(ui.Cmd, ui.KeyA, func() { sel.selectAll(visibleNames()) })

	ui.Column().Style(fillCol).Label(tr("全部 Topics 列表")).Children(func() {
		ui.Row().Style(topBar).Children(func() {
			ui.Text(tr("全部 Topics")).Style(pageTitle)
			ui.Text(profileTopTitle(st, p)).Style(small, muted, s.SingleLine(true), s.MaxWidth(240)).Tooltip(profileTooltipText(p))
			envBadge(p)
			if p.ReadOnly {
				readOnlyBadge()
			} else {
				writableBadge()
			}
			ui.Text(func() string {
				return fmt.Sprintf(tr("共 %d 个 Topic"), len(filtered.Get()))
			}).Style(hintStyle)
			ui.Text(func() string {
				return fmt.Sprintf(tr("已选 %d 个"), selectedCount.Get())
			}).Style(hintStyle)
			ui.Spacer()
			ui.Show(rt.TopicsLoading, func() { ui.Spinner().Style(s.Width(14), s.Height(14)) })
			ui.Button(tr("刷新")).Style(secondaryBtn).Disabled(func() bool { return rt.TopicsLoading.Get() }).OnClick(func() {
				st.RefreshTopicsFor(ui.Current(), profileID)
			})
			ui.Button(tr("导出")).Style(secondaryBtn).Disabled(func() bool {
				return exporting.Get() || len(topicsForProfile(st, profileID)) == 0
			}).PopoverMenuButton(func(m *ui.Menu) {
				m.Item(tr("导出已选中数据到XLSX")).Disabled(selectedCount.Peek() == 0 || exporting.Peek()).OnClick(exportSelected)
				m.Item(tr("导出全部数据到XLSX")).Disabled(exporting.Peek()).OnClick(exportAll)
			})
		})
		ui.Row().Style(s.Padding(space2, space4, space2, space4), s.Gap(space2), s.Align(s.Center), s.Wrap(true)).Children(func() {
			ui.SearchField(query).Placeholder(tr("搜索 Topic 主题…")).Label(tr("过滤全部 Topic")).Style(
				s.Width(s.Fill), s.MinHeight(28), s.FontSize(fs(fontBody)),
			)
			ui.Dynamic(func() {
				filter := strings.TrimSpace(healthFilter.Get())
				if filter == "" {
					return
				}
				pill(topicAnomalyKindLabel(filter), "warning")
				ui.Button(tr("清除筛选")).Label(tr("清除异常筛选")).Style(chipBtn).OnClick(func() {
					healthFilter.Set("")
				})
			})
		})
		ui.Row().Style(s.Padding(0, space4, space2, space4), s.Gap(space1), s.Align(s.Center), s.Wrap(true)).Children(func() {
			ui.Text(tr("生命周期巡检")).Style(tiny, muted, s.NoShrink(true))
			ui.Dynamic(func() {
				active := strings.TrimSpace(lifecycleFilter.Get())
				counts := map[string]int{}
				for _, diag := range rt.TopicLifecycle.Get() {
					for _, key := range kafka.TopicLifecycleFilters {
						if diag.MatchesFilter(key) {
							counts[key]++
						}
					}
				}
				labels := map[string]string{
					kafka.TopicLifecycleEmpty:       tr("空 Topic"),
					kafka.TopicLifecycleCold:        tr("冷 Topic"),
					kafka.TopicLifecycleReplication: tr("副本数偏离"),
					kafka.TopicLifecyclePolicy:      tr("策略/保留异常"),
				}
				btnStyle := chipBtn
				if active == "" {
					btnStyle = chipBtnActive
				}
				ui.Button(fmt.Sprintf(tr("全部 %d"), len(rt.TopicLifecycle.Get()))).Label(tr("显示全部 Topic")).Style(btnStyle).OnClick(func() {
					lifecycleFilter.Set("")
				})
				for _, key := range kafka.TopicLifecycleFilters {
					k := key
					count := counts[k]
					if count == 0 && active != k {
						continue
					}
					label := fmt.Sprintf("%s %d", labels[k], count)
					style := chipBtn
					if active == k {
						style = chipBtnActive
					}
					ui.Button(label).Label(tr("按生命周期筛选：") + label).Style(style).Tooltip(tr("点击筛选，再次点击清除")).OnClick(func() {
						if lifecycleFilter.Peek() == k {
							lifecycleFilter.Set("")
						} else {
							lifecycleFilter.Set(k)
						}
					})
				}
				ui.Show(rt.TopicLifecycleLoading, func() {
					ui.Spinner().Style(s.Width(12), s.Height(12))
				})
				ui.Show(func() bool { return rt.TopicLifecycleErr.Get() != "" }, func() {
					msg := rt.TopicLifecycleErr.Peek()
					ui.Text(tr("冷 Topic 检测不可用：")+msg).Style(tiny, muted, s.SingleLine(true)).Tooltip(msg)
				})
			})
		})
		ui.Box().Style(s.Padding(0, space4, 0, space4)).Children(func() {
			errorBanner(func() string { return topicsErrorForProfile(st, profileID) })
		})
		ui.Box().Style(s.Padding(space1, space4, space3, space4), s.Grow(1), s.MinHeight(0)).Children(func() {
			ui.Show(func() bool { return rt.TopicsLoading.Get() && len(topicsForProfile(st, profileID)) == 0 }, func() {
				ui.Row().Style(s.Padding(space3), s.Gap(space2), s.Align(s.Center)).Children(func() {
					ui.Spinner().Style(s.Width(14), s.Height(14))
					ui.Text(tr("加载中…")).Style(hintStyle)
				})
			})
			ui.Show(func() bool {
				return len(topicsForProfile(st, profileID)) == 0 && !rt.TopicsLoading.Get() && topicsErrorForProfile(st, profileID) == ""
			}, func() {
				ui.Box().Style(s.Padding(space3)).Children(func() {
					ui.Text(tr("还没有 Topic")).Style(hintStyle)
				})
			})
			ui.Show(func() bool {
				return len(topicsForProfile(st, profileID)) > 0 && len(filtered.Get()) == 0
			}, func() {
				ui.Box().Style(s.Padding(space3)).Children(func() {
					ui.Text(tr("没有匹配的 Topic")).Style(hintStyle)
				})
			})
			ui.Show(func() bool { return len(filtered.Get()) > 0 }, func() {
				ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(s.Fill)).ContextMenu(func(m *ui.Menu) {
					buildMenu(m, "")
				}).Children(func() {
					ui.Column().Style(s.Width(s.Fill), s.Height(s.Fill)).Children(func() {
						ui.Row().Style(s.Padding(space1, space2), s.Gap(space1), s.Align(s.Center),
							s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border)).Children(func() {
							selectionBox(
								func() bool { return sel.allSelected(visibleNames()) },
								func() bool { return sel.someSelected(visibleNames()) && !sel.allSelected(visibleNames()) },
								tr("全选当前列表"),
								func() { sel.toggleAll(visibleNames()) },
							)
							ui.Text(tr("全选")).Style(small, muted)
						})
						ui.ScrollView().Style(s.Width(s.Fill), s.Grow(1), s.MinHeight(0), s.Padding(space1), s.Gap(space0)).Children(func() {
							ui.For(filtered, func(t kafka.TopicSummary) string { return t.Name }, func(t kafka.TopicSummary) {
								topic := t
								name := topic.Name
								rowSelected := func() bool { return selected.Has(name) }
								onSelect := func() {
									sel.click(visibleNames(), name, ui.Current().Modifiers())
								}
								ui.Row().Style(clickRow, s.Width(s.Fill), s.Padding(space1, space2), s.Justify(s.SpaceBetween),
									s.When(rowSelected, sidebarRowSelected)).
									Label(tr("打开 Topic ") + name).Tooltip(tr("点击打开该连接的 Topic 详情") + "：" + name).
									ContextMenu(func(m *ui.Menu) { buildMenu(m, name) }).
									OnClick(func() {
										if mods := ui.Current().Modifiers(); mods&(ui.Shift|ui.Cmd) != 0 {
											sel.click(visibleNames(), name, mods)
											return
										}
										openTopic(name)
									}).Children(func() {
									selectionCheckbox(selected, tr("选择 Topic ")+name, name, onSelect)
									ui.Row().Style(s.Align(s.Center), s.Gap(space1), s.Grow(1), s.MinWidth(0)).Children(func() {
										ui.Text(name).Style(s.Grow(1), small, s.FontWeight(s.Medium), s.SingleLine(true)).Tooltip(name)
										if topic.Internal {
											pill(tr("内部"), "")
										}
										ui.Dynamic(func() {
											diag, hasDiag := rt.TopicLifecycle.Get()[name]
											if !hasDiag {
												return
											}
											if diag.Empty {
												pill(tr("空"), "")
											}
											if diag.Cold {
												pill(tr("冷"), "warning")
											}
											if diag.ReplicationDeviation {
												pill(tr("副本偏离"), "warning").Tooltip(fmt.Sprintf(tr("副本数 %d，集群默认 %d"), diag.ReplicationFactor, diag.ClusterDefaultRF))
											}
											if diag.PolicyIssue != "" {
												pill(tr("策略异常"), "warning").Tooltip(state.TopicPolicyIssueLabel(diag))
											}
										})
									})
									ui.Text(fmt.Sprintf(tr("%d 分区"), topic.PartitionCount)).Style(tiny, muted, s.NoWrap(true), s.Width(88), s.Align(s.End))
									ui.Text(fmt.Sprintf(tr("%s 条消息"), formatCount(topic.MessageCount))).Style(tiny, muted, s.NoWrap(true), s.Width(112), s.Align(s.End))
									ui.Icon(iconChevronRight).Style(s.Width(12), s.Height(12), s.TextColor(s.Palette.TextMuted), s.NoShrink(true))
								})
							})
						})
					})
				})
			})
		})
	})
}

// GroupsListView renders the all-consumer-groups overview of one explicit
// connection. Rows only read that profile's groups and clicking a row opens
// the consumer-group detail tab belonging to the same connection.
func GroupsListView(st *state.AppState, tab state.WorkspaceTab) {
	profileID := tab.ProfileID
	p, ok := st.Profile(profileID)
	if !ok {
		ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
			ui.Text(tr("连接配置已被删除")).Style(hintStyle)
		})
		return
	}
	rt := st.Runtime(profileID)
	gd := rt.Groups
	if rt.SelectedGroups == nil {
		rt.SelectedGroups = ui.NewSet[string]()
	}
	selectedGroups := rt.SelectedGroups
	sel := newListSelection(selectedGroups)
	exportingGroups := ui.NewSignal(false)
	query := ui.NewSignal("")
	selectedGroupCount := ui.NewMemoFunc(func() int {
		n := 0
		for _, g := range groupsFor(gd, profileID) {
			if selectedGroups.Has(g.Group) {
				n++
			}
		}
		return n
	}, nil)
	filtered := ui.NewMemoFunc(func() []kafka.GroupSummary {
		all := groupsFor(gd, profileID)
		q := strings.ToLower(strings.TrimSpace(query.Get()))
		if q == "" {
			return all
		}
		out := make([]kafka.GroupSummary, 0, len(all))
		for _, g := range all {
			if state.ContainsFold(g.Group, q) {
				out = append(out, g)
			}
		}
		return out
	}, nil)
	visibleNames := func() []string { return groupListNames(filtered.Peek()) }
	openGroup := func(name string) {
		c := ui.Current()
		st.OpenGroupsTabFor(c, profileID, name)
		requestSidebarLocate(st, profileID, state.TabGroups, name)
	}
	exportSelected := func() {
		exportGroupsXLSX(st, ui.Current(), profileID,
			selectedGroupsFor(gd, profileID, selectedGroups), "selected", exportingGroups)
	}
	exportAll := func() {
		all := append([]kafka.GroupSummary(nil), groupsFor(gd, profileID)...)
		exportGroupsXLSX(st, ui.Current(), profileID, all, "all", exportingGroups)
	}
	buildMenu := func(m *ui.Menu, name string) {
		if name != "" {
			m.Item(tr("打开消费组详情")).OnClick(func() { openGroup(name) })
			m.Item(tr("复制消费组 ID")).OnClick(func() {
				c := ui.Current()
				c.WriteClipboard(name)
				c.Toast(tr("已复制消费组 ID"))
			})
			m.Separator()
		}
		m.Item(tr("全选")).OnClick(func() { sel.selectAll(visibleNames()) })
		m.Item(tr("清空选择")).Disabled(selectedGroupCount.Peek() == 0).OnClick(func() { sel.clear() })
		m.Separator()
		m.Item(tr("导出已选中数据到XLSX")).Disabled(selectedGroupCount.Peek() == 0 || exportingGroups.Peek()).OnClick(exportSelected)
		m.Item(tr("导出全部数据到XLSX")).Disabled(exportingGroups.Peek()).OnClick(exportAll)
	}
	ui.Shortcut(ui.Cmd, ui.KeyA, func() { sel.selectAll(visibleNames()) })

	ui.Column().Style(fillCol).Label(tr("全部消费组列表")).Children(func() {
		ui.Row().Style(topBar).Children(func() {
			ui.Text(tr("全部消费组")).Style(pageTitle)
			ui.Text(profileTopTitle(st, p)).Style(small, muted, s.SingleLine(true), s.MaxWidth(240)).Tooltip(profileTooltipText(p))
			envBadge(p)
			if p.ReadOnly {
				readOnlyBadge()
			} else {
				writableBadge()
			}
			ui.Text(func() string {
				return fmt.Sprintf(tr("共 %d 个消费组"), len(filtered.Get()))
			}).Style(hintStyle)
			ui.Text(func() string {
				return fmt.Sprintf(tr("已选 %d 个"), selectedGroupCount.Get())
			}).Style(hintStyle)
			ui.Spacer()
			ui.Show(gd.Loading, func() { ui.Spinner().Style(s.Width(14), s.Height(14)) })
			ui.Button(tr("刷新")).Style(secondaryBtn).Disabled(func() bool { return gd.Loading.Get() }).OnClick(func() {
				st.LoadGroupsFor(ui.Current(), profileID)
			})
			ui.Button(tr("导出")).Style(secondaryBtn).Disabled(func() bool {
				return exportingGroups.Get() || len(groupsFor(gd, profileID)) == 0
			}).PopoverMenuButton(func(m *ui.Menu) {
				m.Item(tr("导出已选中数据到XLSX")).Disabled(selectedGroupCount.Peek() == 0 || exportingGroups.Peek()).OnClick(exportSelected)
				m.Item(tr("导出全部数据到XLSX")).Disabled(exportingGroups.Peek()).OnClick(exportAll)
			})
		})
		ui.Row().Style(s.Padding(space2, space4, space2, space4), s.Gap(space2), s.Align(s.Center)).Children(func() {
			ui.SearchField(query).Placeholder(tr("搜索消费组 ID…")).Label(tr("过滤全部消费组")).Style(
				s.Width(s.Fill), s.MinHeight(28), s.FontSize(fs(fontBody)),
			)
		})
		ui.Box().Style(s.Padding(0, space4, 0, space4)).Children(func() {
			errorBanner(func() string { return gd.Err.Get() })
		})
		ui.Box().Style(s.Padding(space1, space4, space3, space4), s.Grow(1), s.MinHeight(0)).Children(func() {
			ui.Show(func() bool { return gd.Loading.Get() && len(groupsFor(gd, profileID)) == 0 }, func() {
				ui.Row().Style(s.Padding(space3), s.Gap(space2), s.Align(s.Center)).Children(func() {
					ui.Spinner().Style(s.Width(14), s.Height(14))
					ui.Text(tr("加载中…")).Style(hintStyle)
				})
			})
			ui.Show(func() bool {
				return gd.Loaded.Get() && len(groupsFor(gd, profileID)) == 0 && gd.Err.Get() == ""
			}, func() {
				ui.Box().Style(s.Padding(space3)).Children(func() {
					ui.Text(tr("还没有消费组")).Style(hintStyle)
				})
			})
			ui.Show(func() bool {
				return len(groupsFor(gd, profileID)) > 0 && len(filtered.Get()) == 0
			}, func() {
				ui.Box().Style(s.Padding(space3)).Children(func() {
					ui.Text(tr("没有匹配的消费组")).Style(hintStyle)
				})
			})
			ui.Show(func() bool { return len(filtered.Get()) > 0 }, func() {
				ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(s.Fill)).ContextMenu(func(m *ui.Menu) {
					buildMenu(m, "")
				}).Children(func() {
					ui.Column().Style(s.Width(s.Fill), s.Height(s.Fill)).Children(func() {
						ui.Row().Style(s.Padding(space1, space2), s.Gap(space1), s.Align(s.Center),
							s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border)).Children(func() {
							selectionBox(
								func() bool { return sel.allSelected(visibleNames()) },
								func() bool { return sel.someSelected(visibleNames()) && !sel.allSelected(visibleNames()) },
								tr("全选当前列表"),
								func() { sel.toggleAll(visibleNames()) },
							)
							ui.Text(tr("全选")).Style(small, muted)
						})
						ui.ScrollView().Style(s.Width(s.Fill), s.Grow(1), s.MinHeight(0), s.Padding(space1), s.Gap(space0)).Children(func() {
							ui.For(filtered, func(g kafka.GroupSummary) string { return g.Group }, func(g kafka.GroupSummary) {
								group := g
								name := group.Group
								rowSelected := func() bool { return selectedGroups.Has(name) }
								onSelect := func() {
									sel.click(visibleNames(), name, ui.Current().Modifiers())
								}
								ui.Row().Style(clickRow, s.Width(s.Fill), s.Padding(space1, space2), s.Justify(s.SpaceBetween),
									s.When(rowSelected, sidebarRowSelected)).
									Label(tr("打开消费组 ") + name).Tooltip(tr("点击打开该连接的消费组详情") + "：" + name).
									ContextMenu(func(m *ui.Menu) { buildMenu(m, name) }).
									OnClick(func() {
										if mods := ui.Current().Modifiers(); mods&(ui.Shift|ui.Cmd) != 0 {
											sel.click(visibleNames(), name, mods)
											return
										}
										openGroup(name)
									}).Children(func() {
									selectionCheckbox(selectedGroups, tr("选择消费组 ")+name, name, onSelect)
									toneDot(stateTone(group.State))
									ui.Text(name).Style(s.Grow(1), small, s.FontWeight(s.Medium), s.SingleLine(true)).Tooltip(name)
									if group.State != "" {
										pill(group.State, stateTone(group.State))
									}
									ui.Text(fmt.Sprintf(tr("%d 成员"), group.Members)).Style(tiny, muted, s.NoWrap(true), s.Width(72), s.Align(s.End))
									ui.Text(fmt.Sprintf(tr("Lag %s"), formatCount(group.TotalLag))).Style(tiny, muted, s.NoWrap(true), s.Width(96), s.Align(s.End))
									ui.Icon(iconChevronRight).Style(s.Width(12), s.Height(12), s.TextColor(s.Palette.TextMuted), s.NoShrink(true))
								})
							})
						})
					})
				})
			})
		})
	})
}
