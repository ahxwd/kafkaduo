// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// commandItem is one result in the command palette.
type commandItem struct {
	Key    string
	Kind   string
	Title  string
	Detail string
	Search string
	Run    func()
}

// commandPaletteItems builds the current palette result list. It reads
// signals directly (through Peek) so callers can invoke it from both render
// code and the input's key handler.
func commandPaletteItems(st *state.AppState, sidebarCollapsed *ui.Signal[bool], query string) []commandItem {
	if st == nil {
		return nil
	}
	q := strings.ToLower(strings.TrimSpace(query))
	terms := strings.Fields(q)
	match := func(hay string) bool {
		hay = strings.ToLower(hay)
		for _, term := range terms {
			if !strings.Contains(hay, term) {
				return false
			}
		}
		return true
	}
	add := func(items *[]commandItem, it commandItem) {
		it.Search = it.Kind + "\n" + it.Title + "\n" + it.Detail
		if match(it.Search) {
			*items = append(*items, it)
		}
	}
	limit := func(n int) int {
		if q == "" {
			return n
		}
		return 50
	}
	var items []commandItem

	// Global actions.
	actionItems := []commandItem{
		{Key: "action:settings", Kind: tr("操作"), Title: tr("打开设置"), Detail: tr("外观、语言、监控与更新"),
			Run: func() { openSettingsPage(st) }},
		{Key: "action:governance", Kind: tr("操作"), Title: tr("批量连接治理"), Detail: tr("属性、重命名、连通性与模板"),
			Run: func() { openGovernance(st, &governanceRequest{}) }},
		{Key: "action:new-connection", Kind: tr("操作"), Title: tr("新建连接"), Detail: tr("创建 Kafka 连接配置"),
			Run: func() {
				p := kafka.NewProfile()
				shellFor(st).editing.Set(&p)
			}},
	}
	if sidebarCollapsed != nil {
		actionItems = append(actionItems, commandItem{
			Key: "action:sidebar", Kind: tr("操作"), Title: tr("切换侧边栏"), Detail: tr("折叠或展开左侧连接树"),
			Run: func() { sidebarCollapsed.Set(!sidebarCollapsed.Peek()) },
		})
	}
	for i, it := range actionItems {
		if i >= limit(len(actionItems)) {
			break
		}
		add(&items, it)
	}

	// Open workspace tabs.
	if q != "" || len(st.Tabs.Peek()) > 0 {
		for i, tab := range st.Tabs.Peek() {
			if i >= limit(5) {
				break
			}
			tab := tab
			detail := tabKindLabel(tab.Kind)
			if p, ok := st.Profile(tab.ProfileID); ok {
				detail += " · " + p.Name
			}
			add(&items, commandItem{
				Key: "tab:" + tab.ID, Kind: tabKindLabel(tab.Kind), Title: tab.Title, Detail: detail,
				Run: func() { selectWorkspaceTab(st, sidebarCollapsed, tab.ID) },
			})
		}
	}

	// Connections.
	for i, p := range st.Profiles.Peek() {
		if i >= limit(8) {
			break
		}
		p := p
		detail := profileTopTitle(st, p)
		status := ""
		switch st.ConnStateOf(p.ID).Status {
		case state.StatusConnected:
			status = tr("已连接")
		case state.StatusConnecting:
			status = tr("连接中…")
		case state.StatusError:
			status = tr("连接失败")
		default:
			status = tr("未连接")
		}
		add(&items, commandItem{
			Key: "profile:" + p.ID, Kind: tr("连接"), Title: p.Name, Detail: detail + " · " + status,
			Run: func() {
				c := ui.Current()
				if st.ConnStateOf(p.ID).Status == state.StatusConnected {
					st.OpenBrokersTabFor(c, p.ID)
					if tab, ok := st.TabByID("brokers:" + p.ID); ok && st.ActiveTabID.Peek() == tab.ID {
						locateSidebarForTab(st, tab)
					}
					return
				}
				st.ConnectProfile(c, p.ID)
				requestSidebarLocate(st, p.ID, sidebarLocateCluster, "")
			},
		})
	}

	// Topics and consumer groups of the active profile.
	if id := st.ActiveProfileID.Peek(); id != "" {
		if p, ok := st.Profile(id); ok {
			if st.ConnStateOf(id).Status == state.StatusConnected {
				for i, topic := range topicsForProfile(st, id) {
					if i >= limit(6) {
						break
					}
					name := topic.Name
					add(&items, commandItem{
						Key: "topic:" + id + ":" + name, Kind: "Topic", Title: name,
						Detail: p.Name + " · " + tr("分区") + " " + itoa(topic.PartitionCount),
						Run: func() {
							st.OpenTopicTabFor(ui.Current(), id, name)
							requestSidebarLocate(st, id, state.TabTopic, name)
						},
					})
				}
				gd := st.Runtime(id).Groups
				for i, group := range groupsFor(gd, id) {
					if i >= limit(6) {
						break
					}
					name := group.Group
					add(&items, commandItem{
						Key: "group:" + id + ":" + name, Kind: tr("消费组"), Title: name,
						Detail: p.Name + " · Lag " + formatCount(group.TotalLag),
						Run: func() {
							st.OpenGroupsTabFor(ui.Current(), id, name)
							requestSidebarLocate(st, id, state.TabGroups, name)
						},
					})
				}
			}
		}
	}
	if q != "" && len(items) > 40 {
		items = items[:40]
	}
	return items
}

// commandPaletteOverlay renders the Cmd/Ctrl+K quick switcher: fuzzy-free
// substring search across actions, open tabs, connections, active-profile
// Topics and consumer groups, with arrow-key navigation and Enter to run.
func commandPaletteOverlay(st *state.AppState, sidebarCollapsed *ui.Signal[bool]) {
	shell := shellFor(st)
	if shell == nil || shell.paletteOpen == nil {
		return
	}
	ui.Show(shell.paletteOpen, func() {
		ui.Watch(shell.paletteQuery.Get, func(q, prev string) {
			if q != prev {
				shell.paletteIndex.Set(0)
			}
		})
		ui.Overlay(func() {
			ui.Box().Style(
				s.Position(s.Absolute), s.Left(0), s.Right(0), s.Top(0), s.Bottom(statusBarHeight),
				s.Background(s.RGBA(0, 0, 0, 0.28)),
			).OnPointer(func(ev ui.PointerEvent) {
				if ev.Kind == ui.PointerPress {
					shell.paletteOpen.Set(false)
				}
			})
			ui.Column().Style(
				s.Position(s.Absolute), s.Left(0), s.Right(0), s.Top(64), s.Align(s.Center),
			).Children(func() {
				ui.Column().Style(
					s.Width(600), s.MaxWidth(600), s.Padding(space3), s.Gap(space2), s.Radius(radiusLg),
					s.Background(s.Palette.Background), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
					s.Shadow(s.BoxShadow{Y: 10, Blur: 28, Color: s.RGBA(0, 0, 0, 0.28)}),
				).Label(tr("命令面板")).OnClick(func() {}).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
						ui.Text(tr("命令面板")).Style(cardTitle)
						ui.Text(primaryShortcutModifier()+"+K").Style(tiny, muted)
						ui.Spacer()
						ui.Text(tr("↑↓ 选择 · Enter 执行 · Esc 关闭")).Style(hintStyle)
						ui.Button("×").Label(tr("关闭命令面板")).Tooltip(tr("关闭")).Style(sidebarIconBtn).OnClick(func() {
							shell.paletteOpen.Set(false)
						})
					})
					ui.TextInput(shell.paletteQuery).Placeholder(tr("搜索连接 / Topic / 消费组 / 标签 / 操作…")).
						OnTextKey(func(k ui.TextKey) bool {
							items := commandPaletteItems(st, sidebarCollapsed, shell.paletteQuery.Peek())
							n := len(items)
							switch k.Key {
							case ui.KeyEscape:
								shell.paletteOpen.Set(false)
								return true
							case ui.KeyDown:
								if n > 0 {
									shell.paletteIndex.Set((shell.paletteIndex.Peek() + 1) % n)
								}
								return true
							case ui.KeyUp:
								if n > 0 {
									idx := shell.paletteIndex.Peek() - 1
									if idx < 0 {
										idx = n - 1
									}
									shell.paletteIndex.Set(idx)
								}
								return true
							case ui.KeyEnter:
								if n > 0 {
									idx := clampInt(shell.paletteIndex.Peek(), 0, n-1)
									run := items[idx].Run
									shell.paletteOpen.Set(false)
									if run != nil {
										run()
									}
								}
								return true
							}
							return false
						}).OnSubmit(func() {
						items := commandPaletteItems(st, sidebarCollapsed, shell.paletteQuery.Peek())
						if len(items) == 0 {
							return
						}
						idx := clampInt(shell.paletteIndex.Peek(), 0, len(items)-1)
						run := items[idx].Run
						shell.paletteOpen.Set(false)
						if run != nil {
							run()
						}
					}).Label(tr("命令面板搜索")).AutoFocus().Style(s.Width(s.Fill), s.MinHeight(32))
					ui.Dynamic(func() {
						items := commandPaletteItems(st, sidebarCollapsed, shell.paletteQuery.Get())
						if len(items) == 0 {
							ui.Text(tr("没有匹配的结果")).Style(hintStyle, s.Padding(space2, space0))
							return
						}
						cur := shell.paletteIndex.Get()
						if cur < 0 || cur >= len(items) {
							cur = 0
						}
						maxH := float32(400)
						if size := ui.Current().Size().Get(); size.Height > 0 {
							if avail := size.Height - 64 - statusBarHeight - 140; avail < maxH {
								maxH = avail
							}
							if maxH < 140 {
								maxH = 140
							}
						}
						ui.ScrollView().Style(s.Width(s.Fill), s.MaxHeight(maxH), s.Gap(space0)).Children(func() {
							ui.For(items, func(it commandItem) string { return it.Key }, func(it commandItem) {
								item := it
								idx := cur
								for i := range items {
									if items[i].Key == item.Key {
										idx = i
										break
									}
								}
								rowStyle := s.Of(clickRow, s.Padding(space1, space2), s.Gap(space2), s.Align(s.Center))
								if idx == cur {
									rowStyle = s.Of(rowStyle, sidebarRowSelected)
								}
								ui.Row().Style(rowStyle).Label(trf("执行 %s", item.Title)).OnClick(func() {
									shell.paletteOpen.Set(false)
									if item.Run != nil {
										item.Run()
									}
								}).Children(func() {
									pill(item.Kind, "")
									ui.Column().Style(s.Grow(1), s.MinWidth(0), s.Gap(0)).Children(func() {
										ui.Text(item.Title).Style(small, s.FontWeight(s.Medium), s.SingleLine(true)).Tooltip(item.Title)
										if item.Detail != "" {
											ui.Text(item.Detail).Style(tiny, muted, s.SingleLine(true)).Tooltip(item.Detail)
										}
									})
									ui.Text("↵").Style(tiny, muted)
								})
							})
						})
					})
				})
			})
		})
	})
}
