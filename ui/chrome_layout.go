// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"runtime"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// Window chrome metrics. The guard border sits at the very top of the window
// (y = 0) and the merged chrome / tab row sits directly below it.
const (
	guardBorderHeight      float32 = 4
	chromeRowHeight        float32 = 38
	windowMinChromeWidth   float32 = 1040
	macTrafficLightReserve float32 = 72
	winCaptionReserve      float32 = 138
	statusAnchorSize       float32 = 24
	statusBarContentHeight float32 = 28
)

// chromeGOOS is the platform the chrome layout follows. Tests override it to
// exercise the macOS and Windows/Linux layouts on any host.
var chromeGOOS = func() string { return runtime.GOOS }

// chromeLayoutSlots are the reserved window-control slots of the merged top
// row. Leading is the traffic-light safe width on macOS (left); Trailing is
// the native caption-button safe width on Windows/Linux (right). When the host
// reports no metrics (headless tests, first frame, full screen fallback) the
// conservative defaults keep every control clear of the title-bar actions and
// the tab strip.
type chromeLayoutSlots struct {
	Platform string
	Height   float32
	Leading  float32
	Trailing float32
	Fallback bool
}

func chromeLayoutSlotsFor(platform string, bar ui.TitleBar) chromeLayoutSlots {
	h := bar.Height
	if h < chromeRowHeight {
		h = chromeRowHeight
	}
	slots := chromeLayoutSlots{Platform: platform, Height: h}
	if platform == "darwin" {
		leading := bar.Left
		if leading < 64 || leading > 110 {
			leading = macTrafficLightReserve
			slots.Fallback = true
		}
		trailing := bar.Right
		if trailing < 0 {
			trailing = 0
		}
		slots.Leading = leading
		slots.Trailing = trailing
		return slots
	}
	// Windows and Linux reserve the native caption buttons at the top right.
	trailing := bar.Right
	if trailing < 112 {
		trailing = winCaptionReserve
		slots.Fallback = true
	}
	if trailing > 220 {
		trailing = 220
	}
	slots.Leading = 0
	slots.Trailing = trailing
	return slots
}

// envGuardBorder renders the environment guard line at the top of the
// right-hand workspace (below the merged chrome row), spanning only the
// workspace pane. Keeping it out of the window-control row avoids clashing
// with the traffic-light / caption button colors on every platform.
func envGuardBorder(st *state.AppState) {
	ui.Dynamic(func() {
		hex := ""
		if p, ok := st.ActiveProfile(); ok {
			hex = p.EffectiveEnvColorHex()
		}
		style := s.Of(
			s.Width(s.Fill), s.Height(guardBorderHeight), s.MinHeight(guardBorderHeight),
			s.NoShrink(true), s.Background(s.Transparent),
		)
		if hex != "" {
			style = s.Of(style, s.Background(s.Hex(hex)))
		} else {
			style = s.Of(style, s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border.Alpha(0.45)))
		}
		ui.Box().Style(style).Label(tr("环境警戒边框"))
	})
}

// topChromeRow is the single merged window-control / sidebar-action / tab row
// at the top of the window (y = 0). It spans the full window width and leaves
// the window-control slots clear on every platform.
func topChromeRow(st *state.AppState, sidebarCollapsed *ui.Signal[bool]) {
	c := ui.Current()
	bar := c.TitleBar()
	shell := shellFor(st)
	ui.Row().DragWindow().Style(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(0),
		s.Width(s.Fill), s.Height(chromeRowHeight), s.MinHeight(chromeRowHeight), s.NoShrink(true),
		s.Background(s.Palette.Surface),
		s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border.Alpha(0.50)),
		s.Dynamic(func() s.Attr {
			slots := chromeLayoutSlotsFor(chromeGOOS(), bar.Get())
			return s.Of(
				s.Height(slots.Height), s.MinHeight(slots.Height),
				s.Padding(0, slots.Trailing, 0, 0),
			)
		}),
	).Children(func() {
		if chromeGOOS() == "darwin" {
			// macOS keeps AppKit's native traffic lights over the hidden title
			// bar; leave their leading slot empty so sidebar actions and tabs
			// start to the right of the system controls.
			ui.Box().Style(
				s.Direction(s.Horizontal), s.Align(s.Center), s.Justify(s.Start),
				s.Padding(0, 0, 0, space2), s.NoShrink(true),
				s.Dynamic(func() s.Attr {
					slots := chromeLayoutSlotsFor(chromeGOOS(), bar.Get())
					return s.Of(s.Width(slots.Leading), s.MinWidth(slots.Leading), s.Height(slots.Height))
				}),
			)
		}
		sidebarChromeActions(st, sidebarCollapsed, shell)
		ui.Box().Style(
			s.Width(1), s.Height(18), s.Background(s.Palette.Border.Alpha(0.45)), s.NoShrink(true),
		)
		ui.Box().Style(
			s.Grow(1), s.MinWidth(0), s.Height(s.Fill), s.Overflow(s.Clip),
		).Children(func() {
			chromeTabStrip(st, sidebarCollapsed)
		})
	})
}

// sidebarChromeActions are the compact sidebar actions hosted in the merged
// top row: new connection and the sidebar collapse / expand toggle. Folder
// creation lives at the bottom of the sidebar itself so it disappears with
// the sidebar and never needs a modal dialog. Search is the inline field at
// the top of the sidebar (no duplicated magnifier button here).
func sidebarChromeActions(st *state.AppState, sidebarCollapsed *ui.Signal[bool], shell *shellState) {
	ui.Row().Style(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space0),
		s.Padding(0, space2, 0, space1), s.NoShrink(true),
	).Children(func() {
		ui.Button("").Label(tr("新建连接")).Tooltip(tr("新建连接")).Style(sidebarIconBtn).OnClick(func() {
			p := kafka.NewProfile()
			shell.editing.Set(&p)
		}).Children(func() {
			ui.Icon(iconPlus).Style(s.Width(14), s.Height(14))
		})
		ui.Show(func() bool { return !sidebarCollapsed.Get() }, func() {
			ui.Button("").Label(tr("收起侧边栏")).Tooltip(tr("收起侧边栏，让工作区使用全部宽度")).Style(sidebarIconBtn).
				OnClick(func() { sidebarCollapsed.Set(true) }).Children(func() {
				ui.Icon(iconSidebar).Style(s.Width(14), s.Height(14))
			})
		})
		ui.Show(sidebarCollapsed, func() {
			ui.Button("").Label(tr("展开侧边栏")).Tooltip(tr("展开侧边栏")).Style(sidebarIconBtn).
				OnClick(func() { sidebarCollapsed.Set(false) }).Children(func() {
				ui.Icon(iconSidebar).Style(s.Width(14), s.Height(14))
			})
		})
	})
}

// requestSidebarLocate asks the sidebar tree to reveal a connection, section
// or row.
func requestSidebarLocate(st *state.AppState, profileID, kind, name string) {
	if st == nil || profileID == "" {
		return
	}
	sh := shellFor(st)
	if sh == nil || sh.locate == nil {
		return
	}
	sh.locateSeq++
	sh.locate.Set(sidebarLocate{Seq: sh.locateSeq, ProfileID: profileID, Kind: kind, Name: name})
}

// locateSidebarForTab reveals the sidebar target of tab without switching the
// workspace tab.
func locateSidebarForTab(st *state.AppState, tab state.WorkspaceTab) {
	if st == nil || tab.ProfileID == "" {
		return
	}
	kind := tab.Kind
	name := ""
	switch tab.Kind {
	case state.TabTopic:
		name = tab.Topic
	case state.TabGroups:
		if gd := st.Runtime(tab.ProfileID).Groups; gd != nil {
			name = gd.SelectedGroup.Peek()
		}
	case state.TabBrokers:
		kind = sidebarLocateCluster
	case state.TabLogDirs:
		kind = sidebarLocateLogDirs
	case state.TabTopicsList:
		kind = sidebarLocateTopics
	case state.TabGroupsList:
		kind = sidebarLocateGroups
	}
	requestSidebarLocate(st, tab.ProfileID, kind, name)
}

// selectWorkspaceTab focuses a tab and asks the sidebar to reveal its target
// (Topic or consumer group). It is shared by the top tab strip and the
// status-bar "全部标签" quick switcher.
func selectWorkspaceTab(st *state.AppState, sidebarCollapsed *ui.Signal[bool], tabID string) {
	st.SelectTab(ui.Current(), tabID)
	tab, ok := st.TabByID(tabID)
	if !ok || tab.ProfileID == "" {
		return
	}
	if sidebarCollapsed != nil && sidebarCollapsed.Peek() {
		sidebarCollapsed.Set(false)
	}
	locateSidebarForTab(st, tab)
}

// tabGroup is one cluster group in the top tab strip. All tabs with the same
// ProfileID belong to the same group; groups keep the order in which their
// first tab was opened.
type tabGroup struct {
	ProfileID string
}

func groupWorkspaceTabs(tabs []state.WorkspaceTab) []tabGroup {
	seen := make(map[string]bool)
	groups := make([]tabGroup, 0)
	for _, t := range tabs {
		if seen[t.ProfileID] {
			continue
		}
		seen[t.ProfileID] = true
		groups = append(groups, tabGroup{ProfileID: t.ProfileID})
	}
	return groups
}

// workspaceTabGroupTitle resolves the visible cluster name of a tab group.
func workspaceTabGroupTitle(st *state.AppState, profileID string) string {
	if p, ok := st.Profile(profileID); ok {
		return profileTopTitle(st, p)
	}
	return tr("未知连接")
}

// selectWorkspaceTabGroup switches to a cluster group by focusing its newest
// tab, which also activates the group's cluster.
func selectWorkspaceTabGroup(st *state.AppState, sidebarCollapsed *ui.Signal[bool], profileID string) {
	target := ""
	for _, t := range st.Tabs.Peek() {
		if t.ProfileID == profileID {
			target = t.ID
		}
	}
	if target == "" {
		return
	}
	if st.ActiveProfileID.Peek() == profileID && st.ActiveTabID.Peek() == target {
		return
	}
	selectWorkspaceTab(st, sidebarCollapsed, target)
}

// chromeTabStrip renders the open workspace tabs inside the merged top row.
// Tabs are grouped by their cluster (ProfileID) so every open tab of one
// cluster sits in one bordered group; clicking any tab activates its cluster.
// The strip fills the available width with no horizontal scrollbar: tabs cap
// at 220 DIP, shrink down to a readable minimum when more tabs are opened, and
// are closed explicitly by the user to make room.
func chromeTabStrip(st *state.AppState, sidebarCollapsed *ui.Signal[bool]) {
	groups := ui.NewMemoFunc(func() []tabGroup {
		return groupWorkspaceTabs(st.Tabs.Get())
	}, nil)
	ui.Row().Style(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
		s.Width(s.Fill), s.Height(s.Fill), s.MinHeight(0),
		s.Padding(0, space1, 0, space1), s.Overflow(s.Clip),
	).Children(func() {
		ui.For(groups, func(g tabGroup) string { return "tabgroup:" + g.ProfileID }, func(g tabGroup) {
			profileID := g.ProfileID
			title := workspaceTabGroupTitle(st, profileID)
			groupTooltip := func() string {
				lines := []string{tr("标签组：") + workspaceTabGroupTitle(st, profileID)}
				if p, ok := st.Profile(profileID); ok {
					lines = append(lines, profileTooltipText(p))
				}
				lines = append(lines, tr("点击切换到该集群"))
				return strings.Join(lines, "\n")
			}
			dotStyle := s.Of(
				s.Width(6), s.Height(6), s.NoShrink(true), s.Radius(3),
				s.Background(s.Palette.BorderStrong),
			)
			if p, ok := st.Profile(profileID); ok {
				if hex := p.EffectiveEnvColorHex(); hex != "" {
					dotStyle = s.Of(dotStyle, s.Background(s.Hex(hex)))
				}
			}
			ui.Row().Style(
				tabGroupBox,
				s.When(func() bool { return st.ActiveProfileID.Get() == profileID }, tabGroupBoxActive),
			).Label(tr("标签组 ") + title).Tooltip(groupTooltip).Children(func() {
				ui.Row().Style(tabGroupHeaderBtn).Label(tr("切换到集群 ") + title).Tooltip(groupTooltip).
					OnClick(func() { selectWorkspaceTabGroup(st, sidebarCollapsed, profileID) }).Children(func() {
					ui.Box().Style(dotStyle)
					ui.Text(title).Style(
						s.FontSize(fs(fontCaption)), s.FontWeight(s.Medium), s.TextColor(s.Palette.TextMuted),
						s.SingleLine(true), s.MaxWidth(96),
					)
				})
				ui.For(func() []state.WorkspaceTab {
					tabs := st.Tabs.Get()
					out := make([]state.WorkspaceTab, 0, len(tabs))
					for _, t := range tabs {
						if t.ProfileID == profileID {
							out = append(out, t)
						}
					}
					return out
				}, func(t state.WorkspaceTab) string { return t.ID }, func(t state.WorkspaceTab) {
					tab := t
					ui.Row().Style(
						tabChip,
						s.MaxWidth(220), s.MinWidth(56), s.NoShrink(false), s.Shrink(1),
						s.When(func() bool { return st.ActiveTabID.Get() == tab.ID }, tabChipActive),
					).Label(tr("标签 ") + tab.Title).Tooltip(func() string {
						return workspaceTabTooltip(st, tab)
					}).ContextMenu(func(m *ui.Menu) {
						tabs := st.Tabs.Peek()
						idx := -1
						for i, it := range tabs {
							if it.ID == tab.ID {
								idx = i
								break
							}
						}
						m.Item(tr("关闭当前")).OnClick(func() { st.CloseTab(tab.ID) })
						m.Item(tr("关闭左侧全部")).Disabled(idx <= 0).OnClick(func() { st.CloseTabsToLeft(tab.ID) })
						m.Item(tr("关闭右侧全部")).Disabled(idx < 0 || idx >= len(tabs)-1).OnClick(func() { st.CloseTabsToRight(tab.ID) })
					}).OnClick(func() { selectWorkspaceTab(st, sidebarCollapsed, tab.ID) }).Children(func() {
						ui.Text(tab.Title).Style(s.FontSize(fs(fontBody)), s.SingleLine(true), s.Grow(1), s.MinWidth(0), s.MaxWidth(180))
						ui.Button("×").Label(tr("关闭 ")+tab.Title).Tooltip(tr("关闭标签")).Style(
							s.Padding(0, space1), s.FontSize(fs(fontBody)), s.MinWidth(0), s.Radius(radiusSm),
							s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
							s.Hover(s.Background(s.Palette.SurfacePressed), s.TextColor(s.Palette.Text)),
						).OnClick(func() { st.CloseTab(tab.ID) })
					})
				})
			})
		})
		// Remaining blank segment of the tab strip: stays a window drag region.
		ui.Box().Style(s.Grow(1), s.MinWidth(12), s.Height(s.Fill))
	})
}

// allTabsOverlay is the "全部标签" quick switcher opened from the status-bar
// search anchor: filter every open tab by connection, environment, kind or
// name and switch to it in one click.
func allTabsOverlay(st *state.AppState, sidebarCollapsed *ui.Signal[bool]) {
	shell := shellFor(st)
	ui.Show(shell.allTabsOpen, func() {
		filtered := ui.NewMemoFunc(func() []state.WorkspaceTab {
			tabs := st.Tabs.Get()
			profiles := st.Profiles.Get()
			q := strings.ToLower(strings.TrimSpace(shell.allTabsQuery.Get()))
			if q == "" {
				return tabs
			}
			terms := strings.Fields(q)
			out := make([]state.WorkspaceTab, 0, len(tabs))
			for _, t := range tabs {
				var pName, pEnv, pAddr string
				for _, pr := range profiles {
					if pr.ID == t.ProfileID {
						pName, pEnv, pAddr = pr.Name, pr.Env, pr.BootstrapServers+" "+pr.ZKHosts
						break
					}
				}
				hay := strings.ToLower(strings.Join([]string{
					t.Title, tabKindLabel(t.Kind), pName, pEnv, envLabel(pEnv), pAddr,
				}, "\n"))
				match := true
				for _, term := range terms {
					if !strings.Contains(hay, term) {
						match = false
						break
					}
				}
				if match {
					out = append(out, t)
				}
			}
			return out
		}, nil)
		ui.Overlay(func() {
			ui.Box().Style(
				s.Position(s.Absolute), s.Left(0), s.Right(0), s.Top(0), s.Bottom(statusBarHeight),
				s.Background(s.RGBA(0, 0, 0, 0.28)),
			).OnPointer(func(ev ui.PointerEvent) {
				if ev.Kind == ui.PointerPress {
					shell.allTabsOpen.Set(false)
				}
			})
			ui.Column().Style(
				s.Position(s.Absolute), s.Left(0), s.Right(0), s.Top(56), s.Align(s.Center),
			).Children(func() {
				ui.Column().Style(
					s.Width(480), s.MaxWidth(480), s.Padding(space3), s.Gap(space2), s.Radius(radiusLg),
					s.Background(s.Palette.Background), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
					s.Shadow(s.BoxShadow{Y: 8, Blur: 24, Color: s.RGBA(0, 0, 0, 0.24)}),
				).Label(tr("全部标签面板")).OnClick(func() {}).Children(func() {
					ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1)).Children(func() {
						ui.Text(tr("全部标签")).Style(cardTitle)
						ui.Text(func() string {
							return fmt.Sprintf(tr("共 %d 个"), len(st.Tabs.Get()))
						}).Style(tiny, muted)
						ui.Spacer()
						ui.Button("×").Label(tr("关闭全部标签")).Tooltip(tr("关闭")).Style(sidebarIconBtn).OnClick(func() {
							shell.allTabsOpen.Set(false)
						})
					})
					ui.SearchField(shell.allTabsQuery).Placeholder(tr("过滤：连接名 / 环境 / Topic / 消费组 / 类型…")).Label(tr("搜索全部标签")).AutoFocus().
						Style(s.Width(s.Fill), s.MinHeight(28))
					ui.Show(func() bool { return len(filtered.Get()) == 0 }, func() {
						ui.Text(tr("没有匹配的标签")).Style(hintStyle, s.Padding(space1, space0))
					})
					ui.Dynamic(func() {
						// Fit the list inside the window above the status bar,
						// capping at 320 DIP and scrolling when many tabs are open.
						maxH := float32(320)
						if size := ui.Current().Size().Get(); size.Height > 0 {
							reserve := 56 + statusBarHeight + 132 + space4
							if avail := size.Height - reserve; avail < maxH {
								maxH = avail
							}
							if maxH < 120 {
								maxH = 120
							}
						}
						ui.ScrollView().Style(s.Width(s.Fill), s.MaxHeight(maxH), s.Gap(space0)).Children(func() {
							ui.For(filtered, func(t state.WorkspaceTab) string { return "alltab:" + t.ID }, func(t state.WorkspaceTab) {
								tab := t
								ui.Row().Style(clickRow, s.Padding(space1, space2), s.Gap(space2), s.Align(s.Center)).
									Label(tr("切换到标签 ") + tab.Title).OnClick(func() {
									selectWorkspaceTab(st, sidebarCollapsed, tab.ID)
									shell.allTabsOpen.Set(false)
								}).Children(func() {
									pill(tabKindLabel(tab.Kind), "")
									ui.Text(tab.Title).Style(small, s.FontWeight(s.Medium), s.Grow(1), s.SingleLine(true)).Tooltip(tab.Title)
									ui.Dynamic(func() {
										p, ok := st.Profile(tab.ProfileID)
										if !ok {
											return
										}
										ui.Text(profileTopTitle(st, p)).Style(tiny, muted, s.SingleLine(true), s.MaxWidth(160)).Tooltip(profileTooltipText(p))
										envBadge(p)
									})
								})
							})
						})
					})
				})
			})
		})
	})
}
