// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

// Sidebar renders the left navigation: a compact connection list that expands
// into the cluster overview, topics and consumer groups, plus the dialogs that
// belong to them (connection editor, create topic, import/export, deletes).
// The whole-sidebar collapse/expand toggle and settings live in the window
// title bar.
func Sidebar(st *state.AppState) {
	c := ui.Current()
	editing := ui.NewSignal[*kafka.ClusterProfile](nil)
	creatingTopic := ui.NewSignal(false)
	confirmDeleteTopic := ui.NewSignal("")
	confirmDeleteTyped := ui.NewSignal("")
	confirmDeleteProfile := ui.NewSignal("")
	topicFilter := ui.NewSignal("")
	connFilter := ui.NewSignal("")
	folderEditor := ui.NewSignal[*folderEdit](nil)
	confirmDeleteFolder := ui.NewSignal("")
	collapsedFolders := ui.NewSignalFunc(map[string]bool{}, maps.Equal)
	collapsedSections := ui.NewSignalFunc(map[string]bool{}, maps.Equal)
	dragOverFolder := ui.NewSignal("")
	blankMenu := ui.NewSignal(false)
	blankMenuPos := ui.NewSignal(ui.Point{})
	initialExpanded := map[string]bool{}
	// Intentional one-time snapshot: later changes are handled by the Watch below.
	for _, p := range st.Profiles.Peek() {
		initialExpanded[p.ID] = p.ID == st.ActiveProfileID.Peek()
	}
	expanded := ui.NewSignalFunc(initialExpanded, maps.Equal)
	ui.Watch(st.ActiveProfileID.Get, func(id, prev string) {
		if id == "" || expanded.Peek()[id] {
			return
		}
		expanded.Update(func(m map[string]bool) map[string]bool {
			cp := maps.Clone(m)
			if cp == nil {
				cp = map[string]bool{}
			}
			cp[id] = true
			return cp
		})
	})
	// Follow connection state: a connection that starts connecting or succeeds
	// expands its tree (so Topics and consumer groups are always visible once
	// connected), while disconnecting collapses it and hides the children.
	ui.WatchFunc(st.ConnStates.Get, func(states map[string]state.ConnState, _ map[string]state.ConnState) {
		cur := expanded.Peek()
		var next map[string]bool
		set := func(id string, v bool) {
			if cur[id] == v {
				return
			}
			if next == nil {
				next = maps.Clone(cur)
				if next == nil {
					next = map[string]bool{}
				}
			}
			next[id] = v
		}
		for id, cs := range states {
			switch cs.Status {
			case state.StatusConnecting, state.StatusConnected:
				set(id, true)
			case state.StatusIdle:
				set(id, false)
			}
		}
		if next != nil {
			expanded.Set(next)
		}
	}, maps.Equal)

	// filteredProfiles narrows the connection list by name, address,
	// client.id or ksqlDB endpoint so large connection lists stay navigable.
	filteredProfiles := ui.NewMemoFunc(func() []kafka.ClusterProfile {
		all := st.Profiles.Get()
		q := strings.ToLower(strings.TrimSpace(connFilter.Get()))
		if q == "" {
			return all
		}
		out := make([]kafka.ClusterProfile, 0, len(all))
		for _, p := range all {
			hay := strings.ToLower(strings.Join([]string{
				p.Name, p.BootstrapServers, p.ZKHosts, p.ClientID, p.KSQLDBURL,
			}, "\n"))
			if strings.Contains(hay, q) {
				out = append(out, p)
			}
		}
		return out
	}, nil)
	// sidebarEntries flattens folders and connections into one list: each
	// user-created folder header is followed by its connections, then the
	// unfiled connections at the top level. Search filters connections and
	// hides folders with no matches.
	sidebarEntries := ui.NewMemoFunc(func() []sidebarEntry {
		filtered := filteredProfiles.Get()
		_ = st.Profiles.Get()
		_ = collapsedFolders.Get()
		q := strings.ToLower(strings.TrimSpace(connFilter.Get()))
		byFolder := map[string][]kafka.ClusterProfile{}
		var unfiled []kafka.ClusterProfile
		for _, p := range filtered {
			if f := strings.TrimSpace(p.Folder); f != "" {
				byFolder[f] = append(byFolder[f], p)
			} else {
				unfiled = append(unfiled, p)
			}
		}
		seen := map[string]bool{}
		var folders []string
		for _, f := range st.Prefs.Get().ConnectionFolders {
			f = strings.TrimSpace(f)
			if f != "" && !seen[f] {
				seen[f] = true
				folders = append(folders, f)
			}
		}
		for _, p := range st.Profiles.Get() {
			f := strings.TrimSpace(p.Folder)
			if f != "" && !seen[f] {
				seen[f] = true
				folders = append(folders, f)
			}
		}
		out := make([]sidebarEntry, 0, len(filtered)+len(folders))
		for _, f := range folders {
			items := byFolder[f]
			if q != "" && len(items) == 0 {
				continue
			}
			out = append(out, sidebarEntry{Key: "folder:" + f, Folder: f})
			// While searching, matched connections are always shown even if
			// the folder is collapsed: the search auto-expands every folder
			// that holds a match instead of silently hiding it.
			if q == "" && collapsedFolders.Get()[f] {
				continue
			}
			for i := range items {
				p := items[i]
				out = append(out, sidebarEntry{Key: "profile:" + p.ID, Profile: &p, InFolder: true, ParentFolder: f})
			}
		}
		for i := range unfiled {
			p := unfiled[i]
			out = append(out, sidebarEntry{Key: "profile:" + p.ID, Profile: &p})
		}
		return out
	}, nil)
	anyExpanded := func() bool {
		exp := expanded.Get()
		for _, p := range st.Profiles.Get() {
			if exp[p.ID] {
				return true
			}
		}
		return false
	}
	onlineCount := func() int {
		n := 0
		for _, cs := range st.ConnStates.Get() {
			if cs.Status == state.StatusConnected || cs.Status == state.StatusConnecting {
				n++
			}
		}
		return n
	}
	toggleAllExpanded := func() {
		next := map[string]bool{}
		if !anyExpanded() {
			for _, p := range st.Profiles.Peek() {
				next[p.ID] = true
			}
		}
		expanded.Set(next)
	}

	ui.Column().Style(sidebarBox, s.When(func() bool {
		return st.Prefs.Peek().EffectiveSidebarPosition() == "right"
	}, s.BorderWidth(0, 0, 0, 1))).Children(func() {
		// ---- Header: connection search + new connection ----
		ui.Column().Style(s.Padding(space2, space2, space1, space2), s.Gap(space1)).Children(func() {
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1)).Children(func() {
				ui.SearchField(connFilter).Placeholder(tr("搜索连接名称 / 地址 / client.id")).Label(tr("搜索连接")).
					Style(s.Grow(1), s.MinWidth(0), s.FontSize(fs(12)), s.Padding(4, 26, 4, 28), s.MinHeight(28))
				ui.Button("＋").Label(tr("新建连接")).Tooltip(tr("新建连接")).Style(sidebarIconBtn).OnClick(func() {
					p := kafka.NewProfile()
					editing.Set(&p)
				})
			})
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1)).Children(func() {
				ui.Text(func() string {
					total := len(st.Profiles.Get())
					matched := len(filteredProfiles.Get())
					if matched != total {
						return fmt.Sprintf(tr("匹配 %d / %d 个连接"), matched, total)
					}
					return fmt.Sprintf(tr("%d 个连接 · %d 个在线"), total, onlineCount())
				}).Style(tiny, muted, s.Grow(1), s.SingleLine(true))
				ui.Show(func() bool { return st.Debug != nil && st.Debug.Enabled.Get() }, func() {
					pill(tr("调试中"), "warning")
				})
				ui.Button(tr("新建文件夹")).Label(tr("新建文件夹")).Tooltip(tr("创建侧边栏文件夹并按文件夹分组管理连接")).Style(s.Of(compactActionBtn, s.Padding(1, 6))).OnClick(func() {
					folderEditor.Set(&folderEdit{})
				})
				ui.Show(func() bool { return len(st.Profiles.Get()) > 1 }, func() {
					ui.Button(func() string {
						if anyExpanded() {
							return tr("全部收起")
						}
						return tr("全部展开")
					}).Label(tr("全部展开或收起连接")).Tooltip(tr("展开或收起全部连接的 Topics 与消费组")).
						Style(s.Of(compactActionBtn, s.Padding(1, 6))).
						OnClick(toggleAllExpanded)
				})
			})
		})

		// ---- Connections as a tree ----
		// The tree scrolls over a blank-area backdrop: right-clicking (or a
		// two-finger press on a macOS trackpad) the empty space opens a small
		// create menu at the pointer, and dropping a connection there moves it
		// out of any folder back to the top level.
		ui.ZStack().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill)).Children(func() {
			blankPress := func(ev ui.PointerEvent) {
				if ev.Kind == ui.PointerPress && ev.Button == 1 {
					blankMenuPos.Set(ev.Window)
					blankMenu.Set(true)
				}
			}
			// The tree's scrollbar: a VS Code-style wide bar (see
			// sidebarScrollbarStyle) instead of the default 6 DIP thumb, so
			// thousands of topics can be scrolled by grabbing it without
			// aiming. Stacking stays as it was: the blank-area backdrop
			// below takes blank presses, the tree above takes everything
			// else.
			ui.Box().Style(
				s.Position(s.Absolute), s.Left(0), s.Right(0), s.Top(0), s.Bottom(0),
				s.Background(s.Transparent),
			).OnPointer(blankPress).OnDrop[string](func(id string, at ui.Point) {
				dragOverFolder.Set("")
				st.MoveProfileToFolder(ui.Current(), id, "")
			})
			treeScroll := ui.ScrollView().Style(s.Width(s.Fill), s.Height(s.Fill), s.Padding(0, space2, space2, space2), s.Gap(4)).
				OnDrop[string](func(id string, at ui.Point) {
				dragOverFolder.Set("")
				st.MoveProfileToFolder(ui.Current(), id, "")
			})
			treeScroll.ScrollbarStyle(sidebarScrollbarStyle())
			treeScroll.Children(func() {
				// The entries column takes the pointer over its own rows so
				// clicks on non-interactive labels do not fall through to the
				// blank-area backdrop; dropping on the top-level list moves a
				// connection out of its folder.
				ui.Column().Style(s.Width(s.Fill)).OnHover(func(bool) {}).
					OnDrop[string](func(id string, at ui.Point) {
					dragOverFolder.Set("")
					st.MoveProfileToFolder(ui.Current(), id, "")
				}).Children(func() {
					ui.Show(func() bool { return len(st.Profiles.Get()) == 0 }, func() {
						ui.Box().Style(s.Padding(space2, space2)).Children(func() {
							ui.Text(tr("还没有连接。点击右上角“新建连接”新建，支持 Broker 直连与 ZooKeeper(chroot) 发现。")).Style(hintStyle, s.LineHeight(1.5))
						})
					})
					ui.Show(func() bool {
						return len(st.Profiles.Get()) > 0 && len(filteredProfiles.Get()) == 0
					}, func() {
						ui.Box().Style(s.Padding(space2, space2)).Children(func() {
							ui.Text(tr("没有匹配的连接，试试其它关键词或清空搜索框。")).Style(hintStyle, s.LineHeight(1.5))
						})
					})
					ui.For(sidebarEntries, func(e sidebarEntry) string { return e.Key }, func(e sidebarEntry) {
						if e.Folder != "" {
							folderRow(st, e.Folder, collapsedFolders, folderEditor, confirmDeleteFolder, dragOverFolder, func() bool {
								return strings.TrimSpace(connFilter.Get()) != ""
							})
							return
						}
						if e.Profile == nil {
							return
						}
						connectionTree(st, *e.Profile, expanded, collapsedSections, topicFilter, creatingTopic,
							func(p kafka.ClusterProfile) {
								cp := p.Clone()
								editing.Set(&cp)
							}, func(id string) { confirmDeleteProfile.Set(id) }, e.InFolder, e.ParentFolder, dragOverFolder)
					})
				})
			})
		})

		// Blank-area create menu drawn above the sidebar at the right-click
		// point.
		ui.Show(blankMenu, func() {
			ui.Overlay(func() {
				ui.Box().Style(
					s.Position(s.Absolute), s.Left(0), s.Right(0), s.Top(0), s.Bottom(0),
					s.Background(s.Transparent),
				).OnPointer(func(ev ui.PointerEvent) {
					if ev.Kind == ui.PointerPress {
						blankMenu.Set(false)
					}
				}).OnClick(func() { blankMenu.Set(false) })
				ui.Dynamic(func() {
					pos := blankMenuPos.Get()
					size := ui.Current().Size().Get()
					x, y := pos.X, pos.Y
					if maxX := size.Width - 200; x > maxX {
						x = maxX
					}
					if maxY := size.Height - 110; y > maxY {
						y = maxY
					}
					if x < 8 {
						x = 8
					}
					if y < 8 {
						y = 8
					}
					ui.Column().Style(
						s.Position(s.Absolute), s.Left(x), s.Top(y), s.MinWidth(180),
						s.Padding(4), s.Gap(2), s.Radius(radiusLg),
						s.Background(s.Palette.Background),
						s.BorderWidth(1), s.BorderColor(s.Palette.Border),
						s.Shadow(s.BoxShadow{Y: 6, Blur: 20, Color: s.RGBA(0, 0, 0, 0.18)}),
					).Children(func() {
						blankMenuItem(tr("新建连接"), func() {
							blankMenu.Set(false)
							p := kafka.NewProfile()
							editing.Set(&p)
						})
						blankMenuItem(tr("新建文件夹"), func() {
							blankMenu.Set(false)
							folderEditor.Set(&folderEdit{})
						})
					})
				})
			})
		})
	})

	// ---- Dialogs ----
	connEditor(st, editing, func(id string) { st.ReconnectCluster(c, id) })
	createTopicDialog(st, creatingTopic)
	confirmDeleteTopicDialog(st, confirmDeleteTopic, confirmDeleteTyped)
	confirmDeleteProfileDialog(st, confirmDeleteProfile)
	folderEditorDialog(st, folderEditor)
	confirmDeleteFolderDialog(st, confirmDeleteFolder)
}

// connectionTree renders one saved connection as a compact two-line row:
// expander, status dot, name, trailing connect/menu action, and a single
// secondary line with state or discovery/security summary. Right-clicking the
// row opens the same lifecycle actions (expand/collapse, connect, reconnect,
// disconnect, edit, duplicate, delete). Every connected profile expands its
// own cluster overview, Topics and consumer groups; the tree reads that
// profile's isolated runtime data so multiple connections can stay online at
// once.
func connectionTree(st *state.AppState, p kafka.ClusterProfile, expanded *ui.Signal[map[string]bool],
	collapsedSections *ui.Signal[map[string]bool], topicFilter *ui.Signal[string], creatingTopic *ui.Signal[bool],
	edit func(kafka.ClusterProfile), askDelete func(string), inFolder bool, folder string,
	dragOverFolder *ui.Signal[string]) {
	isExpanded := func() bool { return expanded.Get()[p.ID] }
	rt := st.Runtime(p.ID)
	gd := rt.Groups
	sectionKey := func(kind string) string { return p.ID + ":" + kind }
	// An active Topics / consumer-group search keeps that section expanded
	// so the matching rows are visible even if the section was collapsed.
	sectionCollapsed := func(kind string) bool {
		switch kind {
		case "topics":
			if strings.TrimSpace(topicFilter.Get()) != "" {
				return false
			}
		case "groups":
			if strings.TrimSpace(gd.Filter.Get()) != "" {
				return false
			}
		}
		return collapsedSections.Get()[sectionKey(kind)]
	}
	toggleSection := func(kind string) {
		key := sectionKey(kind)
		collapsedSections.Update(func(m map[string]bool) map[string]bool {
			cp := maps.Clone(m)
			if cp == nil {
				cp = map[string]bool{}
			}
			cp[key] = !cp[key]
			return cp
		})
	}
	treeChevronBtn := s.Of(sidebarIconBtn, s.Width(20), s.Height(20), s.MinWidth(20), s.MinHeight(20))
	sectionChevron := func(kind, label, tooltip string) {
		ui.Button("").Label(label).Tooltip(tooltip).Style(treeChevronBtn).OnClick(func() { toggleSection(kind) }).Children(func() {
			ui.Show(func() bool { return sectionCollapsed(kind) }, func() {
				ui.Icon(iconChevronRight).Style(s.Width(12), s.Height(12))
			}, func() {
				ui.Icon(iconChevronDown).Style(s.Width(12), s.Height(12))
			})
		})
	}
	active := func() bool { return st.ActiveProfileID.Get() == p.ID }
	// keepTree stays true while a live connection is reconnecting so the
	// expanded tree (overview / topics / groups) does not collapse while the
	// reconnect is in flight.
	keepTree := func() bool {
		switch st.ConnStateOf(p.ID).Status {
		case state.StatusConnected:
			return true
		case state.StatusConnecting:
			return rt.TopicsLoaded.Get()
		default:
			return false
		}
	}
	toggleExpanded := func() {
		expanded.Update(func(m map[string]bool) map[string]bool {
			cp := maps.Clone(m)
			if cp == nil {
				cp = map[string]bool{}
			}
			cp[p.ID] = !cp[p.ID]
			return cp
		})
	}
	// multiClick suppresses the expand/collapse toggle of the second click in
	// a double click: the first click still toggles, the second one connects
	// a disconnected profile instead of toggling the tree back.
	multiClick := false
	rowClick := func() {
		if multiClick {
			multiClick = false
			return
		}
		toggleExpanded()
	}
	// filteredTopics is computed once per Topics / filter change instead of on
	// every render pass (row list, empty hint and count all share it).
	filteredTopics := ui.NewMemoFunc(func() []kafka.TopicSummary {
		return filteredFor(st, topicFilter, p.ID)
	}, nil)
	filteredGroups := ui.NewMemoFunc(func() []kafka.GroupSummary {
		return filteredGroupsFor(gd, p.ID)
	}, nil)
	// Letter anchors: the first row element per leading letter, so the
	// anchor strips can jump into a long list without dragging. The maps are
	// filled as rows mount and read by the strip's click handlers.
	topicAnchors := map[string]ui.Element{}
	groupAnchors := map[string]ui.Element{}
	topicLetters := ui.NewMemoFunc(func() []string {
		var names []string
		for _, t := range filteredTopics.Get() {
			names = append(names, t.Name)
		}
		return anchorLetters(names)
	}, nil)
	groupLetters := ui.NewMemoFunc(func() []string {
		var names []string
		for _, g := range filteredGroups.Get() {
			names = append(names, g.Group)
		}
		return anchorLetters(names)
	}, nil)
	// Filtered-over-total counters, memoized so the labels re-render as the
	// filters change (plain Textf args would be evaluated once per mount).
	topicCount := ui.NewMemoFunc(func() string {
		total := len(topicsForProfile(st, p.ID))
		if total == 0 {
			return ""
		}
		return fmt.Sprintf("%d/%d", len(filteredTopics.Get()), total)
	}, nil)
	groupCount := ui.NewMemoFunc(func() string {
		total := len(groupsFor(gd, p.ID))
		if total == 0 {
			return ""
		}
		return fmt.Sprintf("%d/%d", len(filteredGroups.Get()), total)
	}, nil)
	folderItems := func(m *ui.Menu) {
		folders := st.FolderList()
		if len(folders) == 0 && p.Folder == "" {
			return
		}
		m.Separator()
		for _, f := range folders {
			folder := f
			if folder == p.Folder {
				continue
			}
			m.Item(tr("移动到文件夹：") + folder).OnClick(func() { st.MoveProfileToFolder(ui.Current(), p.ID, folder) })
		}
		if p.Folder != "" {
			m.Item(tr("移出文件夹")).OnClick(func() { st.MoveProfileToFolder(ui.Current(), p.ID, "") })
		}
	}
	moreMenu := func(m *ui.Menu) {
		// Connection lifecycle lives here (and in the right-click menu) so
		// the row itself only carries the environment and read-only badges.
		cs := st.ConnStates.Peek()[p.ID]
		status := cs.Status
		if status == "" {
			status = state.StatusIdle
		}
		switch status {
		case state.StatusConnected:
			m.Item(tr("重新连接")).OnClick(func() { st.ReconnectCluster(ui.Current(), p.ID) })
			m.Item(tr("断开连接")).OnClick(func() { st.DisconnectCluster(ui.Current(), p.ID) })
		case state.StatusConnecting:
			m.Item(tr("正在连接…")).Disabled(true)
		default:
			m.Item(tr("连接")).OnClick(func() { st.ConnectProfile(ui.Current(), p.ID) })
		}
		m.Separator()
		busy := st.ProfileBusy(p.ID)
		if busy {
			m.Item(tr("请先断开连接后再编辑或删除")).Disabled(true)
			m.Separator()
		}
		m.Item(tr("编辑连接")).Disabled(busy).OnClick(func() { edit(p) })
		m.Item(tr("复制连接")).Disabled(busy).OnClick(func() { st.DuplicateProfile(ui.Current(), p.ID) })
		folderItems(m)
		m.Separator()
		m.Item(tr("删除连接")).Danger().Disabled(busy).OnClick(func() { askDelete(p.ID) })
	}
	// contextMenu is the right-click menu of a connection row: expand/collapse
	// plus connect, reconnect and disconnect according to its live state.
	contextMenu := func(m *ui.Menu) {
		cs := st.ConnStates.Peek()[p.ID]
		status := cs.Status
		if status == "" {
			status = state.StatusIdle
		}
		if expanded.Peek()[p.ID] {
			m.Item(tr("收起")).OnClick(toggleExpanded)
		} else {
			m.Item(tr("展开")).OnClick(toggleExpanded)
		}
		m.Separator()
		switch status {
		case state.StatusConnected:
			m.Item(tr("重新连接")).OnClick(func() { st.ReconnectCluster(ui.Current(), p.ID) })
			m.Item(tr("断开连接")).OnClick(func() { st.DisconnectCluster(ui.Current(), p.ID) })
		case state.StatusConnecting:
			m.Item(tr("正在连接…")).Disabled(true)
		default:
			m.Item(tr("连接")).OnClick(func() { st.ConnectProfile(ui.Current(), p.ID) })
		}
		m.Separator()
		busy := st.ProfileBusy(p.ID)
		if busy {
			m.Item(tr("请先断开连接后再编辑或删除")).Disabled(true)
			m.Separator()
		}
		m.Item(tr("编辑连接")).Disabled(busy).OnClick(func() { edit(p) })
		m.Item(tr("复制连接")).Disabled(busy).OnClick(func() { st.DuplicateProfile(ui.Current(), p.ID) })
		m.Separator()
		m.Item(tr("复制连接名称")).OnClick(func() {
			ui.Current().WriteClipboard(p.Name)
			ui.Current().Toast(tr("已复制连接名称"))
		})
		m.Item(tr("复制 client.id")).OnClick(func() {
			ui.Current().WriteClipboard(p.ClientID)
			ui.Current().Toast(tr("已复制 client.id"))
		})
		folderItems(m)
		m.Separator()
		m.Item(tr("删除连接")).Danger().Disabled(busy).OnClick(func() { askDelete(p.ID) })
	}
	treeStyle := s.Of(s.Gap(1))
	if inFolder {
		treeStyle = s.Of(treeStyle, s.Padding(0, 0, 0, 10))
	}
	tree := ui.Column().Style(treeStyle)
	if folder != "" {
		// A connection row inside a folder accepts drops for that folder, so
		// dragging onto any part of a folder's tree files the connection there.
		tree = tree.OnDragOver[string](func(id string, over bool) {
			if over {
				dragOverFolder.Set(folder)
			} else if dragOverFolder.Peek() == folder {
				dragOverFolder.Set("")
			}
		}).OnDrop[string](func(id string, at ui.Point) {
			dragOverFolder.Set("")
			st.MoveProfileToFolder(ui.Current(), id, folder)
		})
	}
	tree.Children(func() {
		// Header: one compact line with expander, status dot, name and the
		// environment / read-only badges. Connect, reconnect and disconnect
		// live in the right-click menu and the ⋯ menu; double-clicking a
		// disconnected connection connects it. Discovery, security and
		// client.id stay in the tooltip so each connection takes minimal
		// vertical space.
		ui.Row().Style(
			s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(2), s.Padding(2, 4), s.Radius(radiusMd),
			s.BorderWidth(1), s.BorderColor(s.Transparent),
			s.Hover(s.Background(s.Palette.SurfaceHover)),
			s.When(active, rowSelected),
		).ContextMenu(contextMenu).Children(func() {
			ui.Row().Style(
				s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(4), s.Grow(1), s.MinWidth(0), s.MinHeight(24),
				s.Padding(1, 2), s.Radius(radiusSm), s.Cursor(s.CursorPointer),
				s.Hover(s.Background(s.Palette.SurfacePressed)),
			).Label(tr("展开或收起 ") + p.Name).Tooltip(fmt.Sprintf(tr("%s\n%s · %s · client.id: %s\n左键展开或收起，双击连接（断开时），右键或 ⋯ 菜单连接 / 断开 / 重连，拖到文件夹可移动"), p.Name, discoveryLabel(p), securityShort(p.SecurityProtocol), p.ClientID)).
				OnPointer(func(ev ui.PointerEvent) {
					if ev.Kind == ui.PointerPress && ev.Button == 0 && ev.Clicks >= 2 {
						multiClick = true
						switch st.ConnStateOf(p.ID).Status {
						case state.StatusIdle, state.StatusError:
							st.ConnectProfile(ui.Current(), p.ID)
						}
					}
				}).OnClick(rowClick).Drag(p.ID).Children(func() {
				ui.Box().Style(
					s.Width(16), s.Height(16), s.NoShrink(true), s.Align(s.Center), s.Justify(s.Center),
					s.TextColor(s.Palette.TextMuted),
				).Children(func() {
					ui.Show(isExpanded, func() {
						ui.Icon(iconChevronDown).Style(s.Width(13), s.Height(13))
					}, func() {
						ui.Icon(iconChevronRight).Style(s.Width(13), s.Height(13))
					})
				})
				statusDot(func() string { return st.ConnStateOf(p.ID).Status })
				ui.Text(p.Name).Style(s.FontSize(fs(13)), s.FontWeight(s.Semibold), s.Grow(1), s.SingleLine(true))
				envColorDot(p)
				envBadge(p)
				if p.ReadOnly {
					readOnlyBadge()
				}
			})
			ui.Show(func() bool { return st.ConnStateOf(p.ID).Status == state.StatusConnecting }, func() {
				ui.Spinner().Style(s.Width(12), s.Height(12))
			})
			ui.Button("⋯").Label(tr("更多操作 ") + p.Name).Tooltip(tr("连接 / 断开 / 重连 / 编辑 / 复制 / 删除（需先断开连接）")).Style(sidebarIconBtn).PopoverMenuButton(moreMenu)
		})

		// Expanded tree children: every connected profile exposes its own
		// cluster overview, Topics and consumer groups.
		ui.Show(isExpanded, func() {
			ui.Column().Style(
				s.Padding(1, 0, 2, 12), s.Gap(1),
				s.BorderWidth(0, 0, 0, 1), s.BorderColor(s.Palette.Border),
			).Children(func() {
				ui.Show(keepTree, func() {
					activate := func() { st.ActivateProfile(ui.Current(), p.ID) }
					// Cluster overview as its own collapsible group.
					ui.Row().Style(clickRow, s.Padding(2, 6), s.Cursor(s.CursorDefault)).Children(func() {
						sectionChevron("cluster", tr("收起或展开集群"), tr("收起或展开集群概览"))
						ui.Text(tr("集群")).Style(sectionTitle)
						ui.Spacer()
					})
					ui.Show(func() bool { return !sectionCollapsed("cluster") }, func() {
						ui.Row().Style(clickRow, s.Padding(2, 6, 2, 28)).OnClick(func() {
							activate()
							st.OpenBrokersTab(ui.Current())
						}).Children(func() {
							ui.Text(tr("集群概览")).Style(small)
						})
					})

					// ksqlDB as its own collapsible group (only when configured).
					ui.Show(func() bool { return strings.TrimSpace(p.KSQLDBURL) != "" }, func() {
						ui.Row().Style(clickRow, s.Padding(2, 6), s.Cursor(s.CursorDefault)).Children(func() {
							sectionChevron("ksqldb", tr("收起或展开 ksqlDB"), tr("收起或展开 ksqlDB"))
							ui.Text("ksqlDB").Style(sectionTitle)
							ui.Spacer()
							ui.Show(rt.KSQL.Loading, func() { ui.Spinner().Style(s.Width(12), s.Height(12)) })
						})
						ui.Show(func() bool { return !sectionCollapsed("ksqldb") }, func() {
							ui.Row().Style(clickRow, s.Padding(2, 6, 2, 28)).OnClick(func() {
								activate()
								st.OpenKSQLDBTab(ui.Current())
							}).Children(func() {
								ui.Icon(iconChevronRight).Style(s.Width(12), s.Height(12), s.TextColor(s.Palette.TextMuted), s.NoShrink(true))
								ui.Text(tr("对象浏览")).Style(small)
								ui.Text(func() string {
									krt := rt.KSQL
									if krt.Loaded.Get() {
										return fmt.Sprintf("%d Streams · %d Tables · %d Queries", len(krt.Streams.Get()), len(krt.Tables.Get()), len(krt.Queries.Get()))
									}
									if krt.Loading.Get() {
										return tr("加载中…")
									}
									return ""
								}).Style(tiny, muted, s.SingleLine(true))
							})
						})
					})

					// ACL permission matrix as its own collapsible group.
					ui.Row().Style(clickRow, s.Padding(2, 6), s.Cursor(s.CursorDefault)).Children(func() {
						sectionChevron("acl", tr("收起或展开 ACL"), tr("收起或展开 ACL 权限"))
						ui.Text("ACL").Style(sectionTitle)
						ui.Spacer()
					})
					ui.Show(func() bool { return !sectionCollapsed("acl") }, func() {
						ui.Row().Style(clickRow, s.Padding(2, 6, 2, 28)).OnClick(func() {
							activate()
							st.OpenACLTab(ui.Current())
						}).Children(func() {
							ui.Icon(iconShield).Style(s.Width(12), s.Height(12), s.TextColor(s.Palette.TextMuted), s.NoShrink(true))
							ui.Text(tr("ACL 权限")).Style(small)
							ui.Text(tr("权限矩阵与一键读写授权")).Style(tiny, muted, s.SingleLine(true))
						})
					})

					ui.Row().Style(clickRow, s.Padding(2, 6), s.Cursor(s.CursorDefault)).Children(func() {
						sectionChevron("topics", tr("收起或展开 Topics"), tr("收起或展开 Topics 列表"))
						ui.Text("Topics").Style(sectionTitle)
						ui.Text(func() string { return fmt.Sprintf("(%d)", len(topicsForProfile(st, p.ID))) }).Style(tiny, muted)
						ui.Spacer()
						ui.Show(rt.TopicsLoading, func() { ui.Spinner().Style(s.Width(12), s.Height(12)) })
						ui.Button("↻").Label(tr("刷新 Topic 列表")).Tooltip(tr("刷新 Topic 列表")).Style(sidebarIconBtn).
							Disabled(func() bool { return rt.TopicsLoading.Get() }).
							OnClick(func() { st.RefreshTopicsFor(ui.Current(), p.ID) })
						ui.Button("＋").Label(tr("创建 Topic")).Tooltip(tr("创建 Topic")).Style(sidebarIconBtn).
							Disabled(p.ReadOnly).
							OnClick(func() {
								activate()
								creatingTopic.Set(true)
							})
					})
					ui.Show(func() bool { return !sectionCollapsed("topics") }, func() {
						ui.Row().Style(s.Padding(0, 6, 2, 28), s.Gap(6), s.Align(s.Center)).Children(func() {
							ui.SearchField(topicFilter).Placeholder(tr("搜索 Topic 主题…")).Label(tr("搜索 Topic 主题")).Style(s.Width(s.Fill), s.FontSize(fs(11)), s.Padding(2, 24, 2, 26), s.MinHeight(22))
							ui.Show(func() bool { return topicCount.Get() != "" }, func() {
								ui.Textf("%s", topicCount).Style(tiny, muted, s.NoWrap(true))
							})
						})
						ui.Show(func() bool { return len(topicLetters.Get()) > 0 }, func() {
							letterStrip(topicLetters, func(l string) (ui.Element, bool) {
								el, ok := topicAnchors[l]
								return el, ok
							})
						})
						errorBanner(func() string { return topicsErrorForProfile(st, p.ID) })
						ui.Show(func() bool {
							return len(topicsForProfile(st, p.ID)) > 0 && len(filteredTopics.Get()) == 0
						}, func() {
							ui.Text(tr("没有匹配的 Topic")).Style(hintStyle, s.Padding(0, 2))
						})
						ui.For(filteredTopics,
							func(t kafka.TopicSummary) string { return p.ID + ":" + t.Name }, func(t kafka.TopicSummary) {
								row := ui.Row().Style(clickRow, s.Padding(2, 6, 2, 28)).ContextMenu(func(m *ui.Menu) {
									m.Item(tr("复制 Topic 名称")).OnClick(func() {
										ui.Current().WriteClipboard(t.Name)
										ui.Current().Toast(tr("已复制 Topic 名称"))
									})
									m.Item(tr("复制 Topic 与分区数")).OnClick(func() {
										ui.Current().WriteClipboard(fmt.Sprintf("%s (%d)", t.Name, t.PartitionCount))
										ui.Current().Toast(tr("已复制 Topic 信息"))
									})
								}).OnClick(func() {
									activate()
									st.OpenTopicTab(ui.Current(), t.Name)
								}).Children(func() {
									ui.Text(t.Name).Style(s.Grow(1), small, s.FontWeight(s.Medium), s.SingleLine(true)).
										Tooltip(fmt.Sprintf(tr("%s · %d 分区 · %s 条消息"), t.Name, t.PartitionCount, formatCount(t.MessageCount)))
									if t.Internal {
										pill(tr("内部"), "")
									}
								})
								if l := anchorLetter(t.Name); l != "" {
									if _, ok := topicAnchors[l]; !ok {
										topicAnchors[l] = row
									}
								}
							})
					})

					ui.Row().Style(clickRow, s.Padding(2, 6)).OnClick(func() {
						activate()
						st.OpenGroupsTab(ui.Current())
					}).Children(func() {
						sectionChevron("groups", tr("收起或展开消费组"), tr("收起或展开消费组列表"))
						ui.Text(tr("消费组")).Style(sectionTitle)
						ui.Text(func() string {
							if gd.GroupsProfile.Get() == p.ID {
								return fmt.Sprintf("(%d)", len(gd.Groups.Get()))
							}
							return ""
						}).Style(tiny, muted)
						ui.Spacer()
						ui.Button("↻").Label(tr("刷新消费组")).Tooltip(tr("刷新消费组")).Style(sidebarIconBtn).
							Disabled(func() bool { return gd.Loading.Get() }).
							OnClick(func() { st.LoadGroupsFor(ui.Current(), p.ID) })
					})
					ui.Show(func() bool { return !sectionCollapsed("groups") }, func() {
						ui.Show(func() bool { return gd.GroupsProfile.Get() == p.ID }, func() {
							ui.Row().Style(s.Padding(0, 6, 2, 28), s.Gap(6), s.Align(s.Center)).Children(func() {
								ui.SearchField(gd.Filter).Placeholder(tr("搜索消费组 ID…")).Label(tr("搜索消费组")).Style(s.Width(s.Fill), s.FontSize(fs(11)), s.Padding(2, 24, 2, 26), s.MinHeight(22))
								ui.Show(func() bool { return groupCount.Get() != "" }, func() {
									ui.Textf("%s", groupCount).Style(tiny, muted, s.NoWrap(true))
								})
							})
							ui.Show(func() bool { return len(groupLetters.Get()) > 0 }, func() {
								letterStrip(groupLetters, func(l string) (ui.Element, bool) {
									el, ok := groupAnchors[l]
									return el, ok
								})
							})
							ui.Show(func() bool {
								return len(groupsFor(gd, p.ID)) > 0 && len(filteredGroups.Get()) == 0
							}, func() {
								ui.Text(tr("没有匹配的消费组")).Style(hintStyle, s.Padding(0, 2))
							})
							ui.For(filteredGroups,
								func(g kafka.GroupSummary) string { return p.ID + ":" + g.Group }, func(g kafka.GroupSummary) {
									lagStyle := s.Of(
										tiny, muted, s.NoWrap(true),
										s.When(func() bool {
											return g.TotalLag > 0 && g.TotalLag >= st.Prefs.Get().EffectiveLagWarnThreshold()
										}, s.TextColor(s.Palette.Warning)),
									)
									row := ui.Row().Style(clickRow, s.Padding(2, 8, 2, 28)).ContextMenu(func(m *ui.Menu) {
										m.Item(tr("复制消费组 ID")).OnClick(func() {
											ui.Current().WriteClipboard(g.Group)
											ui.Current().Toast(tr("已复制消费组 ID"))
										})
										m.Item(tr("复制消费组与积压")).OnClick(func() {
											ui.Current().WriteClipboard(fmt.Sprintf("%s (lag %d)", g.Group, g.TotalLag))
											ui.Current().Toast(tr("已复制消费组信息"))
										})
									}).OnClick(func() {
										activate()
										st.OpenGroupsTab(ui.Current(), g.Group)
									}).Children(func() {
										toneDot(stateTone(g.State))
										ui.Text(g.Group).Style(s.Grow(1), small, s.SingleLine(true)).Tooltip(g.Group + " · " + g.State)
										heartbeatSidebarSparkline(st, gd, g.Group)
										ui.Box().Style(s.Padding(1, 6), s.MinWidth(30), s.Align(s.End), s.NoShrink(true)).Children(func() {
											ui.Text(formatCount(g.TotalLag)).Style(lagStyle)
										})
									})
									if l := anchorLetter(g.Group); l != "" {
										if _, ok := groupAnchors[l]; !ok {
											groupAnchors[l] = row
										}
									}
								})
						}, func() {
							ui.Show(func() bool { return gd.Err.Get() != "" }, func() {
								errorBanner(func() string { return gd.Err.Get() })
							})
						})
					})
				})
			})
		})
	})
}

// anchorStripMinRows is the smallest list the letter strip is worth showing
// for; below it the strip would only add clutter.
const anchorStripMinRows = 20

// anchorLetter buckets a topic or group name into the anchor letter shown on
// the strip: its leading letter, case-folded, or "" (no anchor) for empty
// names. Non-letter names — digits, CJK and everything else — share "#".
func anchorLetter(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return ""
	}
	r := []rune(strings.ToLower(name))[0]
	if r >= 'a' && r <= 'z' {
		return string(r)
	}
	return "#"
}

// anchorLetters returns the unique anchor letters of a list in display order
// (a–z first, "#" last), or nil when the list is too short for the strip.
func anchorLetters(names []string) []string {
	if len(names) < anchorStripMinRows {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	for _, n := range names {
		if l := anchorLetter(n); l != "" && !seen[l] {
			seen[l] = true
			out = append(out, l)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i] == "#" {
			return false
		}
		if out[j] == "#" {
			return true
		}
		return out[i] < out[j]
	})
	return out
}

// letterStrip renders the clickable anchor letters of a long list; tapping
// one scrolls that letter's first row into view inside the tree. The strip
// re-renders with the letters memo, so filtering updates it live.
func letterStrip(letters *ui.Memo[[]string], anchors func(string) (ui.Element, bool)) ui.Element {
	return ui.Row().Style(s.Padding(2, 28, 2, 28), s.Gap(2), s.Wrap(true)).Children(func() {
		ui.For(letters, func(l string) string { return "letter:" + l }, func(l string) {
			letter := l
			ui.Button(letter).Tooltip(tr("跳转到 ") + letter).Style(letterStripBtn).OnClick(func() {
				if el, ok := anchors(letter); ok {
					el.ScrollIntoView(ui.ScrollIntoViewOptions{Align: s.Start})
				}
			})
		})
	})
}

// topicsForProfile returns the topic list shown under one profile's sidebar
// tree. The active profile keeps reading the mirrored view signals so direct
// signal writes (tests, legacy paths) stay visible; other connected profiles
// read their own runtime.
func topicsForProfile(st *state.AppState, profileID string) []kafka.TopicSummary {
	if st.ActiveProfileID.Get() == profileID && st.TopicsProfile.Get() == profileID {
		return st.Topics.Get()
	}
	return st.Runtime(profileID).Topics.Get()
}

func topicsErrorForProfile(st *state.AppState, profileID string) string {
	if st.ActiveProfileID.Get() == profileID && st.TopicsProfile.Get() == profileID {
		return st.TopicsError.Get()
	}
	return st.Runtime(profileID).TopicsError.Get()
}

func filteredFor(st *state.AppState, filter *ui.Signal[string], profileID string) []kafka.TopicSummary {
	all := topicsForProfile(st, profileID)
	if len(all) == 0 {
		return nil
	}
	hideInternal := st.Prefs.Get().HideInternalTopics
	q := strings.ToLower(strings.TrimSpace(filter.Get()))
	if q == "" && !hideInternal {
		return all
	}
	out := make([]kafka.TopicSummary, 0, len(all))
	for _, t := range all {
		if hideInternal && t.Internal {
			continue
		}
		if q == "" || state.ContainsFold(t.Name, q) {
			out = append(out, t)
		}
	}
	return out
}

func groupsFor(gd *state.GroupsData, profileID string) []kafka.GroupSummary {
	if gd.GroupsProfile.Get() != profileID {
		return nil
	}
	return gd.Groups.Get()
}

// filteredGroupsFor applies the sidebar consumer-group search to one
// profile's loaded groups.
func filteredGroupsFor(gd *state.GroupsData, profileID string) []kafka.GroupSummary {
	all := groupsFor(gd, profileID)
	if len(all) == 0 {
		return nil
	}
	q := strings.ToLower(strings.TrimSpace(gd.Filter.Get()))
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
}

// sidebarEntry is one row of the flattened sidebar list: either a folder
// header (Folder non-empty, Profile nil) or a connection row.
type sidebarEntry struct {
	Key          string
	Folder       string
	Profile      *kafka.ClusterProfile
	InFolder     bool
	ParentFolder string
}

// folderEdit is the dialog payload for creating (Original empty) or renaming
// a sidebar folder.
type folderEdit struct {
	Original string
}

// folderRow renders one collapsible folder header with its connection count
// and a context menu to rename or delete the folder.
func folderRow(st *state.AppState, name string, collapsed *ui.Signal[map[string]bool],
	editor *ui.Signal[*folderEdit], askDelete *ui.Signal[string], dragOver *ui.Signal[string], searching func() bool) {
	isCollapsed := func() bool { return !searching() && collapsed.Get()[name] }
	toggle := func() {
		if searching() {
			// The search keeps folders with matches expanded; collapsing
			// would hide the connections the user is looking for.
			return
		}
		collapsed.Update(func(m map[string]bool) map[string]bool {
			cp := maps.Clone(m)
			if cp == nil {
				cp = map[string]bool{}
			}
			cp[name] = !cp[name]
			return cp
		})
	}
	countInFolder := func() int {
		n := 0
		for _, p := range st.Profiles.Get() {
			if strings.TrimSpace(p.Folder) == name {
				n++
			}
		}
		return n
	}
	ui.Row().Style(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(4), s.Padding(3, 4), s.Radius(radiusMd),
		s.BorderWidth(1), s.BorderColor(s.Transparent),
		s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)),
		s.When(func() bool { return dragOver.Get() == name }, s.Of(
			s.Background(s.Palette.Accent.Alpha(0.12)), s.BorderColor(s.Palette.Accent),
		)),
	).Label(tr("展开或收起文件夹 ") + name).ContextMenu(func(m *ui.Menu) {
		m.Item(tr("重命名文件夹")).OnClick(func() { editor.Set(&folderEdit{Original: name}) })
		m.Item(tr("删除文件夹")).Danger().OnClick(func() { askDelete.Set(name) })
	}).OnClick(toggle).OnDragOver[string](func(id string, over bool) {
		if over {
			dragOver.Set(name)
		} else if dragOver.Peek() == name {
			dragOver.Set("")
		}
	}).OnDrop[string](func(id string, at ui.Point) {
		dragOver.Set("")
		st.MoveProfileToFolder(ui.Current(), id, name)
	}).Children(func() {
		ui.Box().Style(
			s.Width(16), s.Height(16), s.NoShrink(true), s.Align(s.Center), s.Justify(s.Center),
			s.TextColor(s.Palette.TextMuted),
		).Children(func() {
			ui.Show(isCollapsed, func() {
				ui.Icon(iconChevronRight).Style(s.Width(13), s.Height(13))
			}, func() {
				ui.Icon(iconChevronDown).Style(s.Width(13), s.Height(13))
			})
		})
		ui.Icon(iconFolder).Style(s.Width(13), s.Height(13), s.TextColor(s.Palette.TextMuted), s.NoShrink(true))
		ui.Text(name).Style(s.FontSize(fs(12)), s.FontWeight(s.Semibold), s.Grow(1), s.SingleLine(true)).Tooltip(name)
		ui.Text(func() string { return fmt.Sprintf("(%d)", countInFolder()) }).Style(tiny, muted, s.NoWrap(true), s.Padding(0, 4, 0, 0))
	})
}

// blankMenuItem renders one row of the sidebar blank-area create menu.
func blankMenuItem(label string, fn func()) {
	ui.Row().Style(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2),
		s.Padding(7, 12), s.Radius(radiusSm),
		s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)),
	).Label(label).OnClick(fn).Children(func() {
		ui.Text(label).Style(s.FontSize(fs(12)))
	})
}

// folderEditorDialog creates a new sidebar folder or renames an existing one.
func folderEditorDialog(st *state.AppState, editor *ui.Signal[*folderEdit]) {
	appDialogFor(editor, st, func(ed *folderEdit, panel ui.Element) {
		panel.Label(tr("文件夹"))
		panel.Style(s.Width(420), s.Padding(18), s.Gap(12))
		c := ui.Current()
		name := ui.NewSignal(ed.Original)
		errSig := ui.NewSignal("")
		renaming := ed.Original != ""
		title := tr("新建文件夹")
		if renaming {
			title = tr("重命名文件夹")
		}
		submit := func() {
			var err error
			if renaming {
				err = st.RenameFolder(c, ed.Original, name.Peek())
			} else {
				err = st.CreateFolder(c, name.Peek())
			}
			if err != nil {
				errSig.Set(err.Error())
				return
			}
			editor.Set(nil)
		}
		ui.Text(title).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
		ui.Text(tr("文件夹用于按环境、团队或项目对连接分组；右键文件夹可重命名或删除，右键连接可移动到文件夹。")).Style(hintStyle, s.LineHeight(1.5))
		field(tr("文件夹名称 *"), "", func() {
			ui.TextInput(name).Placeholder(tr("例如 生产环境 / 支付团队")).OnSubmit(submit).Label(tr("文件夹名称"))
		})
		errorBanner(func() string { return errSig.Get() })
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button(tr("取消")).Style(smallBtn).OnClick(func() { editor.Set(nil) })
			ui.PrimaryButton(tr("保存")).Style(smallBtn).OnClick(submit)
		})
	})
}

func confirmDeleteFolderDialog(st *state.AppState, folder *ui.Signal[string]) {
	appDialogFor(folder, st, func(name string, panel ui.Element) {
		panel.Label(tr("删除文件夹"))
		panel.Style(s.Width(420), s.Padding(18), s.Gap(12))
		c := ui.Current()
		ui.Text(tr("删除文件夹")).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
		ui.Text(fmt.Sprintf(tr("确定删除文件夹 “%s” 吗？文件夹内的连接不会被删除，只会移回顶层列表。"), name)).
			Style(s.FontSize(fs(13)))
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button(tr("取消")).Style(smallBtn).OnClick(func() { folder.Set("") })
			ui.Button(tr("确认删除")).Style(primaryDanger).OnClick(func() {
				st.DeleteFolder(c, name)
				folder.Set("")
			})
		})
	})
}

func createTopicDialog(st *state.AppState, open *ui.Signal[bool]) {
	appDialog(open, st, func(panel ui.Element) {
		panel.Label(tr("创建 Topic"))
		panel.Style(s.Width(460), s.Padding(18), s.Gap(12))
		c := ui.Current()
		name := ui.NewSignal("")
		parts := ui.NewSignal(strconv.Itoa(st.Prefs.Peek().EffectiveDefaultTopicPartitions()))
		repl := ui.NewSignal(strconv.Itoa(st.Prefs.Peek().EffectiveDefaultTopicReplicas()))
		retention := ui.NewSignal(strconv.Itoa(st.Prefs.Peek().EffectiveDefaultTopicRetentionHours()))
		errSig := ui.NewSignal("")

		submit := func() {
			n := strings.TrimSpace(name.Peek())
			if n == "" {
				errSig.Set(tr("请填写 Topic 名称"))
				return
			}
			pv, err := strconv.Atoi(strings.TrimSpace(parts.Peek()))
			if err != nil || pv < 1 || pv > 4096 {
				errSig.Set(tr("分区数需为 1–4096 的整数"))
				return
			}
			rv, err := strconv.Atoi(strings.TrimSpace(repl.Peek()))
			if err != nil || rv < 1 || rv > 64 {
				errSig.Set(tr("副本因子需为 1–64 的整数"))
				return
			}
			rt, err := strconv.Atoi(strings.TrimSpace(retention.Peek()))
			if err != nil || rt < 1 || rt > storage.MaxTopicRetentionHours {
				errSig.Set(fmt.Sprintf(tr("保存周期需为 1–%d 小时的整数"), storage.MaxTopicRetentionHours))
				return
			}
			st.CreateTopicWithRetention(c, n, pv, rv, rt)
			open.Set(false)
		}

		ui.Text(tr("创建 Topic")).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
		ui.Text(tr("将在当前连接的集群中创建新 Topic。")).Style(hintStyle)
		field(tr("Topic 名称 *"), tr("只允许字母、数字、点、下划线和短横线。"), func() {
			ui.TextInput(name).Placeholder(tr("例如 orders-events")).OnSubmit(submit).Label(tr("Topic 名称"))
		})
		ui.Row().Style(s.Gap(12)).Children(func() {
			ui.Column().Style(s.Grow(1), s.Gap(4)).Children(func() {
				ui.Text(tr("分区数 *")).Style(fieldLabelStyle)
				ui.TextInput(parts).Label(tr("分区数")).Style(s.Width(s.Fill))
			})
			ui.Column().Style(s.Grow(1), s.Gap(4)).Children(func() {
				ui.Text(tr("副本因子 *")).Style(fieldLabelStyle)
				ui.TextInput(repl).Label(tr("副本因子")).Style(s.Width(s.Fill))
			})
			ui.Column().Style(s.Grow(1), s.Gap(4)).Children(func() {
				ui.Text(tr("保存周期（小时） *")).Style(fieldLabelStyle)
				ui.TextInput(retention).Label(tr("保存周期（小时）")).Style(s.Width(s.Fill))
			})
		})
		errorBanner(func() string { return errSig.Get() })
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button(tr("取消")).Style(smallBtn).OnClick(func() { open.Set(false) })
			ui.PrimaryButton(tr("创建")).Style(smallBtn).OnClick(submit)
		})
	})
}

func confirmDeleteTopicDialog(st *state.AppState, topic, typed *ui.Signal[string]) {
	// A stale confirmation word from an earlier attempt must never enable a
	// later delete: clear the input each time the dialog opens.
	ui.Watch(topic.Get, func(name, _ string) {
		if name != "" {
			typed.Set("")
		}
	})
	appDialogFor(topic, st, func(name string, panel ui.Element) {
		panel.Label(tr("删除 Topic"))
		panel.Style(s.Width(440), s.Padding(18), s.Gap(12))
		c := ui.Current()
		ui.Text(tr("删除 Topic")).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
		ui.Text(fmt.Sprintf(tr("确定要删除 Topic “%s” 吗？该操作不可恢复，Topic 中的所有消息与消费进度都会被清除。"), name)).
			Style(s.FontSize(fs(13)), s.TextColor(s.Palette.Danger))
		// Deleting is irreversible, so every environment must type the
		// confirmation word — the sidebar path uses the same gate as the
		// in-topic delete dialog.
		deleteConfirmField(typed)
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button(tr("取消")).Style(smallBtn).OnClick(func() { topic.Set(""); typed.Set("") })
			ui.Button(tr("确认删除")).Style(primaryDanger).Disabled(func() bool {
				return !deleteConfirmOK(typed)
			}).OnClick(func() {
				if !deleteConfirmOK(typed) {
					return
				}
				st.DeleteTopic(c, name)
				topic.Set("")
				typed.Set("")
			})
		})
	})
}

func confirmDeleteProfileDialog(st *state.AppState, profileID *ui.Signal[string]) {
	appDialogFor(profileID, st, func(id string, panel ui.Element) {
		panel.Label(tr("删除连接"))
		panel.Style(s.Width(440), s.Padding(18), s.Gap(12))
		c := ui.Current()
		name := id
		if p, ok := st.Profile(id); ok {
			name = p.Name
		}
		busy := st.ProfileBusy(id)
		ui.Text(tr("删除连接")).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
		if busy {
			ui.Text(fmt.Sprintf(tr("连接 “%s” 当前仍处于连接状态，请先在左侧断开连接后再删除。"), name)).
				Style(s.FontSize(fs(13)), s.TextColor(s.Palette.Warning))
		} else {
			ui.Text(fmt.Sprintf(tr("确定删除连接 “%s” 吗？保存的配置与隔离存储的密码会一并移除，不影响 Kafka 集群本身。"), name)).
				Style(s.FontSize(fs(13)))
		}
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button(tr("取消")).Style(smallBtn).OnClick(func() { profileID.Set("") })
			ui.Button(tr("确认删除")).Style(primaryDanger).Disabled(busy).OnClick(func() {
				st.DeleteProfile(c, id)
				profileID.Set("")
			})
		})
	})
}
