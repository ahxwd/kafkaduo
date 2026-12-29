// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"maps"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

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
	shell := shellFor(st)
	editing := shell.editing
	if st.CreateTopicOpen == nil {
		st.CreateTopicOpen = ui.NewSignal(false)
	}
	creatingTopic := st.CreateTopicOpen
	confirmDeleteTopic := ui.NewSignal("")
	confirmDeleteTyped := ui.NewSignal("")
	confirmDeleteProfile := ui.NewSignal("")
	connFilter := ui.NewSignal("")
	folderEditor := shell.folderEditor
	renameFolder := ui.NewSignal("")
	newFolderName := ui.NewSignal("")
	newFolderErr := ui.NewSignal("")
	ui.Watch(folderEditor.Get, func(ed, prev *folderEdit) {
		if ed != nil && ed != prev {
			newFolderName.Set("")
			newFolderErr.Set("")
		}
	})
	confirmDeleteFolder := ui.NewSignal("")
	collapsedFolders := ui.NewSignalFunc(map[string]bool{}, maps.Equal)
	collapsedSections := ui.NewSignalFunc(map[string]bool{}, maps.Equal)
	dragOverFolder := ui.NewSignal("")
	sel := newSidebarSelection()
	blankMenu := ui.NewSignal(false)
	blankMenuPos := ui.NewSignal(ui.Point{})
	var treeScrollEl ui.Element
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
	// A tab click asks the sidebar to reveal its connection, folder chain,
	// section and target row. Expand the surrounding tree here; the
	// connection tree itself handles section filters and scrolling.
	ui.Watch(shell.locate.Get, func(req, prev sidebarLocate) {
		if req.Seq == 0 || req.ProfileID == "" || req.Seq <= shell.locateRootSeq {
			return
		}
		shell.locateRootSeq = req.Seq
		if strings.TrimSpace(connFilter.Peek()) != "" {
			connFilter.Set("")
		}
		if p, ok := st.Profile(req.ProfileID); ok {
			if folder := state.NormalizeFolderPathLenient(p.Folder); folder != "" && len(collapsedFolders.Peek()) > 0 {
				collapsedFolders.Update(func(m map[string]bool) map[string]bool {
					cp := maps.Clone(m)
					if cp == nil {
						cp = map[string]bool{}
					}
					parts := state.SplitFolderPath(folder)
					for i := 1; i <= len(parts); i++ {
						delete(cp, strings.Join(parts[:i], "/"))
					}
					return cp
				})
			}
		}
		if !expanded.Peek()[req.ProfileID] {
			expanded.Update(func(m map[string]bool) map[string]bool {
				cp := maps.Clone(m)
				if cp == nil {
					cp = map[string]bool{}
				}
				cp[req.ProfileID] = true
				return cp
			})
		}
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
		allProfiles := st.Profiles.Get()
		prefsFolders := st.Prefs.Get().ConnectionFolders
		collapsedMap := collapsedFolders.Get()
		q := strings.ToLower(strings.TrimSpace(connFilter.Get()))
		byFolder := map[string][]kafka.ClusterProfile{}
		var unfiled []kafka.ClusterProfile
		for _, p := range filtered {
			if f := state.NormalizeFolderPathLenient(p.Folder); f != "" {
				byFolder[f] = append(byFolder[f], p)
			} else {
				unfiled = append(unfiled, p)
			}
		}
		seen := map[string]bool{}
		var allFolders []string
		addWithAncestors := func(name string) {
			clean := state.NormalizeFolderPathLenient(name)
			if clean == "" {
				return
			}
			parts := state.SplitFolderPath(clean)
			for i := 1; i <= len(parts); i++ {
				prefix := strings.Join(parts[:i], "/")
				if seen[prefix] {
					continue
				}
				seen[prefix] = true
				allFolders = append(allFolders, prefix)
			}
		}
		for _, f := range prefsFolders {
			addWithAncestors(f)
		}
		for _, p := range allProfiles {
			addWithAncestors(p.Folder)
		}
		for f := range byFolder {
			addWithAncestors(f)
		}
		children := map[string][]string{}
		for _, f := range allFolders {
			parent := state.FolderParent(f)
			children[parent] = append(children[parent], f)
		}
		// The sort preference orders sibling folders and the connections in
		// each group; "default" keeps the saved order.
		sortMode := st.Prefs.Get().EffectiveSidebarSort()
		for parent := range children {
			sortFolderChildren(children[parent], sortMode)
		}
		for f := range byFolder {
			sortProfilesForSidebar(st, byFolder[f], sortMode)
		}
		sortProfilesForSidebar(st, unfiled, sortMode)
		// hasMatch marks every folder whose subtree contains a connection that
		// matches the current search, so searching keeps the ancestor chain
		// visible and auto-expanded.
		hasMatch := map[string]bool{}
		for f := range byFolder {
			for cur := f; cur != ""; cur = state.FolderParent(cur) {
				hasMatch[cur] = true
			}
		}
		out := make([]sidebarEntry, 0, len(filtered)+len(allFolders))
		var walk func(parent string, depth int)
		walk = func(parent string, depth int) {
			for _, f := range children[parent] {
				if q != "" && !hasMatch[f] {
					continue
				}
				out = append(out, sidebarEntry{Key: "folder:" + f, Folder: f, Depth: depth + 1})
				if q == "" && collapsedMap[f] {
					continue
				}
				walk(f, depth+1)
				for i := range byFolder[f] {
					p := byFolder[f][i]
					pf := f
					out = append(out, sidebarEntry{Key: "profile:" + p.ID, Profile: &p, InFolder: true, ParentFolder: pf, Depth: depth + 1})
				}
			}
		}
		walk("", 0)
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
	expandAll := func() {
		next := map[string]bool{}
		for _, p := range st.Profiles.Peek() {
			next[p.ID] = true
		}
		expanded.Set(next)
	}
	collapseAll := func() { expanded.Set(map[string]bool{}) }
	toggleAllExpanded := func() {
		if anyExpanded() {
			collapseAll()
			return
		}
		expandAll()
	}

	ui.Column().Style(sidebarBox, s.When(func() bool {
		return st.Prefs.Peek().EffectiveSidebarPosition() == "right"
	}, s.BorderWidth(0, 0, 0, 1))).Children(func() {
		// ---- Slim sidebar header: inline connection search + status line ----
		ui.Column().Style(s.Padding(space2, space2, space1, space2), s.Gap(space1)).Children(func() {
			ui.SearchField(connFilter).Placeholder(tr("搜索连接名称 / 地址 / client.id")).Label(tr("搜索连接")).
				Style(s.Grow(1), s.MinWidth(0), s.FontSize(fs(fontBody)), s.Padding(4, 26, 4, 28), s.MinHeight(28))
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1)).Children(func() {
				ui.Text(func() string {
					if n := sel.count(st); n > 0 {
						return fmt.Sprintf(tr("已选 %d 个连接"), n)
					}
					total := len(st.Profiles.Get())
					matched := len(filteredProfiles.Get())
					if matched != total {
						return fmt.Sprintf(tr("匹配 %d / %d 个连接"), matched, total)
					}
					return fmt.Sprintf(tr("%d 个连接 · %d 个在线"), total, onlineCount())
				}).Style(tiny, muted, s.Grow(1), s.SingleLine(true)).Tooltip(trf("按住 %s/Shift 可多选连接，拖到文件夹可批量移动", primaryShortcutModifier()))
				ui.Show(func() bool { return st.Debug != nil && st.Debug.Enabled.Get() }, func() {
					pill(tr("调试中"), "warning")
				})
				ui.Show(func() bool { return len(st.Profiles.Get()) > 1 }, func() {
					ui.Button(func() string {
						if anyExpanded() {
							return tr("全部收起")
						}
						return tr("全部展开")
					}).Label(tr("全部展开或收起连接")).Tooltip(tr("展开或收起全部连接的 Topics 与消费组")).
						Style(s.Of(compactActionBtn, s.Padding(space0, space2))).
						OnClick(toggleAllExpanded)
				})
				ui.Button(tr("治理")).Label(tr("批量连接治理")).Tooltip(tr("批量修改属性、重命名、清理无效连接、检测连通性、对比 Topic 与导入导出模板")).
					Style(s.Of(compactActionBtn, s.Padding(space0, space2))).OnClick(func() { openGovernance(st, &governanceRequest{}) })
				ui.Button("⇅").Label(tr("排序方式")).Tooltip(tr("连接与文件夹的排序方式：默认 / 名称升序 / 名称降序 / 连接优先")).
					Style(sidebarIconBtn).PopoverMenuButton(func(m *ui.Menu) {
					cur := st.Prefs.Peek().EffectiveSidebarSort()
					for _, opt := range sidebarSortOptions {
						value := opt.value
						m.Item(tr(opt.label)).Checked(cur == value).OnClick(func() { setSidebarSort(st, value) })
					}
				})
			})
		})

		// Shared builder for the scrollbar context menu and the visible footer
		// "⋯" button, so the hidden right-click shortcut stays discoverable.
		sidebarShortcutMenu := func(m *ui.Menu) {
			activeTab, hasTab := st.TabByID(st.ActiveTabID.Peek())
			hasTargetTab := hasTab && activeTab.ProfileID != ""
			p, hasProfile := st.ActiveProfile()
			connected := hasProfile && st.ConnStateOf(p.ID).Status == state.StatusConnected
			hasProfiles := len(st.Profiles.Peek()) > 0
			m.Item(tr("回到顶部")).OnClick(func() { treeScrollEl.ScrollTo(0, 0) })
			m.Item(tr("回到底部")).OnClick(func() { treeScrollEl.ScrollTo(0, math.MaxFloat32) })
			m.Item(tr("定位当前标签")).Disabled(!hasTargetTab).OnClick(func() { locateSidebarForTab(st, activeTab) })
			m.Separator()
			m.Submenu(tr("当前连接"), func(sm *ui.Menu) {
				sm.Item(tr("集群概览")).OnClick(func() {
					st.OpenBrokersTab(ui.Current())
					if tab, ok := st.TabByID("brokers:" + p.ID); ok && st.ActiveTabID.Peek() == tab.ID {
						locateSidebarForTab(st, tab)
					}
				})
				sm.Item("Topics").OnClick(func() { requestSidebarLocate(st, p.ID, sidebarLocateTopics, "") })
				sm.Item(tr("消费组")).OnClick(func() { requestSidebarLocate(st, p.ID, sidebarLocateGroups, "") })
				sm.Item(tr("日志目录分析")).OnClick(func() {
					st.OpenLogDirsTabFor(ui.Current(), p.ID)
					if tab, ok := st.TabByID("logdirs:" + p.ID); ok && st.ActiveTabID.Peek() == tab.ID {
						locateSidebarForTab(st, tab)
					}
				})
			}).Disabled(!connected)
			m.Separator()
			m.Item(tr("全部展开")).Disabled(!hasProfiles).OnClick(expandAll)
			m.Item(tr("全部收起")).Disabled(!hasProfiles).OnClick(collapseAll)
		}

		// ---- Connections as a tree ----
		// The tree scrolls over a blank-area backdrop: right-clicking (or a
		// two-finger press on a macOS trackpad) the empty space opens a small
		// create menu at the pointer, and dropping a connection there moves it
		// out of any folder back to the top level.
		ui.ZStack().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill)).Children(func() {
			blankPress := func(ev ui.PointerEvent) {
				if ev.Kind != ui.PointerPress {
					return
				}
				switch ev.Button {
				case 1:
					blankMenuPos.Set(ev.Window)
					blankMenu.Set(true)
				case 0:
					sel.clear()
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
			).OnPointer(blankPress).OnDrop[profileDrag](func(id profileDrag, at ui.Point) {
				dragOverFolder.Set("")
				dropProfileDrag(st, id, "")
			}).OnDrop[folderDrag](func(id folderDrag, at ui.Point) {
				dragOverFolder.Set("")
				st.MoveFolder(ui.Current(), string(id), "")
			})
			treeScroll := ui.ScrollView().Style(
				s.Width(s.Fill), s.Height(s.Fill),
				// Keep the row content clear of the overlaid scrollbar hit
				// strip so right-clicking the bar never opens a row menu.
				s.Padding(0, space4, space2, space2), s.Gap(space1),
			).OnDrop[profileDrag](func(id profileDrag, at ui.Point) {
				dragOverFolder.Set("")
				dropProfileDrag(st, id, "")
			}).OnDrop[folderDrag](func(id folderDrag, at ui.Point) {
				dragOverFolder.Set("")
				st.MoveFolder(ui.Current(), string(id), "")
			})
			treeScrollEl = treeScroll
			treeScroll.ScrollbarStyle(sidebarScrollbarStyle()).KeepScrollbars(true).
				// Take pointer presses only over the scrollbar track so the
				// engine's bar hit testing starts at this scroll container:
				// the transparent context-menu strip above is deep-hit for
				// right clicks but must not swallow left-button drags, and
				// blank areas keep reaching the backdrop below.
				HitTest(func(x, y float32, r ui.Rect) bool {
					return x >= r.W-sidebarScrollbarTrackWidth
				}).OnHover(func(bool) {})
			treeScroll.Children(func() {
				// The entries column takes the pointer over its own rows so
				// clicks on non-interactive labels do not fall through to the
				// blank-area backdrop; dropping on the top-level list moves a
				// connection out of its folder.
				ui.Column().Style(s.Width(s.Fill)).OnHover(func(bool) {}).
					OnDrop[profileDrag](func(id profileDrag, at ui.Point) {
					dragOverFolder.Set("")
					dropProfileDrag(st, id, "")
				}).OnDrop[folderDrag](func(id folderDrag, at ui.Point) {
					dragOverFolder.Set("")
					st.MoveFolder(ui.Current(), string(id), "")
				}).Children(func() {
					ui.Show(func() bool { return len(st.Profiles.Get()) == 0 }, func() {
						ui.Box().Style(s.Padding(space2, space2)).Children(func() {
							ui.Text(tr("还没有连接 · 点击 ＋ 新建")).Style(hintStyle, s.LineHeight(1.5)).Tooltip(tr("支持 Broker 直连与 ZooKeeper(chroot) 发现"))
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
							folderRow(st, e.Folder, e.Depth, collapsedFolders, folderEditor, renameFolder, confirmDeleteFolder, dragOverFolder, func() bool {
								return strings.TrimSpace(connFilter.Get()) != ""
							})
							return
						}
						if e.Profile == nil {
							return
						}
						connectionTree(st, *e.Profile, expanded, collapsedSections, creatingTopic,
							func(p kafka.ClusterProfile) {
								cp := p.Clone()
								editing.Set(&cp)
							}, func(id string) { confirmDeleteProfile.Set(id) }, e.InFolder, e.ParentFolder, e.Depth, dragOverFolder, sel,
							func() []string {
								entries := sidebarEntries.Peek()
								out := make([]string, 0, len(entries))
								for _, entry := range entries {
									if entry.Profile != nil {
										out = append(out, entry.Profile.ID)
									}
								}
								return out
							})
					})
				})
			})

			// The scrollbar shortcut strip sits above the tree and opens a
			// native context menu on right-click. It deliberately registers
			// no hover/click/focus flags: left-button presses and drags must
			// reach the tree's scrollbar underneath, while deep-hit still
			// finds this strip for the context menu. (Adding OnHover here would
			// make the strip a pointer target and block thumb dragging.)
			ui.Box().Style(
				s.Position(s.Absolute), s.Right(0), s.Top(0), s.Bottom(0),
				s.Width(sidebarScrollbarTrackWidth), s.Background(s.Transparent),
			).Label(tr("侧边栏快捷菜单")).
				ContextMenu(sidebarShortcutMenu)
		})

		// Inline folder creation lives at the bottom of the sidebar (not in
		// a modal dialog) and disappears together with the sidebar when it
		// is collapsed.
		sidebarFolderCreator(st, folderEditor, newFolderName, newFolderErr, sidebarShortcutMenu)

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
					if maxY := size.Height - 230; y > maxY {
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
						s.Padding(space1), s.Gap(space0), s.Radius(radiusLg),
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
						blankMenuItem(tr("批量连接治理…"), func() {
							blankMenu.Set(false)
							openGovernance(st, &governanceRequest{})
						})
						blankMenuItem(tr("导入连接模板…"), func() {
							blankMenu.Set(false)
							pickTemplateImport(st, ui.Current(), "")
						})
						blankMenuItem(tr("导出全部连接模板…"), func() {
							blankMenu.Set(false)
							exportTemplates(st, ui.Current(), profileIDs(st.Profiles.Peek()), "kafkaduo-all-templates")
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
	confirmDeleteFolderDialog(st, confirmDeleteFolder)
	folderRenameDialog(st, renameFolder)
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
	collapsedSections *ui.Signal[map[string]bool], creatingTopic *ui.Signal[bool],
	edit func(kafka.ClusterProfile), askDelete func(string), inFolder bool, folder string, depth int,
	dragOverFolder *ui.Signal[string], sel *sidebarSelection, visibleProfileIDs func() []string) {
	isExpanded := func() bool { return expanded.Get()[p.ID] }
	shell := shellFor(st)
	// Keep the per-profile runtime lazy: sidebar rows for idle saved
	// connections only need profile metadata, so rendering thousands of
	// connections does not allocate full Kafka / ksqlDB / ACL / group
	// runtimes for every offline profile.
	var profileRT *state.ProfileRuntime
	runtimeFor := func() *state.ProfileRuntime {
		if profileRT == nil {
			profileRT = st.Runtime(p.ID)
		}
		return profileRT
	}
	profileGroups := func() *state.GroupsData { return runtimeFor().Groups }
	var pendingLocate sidebarLocate
	locateFrames := 0
	// Search state is per connection: opening the Topic search on one
	// connection must not pop a search box (or filter the list) on every
	// other expanded connection.
	topicFilter := ui.NewSignal("")
	topicSearchOpen := ui.NewSignal(false)
	groupSearchOpen := ui.NewSignal(false)
	sectionKey := func(kind string) string { return p.ID + ":" + kind }
	var topicSearchEl, groupSearchEl *ui.Element
	// An active Topics / consumer-group search keeps that section expanded
	// so the matching rows are visible even if the section was collapsed.
	sectionCollapsed := func(kind string) bool {
		switch kind {
		case "topics":
			if strings.TrimSpace(topicFilter.Get()) != "" {
				return false
			}
			if strings.TrimSpace(runtimeFor().TopicHealthFilter.Get()) != "" {
				return false
			}
		case "groups":
			if strings.TrimSpace(profileGroups().Filter.Get()) != "" {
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
	// searching reports a search opened from the quick-search button on a
	// collapsed section: that expansion exists to surface results, so the
	// full list stays hidden until a query is typed (or the search closes).
	// A search box opened on an already-expanded section keeps the visible
	// list, and clearing the query restores it.
	topicsSearchFromCollapsed := ui.NewSignal(false)
	groupsSearchFromCollapsed := ui.NewSignal(false)
	ui.Watch(topicFilter.Get, func(q, _ string) {
		if strings.TrimSpace(q) != "" {
			topicsSearchFromCollapsed.Set(false)
		}
	})
	searchingTopics := func() bool {
		return topicSearchOpen.Get() && strings.TrimSpace(topicFilter.Get()) == "" && topicsSearchFromCollapsed.Peek()
	}
	searchingGroups := func() bool {
		return groupSearchOpen.Get() && strings.TrimSpace(profileGroups().Filter.Get()) == "" && groupsSearchFromCollapsed.Peek()
	}
	treeChevronBtn := s.Of(sidebarIconBtn, s.Width(iconLg), s.Height(iconLg), s.MinWidth(18), s.MinHeight(18))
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
			return runtimeFor().TopicsLoaded.Get()
		default:
			return false
		}
	}
	toggleExpanded := func() {
		// The tree children (overview / Topics / groups) only exist while
		// the connection is live, so an idle or failed connection ignores
		// the toggle instead of expanding an empty gap.
		if !keepTree() {
			return
		}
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
	pressMods := ui.Modifiers(0)
	rowClick := func() {
		mods := pressMods
		pressMods = 0
		if multiClick {
			multiClick = false
			return
		}
		multi := mods&ui.Cmd != 0
		if mods&ui.Shift != 0 {
			sel.selectRange(p.ID, visibleProfileIDs(), multi)
			return
		}
		if multi {
			sel.toggle(p.ID)
			return
		}
		sel.clear()
		sel.anchor.Set(p.ID)
		toggleExpanded()
	}
	// filteredTopics is computed once per Topics / filter change instead of on
	// every render pass (row list, empty hint and count all share it).
	filteredTopics := ui.NewMemoFunc(func() []kafka.TopicSummary {
		return filteredFor(st, topicFilter, p.ID)
	}, nil)
	filteredGroups := ui.NewMemoFunc(func() []kafka.GroupSummary {
		return filteredGroupsFor(profileGroups(), p.ID)
	}, nil)
	// Letter anchors: rows register their current element by item key and
	// unregister it when the row is disposed, so the strip always jumps to
	// a live row. The target the first item of each letter is resolved from
	// the current filtered list at click time instead of caching the row.
	topicAnchors := newAnchorRegistry()
	groupAnchors := newAnchorRegistry()
	metaAnchors := newAnchorRegistry()
	profileAnchorKey := "profile:" + p.ID
	clusterAnchorKey := "cluster:" + p.ID
	logDirsAnchorKey := "logdirs:" + p.ID
	topicsAnchorKey := "topics:" + p.ID
	groupsAnchorKey := "groups:" + p.ID
	topicRowKey := func(t kafka.TopicSummary) string { return p.ID + ":" + t.Name }
	groupRowKey := func(g kafka.GroupSummary) string { return p.ID + ":" + g.Group }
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
		total := len(groupsFor(profileGroups(), p.ID))
		if total == 0 {
			return ""
		}
		return fmt.Sprintf("%d/%d", len(filteredGroups.Get()), total)
	}, nil)
	// Tab clicks request a sidebar reveal: clear a hiding search filter,
	// expand the target section, then scroll the registered row into view
	// once the rebuilt list has mounted (with a few retries for layout).
	ui.Watch(shell.locate.Get, func(req, prev sidebarLocate) {
		if req.Seq == 0 || req.ProfileID != p.ID || shell.locateTreeHandled(p.ID, req.Seq) {
			return
		}
		shell.markLocateTree(p.ID, req.Seq)
		switch req.Kind {
		case state.TabTopic:
			if q := strings.ToLower(strings.TrimSpace(topicFilter.Peek())); q != "" && !state.ContainsFold(req.Name, q) {
				topicFilter.Set("")
			}
			topicSearchOpen.Set(false)
			topicsSearchFromCollapsed.Set(false)
			r := runtimeFor()
			if strings.TrimSpace(r.TopicHealthFilter.Peek()) != "" {
				r.TopicHealthFilter.Set("")
			}
			if sectionCollapsed("topics") {
				toggleSection("topics")
			}
		case state.TabGroups:
			g := profileGroups()
			name := req.Name
			if name == "" {
				name = g.SelectedGroup.Peek()
			}
			if q := strings.ToLower(strings.TrimSpace(g.Filter.Peek())); name != "" && q != "" && !state.ContainsFold(name, q) {
				g.Filter.Set("")
			}
			groupSearchOpen.Set(false)
			groupsSearchFromCollapsed.Set(false)
			if sectionCollapsed("groups") {
				toggleSection("groups")
			}
		case state.TabBrokers, sidebarLocateCluster, sidebarLocateLogDirs:
			if sectionCollapsed("cluster") {
				toggleSection("cluster")
			}
		case sidebarLocateTopics:
			if sectionCollapsed("topics") {
				toggleSection("topics")
			}
		case sidebarLocateGroups:
			if sectionCollapsed("groups") {
				toggleSection("groups")
			}
		}
		pendingLocate = req
		locateFrames = 30
	})
	ui.AfterFrame(func() {
		if pendingLocate.Seq == 0 {
			return
		}
		if pendingLocate.ProfileID != p.ID {
			pendingLocate = sidebarLocate{}
			locateFrames = 0
			return
		}
		target := ui.Element{}
		found := false
		switch pendingLocate.Kind {
		case state.TabTopic:
			if el, ok := topicAnchors.element(topicRowKey(kafka.TopicSummary{Name: pendingLocate.Name})); ok {
				target, found = el, true
			}
		case state.TabGroups:
			name := pendingLocate.Name
			if name == "" {
				name = profileGroups().SelectedGroup.Peek()
			}
			if name != "" {
				if el, ok := groupAnchors.element(groupRowKey(kafka.GroupSummary{Group: name})); ok {
					target, found = el, true
				}
			}
			if !found {
				if el, ok := metaAnchors.element(groupsAnchorKey); ok {
					target, found = el, true
				}
			}
		case state.TabBrokers, sidebarLocateCluster:
			if el, ok := metaAnchors.element(clusterAnchorKey); ok {
				target, found = el, true
			}
		case sidebarLocateLogDirs:
			if el, ok := metaAnchors.element(logDirsAnchorKey); ok {
				target, found = el, true
			}
		case sidebarLocateTopics:
			if el, ok := metaAnchors.element(topicsAnchorKey); ok {
				target, found = el, true
			}
		case sidebarLocateGroups:
			if el, ok := metaAnchors.element(groupsAnchorKey); ok {
				target, found = el, true
			}
		default:
			if el, ok := metaAnchors.element(profileAnchorKey); ok {
				target, found = el, true
			}
		}
		if found {
			target.ScrollIntoView(ui.ScrollIntoViewOptions{Align: s.Center})
			pendingLocate = sidebarLocate{}
			locateFrames = 0
			return
		}
		locateFrames--
		if locateFrames <= 0 {
			pendingLocate = sidebarLocate{}
		}
	})
	folderItems := func(m *ui.Menu) {
		folders := st.FolderList()
		targets := make([]string, 0, len(folders))
		for _, f := range folders {
			if f != p.Folder {
				targets = append(targets, f)
			}
		}
		if len(targets) == 0 && p.Folder == "" {
			return
		}
		m.Separator()
		m.Submenu(tr("移动到文件夹"), func(sm *ui.Menu) {
			if p.Folder != "" {
				sm.Item(tr("移出文件夹")).OnClick(func() { st.MoveProfileToFolder(ui.Current(), p.ID, "") })
				if len(targets) > 0 {
					sm.Separator()
				}
			}
			for _, f := range targets {
				folder := f
				sm.Item(folder).OnClick(func() { st.MoveProfileToFolder(ui.Current(), p.ID, folder) })
			}
		})
	}
	clusterItems := func(m *ui.Menu) {
		connected := st.ConnStateOf(p.ID).Status == state.StatusConnected
		m.Submenu(tr("集群工具"), func(sm *ui.Menu) {
			sm.Item(tr("集群概览")).Disabled(!connected).OnClick(func() { st.OpenBrokersTabFor(ui.Current(), p.ID) })
			sm.Item(tr("日志目录分析")).Disabled(!connected).OnClick(func() { st.OpenLogDirsTabFor(ui.Current(), p.ID) })
			sm.Separator()
			sm.Item("Topics").Disabled(!connected).OnClick(func() { st.OpenTopicsListFor(ui.Current(), p.ID) })
			sm.Item(tr("消费组")).Disabled(!connected).OnClick(func() { st.OpenGroupsListFor(ui.Current(), p.ID) })
		})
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
		clusterItems(m)
		m.Separator()
		m.Item(tr("批量治理此连接…")).OnClick(func() {
			openGovernance(st, &governanceRequest{Tab: "edit", IDs: []string{p.ID}})
		})
		m.Item(tr("导出连接模板…")).OnClick(func() {
			exportTemplates(st, ui.Current(), []string{p.ID}, "kafkaduo-connection-template")
		})
		m.Item(tr("以此连接为基准对比 Topic…")).OnClick(func() {
			openGovernance(st, &governanceRequest{Tab: "compare", Baseline: p.ID})
		})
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
		clusterItems(m)
		m.Separator()
		m.Item(tr("批量治理此连接…")).OnClick(func() {
			openGovernance(st, &governanceRequest{Tab: "edit", IDs: []string{p.ID}})
		})
		m.Item(tr("导出连接模板…")).OnClick(func() {
			exportTemplates(st, ui.Current(), []string{p.ID}, "kafkaduo-connection-template")
		})
		m.Item(tr("以此连接为基准对比 Topic…")).OnClick(func() {
			openGovernance(st, &governanceRequest{Tab: "compare", Baseline: p.ID})
		})
		m.Separator()
		m.Item(tr("删除连接")).Danger().Disabled(busy).OnClick(func() { askDelete(p.ID) })
	}
	treeStyle := s.Of(s.Gap(0))
	headerPadLeft := space1
	if inFolder {
		treeStyle = s.Of(treeStyle, s.Padding(0, 0, 0, space2))
		headerPadLeft += float32(depth) * treeIndent
	}
	tree := ui.Column().Style(treeStyle)
	if folder != "" {
		// A connection row inside a folder accepts drops for that folder, so
		// dragging onto any part of a folder's tree files the connection
		// there — and dragging another folder onto it moves that folder in.
		tree = tree.OnDragOver[profileDrag](func(id profileDrag, over bool) {
			if over {
				dragOverFolder.Set(folder)
			} else if dragOverFolder.Peek() == folder {
				dragOverFolder.Set("")
			}
		}).OnDrop[profileDrag](func(id profileDrag, at ui.Point) {
			dragOverFolder.Set("")
			dropProfileDrag(st, id, folder)
		}).OnDragOver[folderDrag](func(id folderDrag, over bool) {
			if over {
				if folderMoveAllowed(string(id), folder) {
					dragOverFolder.Set(folder)
				} else {
					dragOverFolder.Set("")
				}
				return
			}
			if dragOverFolder.Peek() == folder {
				dragOverFolder.Set("")
			}
		}).OnDrop[folderDrag](func(id folderDrag, at ui.Point) {
			dragOverFolder.Set("")
			if folderMoveAllowed(string(id), folder) {
				st.MoveFolder(ui.Current(), string(id), folder)
			}
		})
	}
	tree.Children(func() {
		// Header: one compact line with expander, status dot, name and the
		// environment / read-only badges. Connect, reconnect and disconnect
		// live in the right-click menu and the ⋯ menu; double-clicking a
		// disconnected connection connects it. Discovery, security and
		// client.id stay in the tooltip so each connection takes minimal
		// vertical space.
		profileHeader := ui.Row().Style(
			s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space0), s.Padding(0, space1, 0, headerPadLeft), s.Radius(radiusMd),
			s.BorderWidth(1), s.BorderColor(s.Transparent),
			s.Hover(s.Background(s.Palette.SurfaceHover)),
			s.When(active, rowSelected),
			s.When(func() bool { return sel.isSelected(p.ID) }, sidebarRowSelected),
		).ContextMenu(contextMenu)
		profileEntry := metaAnchors.register(profileAnchorKey, profileHeader)
		ui.OnCleanup(func() { metaAnchors.unregister(profileAnchorKey, profileEntry) })
		profileHeader.Children(func() {
			ui.Row().Style(
				s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1), s.Grow(1), s.MinWidth(0), s.MinHeight(rowHeight),
				s.Padding(0, space0), s.Radius(radiusMd), s.Cursor(s.CursorPointer),
				s.Hover(s.Background(s.Palette.SurfacePressed)),
			).Label(tr("展开或收起 ") + p.Name).Tooltip(fmt.Sprintf(tr("%s\n%s · %s · client.id: %s\n左键展开或收起，双击连接（断开时），右键或 ⋯ 菜单连接 / 断开 / 重连，拖到文件夹可移动"), p.Name, discoveryLabel(p), securityShort(p.SecurityProtocol), p.ClientID) + "\n" + trf("按住 %s/Shift 可多选连接，拖到文件夹可批量移动", primaryShortcutModifier())).
				OnPointer(func(ev ui.PointerEvent) {
					if ev.Kind != ui.PointerPress || ev.Button != 0 {
						return
					}
					pressMods = ev.Mods
					if ev.Clicks >= 2 {
						multiClick = true
						switch st.ConnStateOf(p.ID).Status {
						case state.StatusIdle, state.StatusError:
							st.ConnectProfile(ui.Current(), p.ID)
						}
					}
				}).OnClick(rowClick).DragFrom(func() any {
				ids := sel.idsForDrag(st)
				if sel.isSelectedPeek(p.ID) && len(ids) > 0 {
					return profileDrag{IDs: ids}
				}
				return profileDrag{IDs: []string{p.ID}}
			}).Children(func() {
				ui.Box().Style(
					s.Width(16), s.Height(16), s.NoShrink(true), s.Align(s.Center), s.Justify(s.Center),
					s.TextColor(s.Palette.TextMuted),
				).Children(func() {
					ui.Show(isExpanded, func() {
						ui.Icon(iconChevronDown).Style(s.Width(iconSm), s.Height(iconSm))
					}, func() {
						ui.Icon(iconChevronRight).Style(s.Width(iconSm), s.Height(iconSm))
					})
				})
				statusDot(func() string { return st.ConnStateOf(p.ID).Status }, p.EffectiveEnvColorHex())
				ui.Text(p.Name).Style(s.FontSize(fs(fontSection)), s.FontWeight(s.Semibold), s.Grow(1), s.SingleLine(true))
				envBadge(p)
				if p.ReadOnly {
					readOnlyBadge()
				} else {
					writableBadge()
				}
			})
			ui.Show(func() bool { return st.ConnStateOf(p.ID).Status == state.StatusConnecting }, func() {
				ui.Spinner().Style(s.Width(12), s.Height(12))
			})
			ui.Button("⋯").Label(tr("更多操作 ") + p.Name).Tooltip(tr("连接 / 断开 / 重连 / 编辑 / 复制 / 删除（需先断开连接）")).Style(sidebarIconBtn).PopoverMenuButton(moreMenu)
		})

		// Expanded tree children: every connected profile exposes its own
		// cluster overview, Topics and consumer groups. The render is gated
		// on keepTree as well, so an idle connection (or one still connecting
		// without loaded topics) leaves no empty bordered gap behind.
		ui.Show(func() bool { return isExpanded() && keepTree() }, func() {
			rt := runtimeFor()
			gd := rt.Groups
			ui.Watch(gd.Filter.Get, func(q, _ string) {
				if strings.TrimSpace(q) != "" {
					groupsSearchFromCollapsed.Set(false)
				}
			})
			// Children inherit the connection's folder depth indent so sections
			// (cluster / Topics / consumer groups) never drift left of their
			// parent connection inside nested folders.
			childIndent := float32(treeIndent)
			if inFolder {
				childIndent += float32(depth) * float32(treeIndent)
			}
			ui.Column().Style(
				s.Padding(space0, 0, space0, childIndent),
				s.BorderWidth(0, 0, 0, 1), s.BorderColor(s.Palette.Border.Alpha(0.35)),
			).Children(func() {
				ui.Show(keepTree, func() {
					activate := func() { st.ActivateProfile(ui.Current(), p.ID) }
					// Section contents are indented beyond the section chevron so
					// expanded Topics / consumer-group rows read as children instead
					// of lining up with the arrow.
					sectionBody := func(children func()) {
						ui.Column().Style(s.Padding(space0, 0, space0, float32(treeIndent)*2)).Children(children)
					}
					// Cluster overview as its own collapsible group.
					ui.Row().Style(clickRow, s.Cursor(s.CursorDefault)).Children(func() {
						sectionChevron("cluster", tr("收起或展开集群"), tr("收起或展开集群概览"))
						ui.Text(tr("集群")).Style(sectionTitle)
						ui.Spacer()
					})
					ui.Show(func() bool { return !sectionCollapsed("cluster") }, func() {
						sectionBody(func() {
							overviewRow := ui.Row().Style(clickRow, s.When(func() bool {
								tab, ok := st.TabByID(st.ActiveTabID.Get())
								return ok && tab.Kind == state.TabBrokers && tab.ProfileID == p.ID
							}, sidebarRowActive)).Label(tr("集群概览") + " · " + p.Name).OnClick(func() {
								st.OpenBrokersTabFor(ui.Current(), p.ID)
							})
							overviewEntry := metaAnchors.register(clusterAnchorKey, overviewRow)
							ui.OnCleanup(func() { metaAnchors.unregister(clusterAnchorKey, overviewEntry) })
							overviewRow.Children(func() {
								ui.Text(tr("集群概览")).Style(small)
							})
							logDirsRow := ui.Row().Style(clickRow, s.When(func() bool {
								tab, ok := st.TabByID(st.ActiveTabID.Get())
								return ok && tab.Kind == state.TabLogDirs && tab.ProfileID == p.ID
							}, sidebarRowActive)).Label(tr("日志目录分析") + " · " + p.Name).
								Tooltip(tr("打开该连接的日志目录分析")).OnClick(func() {
								st.OpenLogDirsTabFor(ui.Current(), p.ID)
							})
							logDirsEntry := metaAnchors.register(logDirsAnchorKey, logDirsRow)
							ui.OnCleanup(func() { metaAnchors.unregister(logDirsAnchorKey, logDirsEntry) })
							logDirsRow.Children(func() {
								ui.Text(tr("日志目录分析")).Style(small, s.SingleLine(true))
								ui.Spacer()
								ui.Dynamic(func() {
									snap := rt.LogDirs.Snapshot.Get()
									if snap != nil {
										ui.Text(dirCountCompact(len(snap.Dirs))).Style(tiny, muted, s.SingleLine(true), s.NoShrink(true)).
											Tooltip(dirSummaryText(len(snap.Dirs), snap.Disk.LogBytes))
										return
									}
									if rt.LogDirs.Loading.Get() {
										ui.Text(tr("加载中…")).Style(tiny, muted)
									}
								})
							})
						})
					})

					// ksqlDB as its own collapsible group (only when configured).
					ui.Show(func() bool { return strings.TrimSpace(p.KSQLDBURL) != "" }, func() {
						ui.Row().Style(clickRow, s.Cursor(s.CursorDefault)).Children(func() {
							sectionChevron("ksqldb", tr("收起或展开 ksqlDB"), tr("收起或展开 ksqlDB"))
							ui.Text("ksqlDB").Style(sectionTitle)
							ui.Spacer()
							ui.Show(rt.KSQL.Loading, func() { ui.Spinner().Style(s.Width(12), s.Height(12)) })
						})
						ui.Show(func() bool { return !sectionCollapsed("ksqldb") }, func() {
							sectionBody(func() {
								ui.Row().Style(clickRow).OnClick(func() {
									st.OpenKSQLDBTabFor(ui.Current(), p.ID)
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
					})

					// ACL permission matrix as its own collapsible group.
					ui.Row().Style(clickRow, s.Cursor(s.CursorDefault)).Children(func() {
						sectionChevron("acl", tr("收起或展开 ACL"), tr("收起或展开 ACL 权限"))
						ui.Text("ACL").Style(sectionTitle)
						ui.Spacer()
					})
					ui.Show(func() bool { return !sectionCollapsed("acl") }, func() {
						sectionBody(func() {
							ui.Row().Style(clickRow).Tooltip(tr("权限矩阵与一键读写授权")).OnClick(func() {
								st.OpenACLTabFor(ui.Current(), p.ID)
							}).Children(func() {
								ui.Icon(iconShield).Style(s.Width(12), s.Height(12), s.TextColor(s.Palette.TextMuted), s.NoShrink(true))
								ui.Text(tr("ACL 权限")).Style(small, s.SingleLine(true))
							})
						})
					})

					topicsHeader := ui.Row().Style(clickRow, s.Cursor(s.CursorDefault)).
						Label(tr("打开全部 Topics") + " · " + p.Name).
						Tooltip(tr("点击在右侧打开当前连接的全部 Topics 列表；点击左侧箭头展开或收起")).
						OnClick(func() {
							activate()
							st.OpenTopicsListFor(ui.Current(), p.ID)
						})
					topicsEntry := metaAnchors.register(topicsAnchorKey, topicsHeader)
					ui.OnCleanup(func() { metaAnchors.unregister(topicsAnchorKey, topicsEntry) })
					topicsHeader.Children(func() {
						sectionChevron("topics", tr("收起或展开 Topics"), tr("收起或展开 Topics 列表"))
						ui.Text("Topics").Style(sectionTitle)
						ui.Text(func() string { return fmt.Sprintf("(%d)", len(topicsForProfile(st, p.ID))) }).Style(tiny, muted)
						ui.Show(func() bool { return topicCount.Get() != "" }, func() {
							ui.Textf("%s", topicCount).Style(tiny, muted, s.NoWrap(true))
						})
						// Anomaly badge of the Topics group: only shown when the
						// health snapshot classified topics with anomalies.
						ui.Dynamic(func() {
							h := healthForProfile(st, p.ID)
							if h == nil {
								return
							}
							n := h.AnomalyTopicCount()
							if n <= 0 {
								return
							}
							tone := "warning"
							if h.OfflinePartitions > 0 {
								tone = "danger"
							}
							ui.Box().Tooltip(fmt.Sprintf(tr("异常 Topic %d 个 · Offline %d · 副本不足 %d · Leader 倾斜 %d"),
								n, h.OfflinePartitions, h.UnderReplicated, h.LeaderSkew)).Children(func() {
								pill(anomalyCountText(n), tone)
							})
						})
						ui.Show(func() bool { return strings.TrimSpace(rt.TopicHealthFilter.Get()) != "" }, func() {
							ui.Button("×").Label(tr("清除 Topics 异常筛选")).Tooltip(tr("清除按异常筛选，显示全部 Topic")).Style(sidebarIconBtn).OnClick(func() {
								rt.TopicHealthFilter.Set("")
							})
						})
						ui.Spacer()
						ui.Show(rt.TopicsLoading, func() { ui.Spinner().Style(s.Width(12), s.Height(12)) })
						ui.Show(func() bool { return !sectionCollapsed("topics") }, func() {
							ui.Button("").Label(tr("搜索 Topic 主题")).Tooltip(tr("焦点到内联搜索框检索 Topic")).Style(sidebarIconBtn).
								OnClick(func() {
									if topicSearchOpen.Peek() {
										if topicSearchEl != nil {
											(*topicSearchEl).Focus()
										}
									} else {
										topicSearchOpen.Set(true)
									}
								}).Children(func() {
								ui.Icon(iconSearch).Style(s.Width(iconMd), s.Height(iconMd))
							})
						})
						ui.Show(func() bool { return sectionCollapsed("topics") }, func() {
							ui.Button("").Label(tr("快速检索 Topic")).Tooltip(tr("分组已收起：点击展开并弹出 Topic 快速检索，输入关键词后只显示匹配结果")).
								Style(sidebarIconBtn).
								OnClick(func() {
									toggleSection("topics")
									topicsSearchFromCollapsed.Set(true)
									topicSearchOpen.Set(true)
								}).Children(func() {
								ui.Icon(iconSearch).Style(s.Width(iconMd), s.Height(iconMd))
							})
						})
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
						sectionBody(func() {
							ui.Show(func() bool {
								return topicSearchOpen.Get() || strings.TrimSpace(topicFilter.Get()) != ""
							}, func() {
								ui.Row().Style(s.Padding(space0, space2, space0, space2), s.Gap(space1), s.Align(s.Center)).Children(func() {
									el := ui.SearchField(topicFilter).Placeholder(tr("搜索 Topic 主题…")).Label(tr("搜索 Topic 主题")).AutoFocus().
										Style(s.Width(s.Fill), s.FontSize(fs(fontCaption)), s.Padding(2, 24, 2, 26), s.MinHeight(22))
									topicSearchEl = &el
									ui.Button("×").Label(tr("关闭 Topic 搜索")).Tooltip(tr("关闭搜索并清空关键词")).Style(sidebarIconBtn).OnClick(func() {
										topicFilter.Set("")
										topicSearchOpen.Set(false)
										topicsSearchFromCollapsed.Set(false)
									})
								})
							})
							ui.Show(func() bool { return len(topicLetters.Get()) > 0 && !searchingTopics() }, func() {
								letterStrip(topicLetters, func(letter string) (ui.Element, bool) {
									for _, t := range filteredTopics.Peek() {
										if anchorLetter(t.Name) == letter {
											return topicAnchors.element(topicRowKey(t))
										}
									}
									return ui.Element{}, false
								})
							})
							errorBanner(func() string { return topicsErrorForProfile(st, p.ID) })
							ui.Show(func() bool {
								return len(topicsForProfile(st, p.ID)) > 0 && len(filteredTopics.Get()) == 0
							}, func() {
								ui.Text(tr("没有匹配的 Topic")).Style(hintStyle, s.Padding(0, space0))
							})
							ui.Show(func() bool { return !searchingTopics() }, func() {
								ui.For(filteredTopics,
									topicRowKey, func(t kafka.TopicSummary) {
										topicName := t.Name
										row := ui.Row().Style(clickRow, s.When(func() bool {
											tab, ok := st.TabByID(st.ActiveTabID.Get())
											return ok && tab.Kind == state.TabTopic && tab.ProfileID == p.ID && tab.Topic == topicName
										}, sidebarRowActive)).ContextMenu(func(m *ui.Menu) {
											m.Item(tr("复制 Topic 名称")).OnClick(func() {
												ui.Current().WriteClipboard(t.Name)
												ui.Current().Toast(tr("已复制 Topic 名称"))
											})
											m.Item(tr("复制 Topic 与分区数")).OnClick(func() {
												ui.Current().WriteClipboard(fmt.Sprintf("%s (%d)", t.Name, t.PartitionCount))
												ui.Current().Toast(tr("已复制 Topic 信息"))
											})
											m.Item(tr("重分配副本…")).OnClick(func() {
												activate()
												st.OpenReassignTabFor(ui.Current(), p.ID, t.Name)
											})
										}).OnClick(func() {
											st.OpenTopicTabFor(ui.Current(), p.ID, t.Name)
										}).Children(func() {
											ui.Text(t.Name).Style(s.Grow(1), small, s.FontWeight(s.Medium), s.SingleLine(true)).
												Tooltip(fmt.Sprintf(tr("%s · %d 分区 · %s 条消息"), t.Name, t.PartitionCount, formatCount(t.MessageCount)))
											// Per-topic anomaly badge from the latest health
											// snapshot (offline / under-replicated / leader skew).
											ui.Dynamic(func() {
												h := healthForProfile(st, p.ID)
												if h == nil {
													return
												}
												th, ok := h.TopicHealthFor(t.Name)
												if !ok || !th.HasAnomaly() {
													return
												}
												ui.Box().Tooltip(topicHealthTooltip(th)).Children(func() {
													pill(anomalyCountText(th.AnomalyCount()), topicHealthTone(th))
												})
											})
											if t.Internal {
												pill(tr("内部"), "")
											}
										})
										key := topicRowKey(t)
										entry := topicAnchors.register(key, row)
										ui.OnCleanup(func() { topicAnchors.unregister(key, entry) })
									})
							})
						})

					})
					groupsHeader := ui.Row().Style(clickRow, s.Cursor(s.CursorDefault)).
						Label(tr("打开全部消费组") + " · " + p.Name).
						Tooltip(tr("点击在右侧打开当前连接的全部消费组列表；点击左侧箭头展开或收起")).
						OnClick(func() {
							activate()
							st.OpenGroupsListFor(ui.Current(), p.ID)
						})
					groupsEntry := metaAnchors.register(groupsAnchorKey, groupsHeader)
					ui.OnCleanup(func() { metaAnchors.unregister(groupsAnchorKey, groupsEntry) })
					groupsHeader.Children(func() {
						sectionChevron("groups", tr("收起或展开消费组"), tr("收起或展开消费组列表"))
						ui.Text(tr("消费组")).Style(sectionTitle)
						ui.Text(func() string {
							if gd.GroupsProfile.Get() == p.ID {
								return fmt.Sprintf("(%d)", len(gd.Groups.Get()))
							}
							return ""
						}).Style(tiny, muted)
						ui.Show(func() bool { return groupCount.Get() != "" }, func() {
							ui.Textf("%s", groupCount).Style(tiny, muted, s.NoWrap(true))
						})
						ui.Spacer()
						ui.Show(func() bool { return !sectionCollapsed("groups") }, func() {
							ui.Button("").Label(tr("搜索消费组")).Tooltip(tr("焦点到内联搜索框检索消费组")).Style(sidebarIconBtn).
								OnClick(func() {
									if groupSearchOpen.Peek() {
										if groupSearchEl != nil {
											(*groupSearchEl).Focus()
										}
									} else {
										groupSearchOpen.Set(true)
									}
								}).Children(func() {
								ui.Icon(iconSearch).Style(s.Width(iconMd), s.Height(iconMd))
							})
						})
						ui.Show(func() bool { return sectionCollapsed("groups") }, func() {
							ui.Button("").Label(tr("快速检索消费组")).Tooltip(tr("分组已收起：点击展开并弹出消费组快速检索，输入关键词后只显示匹配结果")).
								Style(sidebarIconBtn).
								OnClick(func() {
									toggleSection("groups")
									if gd.GroupsProfile.Peek() != p.ID {
										st.LoadGroupsFor(ui.Current(), p.ID)
									}
									groupsSearchFromCollapsed.Set(true)
									groupSearchOpen.Set(true)
								}).Children(func() {
								ui.Icon(iconSearch).Style(s.Width(iconMd), s.Height(iconMd))
							})
						})
						ui.Button("↻").Label(tr("刷新消费组")).Tooltip(tr("刷新消费组")).Style(sidebarIconBtn).
							Disabled(func() bool { return gd.Loading.Get() }).
							OnClick(func() { st.LoadGroupsFor(ui.Current(), p.ID) })
					})
					ui.Show(func() bool { return !sectionCollapsed("groups") }, func() {
						sectionBody(func() {
							ui.Show(func() bool { return gd.GroupsProfile.Get() == p.ID }, func() {
								ui.Show(func() bool {
									return groupSearchOpen.Get() || strings.TrimSpace(gd.Filter.Get()) != ""
								}, func() {
									ui.Row().Style(s.Padding(space0, space2, space0, space2), s.Gap(space1), s.Align(s.Center)).Children(func() {
										el := ui.SearchField(gd.Filter).Placeholder(tr("搜索消费组 ID…")).Label(tr("搜索消费组")).AutoFocus().
											Style(s.Width(s.Fill), s.FontSize(fs(fontCaption)), s.Padding(2, 24, 2, 26), s.MinHeight(22))
										groupSearchEl = &el
										ui.Button("×").Label(tr("关闭消费组搜索")).Tooltip(tr("关闭搜索并清空关键词")).Style(sidebarIconBtn).OnClick(func() {
											gd.Filter.Set("")
											groupSearchOpen.Set(false)
											groupsSearchFromCollapsed.Set(false)
										})
									})
								})
								ui.Show(func() bool { return len(groupLetters.Get()) > 0 && !searchingGroups() }, func() {
									letterStrip(groupLetters, func(letter string) (ui.Element, bool) {
										for _, g := range filteredGroups.Peek() {
											if anchorLetter(g.Group) == letter {
												return groupAnchors.element(groupRowKey(g))
											}
										}
										return ui.Element{}, false
									})
								})
								ui.Show(func() bool {
									return len(groupsFor(gd, p.ID)) > 0 && len(filteredGroups.Get()) == 0
								}, func() {
									ui.Text(tr("没有匹配的消费组")).Style(hintStyle, s.Padding(0, space0))
								})
								ui.Show(func() bool { return !searchingGroups() }, func() {
									ui.For(filteredGroups,
										groupRowKey, func(g kafka.GroupSummary) {
											groupName := g.Group
											lagStyle := s.Of(
												tiny, muted, s.NoWrap(true),
												s.When(func() bool {
													return g.TotalLag > 0 && g.TotalLag >= st.Prefs.Get().EffectiveLagWarnThreshold()
												}, s.TextColor(s.Palette.Warning)),
											)
											row := ui.Row().Style(clickRow, s.When(func() bool {
												tab, ok := st.TabByID(st.ActiveTabID.Get())
												return ok && tab.Kind == state.TabGroups && tab.ProfileID == p.ID && gd.SelectedGroup.Get() == groupName
											}, sidebarRowActive)).ContextMenu(func(m *ui.Menu) {
												m.Item(tr("复制消费组 ID")).OnClick(func() {
													ui.Current().WriteClipboard(g.Group)
													ui.Current().Toast(tr("已复制消费组 ID"))
												})
												m.Item(tr("复制消费组与积压")).OnClick(func() {
													ui.Current().WriteClipboard(fmt.Sprintf("%s (lag %d)", g.Group, g.TotalLag))
													ui.Current().Toast(tr("已复制消费组信息"))
												})
											}).OnClick(func() {
												st.OpenGroupsTabFor(ui.Current(), p.ID, g.Group)
											}).Children(func() {
												toneDot(stateTone(g.State))
												ui.Text(g.Group).Style(s.Grow(1), small, s.SingleLine(true)).Tooltip(g.Group + " · " + g.State)
												heartbeatSidebarSparkline(st, gd, g.Group)
												ui.Box().Style(s.Padding(space0, space2), s.MinWidth(30), s.Align(s.End), s.NoShrink(true)).Children(func() {
													ui.Text(formatCount(g.TotalLag)).Style(lagStyle)
												})
											})
											key := groupRowKey(g)
											entry := groupAnchors.register(key, row)
											ui.OnCleanup(func() { groupAnchors.unregister(key, entry) })
										})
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

// anchorEntry is one mounted row registered for letter-anchor jumps.
type anchorEntry struct {
	el ui.Element
}

// anchorRegistry maps item keys to their currently mounted row element. A
// row registers on mount and unregisters on cleanup; stale entries from
// disposed rows can therefore never shadow freshly rebuilt rows.
type anchorRegistry struct {
	entries map[string]*anchorEntry
}

func newAnchorRegistry() *anchorRegistry {
	return &anchorRegistry{entries: map[string]*anchorEntry{}}
}

func (r *anchorRegistry) register(key string, el ui.Element) *anchorEntry {
	entry := &anchorEntry{el: el}
	r.entries[key] = entry
	return entry
}

func (r *anchorRegistry) unregister(key string, entry *anchorEntry) {
	if r.entries[key] == entry {
		delete(r.entries, key)
	}
}

func (r *anchorRegistry) element(key string) (ui.Element, bool) {
	entry, ok := r.entries[key]
	if !ok {
		return ui.Element{}, false
	}
	return entry.el, true
}

// letterStrip renders the clickable anchor letters of a long list; tapping
// one scrolls that letter's first row into view inside the tree. The strip
// re-renders with the letters memo, so filtering updates it live. target is
// resolved at click time so it always points at a mounted row.
func letterStrip(letters *ui.Memo[[]string], target func(string) (ui.Element, bool)) ui.Element {
	return ui.Row().Style(s.Padding(space0, space2, space0, space2), s.Gap(space0), s.Wrap(true)).Children(func() {
		ui.For(letters, func(l string) string { return "letter:" + l }, func(l string) {
			letter := l
			ui.Button(letter).Tooltip(tr("跳转到 ") + letter).Style(letterStripBtn).OnClick(func() {
				if el, ok := target(letter); ok {
					// Scroll minimally so the first matching row enters the
					// viewport while the letter strip itself stays reachable
					// for the next jump.
					el.ScrollIntoView(ui.ScrollIntoViewOptions{})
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
	// The shared Topic health filter (driven by the overview diagnostic strip
	// and the Topics card chips) narrows the sidebar list of the same cluster.
	healthFilter := strings.TrimSpace(st.TopicHealthFilterFor(profileID).Get())
	h := healthForProfile(st, profileID)
	applyHealth := healthFilter != ""
	if applyHealth && h == nil {
		return nil
	}
	if q == "" && !hideInternal && !applyHealth {
		return all
	}
	out := make([]kafka.TopicSummary, 0, len(all))
	for _, t := range all {
		if hideInternal && t.Internal {
			continue
		}
		if q != "" && !state.ContainsFold(t.Name, q) {
			continue
		}
		if applyHealth {
			th, ok := h.TopicHealthFor(t.Name)
			if !ok || !th.MatchesFilter(healthFilter) {
				continue
			}
		}
		out = append(out, t)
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

// sidebarEntry is one row of the flattened sidebar tree: either a folder
// header (Folder non-empty, Profile nil) or a connection row. Depth is 1-based
// for folders (1 = top level) and the folder depth for connections inside a
// folder (0 for unfiled connections).
type sidebarEntry struct {
	Key          string
	Folder       string
	Profile      *kafka.ClusterProfile
	InFolder     bool
	ParentFolder string
	Depth        int
}

// folderDrag is the drag payload of a folder row being dragged into another
// folder (or the top level). It is a distinct type from profileDrag so drop
// targets can tell folders and connections apart.
type folderDrag string

// folderMoveAllowed reports whether dragging folder into target is legal:
// the target must not be the folder itself or one of its descendants.
func folderMoveAllowed(folder, target string) bool {
	return folder != target && !strings.HasPrefix(target, folder+"/")
}

// sidebarSortOption is one entry of the sidebar sort picker.
type sidebarSortOption struct {
	value string
	label string
}

// sidebarSortOptions lists the sidebar sort modes in picker order.
var sidebarSortOptions = []sidebarSortOption{
	{storage.SidebarSortDefault, "默认排序"},
	{storage.SidebarSortNameAsc, "名称升序"},
	{storage.SidebarSortNameDesc, "名称降序"},
	{storage.SidebarSortConnectedFirst, "连接优先"},
}

// setSidebarSort persists the sidebar sort preference.
func setSidebarSort(st *state.AppState, mode string) {
	prefs := st.Prefs.Peek()
	if prefs.EffectiveSidebarSort() == mode {
		return
	}
	prefs.SidebarSort = mode
	st.UpdatePrefs(ui.Current(), prefs)
}

// sortFolderChildren orders sibling folder paths in place for the sidebar
// sort mode. Name modes compare the leaf segment case-insensitively; the
// default and connected-first modes keep the saved order.
func sortFolderChildren(paths []string, mode string) {
	switch mode {
	case storage.SidebarSortNameAsc, storage.SidebarSortNameDesc:
		desc := mode == storage.SidebarSortNameDesc
		sort.Slice(paths, func(i, j int) bool {
			a, b := strings.ToLower(state.FolderBase(paths[i])), strings.ToLower(state.FolderBase(paths[j]))
			if desc {
				return a > b
			}
			return a < b
		})
	}
}

// sortProfilesForSidebar orders one sidebar group of connections in place.
// Name modes compare connection names case-insensitively (stable, so equal
// names keep their saved order); connected-first moves online connections
// ahead while keeping the saved order inside each half.
func sortProfilesForSidebar(st *state.AppState, list []kafka.ClusterProfile, mode string) {
	online := func(p kafka.ClusterProfile) bool {
		switch st.ConnStateOf(p.ID).Status {
		case state.StatusConnected, state.StatusConnecting:
			return true
		}
		return false
	}
	switch mode {
	case storage.SidebarSortNameAsc, storage.SidebarSortNameDesc:
		desc := mode == storage.SidebarSortNameDesc
		sort.SliceStable(list, func(i, j int) bool {
			a, b := strings.ToLower(list[i].Name), strings.ToLower(list[j].Name)
			if desc {
				return a > b
			}
			return a < b
		})
	case storage.SidebarSortConnectedFirst:
		sort.SliceStable(list, func(i, j int) bool {
			return online(list[i]) && !online(list[j])
		})
	}
}

// profileDrag is the drag payload of one or more selected connection rows.
// It is distinct from folderDrag so drop targets tell the two apart.
type profileDrag struct {
	IDs []string
}

func dropProfileDrag(st *state.AppState, drag profileDrag, folder string) {
	if len(drag.IDs) == 0 {
		return
	}
	st.MoveProfilesToFolder(ui.Current(), drag.IDs, folder)
}

// sidebarSelection is the sidebar's multi-select state: Ctrl/Cmd-click toggles
// rows, Shift-click selects a contiguous range in the visible tree, and
// dragging any selected row moves the whole selection into a folder. Only
// local profile IDs are tracked; cluster data is never touched by selection.
type sidebarSelection struct {
	selected *ui.Signal[map[string]bool]
	anchor   *ui.Signal[string]
}

func newSidebarSelection() *sidebarSelection {
	return &sidebarSelection{
		selected: ui.NewSignalFunc(map[string]bool{}, maps.Equal),
		anchor:   ui.NewSignal(""),
	}
}

// isSelected reads through Get for reactive row styling.
func (s *sidebarSelection) isSelected(id string) bool { return s.selected.Get()[id] }

// isSelectedPeek is the handler-safe (untracked) variant.
func (s *sidebarSelection) isSelectedPeek(id string) bool { return s.selected.Peek()[id] }

// count returns the number of selected profiles that still exist.
func (s *sidebarSelection) count(st *state.AppState) int {
	sel := s.selected.Get()
	n := 0
	for _, p := range st.Profiles.Get() {
		if sel[p.ID] {
			n++
		}
	}
	return n
}

func (s *sidebarSelection) toggle(id string) {
	next := maps.Clone(s.selected.Peek())
	if next == nil {
		next = map[string]bool{}
	}
	if next[id] {
		delete(next, id)
	} else {
		next[id] = true
	}
	s.selected.Set(next)
	s.anchor.Set(id)
}

func (s *sidebarSelection) selectRange(id string, visible []string, add bool) {
	next := map[string]bool{}
	if add {
		next = maps.Clone(s.selected.Peek())
		if next == nil {
			next = map[string]bool{}
		}
	}
	anchor := s.anchor.Peek()
	from, to := -1, -1
	for i, vid := range visible {
		if vid == anchor {
			from = i
		}
		if vid == id {
			to = i
		}
	}
	if from < 0 || to < 0 {
		next[id] = true
		s.anchor.Set(id)
	} else {
		if from > to {
			from, to = to, from
		}
		for i := from; i <= to && i < len(visible); i++ {
			next[visible[i]] = true
		}
	}
	s.selected.Set(next)
}

func (s *sidebarSelection) clear() {
	if len(s.selected.Peek()) > 0 {
		s.selected.Set(map[string]bool{})
	}
	if s.anchor.Peek() != "" {
		s.anchor.Set("")
	}
}

// idsForDrag returns selected IDs in the saved profile order.
func (s *sidebarSelection) idsForDrag(st *state.AppState) []string {
	sel := s.selected.Peek()
	if len(sel) == 0 {
		return nil
	}
	out := make([]string, 0, len(sel))
	for _, p := range st.Profiles.Peek() {
		if sel[p.ID] {
			out = append(out, p.ID)
		}
	}
	return out
}

// folderEdit is the inline folder creation payload: empty Parent creates a
// top-level folder, non-empty Parent creates a subfolder under it.
type folderEdit struct {
	Parent string
}

// folderRow renders one collapsible folder header with its subtree connection
// count, batch-connect progress and a context menu (new subfolder, batch
// connect / disconnect / cancel, rename, delete). Depth indents nested
// folders.
func folderRow(st *state.AppState, name string, depth int, collapsed *ui.Signal[map[string]bool],
	editor *ui.Signal[*folderEdit], rename *ui.Signal[string], askDelete *ui.Signal[string], dragOver *ui.Signal[string], searching func() bool) {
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
	countInFolder := ui.NewMemoFunc(func() int {
		path := state.NormalizeFolderPathLenient(name)
		n := 0
		for _, p := range st.Profiles.Get() {
			f := state.NormalizeFolderPathLenient(p.Folder)
			if f == path || strings.HasPrefix(f, path+"/") {
				n++
			}
		}
		return n
	}, nil)
	progress := func() state.FolderConnectProgress {
		if st.FolderStates == nil {
			return state.FolderConnectProgress{}
		}
		return st.FolderStates.Get()[name]
	}
	progressPeek := func() state.FolderConnectProgress {
		if st.FolderStates == nil {
			return state.FolderConnectProgress{}
		}
		return st.FolderStates.Peek()[name]
	}
	display := state.FolderBase(name)
	if display == "" {
		display = name
	}
	indent := float32(0)
	if depth > 1 {
		indent = float32(depth-1) * treeIndent
	}
	ui.Row().Style(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1), s.Padding(space0, space1, space0, space1+indent), s.MinHeight(rowHeight), s.Radius(radiusMd),
		s.BorderWidth(1), s.BorderColor(s.Transparent),
		s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)),
		s.When(func() bool { return dragOver.Get() == name }, s.Of(
			s.Background(s.Palette.Accent.Alpha(0.12)), s.BorderColor(s.Palette.Accent),
		)),
	).Label(tr("展开或收起文件夹 ") + name).Tooltip(name).ContextMenu(func(m *ui.Menu) {
		if depth < state.MaxFolderDepth {
			m.Item(tr("新建子文件夹")).OnClick(func() { editor.Set(&folderEdit{Parent: name}) })
		}
		if progressPeek().Running {
			m.Item(tr("取消批量连接")).OnClick(func() { st.CancelFolderConnect(name) })
		} else {
			m.Item(tr("一键连接当前文件夹下所有连接")).OnClick(func() { st.ConnectFolder(ui.Current(), name) })
		}
		m.Item(tr("一键断开当前文件夹下所有连接")).OnClick(func() { st.DisconnectFolder(ui.Current(), name) })
		m.Separator()
		m.Item(tr("批量治理此文件夹…")).OnClick(func() {
			openGovernance(st, &governanceRequest{Tab: "edit", IDs: profileIDs(st.FolderProfiles(name))})
		})
		m.Item(tr("导出此文件夹模板…")).OnClick(func() {
			exportTemplates(st, ui.Current(), profileIDs(st.FolderProfiles(name)), "kafkaduo-folder-template")
		})
		m.Item(tr("导入模板到此文件夹…")).OnClick(func() {
			pickTemplateImport(st, ui.Current(), name)
		})
		m.Separator()
		m.Item(tr("重命名文件夹")).OnClick(func() { rename.Set(name) })
		m.Item(tr("删除文件夹")).Danger().OnClick(func() { askDelete.Set(name) })
	}).OnClick(toggle).Drag(folderDrag(name)).
		OnDragOver[profileDrag](func(id profileDrag, over bool) {
		if over {
			dragOver.Set(name)
		} else if dragOver.Peek() == name {
			dragOver.Set("")
		}
	}).OnDrop[profileDrag](func(id profileDrag, at ui.Point) {
		dragOver.Set("")
		dropProfileDrag(st, id, name)
	}).
		// Folders drag into other folders too; dropping onto the folder
		// itself or one of its descendants is silently ignored.
		OnDragOver[folderDrag](func(id folderDrag, over bool) {
		if over {
			if folderMoveAllowed(string(id), name) {
				dragOver.Set(name)
			} else {
				dragOver.Set("")
			}
			return
		}
		if dragOver.Peek() == name {
			dragOver.Set("")
		}
	}).OnDrop[folderDrag](func(id folderDrag, at ui.Point) {
		dragOver.Set("")
		if folderMoveAllowed(string(id), name) {
			st.MoveFolder(ui.Current(), string(id), name)
		}
	}).Children(func() {
		ui.Box().Style(
			s.Width(16), s.Height(16), s.NoShrink(true), s.Align(s.Center), s.Justify(s.Center),
			s.TextColor(s.Palette.TextMuted),
		).Children(func() {
			ui.Show(isCollapsed, func() {
				ui.Icon(iconChevronRight).Style(s.Width(iconSm), s.Height(iconSm))
			}, func() {
				ui.Icon(iconChevronDown).Style(s.Width(iconSm), s.Height(iconSm))
			})
		})
		ui.Icon(iconFolder).Style(s.Width(iconMd), s.Height(iconMd), s.TextColor(s.Palette.TextMuted), s.NoShrink(true))
		ui.Text(display).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Semibold), s.Grow(1), s.SingleLine(true)).Tooltip(name)
		ui.Show(func() bool { return progress().Running }, func() {
			ui.Spinner().Style(s.Width(iconSm), s.Height(iconSm))
			ui.Text(func() string {
				p := progress()
				txt := fmt.Sprintf("%d/%d", p.Completed, p.Total)
				if p.Failed > 0 {
					txt += fmt.Sprintf(" · %s%d", tr("失败 "), p.Failed)
				}
				return txt
			}).Style(tiny, muted, s.NoWrap(true)).Tooltip(tr("当前文件夹批量连接进度（受控并发，右键可取消）"))
		})
		ui.Text(func() string { return fmt.Sprintf("(%d)", countInFolder.Get()) }).Style(tiny, muted, s.NoWrap(true), s.Padding(0, space1, 0, 0))
	})
}

// blankMenuItem renders one row of the sidebar blank-area create menu.
func blankMenuItem(label string, fn func()) {
	sidebarMenuItem(label, false, fn)
}

// sidebarMenuItem renders one clickable row of a sidebar popup menu, muted
// and inert when disabled.
func sidebarMenuItem(label string, disabled bool, fn func()) {
	base := s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2),
		s.Padding(space2, space3), s.Radius(radiusSm),
	)
	if disabled {
		base = s.Of(base, s.TextColor(s.Palette.TextMuted), s.Cursor(s.CursorDefault))
	} else {
		base = s.Of(base, s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)))
	}
	row := ui.Row().Style(base).Label(label)
	if !disabled {
		row = row.OnClick(fn)
	}
	row.Children(func() {
		ui.Text(label).Style(s.FontSize(fs(fontBody)))
	})
}

// sidebarFolderCreator renders the sidebar's bottom folder-creation area: a
// compact "＋ 新建文件夹" action that expands into an inline name field with
// validation right at the bottom of the sidebar, without a modal dialog.
func sidebarFolderCreator(st *state.AppState, editor *ui.Signal[*folderEdit], name, errSig *ui.Signal[string], shortcutMenu func(*ui.Menu)) {
	c := ui.Current()
	ui.Column().Style(
		s.BorderWidth(1, 0, 0, 0), s.BorderColor(s.Palette.Border),
		s.Padding(space1, space2, space1, space2), s.Gap(space1), s.NoShrink(true),
	).Children(func() {
		ui.Show(func() bool { return editor.Get() == nil }, func() {
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space1)).Children(func() {
				ui.Button(tr("＋ 新建文件夹")).Label(tr("侧栏底部新建文件夹")).
					Tooltip(tr("在侧栏底部内联创建文件夹，不弹出对话框；最多支持 3 层嵌套")).
					Style(s.Of(ghostBtn, s.Grow(1), s.Justify(s.Start), s.Gap(space1), s.Padding(space1, space2), s.MinHeight(26))).
					OnClick(func() {
						errSig.Set("")
						name.Set("")
						editor.Set(&folderEdit{})
					})
				if shortcutMenu != nil {
					ui.Button("⋯").Label(tr("打开侧边栏快捷菜单")).Tooltip(tr("侧边栏快捷操作：回到顶部 / 底部、定位当前标签、当前连接与全部展开 / 收起")).
						Style(sidebarIconBtn).PopoverMenuButton(shortcutMenu)
				}
			})
		})
		ui.Show(func() bool { return editor.Get() != nil }, func() {
			ui.Dynamic(func() {
				ed := editor.Get()
				if ed == nil {
					return
				}
				title := tr("新建文件夹")
				placeholder := tr("例如 生产环境 / 支付团队")
				if ed.Parent != "" {
					title = tr("新建子文件夹")
					placeholder = tr("例如 支付团队")
				}
				submit := func() {
					cur := editor.Peek()
					if cur == nil {
						return
					}
					var err error
					if cur.Parent != "" {
						err = st.CreateSubFolder(c, cur.Parent, name.Peek())
					} else {
						err = st.CreateFolder(c, name.Peek())
					}
					if err != nil {
						errSig.Set(err.Error())
						return
					}
					editor.Set(nil)
					name.Set("")
					errSig.Set("")
				}
				ui.Text(title).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Semibold))
				if ed.Parent != "" {
					ui.Text(fmt.Sprintf(tr("父文件夹：%s（当前第 %d 层，最多 %d 层）"), ed.Parent, state.FolderDepth(ed.Parent), state.MaxFolderDepth)).
						Style(tiny, muted, s.SingleLine(true)).Tooltip(ed.Parent)
				} else {
					ui.Text(tr("最多支持 3 层嵌套，用 / 分隔")).Style(tiny, muted, s.SingleLine(true))
				}
				ui.TextInput(name).Placeholder(placeholder).OnSubmit(submit).Label(tr("文件夹名称")).AutoFocus().
					Style(s.Width(s.Fill), s.MinHeight(26), s.FontSize(fs(fontBody)))
				errorBanner(func() string { return errSig.Get() })
				ui.Row().Style(s.Direction(s.Horizontal), s.Justify(s.End), s.Align(s.Center), s.Gap(space2)).Children(func() {
					ui.Button(tr("取消")).Style(s.Of(secondaryBtn, s.Padding(space0, space2), s.MinHeight(22))).OnClick(func() {
						errSig.Set("")
						name.Set("")
						editor.Set(nil)
					})
					ui.PrimaryButton(tr("保存")).Style(smallBtn).OnClick(submit)
				})
			})
		})
	})
}

// folderRenameDialog renames an existing sidebar folder in a modal dialog.
func folderRenameDialog(st *state.AppState, rename *ui.Signal[string]) {
	appDialogFor(rename, st, func(orig string, panel ui.Element) {
		panel.Label(tr("文件夹"))
		panel.Style(s.Width(420), s.Padding(space4), s.Gap(space3))
		c := ui.Current()
		name := ui.NewSignal(orig)
		errSig := ui.NewSignal("")
		submit := func() {
			if err := st.RenameFolder(c, orig, name.Peek()); err != nil {
				errSig.Set(err.Error())
				return
			}
			rename.Set("")
		}
		ui.Text(tr("重命名文件夹")).Style(pageTitle).
			Tooltip(tr("最多支持 3 层嵌套，用 / 分隔；右键文件夹可新建子文件夹、连接或删除。"))
		field(tr("文件夹名称 *"), "", func() {
			ui.TextInput(name).Placeholder(tr("例如 生产环境 / 支付团队")).OnSubmit(submit).Label(tr("文件夹名称"))
		})
		errorBanner(func() string { return errSig.Get() })
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { rename.Set("") })
			ui.PrimaryButton(tr("保存")).Style(smallBtn).OnClick(submit)
		})
	})
}

func confirmDeleteFolderDialog(st *state.AppState, folder *ui.Signal[string]) {
	appDialogFor(folder, st, func(name string, panel ui.Element) {
		panel.Label(tr("删除文件夹"))
		panel.Style(s.Width(420), s.Padding(space4), s.Gap(space3))
		c := ui.Current()
		ui.Text(tr("删除文件夹")).Style(pageTitle)
		ui.Text(fmt.Sprintf(tr("删除文件夹 “%s”？"), name)).
			Style(s.FontSize(fs(fontSection))).
			Tooltip(tr("文件夹内的连接不会被删除，子文件夹和连接会上移一级；若它是顶层文件夹，则其中的项移到顶层列表。"))
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { folder.Set("") })
			ui.Button(tr("确认删除")).Style(primaryDanger).OnClick(func() {
				st.DeleteFolder(c, name)
				folder.Set("")
			})
		})
	})
}

func createTopicDialog(st *state.AppState, open *ui.Signal[bool]) {
	// Bind the dialog to the connection that opened it. Switching the active
	// connection while the dialog is open must never create the Topic on
	// another cluster.
	targetProfileID := ui.NewSignal("")
	ui.Watch(open.Get, func(isOpen, prev bool) {
		if isOpen && !prev {
			targetProfileID.Set(st.ActiveProfileID.Peek())
		}
	})
	targetProfile := func() (kafka.ClusterProfile, bool) {
		if id := targetProfileID.Peek(); id != "" {
			return st.Profile(id)
		}
		return st.ActiveProfileSnapshot()
	}
	appDialog(open, st, func(panel ui.Element) {
		panel.Label(tr("创建 Topic"))
		panel.Style(s.Width(520), s.Padding(space4), s.Gap(space3))
		c := ui.Current()
		prefs := st.Prefs.Peek()
		name := ui.NewSignal("")
		parts := ui.NewSignal(strconv.Itoa(prefs.EffectiveDefaultTopicPartitions()))
		repl := ui.NewSignal(strconv.Itoa(prefs.EffectiveDefaultTopicReplicas()))
		retention := ui.NewSignal(strconv.Itoa(prefs.EffectiveDefaultTopicRetentionHours()))
		compression := ui.NewSignal(prefs.EffectiveDefaultTopicCompression())
		cleanup := ui.NewSignal(prefs.EffectiveDefaultTopicCleanupPolicy())
		minISR := ui.NewSignal(func() string {
			if v := prefs.EffectiveDefaultTopicMinInsyncReplicas(); v > 0 {
				return strconv.Itoa(v)
			}
			return ""
		}())
		typedConfirm := ui.NewSignal("")
		errSig := ui.NewSignal("")

		submit := func() {
			n := strings.TrimSpace(name.Peek())
			if n == "" {
				errSig.Set(tr("请填写 Topic 名称"))
				return
			}
			prof, ok := targetProfile()
			if !ok {
				errSig.Set(tr("请先连接集群"))
				return
			}
			if prof.ReadOnly {
				errSig.Set(tr("只读模式已开启，禁止创建 Topic"))
				return
			}
			if prof.IsProd() && !typedConfirmOK(typedConfirm, n) {
				errSig.Set(tr("生产环境创建 Topic 需输入 Topic 名称确认"))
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
			configs := map[string]string{
				"retention.ms": strconv.FormatInt(int64(rt)*int64(time.Hour/time.Millisecond), 10),
			}
			if v := strings.TrimSpace(compression.Peek()); v != "" {
				configs["compression.type"] = v
			}
			if v := strings.TrimSpace(cleanup.Peek()); v != "" {
				configs["cleanup.policy"] = v
			}
			if raw := strings.TrimSpace(minISR.Peek()); raw != "" {
				mv, merr := strconv.Atoi(raw)
				if merr != nil || mv < 1 || mv > 64 {
					errSig.Set(tr("min.insync.replicas 需为 1–64 的整数（留空跟随集群默认）"))
					return
				}
				configs["min.insync.replicas"] = strconv.Itoa(mv)
			}
			// The state layer enforces read_only again and the prod typed
			// confirmation has been checked above. Pass the captured profile
			// so an active-profile switch cannot redirect the write.
			st.CreateTopicWithConfigFor(c, prof.ID, n, pv, rv, configs)
			open.Set(false)
		}

		ui.Text(tr("创建 Topic")).Style(pageTitle).
			Tooltip(tr("默认值来自设置的“创建 Topic 默认值”；选择“集群默认”的压缩 / 清理策略与 min.insync.replicas 不写入 Topic 配置。"))
		field(tr("Topic 名称 *"), tr("只允许字母、数字、点、下划线和短横线。"), func() {
			ui.TextInput(name).Placeholder(tr("例如 orders-events")).OnSubmit(submit).Label(tr("Topic 名称"))
		})
		ui.Row().Style(s.Gap(space3)).Children(func() {
			ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
				ui.Text(tr("分区数 *")).Style(fieldLabelStyle)
				ui.TextInput(parts).Label(tr("分区数")).Style(s.Width(s.Fill))
			})
			ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
				ui.Text(tr("副本因子 *")).Style(fieldLabelStyle)
				ui.TextInput(repl).Label(tr("副本因子")).Style(s.Width(s.Fill))
			})
			ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
				ui.Text(tr("保存周期（小时） *")).Style(fieldLabelStyle)
				ui.TextInput(retention).Label(tr("保存周期（小时）")).Style(s.Width(s.Fill))
			})
		})
		ui.Row().Style(s.Gap(space3)).Children(func() {
			ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
				ui.Text(tr("压缩方式")).Style(fieldLabelStyle)
				ui.SelectNamed(compression, topicCompressionOptions, func(v string) string {
					if v == "" {
						return tr("集群默认")
					}
					return v
				}).Label(tr("压缩方式")).Style(s.Width(s.Fill))
			})
			ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
				ui.Text(tr("清理策略")).Style(fieldLabelStyle)
				ui.SelectNamed(cleanup, topicCleanupOptions, func(v string) string {
					if v == "" {
						return tr("集群默认")
					}
					return v
				}).Label(tr("清理策略")).Style(s.Width(s.Fill))
			})
			ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
				ui.Text("min.insync.replicas").Style(fieldLabelStyle)
				ui.TextInput(minISR).Placeholder(tr("留空集群默认")).Label("min.insync.replicas").Style(s.Width(s.Fill))
			})
		})
		ui.Show(func() bool {
			p, ok := targetProfile()
			return ok && p.IsProd()
		}, func() {
			ui.DynamicOn(name.Get, func(want string) {
				prodConfirmField(typedConfirm, "Topic", want)
			})
		})
		errorBanner(func() string { return errSig.Get() })
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { open.Set(false) })
			ui.Button(tr("创建")).Style(secondaryBtn).Disabled(func() bool {
				p, ok := targetProfile()
				if !ok || !p.IsProd() {
					return false
				}
				return !typedConfirmOK(typedConfirm, name.Get())
			}).OnClick(submit)
		})
	})
}

func confirmDeleteTopicDialog(st *state.AppState, topic, typed *ui.Signal[string]) {
	targetProfileID := ui.NewSignal("")
	// A stale confirmation from an earlier attempt must never enable a later
	// delete, and the target connection is captured when the dialog opens so
	// a profile switch cannot redirect the delete to another cluster.
	ui.Watch(topic.Get, func(name, _ string) {
		if name != "" {
			typed.Set("")
			targetProfileID.Set(st.ActiveProfileID.Peek())
		}
	})
	appDialogFor(topic, st, func(name string, panel ui.Element) {
		panel.Label(tr("删除 Topic"))
		panel.Style(s.Width(440), s.Padding(space4), s.Gap(space3))
		c := ui.Current()
		p, _ := groupsProfile(st, targetProfileID.Peek())
		needTyped := p.RequiresTypedConfirm(kafka.WriteDeleteTopic)
		confirmOK := func() bool {
			if needTyped {
				return typedConfirmOK(typed, name)
			}
			return deleteConfirmOK(typed)
		}
		ui.Text(tr("删除 Topic")).Style(pageTitle)
		ui.Text(fmt.Sprintf(tr("确定要删除 Topic “%s” 吗？"), name)).
			Style(s.FontSize(fs(fontSection)), s.TextColor(s.Palette.Danger)).
			Tooltip(tr("该操作不可恢复，Topic 中的所有消息与消费进度都会被清除。"))
		if needTyped {
			prodConfirmField(typed, "Topic", name)
		} else {
			deleteConfirmField(typed, "Topic", name)
		}
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { topic.Set(""); typed.Set("") })
			ui.Button(tr("确认删除")).Style(primaryDanger).Disabled(func() bool {
				return !confirmOK()
			}).OnClick(func() {
				if !confirmOK() {
					return
				}
				st.DeleteTopicFor(c, targetProfileID.Peek(), name)
				topic.Set("")
				typed.Set("")
			})
		})
	})
}

func confirmDeleteProfileDialog(st *state.AppState, profileID *ui.Signal[string]) {
	appDialogFor(profileID, st, func(id string, panel ui.Element) {
		panel.Label(tr("删除连接"))
		panel.Style(s.Width(440), s.Padding(space4), s.Gap(space3))
		c := ui.Current()
		name := id
		if p, ok := st.Profile(id); ok {
			name = p.Name
		}
		busy := st.ProfileBusy(id)
		ui.Text(tr("删除连接")).Style(pageTitle)
		if busy {
			ui.Text(fmt.Sprintf(tr("连接 “%s” 当前仍处于连接状态，请先在左侧断开连接后再删除。"), name)).
				Style(s.FontSize(fs(fontSection)), s.TextColor(s.Palette.Warning))
		} else {
			ui.Text(fmt.Sprintf(tr("确定删除连接 “%s” 吗？保存的配置与隔离存储的密码会一并移除，不影响 Kafka 集群本身。"), name)).
				Style(s.FontSize(fs(fontSection)))
		}
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { profileID.Set("") })
			ui.Button(tr("确认删除")).Style(primaryDanger).Disabled(busy).OnClick(func() {
				st.DeleteProfile(c, id)
				profileID.Set("")
			})
		})
	})
}
