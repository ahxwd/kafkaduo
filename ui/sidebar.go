package uiapp

import (
	"fmt"
	"maps"
	"strconv"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// Sidebar renders the left navigation: a compact connection list that expands
// into the cluster overview, topics and consumer groups, plus the dialogs that
// belong to them (connection editor, create topic, import/export, deletes).
// collapsed hides the whole pane (the workspace then shows the expand button).
func Sidebar(st *state.AppState, collapsed *ui.Signal[bool]) {
	c := ui.Current()
	editing := ui.NewSignal[*kafka.ClusterProfile](nil)
	creatingTopic := ui.NewSignal(false)
	confirmDeleteTopic := ui.NewSignal("")
	confirmDeleteProfile := ui.NewSignal("")
	showBackup := ui.NewSignal(false)
	showRestore := ui.NewSignal(false)
	topicFilter := ui.NewSignal("")
	connFilter := ui.NewSignal("")
	collapsedSections := ui.NewSignalFunc(map[string]bool{}, maps.Equal)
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

	ui.Column().Style(sidebarBox).Children(func() {
		// ---- Header: brand + collapse + new connection ----
		ui.Row().Style(
			s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2),
			s.Padding(space3, space3, space2, space3),
		).Children(func() {
			ui.Text("KafkaDuo").Style(s.FontSize(14), s.FontWeight(s.Bold), s.Grow(1))
			ui.Button("«").Label(tr("收起侧边栏")).Tooltip(tr("收起侧边栏，让工作区使用全部宽度")).Style(sidebarIconBtn).
				OnClick(func() { collapsed.Set(true) })
			ui.Button(tr("新建连接")).Label(tr("新建连接")).Tooltip(tr("新建连接")).Style(s.Of(smallBtn, s.MinHeight(28))).OnClick(func() {
				p := kafka.NewProfile()
				editing.Set(&p)
			})
		})

		// ---- Connection search and bulk expand/collapse ----
		ui.Column().Style(s.Padding(0, space3, space2, space3), s.Gap(space1)).Children(func() {
			ui.TextInput(connFilter).Placeholder(tr("搜索连接名称 / 地址 / client.id")).Label(tr("搜索连接")).
				Style(s.Width(s.Fill), s.FontSize(12), s.Padding(4, 8), s.MinHeight(26))
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1)).Children(func() {
				ui.Text(func() string {
					total := len(st.Profiles.Get())
					matched := len(filteredProfiles.Get())
					if matched != total {
						return fmt.Sprintf(tr("匹配 %d / %d 个连接"), matched, total)
					}
					return fmt.Sprintf(tr("%d 个连接 · %d 个在线"), total, onlineCount())
				}).Style(tiny, muted, s.Grow(1), s.SingleLine(true))
				ui.Show(func() bool { return len(st.Profiles.Get()) > 1 }, func() {
					ui.Button(func() string {
						if anyExpanded() {
							return tr("全部收起")
						}
						return tr("全部展开")
					}).Label(tr("全部展开或收起连接")).Tooltip(tr("展开或收起全部连接的 Topics 与消费组")).
						Style(s.Of(smallBtn, s.Padding(2, 8), s.FontSize(11), s.MinHeight(22))).
						OnClick(toggleAllExpanded)
				})
			})
		})

		// ---- Connections as a tree ----
		ui.ScrollView().Style(s.Grow(1), s.Padding(0, space2, space2, space2), s.Gap(4)).Children(func() {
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
			ui.For(filteredProfiles, func(p kafka.ClusterProfile) string { return p.ID }, func(p kafka.ClusterProfile) {
				connectionTree(st, p, expanded, collapsedSections, topicFilter, creatingTopic,
					func(p kafka.ClusterProfile) {
						cp := p.Clone()
						editing.Set(&cp)
					}, func(id string) { confirmDeleteProfile.Set(id) })
			})
		})

		// ---- Footer ----
		ui.Column().Style(s.Padding(space2, space3), s.Gap(space1), s.BorderWidth(1, 0, 0, 0), s.BorderColor(s.Palette.Border)).Children(func() {
			ui.Row().Style(s.Align(s.Center), s.Gap(space1)).Children(func() {
				ui.Text("v"+st.CurrentVersion()).Style(tiny, muted)
				ui.Show(func() bool { return st.Debug != nil && st.Debug.Enabled.Get() }, func() {
					pill(tr("调试中"), "warning")
				})
				ui.Spacer()
				ui.Button(tr("设置")).Label(tr("打开设置")).Tooltip(tr("设置与在线更新")).Style(ghostBtn).OnClick(func() {
					st.SettingsOpen.Set(true)
				})
				ui.Button(tr("备份")).Label(tr("备份")).Tooltip(tr("备份连接、凭据与设置为 JSON 文件（可后量子加密）")).Style(ghostBtn).OnClick(func() { showBackup.Set(true) })
				ui.Button(tr("恢复")).Label(tr("恢复")).Tooltip(tr("从备份文件恢复连接、凭据与设置")).Style(ghostBtn).OnClick(func() { showRestore.Set(true) })
			})
		})
	})

	// ---- Dialogs ----
	connEditor(st, editing, func(id string) { st.ReconnectCluster(c, id) })
	createTopicDialog(st, creatingTopic)
	confirmDeleteTopicDialog(st, confirmDeleteTopic)
	confirmDeleteProfileDialog(st, confirmDeleteProfile)
	backupDialog(st, showBackup)
	restoreDialog(st, showRestore)
	settingsDialog(st, st.SettingsOpen)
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
	edit func(kafka.ClusterProfile), askDelete func(string)) {
	isExpanded := func() bool { return expanded.Get()[p.ID] }
	sectionKey := func(kind string) string { return p.ID + ":" + kind }
	sectionCollapsed := func(kind string) bool { return collapsedSections.Get()[sectionKey(kind)] }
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
	sectionChevron := func(kind, label, tooltip string) {
		ui.Button(func() string {
			if sectionCollapsed(kind) {
				return "▸"
			}
			return "▾"
		}).Label(label).Tooltip(tooltip).Style(sidebarIconBtn).OnClick(func() { toggleSection(kind) })
	}
	active := func() bool { return st.ActiveProfileID.Get() == p.ID }
	rt := st.Runtime(p.ID)
	gd := rt.Groups
	// keepTree stays true while a live connection is reconnecting so the
	// expanded tree (overview / topics / groups) does not collapse and the
	// row's 重连 / 断开 buttons stay mounted. Unmounting the clicked button
	// during reconnect makes MyGo move keyboard focus to the first focusable
	// element (the first connection), which looks like focus jumping back to
	// the first connection.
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
	// filteredTopics is computed once per Topics / filter change instead of on
	// every render pass (row list, empty hint and count all share it).
	filteredTopics := ui.NewMemoFunc(func() []kafka.TopicSummary {
		return filteredFor(st, topicFilter, p.ID)
	}, nil)
	filteredGroups := ui.NewMemoFunc(func() []kafka.GroupSummary {
		return filteredGroupsFor(gd, p.ID)
	}, nil)
	moreMenu := func(m *ui.Menu) {
		busy := st.ProfileBusy(p.ID)
		if busy {
			m.Item(tr("请先断开连接后再编辑或删除")).Disabled(true)
			m.Separator()
		}
		m.Item(tr("编辑连接")).Disabled(busy).OnClick(func() { edit(p) })
		m.Item(tr("复制连接")).Disabled(busy).OnClick(func() { st.DuplicateProfile(ui.Current(), p.ID) })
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
		m.Item(tr("删除连接")).Danger().Disabled(busy).OnClick(func() { askDelete(p.ID) })
	}
	connectBtnStyle := s.Of(smallBtn, s.Padding(2, 8), s.FontSize(11), s.MinHeight(22))

	ui.Column().Style(s.Gap(2)).Children(func() {
		// Header card: two compact lines.
		ui.Column().Style(
			s.Direction(s.Vertical), s.Gap(2), s.Padding(6, space2), s.Radius(radiusLg),
			s.BorderWidth(1), s.BorderColor(s.Transparent),
			s.Hover(s.Background(s.Palette.SurfaceHover)),
			s.When(active, rowSelected),
		).ContextMenu(contextMenu).Children(func() {
			// Line 1: clickable expander + dot + name, then actions.
			ui.Row().Style(s.Gap(6), s.Align(s.Center)).Children(func() {
				ui.Row().Style(
					s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(6), s.Grow(1), s.MinWidth(0), s.MinHeight(28),
					s.Padding(2, 2), s.Radius(radiusMd), s.Cursor(s.CursorPointer),
					s.Hover(s.Background(s.Palette.SurfacePressed)),
				).Label(tr("展开或收起 ") + p.Name).Tooltip(tr("左键展开或收起 Topics 与消费组；右键连接 / 断开 / 重连")).OnClick(toggleExpanded).Children(func() {
					ui.Text(func() string {
						if isExpanded() {
							return "▾"
						}
						return "▸"
					}).Style(
						s.FontSize(16), s.FontWeight(s.Bold), s.Width(18), s.NoShrink(true),
						s.TextColor(s.Palette.TextMuted),
					)
					statusDot(func() string { return st.ConnStateOf(p.ID).Status })
					ui.Text(p.Name).Style(s.FontSize(13), s.FontWeight(s.Semibold), s.Grow(1), s.SingleLine(true)).
						Tooltip(fmt.Sprintf(tr("%s\n%s · %s · client.id: %s\n左键展开或收起，右键连接 / 断开 / 重连"), p.Name, discoveryLabel(p), securityShort(p.SecurityProtocol), p.ClientID))
				})
				ui.Show(func() bool { return st.ConnStateOf(p.ID).Status == state.StatusConnecting }, func() {
					ui.Spinner().Style(s.Width(14), s.Height(14))
				})
				ui.Show(func() bool {
					stt := st.ConnStateOf(p.ID).Status
					return stt == state.StatusIdle || stt == state.StatusError
				}, func() {
					ui.Button(tr("连接")).Label(tr("连接 ") + p.Name).Tooltip(tr("连接到 ") + p.Name).Style(connectBtnStyle).OnClick(func() {
						st.ConnectProfile(ui.Current(), p.ID)
					})
				})
				ui.Button("⋯").Label(tr("更多操作 ") + p.Name).Tooltip(tr("编辑 / 复制 / 删除（需先断开连接）")).Style(sidebarIconBtn).PopoverMenuButton(moreMenu)
			})
			// Line 2: one secondary line with state or discovery/security.
			ui.Row().Style(s.Gap(space1), s.Align(s.Center), s.Padding(0, 0, 0, 22)).Children(func() {
				ui.Text(func() string {
					cs := st.ConnStateOf(p.ID)
					switch cs.Status {
					case state.StatusConnected:
						return fmt.Sprintf(tr("已连接 · %d Broker / %d Topic"), cs.Brokers, cs.Topics)
					case state.StatusConnecting:
						return tr("连接中…")
					case state.StatusError:
						return tr("连接失败：") + cs.Message
					default:
						return discoveryLabel(p) + " · " + securityShort(p.SecurityProtocol)
					}
				}).Style(tiny, muted, s.Grow(1), s.SingleLine(true))
				ui.Show(keepTree, func() {
					ui.Button(tr("重连")).Label(tr("重新连接 ") + p.Name).Style(ghostBtn).
						Disabled(func() bool { return st.ConnStateOf(p.ID).Status == state.StatusConnecting }).
						OnClick(func() {
							st.ReconnectCluster(ui.Current(), p.ID)
						})
					ui.Button(tr("断开")).Label(tr("断开连接 ") + p.Name).Style(ghostBtn).
						Disabled(func() bool { return st.ConnStateOf(p.ID).Status == state.StatusConnecting }).
						OnClick(func() {
							st.DisconnectCluster(ui.Current(), p.ID)
						})
				})
			})
		})

		// Expanded tree children: every connected profile exposes its own
		// cluster overview, Topics and consumer groups.
		ui.Show(isExpanded, func() {
			ui.Column().Style(
				s.Padding(space1, 0, 2, 18), s.Gap(1),
				s.BorderWidth(0, 0, 0, 1), s.BorderColor(s.Palette.Border),
			).Children(func() {
				ui.Show(keepTree, func() {
					activate := func() { st.ActivateProfile(ui.Current(), p.ID) }
					ui.Row().Style(clickRow, s.Padding(2, 6)).OnClick(func() {
						activate()
						st.OpenBrokersTab(ui.Current())
					}).Children(func() {
						ui.Text(tr("集群概览")).Style(small)
						ui.Spacer()
						ui.Text(func() string { return fmt.Sprintf("%d Brokers", len(rt.Brokers.Get())) }).Style(tiny, muted)
					})

					ui.Row().Style(clickRow, s.Padding(2, 6)).OnClick(func() {
						activate()
						st.OpenKSQLDBTab(ui.Current())
					}).Children(func() {
						ui.Text("ksqlDB").Style(sectionTitle)
						ui.Text(func() string {
							if strings.TrimSpace(p.KSQLDBURL) == "" {
								return tr("未配置")
							}
							krt := rt.KSQL
							if krt.Loaded.Get() {
								return fmt.Sprintf("%d Streams · %d Tables · %d Queries", len(krt.Streams.Get()), len(krt.Tables.Get()), len(krt.Queries.Get()))
							}
							if krt.Loading.Get() {
								return tr("加载中…")
							}
							return tr("已配置")
						}).Style(tiny, muted, s.SingleLine(true))
						ui.Spacer()
						ui.Show(rt.KSQL.Loading, func() { ui.Spinner().Style(s.Width(12), s.Height(12)) })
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
							OnClick(func() {
								activate()
								creatingTopic.Set(true)
							})
					})
					ui.Show(func() bool { return !sectionCollapsed("topics") }, func() {
						ui.Box().Style(s.Padding(0, 2, 2, 2)).Children(func() {
							ui.TextInput(topicFilter).Placeholder(tr("搜索 Topic 主题…")).Label(tr("搜索 Topic 主题")).Style(s.Width(s.Fill), s.FontSize(11), s.Padding(2, 6), s.MinHeight(22))
						})
						errorBanner(func() string { return topicsErrorForProfile(st, p.ID) })
						ui.Show(func() bool {
							return len(topicsForProfile(st, p.ID)) > 0 && len(filteredTopics.Get()) == 0
						}, func() {
							ui.Text(tr("没有匹配的 Topic")).Style(hintStyle, s.Padding(0, 2))
						})
						ui.For(filteredTopics,
							func(t kafka.TopicSummary) string { return p.ID + ":" + t.Name }, func(t kafka.TopicSummary) {
								ui.Row().Style(clickRow, s.Padding(2, 6)).OnClick(func() {
									activate()
									st.OpenTopicTab(ui.Current(), t.Name)
								}).Children(func() {
									ui.Text(t.Name).Style(s.Grow(1), small, s.FontWeight(s.Medium), s.SingleLine(true)).
										Tooltip(fmt.Sprintf(tr("%s · %d 分区 · %s 条消息"), t.Name, t.PartitionCount, formatCount(t.MessageCount)))
									if t.Internal {
										pill(tr("内部"), "")
									}
									ui.Textf(tr("%d 分区"), t.PartitionCount).Style(tiny, muted, s.NoWrap(true))
								})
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
							ui.Box().Style(s.Padding(0, 2, 2, 2)).Children(func() {
								ui.TextInput(gd.Filter).Placeholder(tr("搜索消费组 ID…")).Label(tr("搜索消费组")).Style(s.Width(s.Fill), s.FontSize(11), s.Padding(2, 6), s.MinHeight(22))
							})
							ui.Show(func() bool {
								return len(groupsFor(gd, p.ID)) > 0 && len(filteredGroups.Get()) == 0
							}, func() {
								ui.Text(tr("没有匹配的消费组")).Style(hintStyle, s.Padding(0, 2))
							})
							ui.For(filteredGroups,
								func(g kafka.GroupSummary) string { return p.ID + ":" + g.Group }, func(g kafka.GroupSummary) {
									lagStyle := s.Of(tiny, muted, s.NoWrap(true))
									if g.TotalLag > 0 {
										lagStyle = s.Of(lagStyle, s.TextColor(s.Palette.Warning))
									}
									ui.Row().Style(clickRow, s.Padding(2, 6)).OnClick(func() {
										activate()
										st.OpenGroupsTab(ui.Current(), g.Group)
									}).Children(func() {
										toneDot(stateTone(g.State))
										ui.Text(g.Group).Style(s.Grow(1), small, s.SingleLine(true)).Tooltip(g.Group + " · " + g.State)
										ui.Text(formatCount(g.TotalLag)).Style(lagStyle)
									})
								})
						}, func() {
							ui.Column().Style(s.Gap(2)).Children(func() {
								ui.Show(func() bool { return gd.Err.Get() != "" }, func() {
									errorBanner(func() string { return gd.Err.Get() })
								})
								ui.Show(func() bool { return gd.Err.Get() == "" }, func() {
									ui.Text(tr("连接后自动加载消费组")).Style(hintStyle, s.Padding(0, 2, 2, 2))
								})
							})
						})
					})
				}, func() {
					ui.Text(tr("连接后加载 Topics 与消费组")).Style(hintStyle, s.Padding(space1, space2))
				})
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
	q := strings.ToLower(strings.TrimSpace(filter.Get()))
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

func createTopicDialog(st *state.AppState, open *ui.Signal[bool]) {
	ui.Dialog(open, func(panel ui.Element) {
		panel.Label(tr("创建 Topic"))
		panel.Style(s.Width(460), s.Padding(18), s.Gap(12))
		c := ui.Current()
		name := ui.NewSignal("")
		parts := ui.NewSignal("3")
		repl := ui.NewSignal("1")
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
			st.CreateTopic(c, n, pv, rv)
			open.Set(false)
		}

		ui.Text(tr("创建 Topic")).Style(s.FontSize(16), s.FontWeight(s.Bold))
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
		})
		errorBanner(func() string { return errSig.Get() })
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button(tr("取消")).Style(smallBtn).OnClick(func() { open.Set(false) })
			ui.PrimaryButton(tr("创建")).Style(smallBtn).OnClick(submit)
		})
	})
}

func confirmDeleteTopicDialog(st *state.AppState, topic *ui.Signal[string]) {
	ui.DialogFor(topic, func(name string, panel ui.Element) {
		panel.Label(tr("删除 Topic"))
		panel.Style(s.Width(440), s.Padding(18), s.Gap(12))
		c := ui.Current()
		ui.Text(tr("删除 Topic")).Style(s.FontSize(16), s.FontWeight(s.Bold))
		ui.Text(fmt.Sprintf(tr("确定要删除 Topic “%s” 吗？该操作不可恢复，Topic 中的所有消息与消费进度都会被清除。"), name)).
			Style(s.FontSize(13), s.TextColor(s.Palette.Danger))
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button(tr("取消")).Style(smallBtn).OnClick(func() { topic.Set("") })
			ui.Button(tr("确认删除")).Style(primaryDanger).OnClick(func() {
				st.DeleteTopic(c, name)
				topic.Set("")
			})
		})
	})
}

func confirmDeleteProfileDialog(st *state.AppState, profileID *ui.Signal[string]) {
	ui.DialogFor(profileID, func(id string, panel ui.Element) {
		panel.Label(tr("删除连接"))
		panel.Style(s.Width(440), s.Padding(18), s.Gap(12))
		c := ui.Current()
		name := id
		if p, ok := st.Profile(id); ok {
			name = p.Name
		}
		busy := st.ProfileBusy(id)
		ui.Text(tr("删除连接")).Style(s.FontSize(16), s.FontWeight(s.Bold))
		if busy {
			ui.Text(fmt.Sprintf(tr("连接 “%s” 当前仍处于连接状态，请先在左侧断开连接后再删除。"), name)).
				Style(s.FontSize(13), s.TextColor(s.Palette.Warning))
		} else {
			ui.Text(fmt.Sprintf(tr("确定删除连接 “%s” 吗？保存的配置与隔离存储的密码会一并移除，不影响 Kafka 集群本身。"), name)).
				Style(s.FontSize(13))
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
