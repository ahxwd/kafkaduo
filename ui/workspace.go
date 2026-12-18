package uiapp

import (
	"time"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/i18n"
	"mygo-kafkatool/state"
)

// Root builds the whole window: a resizable split between the sidebar and the
// workspace. It also restores the saved sidebar width and starts the optional
// auto-connect and auto-backup schedulers.
func Root(st *state.AppState) {
	c := ui.Current()

	// Install the saved palette before building the view: built-in modes
	// follow the system appearance, the editor-inspired ones pin their own
	// theme on the window.
	prefs := st.Prefs.Peek()
	applyWindowTheme(c, prefs.Theme)

	// Restore sidebar width and collapsed state.
	width := prefs.SidebarWidth
	if width < 220 {
		width = 290
	}
	sidebarWidth := ui.NewSignal[float32](width)
	ui.Watch(sidebarWidth.Get, func(v, prev float32) {
		if v == prev {
			return
		}
		prefs := st.Prefs.Peek()
		prefs.SidebarWidth = v
		st.Prefs.Set(prefs)
		st.SavePrefs(c)
	})
	sidebarCollapsed := ui.NewSignal(prefs.SidebarCollapsed)
	ui.Watch(sidebarCollapsed.Get, func(v, prev bool) {
		if v == prev {
			return
		}
		prefs := st.Prefs.Peek()
		prefs.SidebarCollapsed = v
		st.Prefs.Set(prefs)
		st.SavePrefs(c)
	})

	// Check for updates once after the window opens (packaged builds only).
	if st.AutoCheckEnabled() {
		c.After(1500*time.Millisecond, func() { st.AutoCheckUpdates(c) })
	}

	// Auto-connect the last active profile only when the user explicitly
	// enabled it in settings; by default the app opens without connecting to
	// any Kafka cluster.
	if st.Prefs.Peek().AutoConnect {
		if id := st.Prefs.Peek().ActiveProfileID; id != "" {
			if _, ok := st.Profile(id); ok && st.ConnStateOf(id).Status == state.StatusIdle {
				c.After(150*time.Millisecond, func() {
					if st.ConnStateOf(id).Status == state.StatusIdle {
						st.ConnectProfile(c, id)
					}
				})
			}
		}
	}

	// Automatic backups: the first due check runs shortly after opening.
	st.StartAutoBackup(c)

	// Rebuild the whole view when the UI language changes so every static
	// label across all modules switches language together.
	ui.DynamicOn(func() string { return st.Prefs.Get().EffectiveLanguage() }, func(lang string) {
		i18n.Set(lang)
		ui.Column().Style(fillCol).Children(func() {
			ui.Show(func() bool { return st.LoadErr.Get() != "" }, func() {
				ui.Box().Style(s.Width(s.Fill), s.Padding(space2, space4), s.Background(s.Palette.Danger.Alpha(0.12))).Children(func() {
					ui.Text(func() string { return tr("读取本地配置失败：") + st.LoadErr.Get() }).Style(s.FontSize(12), s.TextColor(s.Palette.Danger))
				})
			})
			ui.Box().Style(s.Grow(1), s.MinHeight(0)).Children(func() {
				ui.Split(sidebarWidth, func() {
					Sidebar(st, sidebarCollapsed)
				}, func() {
					Workspace(st, sidebarCollapsed)
				}).Reset(290).Limits(ui.SplitLimits{FirstMin: 240, FirstMax: 480, SecondMin: 620}).
					Collapsed(sidebarCollapsed).
					Style(s.Width(s.Fill), s.Height(s.Fill))
			})
		})
	})
}

// Workspace is the right-hand side: a slim profile context bar, the tab strip,
// the active tab's content and the status bar. When the sidebar is collapsed,
// the context bar shows the expand toggle so it can always be brought back.
func Workspace(st *state.AppState, sidebarCollapsed *ui.Signal[bool]) {
	expandSidebar := func() {
		ui.Show(sidebarCollapsed, func() {
			ui.Button("»").Label(tr("展开侧边栏")).Tooltip(tr("展开侧边栏")).Style(iconBtn).
				OnClick(func() { sidebarCollapsed.Set(false) })
		})
	}
	ui.Column().Style(mainBox).Children(func() {
		// Slim context bar: name + state + refresh. Discovery / security /
		// client.id live in the sidebar so they are not repeated here.
		ui.Dynamic(func() {
			p, ok := st.ActiveProfile()
			if !ok {
				ui.Row().Style(topBar).Children(func() {
					expandSidebar()
					ui.Text("KafkaDuo").Style(s.FontSize(14), s.FontWeight(s.Bold))
					ui.Text(tr("在左侧新建或选择一个连接，点击“连接”开始使用")).Style(hintStyle)
				})
				return
			}
			ui.Row().Style(topBar).Children(func() {
				expandSidebar()
				ui.Text(p.Name).Style(s.FontSize(14), s.FontWeight(s.Bold), s.SingleLine(true))
				statusDot(func() string { return st.ConnStateOf(p.ID).Status })
				ui.Text(func() string {
					cs := st.ConnStateOf(p.ID)
					switch cs.Status {
					case state.StatusConnected:
						return tr("已连接")
					case state.StatusConnecting:
						return tr("连接中…")
					case state.StatusError:
						return tr("连接失败")
					default:
						return tr("未连接")
					}
				}).Style(hintStyle)
				ui.Spacer()
				ui.Show(func() bool { return st.Update.Release.Get() != nil }, func() {
					ui.Button(func() string {
						if rel := st.Update.Release.Get(); rel != nil {
							return tr("发现新版本 v") + rel.Version
						}
						return tr("发现新版本")
					}).Style(smallBtn).Tooltip(tr("打开设置查看更新")).OnClick(func() { st.SettingsOpen.Set(true) })
				})
				ui.Button(tr("刷新")).Label(tr("刷新 Topic 与 Broker")).Tooltip(tr("刷新 Topic 与 Broker")).Style(iconBtn).
					Disabled(func() bool {
						p, ok := st.ActiveProfile()
						return !ok || st.ConnStateOf(p.ID).Status != state.StatusConnected
					}).OnClick(func() {
					st.RefreshTopics(ui.Current())
					st.RefreshBrokers(ui.Current())
				})
			})
		})

		// Slim tab strip.
		ui.Show(func() bool { return len(st.Tabs.Get()) > 0 }, func() {
			ui.Row().Style(tabBar).Children(func() {
				ui.For(st.Tabs, func(t state.WorkspaceTab) string { return t.ID }, func(t state.WorkspaceTab) {
					ui.Row().Style(
						tabChip,
						s.When(func() bool { return st.ActiveTabID.Get() == t.ID }, tabChipActive),
					).OnClick(func() { st.SelectTab(ui.Current(), t.ID) }).Children(func() {
						ui.Text(t.Title).Style(s.FontSize(12), s.SingleLine(true), s.MaxWidth(200))
						ui.Button("×").Label(tr("关闭 ")+t.Title).Tooltip(tr("关闭标签")).Style(
							s.Padding(0, 5), s.FontSize(12), s.MinWidth(0), s.Radius(radiusSm),
							s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
							s.Hover(s.Background(s.Palette.SurfacePressed), s.TextColor(s.Palette.Text)),
						).OnClick(func() { st.CloseTab(t.ID) })
					})
				})
			})
		})

		// Active tab content.
		ui.Box().Style(s.Grow(1), s.MinHeight(0)).Children(func() {
			ui.DynamicOn(st.ActiveTabID.Get, func(id string) {
				tab, ok := st.TabByID(id)
				if !ok {
					emptyWorkspace(st)
					return
				}
				switch tab.Kind {
				case state.TabTopic:
					TopicView(st, tab)
				case state.TabGroups:
					GroupsView(st)
				case state.TabBrokers:
					BrokersView(st, tab)
				case state.TabKSQLDB:
					KSQLDBView(st, tab)
				default:
					emptyWorkspace(st)
				}
			})
		})

		// Status bar.
		ui.Row().Style(statusBar).Children(func() {
			ui.Text(func() string {
				p, ok := st.ActiveProfile()
				if !ok {
					return tr("未选择连接")
				}
				cs := st.ConnStateOf(p.ID)
				if cs.Message != "" {
					return p.Name + " · " + cs.Message
				}
				return p.Name + tr(" · 未连接")
			}).Style(hintStyle, s.SingleLine(true))
			ui.Show(st.TopicsLoading, func() {
				ui.Row().Style(s.Gap(6), s.Align(s.Center)).Children(func() {
					ui.Spinner().Style(s.Width(12), s.Height(12))
					ui.Text(tr("正在刷新 Topics…")).Style(hintStyle)
				})
			})
			ui.Spacer()
			ui.Show(func() bool { return st.Debug != nil && st.Debug.Enabled.Get() }, func() {
				pill(tr("调试日志"), "warning")
			})
			ui.Text(func() string {
				return "Topics " + itoa(len(st.Topics.Get()))
			}).Style(hintStyle)
			ui.Text(tr("只读预览不会提交消费组 Offset")).Style(hintStyle)
		})
	})
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func emptyWorkspace(st *state.AppState) {
	ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center), s.Padding(24)).Children(func() {
		ui.Column().Style(s.Gap(space3), s.Align(s.Center), s.MaxWidth(560)).Children(func() {
			ui.Text("KafkaDuo").Style(s.FontSize(22), s.FontWeight(s.Bold))
			ui.Text(tr("原生 GPU 渲染的跨平台 Kafka 客户端 · 支持直连与 ZooKeeper(chroot) 发现")).Style(hintStyle)
			ui.Show(func() bool { return st.ActiveProfileID.Get() == "" }, func() {
				ui.Column().Style(
					s.Gap(space1), s.Padding(space3, space4), s.Radius(radiusLg),
					s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
				).Children(func() {
					ui.Text(tr("① 在左侧点击“新建连接”创建连接（Bootstrap 直连或 ZooKeeper + chroot）")).Style(small, muted)
					ui.Text(tr("② 支持 PLAINTEXT / SASL_PLAINTEXT (PLAIN) / SASL_SSL (PLAIN) 与自定义 client.id、扩展属性")).Style(small, muted)
					ui.Text(tr("③ 点击连接后，在左侧选择 Topic 浏览消息、解码查看或发送测试消息")).Style(small, muted)
				})
			}, func() {
				ui.Show(func() bool {
					p, ok := st.ActiveProfile()
					return ok && st.ConnStateOf(p.ID).Status == state.StatusConnected
				}, func() {
					ui.Row().Style(s.Gap(space2)).Children(func() {
						ui.PrimaryButton(tr("打开集群概览")).Style(smallBtn).OnClick(func() { st.OpenBrokersTab(ui.Current()) })
						ui.Button(tr("查看消费组")).Style(smallBtn).OnClick(func() { st.OpenGroupsTab(ui.Current()) })
						ui.Button(tr("刷新 Topics")).Style(smallBtn).OnClick(func() { st.RefreshTopics(ui.Current()) })
					})
				}, func() {
					ui.Text(tr("当前连接未连接，点击左侧连接行的“连接”重新连接后再浏览 Topic 与消费组。")).Style(small, muted)
				})
			})
		})
	})
}
