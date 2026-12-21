// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"runtime"
	"strconv"
	"time"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/i18n"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

// applyDisplayPrefs applies the display preferences that live on the engine
// and window: font size, zoom and opacity.
func applyDisplayPrefs(c *ui.Context, prefs storage.Preferences, dirs ...string) {
	setFontScale(prefs.EffectiveFontScale())
	c.SetZoom(float32(prefs.EffectiveZoom()))
	if w := mygo.CurrentWindow(); w != nil {
		w.SetOpacity(prefs.EffectiveWindowOpacity())
	}
	if mygo.App.IsReady() {
		mygo.Theme.SetSource(ThemeSourceFor(prefs.Theme))
	}
	applyWindowTheme(c, prefs.Theme, prefs.EffectiveFontFamily())
	applyAppIcon(prefs.EffectiveAppIcon(), dirs...)
}

// Root builds the whole window: a resizable split between the sidebar and the
// workspace. It also restores the saved sidebar width and starts the optional
// auto-connect and auto-backup schedulers.
func Root(st *state.AppState) {
	c := ui.Current()

	// Install the saved palette before building the view: built-in modes
	// follow the system appearance, the editor-inspired ones pin their own
	// theme on the window.
	prefs := st.Prefs.Peek()
	setMessageTimeMode(prefs.EffectiveMessageTimeMode())
	setMessageTimeLocation(loadTimeZone(prefs.EffectiveTimeZone()))
	applyDisplayPrefs(c, prefs, st.Store.Dir)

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

	// Idle auto-lock: a one-shot timer is armed for the configured idle delay
	// and re-armed whenever the lock settings change or the user moves the
	// pointer or presses a key. The timer callback itself runs on the UI
	// thread, so locking is safe from it.
	var idleCancel func()
	cancelIdle := func() {
		if idleCancel != nil {
			idleCancel()
			idleCancel = nil
		}
	}
	var scheduleIdle func()
	scheduleIdle = func() {
		cancelIdle()
		if st.Locked.Peek() || !st.AppLockSet.Peek() {
			return
		}
		mins := st.Prefs.Peek().EffectiveAutoLockMinutes()
		if mins <= 0 {
			return
		}
		idleCancel = c.After(time.Duration(mins)*time.Minute, func() {
			idleCancel = nil
			if !st.Locked.Peek() && st.AppLockSet.Peek() && st.Prefs.Peek().EffectiveAutoLockMinutes() > 0 {
				st.LockApp(c)
			}
		})
	}
	touchActivity := func() { scheduleIdle() }
	ui.Watch(st.Locked.Get, func(locked, _ bool) {
		if locked {
			cancelIdle()
			return
		}
		scheduleIdle()
	})
	ui.Watch(st.AppLockSet.Get, func(_, _ bool) { scheduleIdle() })
	ui.Watch(func() int { return st.Prefs.Get().EffectiveAutoLockMinutes() }, func(mins, prev int) {
		if mins != prev {
			scheduleIdle()
		}
	})
	scheduleIdle()

	// Backup and restore dialogs are opened from the settings dialog's
	// "备份与恢复" section; their signals live at the root so they survive
	// sidebar collapse and settings rebuilds.
	showBackup := ui.NewSignal(false)
	showRestore := ui.NewSignal(false)

	// While locked, only the lock screen is rendered: the sidebar, workspace
	// tabs and dialogs are gone, so no cluster data stays visible. Show
	// switches between the two branches so the lock screen's Enter/Exit
	// transition plays on lock and unlock.
	ui.Show(st.Locked, func() {
		lockScreen(st)
	}, func() {
		// Rebuild the whole view when the UI language, font size or sidebar side
		// changes so every static label switches together and the shared styles
		// pick up the new text scale.
		ui.DynamicOn(func() string {
			p := st.Prefs.Get()
			return p.EffectiveLanguage() + "|" + p.EffectiveSidebarPosition() + "|" + strconv.FormatFloat(p.EffectiveFontScale(), 'f', 2, 64)
		}, func(string) {
			p := st.Prefs.Peek()
			i18n.Set(p.EffectiveLanguage())
			setFontScale(p.EffectiveFontScale())
			sidebarOnRight := p.EffectiveSidebarPosition() == "right"
			ui.Column().Style(fillCol, ui.Animate(lockScreenMotion), s.Enter(s.Opacity(0))).
				OnPointerMove(func(float32, float32) { touchActivity() }).
				OnKey(func(ui.KeyEvent) bool { touchActivity(); return false }).Children(func() {
				// Custom window title bar: icon-only settings and sidebar
				// toggle at the far left of the row that also hosts the native
				// window controls (drawn by MyGo over the top-right corner).
				windowTitleBar(st, sidebarCollapsed)
				ui.Show(func() bool { return st.LoadErr.Get() != "" }, func() {
					ui.Box().Style(s.Width(s.Fill), s.Padding(space2, space4), s.Background(s.Palette.Danger.Alpha(0.12))).Children(func() {
						ui.Text(func() string { return tr("读取本地配置失败：") + st.LoadErr.Get() }).Style(s.FontSize(fs(12)), s.TextColor(s.Palette.Danger))
					})
				})
				ui.Box().Style(s.Grow(1), s.MinHeight(0)).Children(func() {
					sidebarPane := func() { Sidebar(st) }
					workspacePane := func() { Workspace(st, showBackup, showRestore) }
					if sidebarOnRight {
						ui.Split(sidebarWidth, workspacePane, sidebarPane).Reset(290).
							Second().
							Limits(ui.SplitLimits{FirstMin: 620, SecondMin: 240, SecondMax: 480}).
							Collapsed(sidebarCollapsed).
							Style(s.Width(s.Fill), s.Height(s.Fill))
					} else {
						ui.Split(sidebarWidth, sidebarPane, workspacePane).Reset(290).
							Limits(ui.SplitLimits{FirstMin: 240, FirstMax: 480, SecondMin: 620}).
							Collapsed(sidebarCollapsed).
							Style(s.Width(s.Fill), s.Height(s.Fill))
					}
				})
				// Fixed bottom status bar: spans the whole window (sidebar
				// included) and stays put across every page and tab.
				statusBarRow(st)
				// Settings is rendered inside the workspace pane as its own
				// page (see Workspace), so the sidebar stays interactive.
				backupDialog(st, showBackup)
				restoreDialog(st, showRestore)
			})
		})
	})
}

// windowTitleBarHeight is the fallback title-bar height when the host reports
// no custom title-bar metrics (e.g. headless tests or full screen).
const windowTitleBarHeight float32 = 38

// windowTitleBar draws the app's own title bar on a window with a hidden
// native title bar. The controls follow the host system: macOS draws the
// close / minimize / maximize dots at the far left and Windows / Linux keep
// their native caption buttons at the right (reserved through TitleBar()).
// Settings and the sidebar collapse/expand toggle are icon-only buttons at
// the left of the remaining row.
func windowTitleBar(st *state.AppState, sidebarCollapsed *ui.Signal[bool]) {
	c := ui.Current()
	bar := c.TitleBar()
	ui.Row().DragWindow().Style(s.Dynamic(func() s.Attr {
		b := bar.Get()
		h := b.Height
		if h < windowTitleBarHeight {
			h = windowTitleBarHeight
		}
		left := b.Left + space2
		if runtime.GOOS == "darwin" && b.Left == 0 {
			left = 10
		}
		return s.Of(
			s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
			s.Width(s.Fill), s.Height(h), s.MinHeight(h), s.NoShrink(true),
			s.Padding(0, b.Right+space2, 0, left),
			s.Background(s.Palette.Surface),
			s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border),
		)
	})).Children(func() {
		if runtime.GOOS == "darwin" {
			macWindowControls()
		}
		ui.Button("").Label(tr("打开设置")).Tooltip(tr("设置与在线更新")).Style(titleBarIconBtn).OnClick(func() {
			st.SettingsOpen.Set(true)
		}).Children(func() {
			ui.Icon(iconSettings).Style(s.Width(16), s.Height(16))
		})
		ui.Show(func() bool { return !sidebarCollapsed.Get() }, func() {
			ui.Button("").Label(tr("收起侧边栏")).Tooltip(tr("收起侧边栏，让工作区使用全部宽度")).Style(titleBarIconBtn).
				OnClick(func() { sidebarCollapsed.Set(true) }).Children(func() {
				ui.Icon(iconSidebar).Style(s.Width(16), s.Height(16), s.Dynamic(func() s.Attr {
					if st.Prefs.Peek().EffectiveSidebarPosition() == "right" {
						return s.Rotate(180)
					}
					return s.Attr{}
				}))
			})
		})
		ui.Show(sidebarCollapsed, func() {
			ui.Button("").Label(tr("展开侧边栏")).Tooltip(tr("展开侧边栏")).Style(titleBarIconBtn).
				OnClick(func() { sidebarCollapsed.Set(false) }).Children(func() {
				ui.Icon(iconSidebar).Style(s.Width(16), s.Height(16), s.Dynamic(func() s.Attr {
					if st.Prefs.Peek().EffectiveSidebarPosition() == "right" {
						return s.Rotate(180)
					}
					return s.Attr{}
				}))
			})
		})
		ui.Spacer()
	})
}

// macWindowControls draws the three macOS traffic-light buttons at the top
// left of the custom title bar. The native window buttons are hidden on
// macOS (WindowOptions.HideWindowButtons) so these always show above the
// app's own title bar and follow the same red / yellow / green layout.
func macWindowControls() {
	ui.Row().Style(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(8), s.Padding(0, space2, 0, 0),
	).Children(func() {
		windowDot(tr("关闭窗口"), "×", s.Hex("#ff5f57"), func(w *mygo.Window) { w.Close() })
		windowDot(tr("最小化窗口"), "−", s.Hex("#febc2e"), func(w *mygo.Window) { w.Minimize() })
		windowDot(tr("最大化窗口"), "+", s.Hex("#28c840"), func(w *mygo.Window) { w.ToggleMaximize() })
	})
}

// windowDot renders one 12 DIP macOS-style circular window button. Like the
// system's traffic lights, the glyph appears on hover so the dots read as
// close / minimize / maximize controls.
func windowDot(label, glyph string, color s.Color, action func(*mygo.Window)) {
	hover := ui.NewSignal(false)
	ui.Button("").Label(label).Tooltip(label).Style(
		s.Width(12), s.Height(12), s.MinWidth(12), s.MinHeight(12), s.Padding(0),
		s.Radius(6), s.BorderWidth(0), s.Background(color), s.NoShrink(true),
		s.Align(s.Center), s.Justify(s.Center),
		s.Cursor(s.CursorPointer),
		s.Hover(s.Shadow(s.BoxShadow{Blur: 6, Spread: 1, Color: color.Alpha(0.55)})),
	).OnHover(func(in bool) { hover.Set(in) }).OnClick(func() {
		if w := mygo.CurrentWindow(); w != nil {
			action(w)
		}
	}).Children(func() {
		ui.Show(hover, func() {
			ui.Text(glyph).Style(
				s.FontSize(fs(10)), s.FontWeight(s.Bold), s.LineHeight(1),
				s.TextColor(s.RGBA(0, 0, 0, 0.62)),
			)
		})
	})
}

// Workspace is the right-hand side: a slim profile context bar, the tab strip,
// the active tab's content, or the independent settings page while
// SettingsOpen is true. The sidebar stays rendered and operable beside it.
func Workspace(st *state.AppState, showBackup, showRestore *ui.Signal[bool]) {
	ui.Column().Style(mainBox).Children(func() {
		ui.Show(st.SettingsOpen, func() {
			settingsDialog(st, st.SettingsOpen, showBackup, showRestore)
		}, func() {
			workspaceContent(st)
		})
	})
}

// workspaceContent renders the normal workspace: environment guard border,
// profile context bar, tab strip and the active tab's content.
func workspaceContent(st *state.AppState) {
	// Environment guard border: a thick colored strip at the very top of
	// the workspace so production (red by default) is unmistakable at a
	// glance even when several windows are open side by side.
	ui.Dynamic(func() {
		p, ok := st.ActiveProfile()
		if !ok {
			return
		}
		hex := p.EffectiveEnvColorHex()
		if hex == "" {
			return
		}
		ui.Box().Style(
			s.Width(s.Fill), s.Height(4), s.MinHeight(4), s.NoShrink(true),
			s.Background(s.Hex(hex)),
		)
	})
	// Slim context bar: name + state + refresh. Discovery / security /
	// client.id live in the sidebar so they are not repeated here.
	ui.Dynamic(func() {
		p, ok := st.ActiveProfile()
		if !ok {
			ui.Row().Style(topBar).Children(func() {
				ui.Text("KafkaDuo").Style(s.FontSize(fs(14)), s.FontWeight(s.Bold))
				ui.Text(tr("新建或选择一个连接，双击连接行或通过右侧 ⋯ 菜单连接后开始使用")).Style(hintStyle)
			})
			return
		}
		ui.Row().Style(topBar).Children(func() {
			ui.Text(p.Name).Style(s.FontSize(fs(14)), s.FontWeight(s.Bold), s.SingleLine(true))
			envBadge(p)
			if p.ReadOnly {
				readOnlyBadge()
			}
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
					ui.Text(t.Title).Style(s.FontSize(fs(12)), s.SingleLine(true), s.MaxWidth(200))
					ui.Button("×").Label(tr("关闭 ")+t.Title).Tooltip(tr("关闭标签")).Style(
						s.Padding(0, 5), s.FontSize(fs(12)), s.MinWidth(0), s.Radius(radiusSm),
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
			case state.TabACL:
				ACLView(st, tab)
			default:
				emptyWorkspace(st)
			}
		})
	})
}

// statusBarRow renders the app's bottom status bar: connection state on the
// left, contextual workspace information and the app-lock shortcut on the
// right. It is mounted once at the root (full window width) and once inside
// every modal dialog layer, so the lock action stays fixed at the bottom of
// the window on every page.
func statusBarRow(st *state.AppState, extra ...s.Attr) {
	attrs := append([]s.Attr{statusBar, s.NoShrink(true)}, extra...)
	ui.Row().Style(attrs...).Children(func() {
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
		}).Style(hintStyle, s.SingleLine(true), s.MaxWidth(360))
		ui.Show(st.TopicsLoading, func() {
			ui.Row().Style(s.Gap(6), s.Align(s.Center)).Children(func() {
				ui.Spinner().Style(s.Width(12), s.Height(12))
				ui.Text(tr("正在刷新 Topics…")).Style(hintStyle)
			})
		})
		ui.Spacer()
		ui.Text(func() string {
			tab, ok := st.TabByID(st.ActiveTabID.Get())
			if !ok {
				return ""
			}
			switch tab.Kind {
			case state.TabTopic:
				d := st.TopicDataFor(tab.ID, tab.Topic)
				return fmt.Sprintf(tr("Topic %s · %d 分区"), tab.Topic, len(d.Partitions.Get()))
			case state.TabGroups:
				gd := st.Groups()
				if g := gd.SelectedGroup.Get(); g != "" {
					return tr("消费组 ") + g
				}
				return tr("消费组")
			case state.TabBrokers:
				return tr("集群概览")
			case state.TabKSQLDB:
				return tr("ksqlDB")
			case state.TabACL:
				return tr("ACL 权限")
			}
			return ""
		}).Style(hintStyle, s.SingleLine(true), s.MaxWidth(280))
		ui.Text(func() string {
			return "Topics " + itoa(len(st.Topics.Get()))
		}).Style(hintStyle)
		ui.Show(func() bool { return st.Debug != nil && st.Debug.Enabled.Get() }, func() {
			pill(tr("调试日志"), "warning")
		})
		ui.Show(st.AppLockSet, func() {
			ui.Dynamic(func() {
				mins := st.Prefs.Get().EffectiveAutoLockMinutes()
				if mins <= 0 {
					ui.Text(tr("自动锁定已关闭")).Style(hintStyle)
					return
				}
				ui.Text(fmt.Sprintf(tr("自动锁定 %d 分钟"), mins)).Style(hintStyle)
			})
			ui.Button("").Label(tr("锁定")).Tooltip(tr("立即锁定应用并断开所有连接")).Style(s.Of(ghostBtn, s.Padding(2, 8), s.MinHeight(22), s.NoShrink(true))).OnClick(func() {
				st.LockApp(ui.Current())
			}).Children(func() {
				ui.Row().Style(s.Align(s.Center), s.Gap(4)).Children(func() {
					ui.Icon(iconLock).Style(s.Width(12), s.Height(12))
					ui.Text(tr("锁定")).Style(s.FontSize(fs(11)))
				})
			})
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
			ui.Text("KafkaDuo").Style(s.FontSize(fs(22)), s.FontWeight(s.Bold))
			ui.Text(tr("原生 GPU 渲染的跨平台 Kafka 客户端 · 支持直连与 ZooKeeper(chroot) 发现")).Style(hintStyle)
			ui.Show(func() bool { return st.ActiveProfileID.Get() == "" }, func() {
				ui.Column().Style(
					s.Gap(space1), s.Padding(space3, space4), s.Radius(radiusLg),
					s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
				).Children(func() {
					ui.Text(tr("① 点击“新建连接”创建连接（Bootstrap 直连或 ZooKeeper + chroot）")).Style(small, muted)
					ui.Text(tr("② 支持 PLAINTEXT / SASL_PLAINTEXT (PLAIN) / SASL_SSL (PLAIN) 与自定义 client.id、扩展属性")).Style(small, muted)
					ui.Text(tr("③ 双击连接行（或右键 / ⋯ 菜单连接）后，在侧边栏选择 Topic 浏览消息、解码查看或发送测试消息")).Style(small, muted)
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
					ui.Text(tr("当前连接未连接，双击侧边栏连接行或通过 ⋯ / 右键菜单连接后再浏览 Topic 与消费组。")).Style(small, muted)
				})
			})
		})
	})
}
