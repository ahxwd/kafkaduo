// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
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
	applyBackgroundBackdropTheme(c, prefs, dirs...)
	applyAppIcon(prefs.EffectiveAppIcon(), dirs...)
}

// Root builds the whole window: a resizable split between the sidebar and the
// workspace. It also restores the saved sidebar width and starts the optional
// auto-connect and auto-backup schedulers.
func Root(st *state.AppState) {
	c := ui.Current()
	// Draw every context and overflow menu in the window with the active
	// theme. System menus do not follow the app's theme, so the sidebar
	// right-click menu and the row ⋯ menu looked different under several
	// palettes; one drawn presentation keeps both identical.
	c.SetMenuPresentation(ui.PopoverMenus)
	shell := shellFor(st)
	shell.init(st)

	// Install the saved palette before building the view: built-in modes
	// follow the system appearance, the editor-inspired ones pin their own
	// theme on the window.
	prefs := st.Prefs.Peek()
	setMessageTimeMode(prefs.EffectiveMessageTimeMode())
	setMessageTimeLocation(loadTimeZone(prefs.EffectiveTimeZone()))
	applyDisplayPrefs(c, prefs, st.Store.Dir)

	// Restore sidebar width and collapsed state.
	width := prefs.SidebarWidth
	if width < 240 {
		width = 312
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
		// Collapsing the sidebar also cancels an unfinished inline folder
		// creation so the hidden sidebar never keeps an editor open.
		if v {
			shell.folderEditor.Set(nil)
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

	// Low-frequency process CPU / memory monitor for the status bar.
	st.StartProcessMonitor(c)

	// Background WSClock memory scheduler tick (every 15 seconds). Evictions
	// are applied on the UI thread; signals are only written when a tier
	// actually steps down.
	var memoryTick func()
	memoryTick = func() {
		c.After(15*time.Second, func() {
			st.TickMemoryScheduler(time.Now())
			memoryTick()
		})
	}
	memoryTick()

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
			return p.EffectiveLanguage() + "|" + p.EffectiveSidebarPosition() + "|" + strconv.FormatFloat(p.EffectiveFontScale(), 'f', 2, 64) + "|" + strconv.FormatBool(p.BackgroundImage)
		}, func(string) {
			p := st.Prefs.Peek()
			i18n.Set(p.EffectiveLanguage())
			setFontScale(p.EffectiveFontScale())
			sidebarOnRight := p.EffectiveSidebarPosition() == "right"
			// Cmd/Ctrl+K opens the command palette (platform primary modifier).
			ui.Shortcut(ui.Cmd, ui.KeyK, func() {
				shell.paletteQuery.Set("")
				shell.paletteIndex.Set(0)
				shell.paletteOpen.Set(true)
			})
			buildShell := func() {
				ui.Column().Style(fillCol, ui.Animate(lockScreenMotion), s.Enter(s.Opacity(0))).
					OnPointerMove(func(float32, float32) { touchActivity() }).
					OnKey(func(ui.KeyEvent) bool { touchActivity(); return false }).Children(func() {
					// Merged chrome row at the very top of the window: window
					// controls + sidebar actions + workspace tab strip share one
					// row. The environment guard line lives at the top of the
					// right-hand workspace (see Workspace) so it never clashes
					// with the window-control colors.
					topChromeRow(st, sidebarCollapsed)
					ui.Show(func() bool { return st.LoadErr.Get() != "" }, func() {
						ui.Box().Style(s.Width(s.Fill), s.Padding(space2, space4), s.Background(s.Palette.Danger.Alpha(0.12))).Children(func() {
							ui.Text(func() string { return tr("读取本地配置失败：") + st.LoadErr.Get() }).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Danger))
						})
					})
					ui.Box().Style(s.Grow(1), s.MinHeight(0)).Children(func() {
						sidebarPane := func() { Sidebar(st) }
						workspacePane := func() { Workspace(st, showBackup, showRestore) }
						if sidebarOnRight {
							ui.Split(sidebarWidth, workspacePane, sidebarPane).Reset(312).
								Second().
								Limits(ui.SplitLimits{FirstMin: 620, SecondMin: 240, SecondMax: 480}).
								Collapsed(sidebarCollapsed).
								Style(s.Width(s.Fill), s.Height(s.Fill))
						} else {
							ui.Split(sidebarWidth, sidebarPane, workspacePane).Reset(312).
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
					allTabsOverlay(st, sidebarCollapsed)
					notificationCenterOverlay(st)
					commandPaletteOverlay(st, sidebarCollapsed)
				})
			}
			configDir := ""
			if st.Store != nil {
				configDir = st.Store.Dir
			}
			if p.BackgroundImage && hasBackgroundImage(configDir) {
				if bmp := backgroundImageBitmap(configDir); bmp != nil {
					ui.ZStack().Style(s.Width(s.Fill), s.Height(s.Fill)).Children(func() {
						ui.Image(bmp).Fit(ui.Cover).Style(
							s.Position(s.Absolute), s.Left(0), s.Right(0), s.Top(0), s.Bottom(0),
						)
						ui.Box().Style(
							s.Position(s.Absolute), s.Left(0), s.Right(0), s.Top(0), s.Bottom(0),
							s.Background(s.RGBA(0, 0, 0, 0.16)),
						)
						buildShell()
					})
					return
				}
			}
			buildShell()
		})
	})
}

// windowTitleBarHeight is the fallback title-bar height when the host reports
// no custom title-bar metrics (e.g. headless tests or full screen).
const windowTitleBarHeight float32 = 38

// macWindowControls draws the three macOS traffic-light buttons at the top
// left of the custom title bar. The native window buttons are hidden on
// macOS (WindowOptions.HideWindowButtons) so these always show above the
// app's own title bar and follow the same red / yellow / green layout.
func macWindowControls() {
	ui.Row().Style(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(0, space2, 0, 0),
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
		s.Radius(radiusMd), s.BorderWidth(0), s.Background(color), s.NoShrink(true),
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
				s.FontSize(fs(fontCaption)), s.FontWeight(s.Bold), s.LineHeight(1),
				s.TextColor(s.RGBA(0, 0, 0, 0.62)),
			)
		})
	})
}

// openSettingsPage switches the workspace to the settings page, closing the
// batch governance page if it is currently shown.
func openSettingsPage(st *state.AppState) {
	if st == nil {
		return
	}
	if st.GovernanceOpen != nil {
		st.GovernanceOpen.Set(false)
	}
	st.SettingsOpen.Set(true)
}

// Workspace is the right-hand side: the environment guard line, the active
// tab's content, the independent settings page while SettingsOpen is true, or
// the full-height batch governance page while GovernanceOpen is true. The
// sidebar stays rendered and operable beside it.
func Workspace(st *state.AppState, showBackup, showRestore *ui.Signal[bool]) {
	ui.Column().Style(mainBox).Children(func() {
		envGuardBorder(st)
		ui.Show(st.SettingsOpen, func() {
			settingsDialog(st, st.SettingsOpen, showBackup, showRestore)
		}, func() {
			ui.Show(st.GovernanceOpen, func() {
				governancePage(st)
			}, func() {
				workspaceContent(st)
			})
		})
	})
}

// workspaceContent renders the active workspace tab. The window chrome,
// sidebar actions, tab strip and all-tabs switcher live in the merged top row
// and the fixed status bar, so the active view gets the full content area.
func workspaceContent(st *state.AppState) {
	ui.Box().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill)).Children(func() {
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
				GroupsView(st, tab)
			case state.TabTopicsList:
				TopicsListView(st, tab)
			case state.TabGroupsList:
				GroupsListView(st, tab)
			case state.TabBrokers:
				BrokersView(st, tab)
			case state.TabKSQLDB:
				KSQLDBView(st, tab)
			case state.TabACL:
				ACLView(st, tab)
			case state.TabReassign:
				ReassignView(st, tab)
			case state.TabLogDirs:
				LogDirsView(st, tab)
			default:
				emptyWorkspace(st)
			}
		})
	})
}

// tabKindLabel returns the short localized type label of a workspace tab.
func tabKindLabel(kind string) string {
	switch kind {
	case state.TabTopic:
		return "Topic"
	case state.TabGroups:
		return tr("消费组")
	case state.TabTopicsList:
		return tr("Topics 列表")
	case state.TabGroupsList:
		return tr("消费组列表")
	case state.TabBrokers:
		return tr("集群")
	case state.TabKSQLDB:
		return "ksqlDB"
	case state.TabACL:
		return "ACL"
	case state.TabReassign:
		return tr("重分配")
	case state.TabLogDirs:
		return tr("LogDirs")
	default:
		return kind
	}
}

// statusBarRow renders the app's bottom status bar: connection state on the
// left, compact resource usage and the release button in the middle-right,
// and the fixed anchor group [全部标签] [通知中心] [设置] [锁定] pinned to the
// bottom-right corner. It is mounted once at the root (full window width) and
// once inside every modal dialog layer, so the anchors stay fixed and clickable
// on every page and while dialogs are open.
func statusBarRow(st *state.AppState, extra ...s.Attr) {
	attrs := append([]s.Attr{statusBar, s.NoShrink(true)}, extra...)
	shell := shellFor(st)
	ui.Row().Style(attrs...).Children(func() {
		// ---- Left: connection status dot + name + env / read-only hint ----
		ui.Dynamic(func() {
			p, ok := st.ActiveProfile()
			if !ok {
				ui.Text(tr("未选择连接")).Style(hintStyle, s.SingleLine(true), s.MaxWidth(260))
				return
			}
			ui.Row().Style(
				s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1), s.MinWidth(0), s.NoShrink(false),
			).Children(func() {
				statusDot(func() string { return st.ConnStateOf(p.ID).Status }, p.EffectiveEnvColorHex())
				ui.Text(profileTopTitle(st, p)).Style(hintStyle, s.SingleLine(true), s.MaxWidth(180)).
					Tooltip(profileTooltipText(p))
				envBadge(p)
				if p.ReadOnly {
					readOnlyBadge()
				}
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
				}).Style(hintStyle, s.SingleLine(true), s.MaxWidth(120))
			})
		})
		ui.Show(st.TopicsLoading, func() {
			ui.Row().Style(s.Gap(space2), s.Align(s.Center), s.NoShrink(true)).Children(func() {
				ui.Spinner().Style(s.Width(12), s.Height(12))
				ui.Text(tr("正在刷新 Topics…")).Style(hintStyle)
			})
		})
		ui.Spacer()

		// ---- Wide-only secondary context (collapses first on narrow windows) ----
		ui.Dynamic(func() {
			width := ui.Current().Size().Get().Width
			if width < 1180 {
				return
			}
			ui.Text(func() string {
				if statusTabInfo(st) == "" {
					return ""
				}
				return statusTabInfo(st)
			}).Style(hintStyle, s.SingleLine(true), s.MaxWidth(220))
			ui.Text(func() string {
				return "Topics " + itoa(len(st.Topics.Get()))
			}).Style(hintStyle, s.NoWrap(true))
		})
		ui.Show(func() bool { return st.Debug != nil && st.Debug.Enabled.Get() }, func() {
			pill(tr("调试日志"), "warning")
		})
		ui.Show(func() bool { return st.MemoryReleaseNote.Get() != "" }, func() {
			ui.Dynamic(func() {
				width := ui.Current().Size().Get().Width
				if width < 1260 {
					return
				}
				note := st.MemoryReleaseNote.Get()
				ui.Text(note).Style(tiny, muted, s.SingleLine(true), s.MaxWidth(180)).Tooltip(note)
			})
		})

		// ---- Auto-lock interval (visible only while an app-lock password is set) ----
		ui.Show(st.AppLockSet, func() {
			ui.Dynamic(func() {
				mins := st.Prefs.Get().EffectiveAutoLockMinutes()
				if mins <= 0 {
					ui.Text(tr("自动锁定已关闭")).Style(hintStyle, s.NoWrap(true), s.NoShrink(true))
					return
				}
				ui.Text(fmt.Sprintf(tr("自动锁定 %d 分钟"), mins)).Style(hintStyle, s.NoWrap(true), s.NoShrink(true))
			})
		})

		// ---- Resource area: RSS / CPU text + compact release button ----
		ui.Dynamic(func() {
			cpu, mem := st.ProcessCPU.Get(), st.ProcessMem.Get()
			if mem <= 0 {
				return
			}
			width := ui.Current().Size().Get().Width
			label := fmt.Sprintf("RSS %s · CPU %.0f%%", compactRSS(mem), cpu)
			if width < 1180 {
				label = fmt.Sprintf("%s · %.0f%%", compactRSS(mem), cpu)
			}
			ui.Text(label).Label("status:resource").Style(tiny, muted, s.SingleLine(true), s.NoWrap(true), s.NoShrink(true)).
				Tooltip(fmt.Sprintf(tr("进程常驻内存 (RSS) %s · CPU %.1f%%（每 2 秒采样并节流刷新）"), formatBytes(mem), cpu))
		})
		ui.Button(func() string {
			if st.MemoryReleaseBusy.Get() {
				return tr("释放中…")
			}
			return tr("释放")
		}).Label(tr("一键释放内存")).Tooltip(tr("清理非活跃连接缓存并调用 debug.FreeOSMemory 归还空闲内存")).
			Style(s.Of(ghostBtn, s.Padding(space0, space2), s.MinHeight(22), s.NoShrink(true))).
			Disabled(func() bool { return st.MemoryReleaseBusy.Get() }).OnClick(func() {
			st.ReleaseMemory(ui.Current())
		})

		// ---- Fixed rightmost anchor group: [🔍] [🔔 N] [⚙] [🔒] ----
		ui.Box().Style(s.Width(1), s.Height(16), s.Background(s.Palette.Border), s.NoShrink(true))
		ui.Row().Style(
			s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space0), s.NoShrink(true),
		).Children(func() {
			ui.Button("").Label(tr("全部标签")).Tooltip(trf("按连接 / 环境 / 类型 / 名称搜索并一键切换；%s+K 打开命令面板", primaryShortcutModifier())).
				Style(statusAnchorBtn).OnClick(func() {
				shell.allTabsQuery.Set("")
				shell.allTabsOpen.Set(true)
			}).Children(func() {
				ui.Icon(iconSearch).Style(s.Width(14), s.Height(14))
			})
			ui.Button("").Label(tr("通知中心")).Tooltip(tr("通知中心（未读通知聚合）")).Style(statusAnchorBtn).
				OnClick(func() {
					if shell.notif.open.Peek() {
						shell.notif.open.Set(false)
						return
					}
					shell.notif.markAllRead()
					shell.notif.open.Set(true)
				}).Children(func() {
				ui.Row().Style(s.Align(s.Center), s.Justify(s.Center), s.Gap(space0)).Children(func() {
					ui.Icon(iconBell).Style(s.Width(14), s.Height(14))
					ui.Dynamic(func() {
						n := shell.notif.unread()
						if n <= 0 {
							return
						}
						label := itoa(n)
						if n > 99 {
							label = "99+"
						}
						ui.Text(label).Style(s.FontSize(fs(fontCaption)), s.FontWeight(s.Bold), s.TextColor(s.Palette.Accent), s.NoWrap(true))
					})
				})
			})
			ui.Button("").Label(tr("打开设置")).Tooltip(tr("设置与在线更新")).Style(statusAnchorBtn).OnClick(func() {
				openSettingsPage(st)
			}).Children(func() {
				ui.Icon(iconSettings).Style(s.Width(14), s.Height(14))
			})
			ui.Show(st.AppLockSet, func() {
				ui.Button("").Label(tr("锁定")).Tooltip(tr("立即锁定应用并断开所有连接")).Style(statusAnchorBtn).
					OnClick(func() {
						st.LockApp(ui.Current())
					}).Children(func() {
					ui.Icon(iconLock).Style(s.Width(14), s.Height(14))
				})
			})
		})
	})
}

// statusTabInfo returns the compact contextual label of the active tab for the
// wide status bar (empty when no tab is active).
func statusTabInfo(st *state.AppState) string {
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
	case state.TabTopicsList:
		return tr("全部 Topics")
	case state.TabGroupsList:
		return tr("全部消费组")
	case state.TabBrokers:
		return tr("集群概览")
	case state.TabKSQLDB:
		return tr("ksqlDB")
	case state.TabACL:
		return tr("ACL 权限")
	case state.TabReassign:
		rd := st.Reassigns()
		if t := rd.Topic.Get(); t != "" {
			return tr("副本重分配 · ") + t
		}
		return tr("副本重分配")
	case state.TabLogDirs:
		return tr("日志目录分析")
	}
	return ""
}

// compactRSS formats a resident-memory byte count for the narrow status bar
// (for example "88MB" or "1.2GB").
func compactRSS(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1fGB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.0fMB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.0fKB", float64(n)/(1<<10))
	default:
		return fmt.Sprintf("%dB", n)
	}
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
	ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center), s.Padding(space5)).Children(func() {
		ui.Column().Style(s.Gap(space3), s.Align(s.Center), s.MaxWidth(560)).Children(func() {
			ui.Text("KafkaDuo").Style(heroTitle)
			ui.Text(tr("原生 Kafka 桌面客户端")).Style(hintStyle).
				Tooltip(tr("原生 GPU 渲染的跨平台 Kafka 客户端 · 支持直连与 ZooKeeper(chroot) 发现"))
			ui.Show(func() bool { return st.ActiveProfileID.Get() == "" }, func() {
				ui.Text(tr("① 新建连接 → ② 双击连接 → ③ 浏览 Topic / 消费组")).Style(small, muted).
					Tooltip(tr("支持 PLAINTEXT / SASL_PLAINTEXT / SASL_SSL 与 ZooKeeper(chroot) 发现"))
			}, func() {
				ui.Show(func() bool {
					p, ok := st.ActiveProfile()
					return ok && st.ConnStateOf(p.ID).Status == state.StatusConnected
				}, func() {
					ui.Row().Style(s.Gap(space2)).Children(func() {
						ui.PrimaryButton(tr("打开集群概览")).Style(smallBtn).OnClick(func() { st.OpenBrokersTab(ui.Current()) })
						ui.Button(tr("查看消费组")).Style(secondaryBtn).OnClick(func() { st.OpenGroupsTab(ui.Current()) })
						ui.Button(tr("刷新 Topics")).Style(secondaryBtn).OnClick(func() { st.RefreshTopics(ui.Current()) })
					})
				}, func() {
					ui.Text(tr("未连接 · 双击连接行")).Style(small, muted).
						Tooltip(tr("当前连接未连接，双击侧边栏连接行或通过 ⋯ / 右键菜单连接后再浏览 Topic 与消费组。"))
				})
			})
		})
	})
}
