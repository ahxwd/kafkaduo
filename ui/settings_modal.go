package uiapp

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/i18n"
	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
	"mygo-kafkatool/update"
)

var (
	updateChannels = []string{update.ChannelStable, update.ChannelPrerelease}
	// defaultStartModes limits the startup default to modes that need no
	// per-fetch parameter.
	defaultStartModes = []string{string(kafka.StartLatest), string(kafka.StartEarliest)}
	decodeModeKeys    = []string{"text", "json", "hex", "base64", "xml"}
)

var languageOptions = []string{i18n.LanguageChinese, i18n.LanguageEnglish}

func languageLabel(v string) string {
	if v == i18n.LanguageEnglish {
		return "English"
	}
	return "中文"
}

func updateChannelLabel(v string) string {
	if v == update.ChannelPrerelease {
		return tr("预发布版（Beta）")
	}
	return tr("稳定版")
}

func defaultStartLabel(v string) string {
	if kafka.StartMode(v) == kafka.StartEarliest {
		return tr("Earliest（最早）")
	}
	return tr("Latest（最新 N 条）")
}

func decodeModeKeyLabel(v string) string {
	switch v {
	case "json":
		return "JSON"
	case "hex":
		return "Hex"
	case "base64":
		return "Base64"
	case "xml":
		return "XML"
	default:
		return "Text"
	}
}

// applyThemeMode switches the native appearance and the window palette when
// the app is running. Headless testers and pre-Run calls skip the native
// switch (main applies the saved theme before the window opens); the window
// palette is still applied so tests can exercise theme switching.
func applyThemeMode(mode string) {
	if mygo.App.IsReady() {
		mygo.Theme.SetSource(ThemeSourceFor(mode))
	}
	applyWindowTheme(ui.Current(), mode)
}

// settingsDialog renders the app settings: appearance, message browsing
// defaults, online updates and config location.
func settingsDialog(st *state.AppState, open *ui.Signal[bool]) {
	ui.Dialog(open, func(panel ui.Element) {
		panel.Label(tr("设置"))
		panel.Style(s.Width(800), s.MaxWidth(920), s.Height(700), s.MaxHeight(760), s.Padding(0), s.Overflow(s.Clip))
		c := ui.Current()
		prefs := st.Prefs.Peek()

		theme := ui.NewSignal(themeModes[themeIndex(prefs.Theme)])
		language := ui.NewSignal(prefs.EffectiveLanguage())
		fetchLimit := ui.NewSignal(strconv.Itoa(prefs.EffectiveFetchLimit()))
		fetchStart := ui.NewSignal(prefs.EffectiveFetchStart())
		filterMode := ui.NewSignal(prefs.EffectiveFilterMode())
		decodeMode := ui.NewSignal(prefs.EffectiveDecodeMode())
		showDetail := ui.NewSignal(!prefs.HideDetailByDefault)
		autoCheck := ui.NewSignal(prefs.AutoCheckEnabled())
		channel := ui.NewSignal(prefs.EffectiveUpdateChannel())
		feedURL := ui.NewSignal(prefs.UpdateFeedURL)
		metricsURL := ui.NewSignal(prefs.MetricsURL)
		debugMode := ui.NewSignal(prefs.DebugMode)
		token := ui.NewSignal(st.UpdateToken.Peek())
		autoConnect := ui.NewSignal(prefs.AutoConnect)
		autoBackup := ui.NewSignal(prefs.BackupAutoEnabled())
		backupInterval := ui.NewSignal(strconv.Itoa(prefs.EffectiveBackupIntervalHours()))
		backupKeep := ui.NewSignal(strconv.Itoa(prefs.EffectiveBackupKeep()))
		backupKey := ui.NewSignal(st.BackupKey.Peek())
		backupNotice := ui.NewSignal("")
		formErr := ui.NewSignal("")

		resetDefaults := func() {
			theme.Set("system")
			language.Set(i18n.LanguageChinese)
			fetchLimit.Set(strconv.Itoa(storageDefaultFetchLimit))
			fetchStart.Set(string(kafka.StartLatest))
			filterMode.Set("keyword")
			decodeMode.Set("text")
			showDetail.Set(true)
			autoCheck.Set(false)
			channel.Set(update.ChannelStable)
			feedURL.Set("")
			metricsURL.Set("")
			debugMode.Set(false)
			autoConnect.Set(false)
			autoBackup.Set(true)
			backupInterval.Set("24")
			backupKeep.Set("7")
			backupNotice.Set("")
			formErr.Set("")
		}

		// apply validates the form and persists every setting without closing
		// the dialog; save closes it after a successful apply.
		apply := func() bool {
			limit, err := strconv.Atoi(strings.TrimSpace(fetchLimit.Peek()))
			if err != nil || limit < 1 || limit > state.MaxFetchLimit {
				formErr.Set(fmt.Sprintf(tr("默认拉取条数需为 1–%d 的整数"), state.MaxFetchLimit))
				return false
			}
			interval, err := strconv.Atoi(strings.TrimSpace(backupInterval.Peek()))
			if err != nil || interval < 1 || interval > 720 {
				formErr.Set(tr("自动备份间隔需为 1–720 小时的整数"))
				return false
			}
			keep, err := strconv.Atoi(strings.TrimSpace(backupKeep.Peek()))
			if err != nil || keep < 1 || keep > 100 {
				formErr.Set(tr("备份保留份数需为 1–100 的整数"))
				return false
			}
			formErr.Set("")
			np := st.Prefs.Peek()
			np.Theme = theme.Peek()
			np.Language = language.Peek()
			i18n.Set(np.Language)
			np.DefaultFetchLimit = limit
			np.DefaultFetchStart = fetchStart.Peek()
			np.DefaultFilterMode = filterMode.Peek()
			np.DefaultDecodeMode = decodeMode.Peek()
			np.HideDetailByDefault = !showDetail.Peek()
			ac := autoCheck.Peek()
			np.AutoCheckUpdates = &ac
			np.UpdateChannel = channel.Peek()
			np.UpdateFeedURL = strings.TrimSpace(feedURL.Peek())
			np.MetricsURL = strings.TrimSpace(metricsURL.Peek())
			np.DebugMode = debugMode.Peek()
			np.AutoConnect = autoConnect.Peek()
			ab := autoBackup.Peek()
			np.BackupAuto = &ab
			np.BackupIntervalHours = interval
			np.BackupKeep = keep
			st.UpdatePrefs(c, np)
			st.SetUpdateToken(c, token.Peek())
			st.SetBackupKey(c, backupKey.Peek())
			st.SetDebugEnabled(np.DebugMode)
			st.Debugf("settings", tr("保存设置：主题=%s 默认条数=%d 默认起始=%s 调试模式=%v 指标源=%q 自动连接=%v 自动备份=%v/%d小时/%d份 备份加密=%v"),
				np.Theme, np.EffectiveFetchLimit(), np.EffectiveFetchStart(), np.DebugMode, np.EffectiveMetricsURL(),
				np.AutoConnect, np.BackupAutoEnabled(), np.EffectiveBackupIntervalHours(), np.EffectiveBackupKeep(),
				strings.TrimSpace(st.BackupKey.Peek()) != "")
			mygo.Updater.SetPrereleases(np.EffectiveUpdateChannel() == update.ChannelPrerelease)
			applyThemeMode(np.Theme)
			// Re-collect the overview so a new metrics source takes effect now.
			st.RefreshHealth(c)
			return true
		}

		save := func() {
			if !apply() {
				return
			}
			open.Set(false)
			c.Toast(tr("设置已保存"))
		}

		ui.Column().Style(fillCol).Children(func() {
			// ---- Header ----
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(14, 18),
				s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border)).Children(func() {
				ui.Text(tr("设置")).Style(s.FontSize(16), s.FontWeight(s.Bold))
				ui.Text("v" + st.CurrentVersion()).Style(hintStyle)
				ui.Spacer()
				ui.Button(tr("关闭")).Style(ghostBtn).OnClick(func() { open.Set(false) })
			})

			// ---- Body ----
			ui.ScrollView().Style(s.Grow(1), s.Padding(16, 18), s.Gap(14)).Children(func() {
				// Appearance.
				ui.Column().Style(cardCol).Children(func() {
					ui.Text(tr("外观")).Style(s.FontSize(13), s.FontWeight(s.Bold))
					ui.Row().Style(s.Gap(12), s.Align(s.End), s.Wrap(true)).Children(func() {
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.Text(tr("主题")).Style(fieldLabelStyle)
							ui.SelectNamed(theme, themeModes, themeLabel).Label(tr("主题")).Style(s.Width(220))
						})
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.Text(tr("界面语言")).Style(fieldLabelStyle)
							ui.SelectNamed(language, languageOptions, languageLabel).Label(tr("界面语言")).Style(s.Width(180))
						})
						ui.Text(tr("跟随系统会随操作系统的浅色 / 深色外观自动切换；也可选择 One Dark Pro Flat、One Dark Pro Night Flat、One Light Flat、GitHub Light、GitHub Light Flat 等内置配色；界面语言支持中文与 English。")).Style(hintStyle)
					})
				})

				// Message browsing defaults.
				ui.Column().Style(cardCol).Children(func() {
					ui.Text(tr("消息浏览默认值")).Style(s.FontSize(13), s.FontWeight(s.Bold))
					ui.Text(tr("仅影响之后新打开的 Topic 标签页；已打开的标签保持当前设置。")).Style(hintStyle)
					ui.Row().Style(s.Gap(12), s.Align(s.End), s.Wrap(true)).Children(func() {
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.Text(tr("默认拉取条数")).Style(fieldLabelStyle)
							ui.TextInput(fetchLimit).Placeholder("1–100000").Label(tr("默认拉取条数")).Style(s.Width(130))
						})
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.Text(tr("默认起始位置")).Style(fieldLabelStyle)
							ui.SelectNamed(fetchStart, defaultStartModes, defaultStartLabel).Label(tr("默认起始位置")).Style(s.Width(190))
						})
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.Text(tr("默认过滤模式")).Style(fieldLabelStyle)
							ui.SelectNamed(filterMode, filterModes, filterModeLabel).Label(tr("默认过滤模式")).Style(s.Width(120))
						})
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.Text(tr("默认解码方式")).Style(fieldLabelStyle)
							ui.SelectNamed(decodeMode, decodeModeKeys, decodeModeKeyLabel).Label(tr("默认解码方式")).Style(s.Width(120))
						})
					})
					ui.Switch(showDetail, tr("拉取消息后默认显示详情面板"))
				})

				// Cluster monitoring.
				ui.Column().Style(cardCol, s.Gap(space2)).Children(func() {
					ui.Text(tr("集群监控")).Style(s.FontSize(13), s.FontWeight(s.Bold))
					ui.Text(tr("Kafka 协议可提供 Broker / 分区健康与日志目录容量；CPU、内存、磁盘 IO 与网络来自 Prometheus 文本格式指标源（JMX Exporter、node_exporter 等）。")).Style(hintStyle, s.LineHeight(1.5))
					ui.Row().Style(s.Gap(12), s.Align(s.End), s.Wrap(true)).Children(func() {
						ui.Column().Style(s.Gap(space1), s.Grow(1)).Children(func() {
							ui.Text(tr("监控指标源 URL（可选）")).Style(fieldLabelStyle)
							ui.TextInput(metricsURL).Placeholder(tr("如 http://{host}:7071/metrics 或 http://127.0.0.1:9100/metrics")).Label(tr("监控指标源 URL")).Style(s.Width(460))
						})
					})
					ui.Text(tr("URL 中包含 {host} 或 {broker} 时按 Broker 逐个抓取（如 http://{host}:7071/metrics 对应每个 Broker 的 JMX Exporter）；不含占位符时作为集群级端点只抓取一次。留空则仅显示 Kafka 协议可获取的健康与磁盘指标。")).Style(hintStyle, s.LineHeight(1.5))
				})

				// Online updates.
				ui.Column().Style(cardCol, s.Gap(space2)).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						ui.Text(tr("在线更新")).Style(s.FontSize(13), s.FontWeight(s.Bold))
						ui.Text(tr("当前版本 v")+st.CurrentVersion()).Style(tiny, muted)
						ui.Text(func() string {
							if st.Update.NativeAvailable.Get() {
								return tr("支持应用内签名自更新")
							}
							return tr("通过发布页面 / 安装包更新")
						}).Style(tiny, muted)
					})
					ui.Row().Style(s.Gap(12), s.Align(s.End), s.Wrap(true)).Children(func() {
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.Text(tr("更新通道")).Style(fieldLabelStyle)
							ui.SelectNamed(channel, updateChannels, updateChannelLabel).Label(tr("更新通道")).Style(s.Width(170))
						})
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.Text(tr("自定义更新源（可选）")).Style(fieldLabelStyle)
							ui.TextInput(feedURL).Placeholder(tr("留空使用 GitHub Releases（ahxwd/kafkaduo）")).Label(tr("自定义更新源")).Style(s.Width(380))
						})
					})
					ui.Row().Style(s.Gap(12), s.Align(s.End), s.Wrap(true)).Children(func() {
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.Text(tr("访问 Token（可选）")).Style(fieldLabelStyle)
							ui.TextInput(token).Password(true).Placeholder(tr("私有仓库或自定义更新源需要时填写")).Label(tr("更新访问 Token")).Style(s.Width(380))
						})
						ui.Text(tr("Token 保存在 0600 权限的 credentials.json，不写入 connections.json。")).Style(hintStyle)
					})
					ui.Switch(autoCheck, tr("启动时自动检查更新（正式构建生效）"))

					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						ui.Button(tr("检查更新")).Style(smallBtn).Disabled(st.Update.Checking).OnClick(func() {
							st.CheckUpdates(ui.Current())
						})
						ui.Show(st.Update.Checking, func() {
							ui.Row().Style(s.Gap(6), s.Align(s.Center)).Children(func() {
								ui.Spinner().Style(s.Width(14), s.Height(14))
								ui.Text(tr("正在检查更新…")).Style(hintStyle)
							})
						})
						ui.Text(func() string {
							if st.Update.Checking.Get() {
								return ""
							}
							if st.Update.NativeAvailable.Get() {
								return tr("将优先通过应用内签名更新检查最新版本。")
							}
							return tr("将读取 GitHub Releases 或自定义更新源的发布信息。")
						}).Style(hintStyle)
					})
					errorBanner(func() string { return st.Update.Err.Get() })
					ui.Show(func() bool {
						return st.Update.Checked.Get() && st.Update.Err.Get() == "" && st.Update.Release.Get() == nil
					}, func() {
						ui.Text(tr("当前已是最新版本。")).Style(s.FontSize(12), s.TextColor(s.Palette.Success))
					})
					ui.Dynamic(func() {
						rel := st.Update.Release.Get()
						nativeAvailable := st.Update.NativeAvailable.Get()
						if rel == nil {
							return
						}
						ui.Column().Style(
							s.Width(s.Fill), s.Padding(space3), s.Gap(space2), s.Radius(radiusMd),
							s.Background(s.Palette.Background), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
						).Children(func() {
							ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
								ui.Text(tr("发现新版本 v")+rel.Version).Style(s.FontSize(13), s.FontWeight(s.Bold), s.TextColor(s.Palette.Accent))
								if rel.Prerelease {
									pill(tr("预发布"), "warning")
								}
								if !rel.PublishedAt.IsZero() {
									ui.Text(rel.PublishedAt.Local().Format("2006-01-02")).Style(tiny, muted)
								}
							})
							notes := strings.TrimSpace(rel.Notes)
							if notes == "" {
								notes = tr("（该版本没有提供更新说明）")
							}
							ui.ScrollView().Style(s.Width(s.Fill), s.Height(150), s.Padding(space2, space3), s.Radius(radiusSm),
								s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border)).Children(func() {
								ui.Text(notes).Style(monoStyle, s.Width(s.Fill), s.BreakAll(true))
							})
							ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
								if rel.Native && nativeAvailable {
									ui.PrimaryButton(tr("下载并安装更新")).Style(smallBtn).Disabled(st.Update.Installing).OnClick(func() {
										st.InstallUpdate(ui.Current())
									})
								} else {
									if asset := update.PickAsset(rel.Assets, runtime.GOOS, runtime.GOARCH); asset != nil {
										a := asset
										ui.PrimaryButton(tr("下载安装包")).Style(smallBtn).OnClick(func() {
											if err := mygo.Shell.OpenExternal(a.URL); err != nil {
												c.AddToast(ui.Toast{Title: tr("无法打开下载链接"), Description: err.Error(), Type: "error"})
											}
										})
										ui.Text(a.Name).Style(tiny, muted)
									}
									if rel.PageURL != "" {
										page := rel.PageURL
										ui.Button(tr("打开发布页面")).Style(smallBtn).OnClick(func() {
											if err := mygo.Shell.OpenExternal(page); err != nil {
												c.AddToast(ui.Toast{Title: tr("无法打开发布页面"), Description: err.Error(), Type: "error"})
											}
										})
									}
								}
							})
							ui.Show(st.Update.Installing, func() {
								ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
									ui.ProgressBar(func() float64 { return float64(st.Update.Progress.Get()) }).
										Style(s.Grow(1), s.MinWidth(120))
									ui.Text(func() string {
										return fmt.Sprintf("%d%%", int(st.Update.Progress.Get()*100))
									}).Style(tiny, muted)
								})
							})
							errorBanner(func() string { return st.Update.InstallErr.Get() })
							ui.Show(st.Update.Installed, func() {
								ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
									ui.Text(tr("更新已下载并安装，重启后生效。")).Style(s.FontSize(12), s.TextColor(s.Palette.Success))
									ui.PrimaryButton(tr("立即重启")).Style(smallBtn).OnClick(func() { mygo.App.Relaunch() })
								})
							})
						})
					})
				})

				// Debug mode & diagnostic log collection.
				ui.Column().Style(cardCol, s.Gap(space2)).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						ui.Text(tr("调试模式")).Style(s.FontSize(13), s.FontWeight(s.Bold))
						ui.Show(func() bool { return st.Debug != nil && st.Debug.Enabled.Get() }, func() {
							pill(tr("采集中"), "warning")
						})
					})
					ui.Text(tr("开启后会采集连接、刷新、拉取、消费组、配置修改与错误等运行日志，写入配置目录下的 debug.log（不包含密码与访问 Token）。遇到问题时开启并复现一次，再复制或导出日志发给 AI / 开发者定位。")).Style(hintStyle, s.LineHeight(1.5))
					ui.Switch(debugMode, tr("启用调试模式（采集运行日志）"))
					if st.Debug != nil {
						kvRow(tr("日志文件"), st.Debug.Path())
					}
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						ui.Button(tr("复制日志")).Style(smallBtn).OnClick(func() {
							if st.Debug == nil {
								return
							}
							snap := st.Debug.Snapshot()
							if strings.TrimSpace(snap) == "" {
								c.Toast(tr("暂无调试日志"))
								return
							}
							c.WriteClipboard(snap)
							c.Toast(tr("调试日志已复制到剪贴板"))
						})
						ui.Button(tr("导出日志…")).Style(smallBtn).OnClick(func() {
							if st.Debug == nil {
								return
							}
							snap := st.Debug.Snapshot()
							if strings.TrimSpace(snap) == "" {
								snap = tr("(暂无调试日志)\n")
							}
							go func() {
								path, derr := mygo.Dialog.Save(mygo.SaveDialogOptions{
									Title:       tr("导出调试日志"),
									DefaultPath: "kafkaduo-debug.log",
								})
								if derr != nil || path == "" {
									return
								}
								werr := os.WriteFile(path, []byte(snap), 0o600)
								c.Post(func() {
									if werr != nil {
										c.AddToast(ui.Toast{Title: tr("写入调试日志失败"), Description: werr.Error(), Type: "error"})
										return
									}
									c.Toast(tr("调试日志已导出到 ") + path)
								})
							}()
						})
						ui.Button(tr("清空日志")).Style(smallBtn).OnClick(func() {
							if st.Debug == nil {
								return
							}
							st.Debug.Clear()
							c.Toast(tr("调试日志已清空"))
						})
						ui.Button(tr("打开日志目录")).Style(smallBtn).OnClick(func() {
							if st.Store == nil {
								return
							}
							if err := mygo.Shell.OpenPath(st.Store.Dir); err != nil {
								c.AddToast(ui.Toast{Title: tr("无法打开配置目录"), Description: err.Error(), Type: "error"})
							}
						})
					})
					ui.Show(func() bool { return st.Debug != nil && len(st.Debug.Lines.Get()) > 0 }, func() {
						ui.ScrollView().Style(s.Width(s.Fill), s.Height(140), s.Padding(space2, space3), s.Radius(radiusSm),
							s.Background(s.Palette.Background), s.BorderWidth(1), s.BorderColor(s.Palette.Border)).Children(func() {
							ui.Text(func() string {
								if st.Debug == nil {
									return ""
								}
								return strings.Join(st.Debug.Lines.Get(), "\n")
							}).Style(s.FontSize(11), s.LineHeight(1.5), s.Width(s.Fill), s.BreakAll(true))
						})
					})
				})

				// Startup behaviour.
				ui.Column().Style(cardCol, s.Gap(space2)).Children(func() {
					ui.Text(tr("启动行为")).Style(s.FontSize(13), s.FontWeight(s.Bold))
					ui.Switch(autoConnect, tr("启动时自动连接上次活跃连接（默认关闭）"))
					ui.Text(tr("默认情况下首次打开不会自动连接任何 Kafka 集群，需要在左侧手动点击“连接”。")).Style(hintStyle, s.LineHeight(1.5))
				})

				// Backup & restore.
				ui.Column().Style(cardCol, s.Gap(space2)).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						ui.Text(tr("备份与恢复")).Style(s.FontSize(13), s.FontWeight(s.Bold))
						ui.Text(tr("自动备份到配置目录 backups/，按间隔轮转并保留指定份数")).Style(tiny, muted)
					})
					ui.Text(tr("备份包含连接配置、SASL 密码、JAAS 配置、ksqlDB 凭据、偏好设置与更新 Token。配置密钥后使用 ML-KEM-768 + AES-256-GCM 后量子加密；不配置密钥则为明文 JSON。")).Style(hintStyle, s.LineHeight(1.5))
					ui.Row().Style(s.Gap(12), s.Align(s.End), s.Wrap(true)).Children(func() {
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.Text(tr("自动备份间隔（小时）")).Style(fieldLabelStyle)
							ui.TextInput(backupInterval).Placeholder("1–720").Label(tr("自动备份间隔（小时）")).Style(s.Width(140))
						})
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.Text(tr("保留份数")).Style(fieldLabelStyle)
							ui.TextInput(backupKeep).Placeholder("1–100").Label(tr("备份保留份数")).Style(s.Width(120))
						})
						ui.Text(tr("默认按天（24 小时）自动备份，保留 7 份。")).Style(hintStyle)
					})
					ui.Switch(autoBackup, tr("启用自动备份（默认开启）"))
					ui.Column().Style(s.Gap(space1), s.Width(s.Fill)).Children(func() {
						ui.Text(tr("备份加密密钥（可选）")).Style(fieldLabelStyle)
						ui.TextInput(backupKey).Password(true).Placeholder(tr("留空则备份为明文；填写后启用后量子加密")).Label(tr("备份加密密钥")).Style(s.Width(s.Fill))
					})
					ui.Text(tr("密钥保存在 credentials.json（0600），不会写入备份文件本身；恢复加密备份时必须使用同一密钥。")).Style(hintStyle, s.LineHeight(1.5))
					if st.Store != nil {
						kvRow(tr("备份目录"), st.Store.BackupsDir())
					}
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						ui.Button(tr("立即备份")).Style(smallBtn).OnClick(func() {
							if !apply() {
								return
							}
							path, err := st.BackupNow(ui.Current())
							if err != nil {
								backupNotice.Set(tr("备份失败：") + err.Error())
								return
							}
							backupNotice.Set(tr("已备份到 ") + path)
						})
						ui.Button(tr("打开备份目录")).Style(smallBtn).Disabled(st.Store == nil).OnClick(func() {
							if st.Store == nil {
								return
							}
							dir := st.Store.BackupsDir()
							_ = os.MkdirAll(dir, 0o700)
							if err := mygo.Shell.OpenPath(dir); err != nil {
								c.AddToast(ui.Toast{Title: tr("无法打开备份目录"), Description: err.Error(), Type: "error"})
							}
						})
						ui.Show(func() bool { return backupNotice.Get() != "" }, func() {
							ui.Text(backupNotice).Style(s.FontSize(12), s.TextColor(s.Palette.Success))
						})
					})
				})

				// Config location.
				if st.Store != nil {
					ui.Column().Style(cardCol).Children(func() {
						ui.Text(tr("配置与数据")).Style(s.FontSize(13), s.FontWeight(s.Bold))
						kvRow(tr("配置目录"), st.Store.Dir)
						ui.Text(tr("connections.json 不保存密码与 JAAS 配置；credentials.json（0600）保存 SASL 密码、sasl.jaas.config 与更新访问 Token。")).Style(hintStyle, s.LineHeight(1.5))
						ui.Row().Style(s.Gap(space2)).Children(func() {
							ui.Button(tr("打开配置目录")).Style(smallBtn).OnClick(func() {
								if err := mygo.Shell.OpenPath(st.Store.Dir); err != nil {
									c.AddToast(ui.Toast{Title: tr("无法打开配置目录"), Description: err.Error(), Type: "error"})
								}
							})
						})
					})
				}
			})

			// ---- Footer ----
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(12, 18),
				s.BorderWidth(1, 0, 0, 0), s.BorderColor(s.Palette.Border)).Children(func() {
				ui.Text(func() string { return formErr.Get() }).Style(s.FontSize(12), s.TextColor(s.Palette.Danger), s.Grow(1))
				ui.Button(tr("恢复默认")).Style(ghostBtn).OnClick(resetDefaults)
				ui.Button(tr("取消")).Style(smallBtn).OnClick(func() { open.Set(false) })
				ui.PrimaryButton(tr("保存设置")).Style(smallBtn).OnClick(save)
			})
		})
	})
}

// storageDefaultFetchLimit mirrors storage.DefaultFetchLimit without pulling
// the storage package into every UI file.
const storageDefaultFetchLimit = 100
