package uiapp

import (
	"fmt"
	"maps"
	"os"
	"strconv"
	"strings"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

var themeModes = []string{"system", "light", "dark"}

func themeIndex(v string) int {
	for i, m := range themeModes {
		if m == v {
			return i
		}
	}
	return 0
}

func themeLabel(v string) string {
	switch v {
	case "light":
		return "浅色"
	case "dark":
		return "深色"
	default:
		return "跟随系统"
	}
}

// Sidebar renders the left navigation: connections, workspace entries, topic
// list and the dialogs that belong to them (connection editor, create topic,
// import/export, delete confirmations).
func Sidebar(st *state.AppState) {
	c := ui.Current()
	editing := ui.NewSignal[*kafka.ClusterProfile](nil)
	creatingTopic := ui.NewSignal(false)
	confirmDeleteTopic := ui.NewSignal("")
	confirmDeleteProfile := ui.NewSignal("")
	showImport := ui.NewSignal(false)
	showExport := ui.NewSignal(false)
	topicFilter := ui.NewSignal("")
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

	themeMode := ui.NewSignal(themeModes[themeIndex(st.Prefs.Peek().Theme)])
	ui.Watch(themeMode.Get, func(mode, prev string) {
		if prev == "" {
			// Initial run on mount: the saved theme is applied by main before
			// the window opens; don't touch the app from a headless tester.
			return
		}
		switch mode {
		case "light":
			mygo.Theme.SetSource(mygo.ThemeLight)
		case "dark":
			mygo.Theme.SetSource(mygo.ThemeDark)
		default:
			mygo.Theme.SetSource(mygo.ThemeSystem)
		}
		prefs := st.Prefs.Peek()
		if prefs.Theme != mode {
			prefs.Theme = mode
			st.Prefs.Set(prefs)
			st.SavePrefs(c)
		}
	})

	ui.Column().Style(sidebarBox).Children(func() {
		// ---- Header ----
		ui.Row().Style(sidebarHeader).Children(func() {
			ui.Text("KafkaDuo").Style(s.FontSize(15), s.FontWeight(s.Bold))
			ui.Text("Kafka 客户端").Style(hintStyle)
			ui.Spacer()
			ui.Button("＋ 连接").Label("新建连接").Tooltip("新建连接").Style(smallBtn).OnClick(func() {
				p := kafka.NewProfile()
				editing.Set(&p)
			})
		})

		// ---- Connections as a tree ----
		ui.Row().Style(sectionHeader).Children(func() {
			ui.Text("连接").Style(sectionTitle)
			ui.Text(func() string { return fmt.Sprintf("(%d)", len(st.Profiles.Get())) }).Style(hintStyle)
		})
		ui.Show(func() bool { return len(st.Profiles.Get()) == 0 }, func() {
			ui.Box().Style(s.Padding(4, 12, 8, 12)).Children(func() {
				ui.Text("还没有连接。点击右上角“＋ 连接”新建一个，支持 Broker 直连与 ZooKeeper(chroot) 发现。").Style(hintStyle)
			})
		})
		ui.ScrollView().Style(s.Grow(1), s.Padding(2, 6), s.Gap(2)).Children(func() {
			ui.For(st.Profiles, func(p kafka.ClusterProfile) string { return p.ID }, func(p kafka.ClusterProfile) {
				connectionTree(st, p, expanded, topicFilter, creatingTopic,
					func(p kafka.ClusterProfile) {
						cp := p.Clone()
						editing.Set(&cp)
					}, func(id string) { confirmDeleteProfile.Set(id) })
			})
		})

		// ---- Footer ----
		ui.Column().Style(s.Padding(8, 10), s.Gap(6), s.BorderWidth(1, 0, 0, 0), s.BorderColor(s.Palette.Border)).Children(func() {
			ui.Row().Style(s.Align(s.Center), s.Gap(6)).Children(func() {
				ui.Text("主题").Style(hintStyle)
				ui.SelectNamed(themeMode, themeModes, themeLabel).Label("主题").Style(s.Width(110), s.FontSize(12))
				ui.Spacer()
				ui.Button("导入").Style(iconBtn).OnClick(func() { showImport.Set(true) })
				ui.Button("导出").Style(iconBtn).OnClick(func() { showExport.Set(true) })
			})
		})
	})

	// ---- Dialogs ----
	connEditor(st, editing, func(id string) { st.ReconnectCluster(c, id) })
	createTopicDialog(st, creatingTopic)
	confirmDeleteTopicDialog(st, confirmDeleteTopic)
	confirmDeleteProfileDialog(st, confirmDeleteProfile)
	importDialog(st, showImport)
	exportDialog(st, showExport)
}

// connectionTree renders one saved connection with expandable Topics and
// consumer groups children, mirroring the familiar Kafka Tool layout.
func connectionTree(st *state.AppState, p kafka.ClusterProfile, expanded *ui.Signal[map[string]bool],
	topicFilter *ui.Signal[string], creatingTopic *ui.Signal[bool],
	edit func(kafka.ClusterProfile), askDelete func(string)) {
	isExpanded := func() bool { return expanded.Get()[p.ID] }
	active := func() bool { return st.ActiveProfileID.Get() == p.ID }

	ui.Column().Style(
		s.Direction(s.Vertical), s.Gap(2), s.Padding(5, 8), s.Radius(6),
		s.Hover(s.Background(s.Palette.SurfaceHover)),
		s.When(active, rowSelected),
	).Children(func() {
		ui.Row().Style(s.Gap(6), s.Align(s.Center)).Children(func() {
			ui.Button(func() string {
				if isExpanded() {
					return "▾"
				}
				return "▸"
			}).Label("展开或收起 " + p.Name).Style(iconBtn).OnClick(func() {
				expanded.Update(func(m map[string]bool) map[string]bool {
					cp := maps.Clone(m)
					if cp == nil {
						cp = map[string]bool{}
					}
					cp[p.ID] = !cp[p.ID]
					return cp
				})
			})
			statusDot(func() string { return st.ConnStateOf(p.ID).Status })
			ui.Text(p.Name).Style(s.FontWeight(s.Semibold), s.Grow(1), s.SingleLine(true))
			pill(discoveryLabel(p), "accent")
			pill(securityShort(p.SecurityProtocol), "")
		})
		ui.Text("client.id: "+p.ClientID).Style(hintStyle, s.SingleLine(true), s.Padding(0, 0, 0, 24))
		ui.Text(func() string {
			cs := st.ConnStateOf(p.ID)
			switch cs.Status {
			case state.StatusConnected:
				return fmt.Sprintf("已连接 · %d Broker / %d Topic", cs.Brokers, cs.Topics)
			case state.StatusConnecting:
				return "连接中…"
			case state.StatusError:
				return "连接失败：" + cs.Message
			default:
				return "未连接"
			}
		}).Style(hintStyle, s.Padding(0, 0, 0, 24))
		ui.Row().Style(s.Gap(4), s.Align(s.Center), s.Padding(0, 0, 0, 24)).Children(func() {
			ui.Button(func() string {
				switch st.ConnStateOf(p.ID).Status {
				case state.StatusConnecting:
					return "连接中…"
				default:
					return "连接"
				}
			}).Style(smallBtn).Disabled(func() bool {
				return st.ConnStateOf(p.ID).Status == state.StatusConnecting
			}).OnClick(func() { st.ConnectProfile(ui.Current(), p.ID) })
			ui.Show(func() bool { return st.ConnStateOf(p.ID).Status == state.StatusConnected }, func() {
				ui.Button("重连").Label("重新连接 " + p.Name).Style(smallBtn).OnClick(func() {
					st.ReconnectCluster(ui.Current(), p.ID)
				})
				ui.Button("断开").Label("断开连接 " + p.Name).Style(smallBtn).OnClick(func() {
					st.DisconnectCluster(ui.Current(), p.ID)
				})
			})
			ui.Button("编辑").Style(iconBtn).OnClick(func() { edit(p) })
			ui.Button("复制").Style(iconBtn).OnClick(func() { st.DuplicateProfile(ui.Current(), p.ID) })
			ui.Button("删除").Style(dangerBtn).OnClick(func() { askDelete(p.ID) })
		})

		ui.Show(isExpanded, func() {
			ui.Column().Style(s.Padding(4, 0, 2, 24), s.Gap(2)).Children(func() {
				ui.Row().Style(clickRow).OnClick(func() { st.OpenBrokersTab(ui.Current()) }).Children(func() {
					ui.Text("集群概览").Style(small)
					ui.Spacer()
					ui.Text(func() string { return fmt.Sprintf("%d Brokers", len(st.Brokers.Get())) }).Style(hintStyle)
				})

				ui.Row().Style(clickRow).Children(func() {
					ui.Text("Topics").Style(sectionTitle)
					ui.Text(func() string { return fmt.Sprintf("(%d)", len(st.Topics.Get())) }).Style(hintStyle)
					ui.Spacer()
					ui.Show(st.TopicsLoading, func() { ui.Spinner().Style(s.Width(12), s.Height(12)) })
					ui.Button("刷新").Label("刷新 Topic 列表").Style(iconBtn).
						Disabled(func() bool { return !active() || st.TopicsLoading.Get() }).
						OnClick(func() { st.RefreshTopics(ui.Current()) })
					ui.Button("＋").Label("创建 Topic").Style(iconBtn).
						Disabled(func() bool { return !active() }).
						OnClick(func() { creatingTopic.Set(true) })
				})
				ui.Show(active, func() {
					ui.Box().Style(s.Padding(0, 2, 2, 2)).Children(func() {
						ui.TextInput(topicFilter).Placeholder("过滤 Topic…").Label("过滤 Topic").Style(s.Width(s.Fill), s.FontSize(12))
					})
					errorBanner(func() string { return st.TopicsError.Get() })
				}, func() {
					ui.Text("连接后加载 Topic 列表").Style(hintStyle, s.Padding(0, 2, 2, 2))
				})
				ui.Show(func() bool {
					return active() && len(st.Topics.Get()) > 0 && len(filteredFor(st, topicFilter, p.ID)) == 0
				}, func() {
					ui.Text("没有匹配的 Topic").Style(hintStyle, s.Padding(0, 2))
				})
				ui.For(func() []kafka.TopicSummary { return filteredFor(st, topicFilter, p.ID) },
					func(t kafka.TopicSummary) string { return p.ID + ":" + t.Name }, func(t kafka.TopicSummary) {
						ui.Row().Style(clickRow).OnClick(func() { st.OpenTopicTab(ui.Current(), t.Name) }).Children(func() {
							ui.Text(t.Name).Style(s.Grow(1), small, s.SingleLine(true))
							if t.Internal {
								pill("内部", "")
							}
							ui.Textf("%d 分区", t.PartitionCount).Style(hintStyle)
							ui.Text(formatCount(t.MessageCount)).Style(hintStyle)
						})
					})

				gd := st.Groups()
				ui.Row().Style(clickRow).OnClick(func() { st.OpenGroupsTab(ui.Current()) }).Children(func() {
					ui.Text("消费组").Style(sectionTitle)
					ui.Text(func() string {
						if gd.GroupsProfile.Get() == p.ID {
							return fmt.Sprintf("(%d)", len(gd.Groups.Get()))
						}
						return ""
					}).Style(hintStyle)
					ui.Spacer()
					ui.Button("刷新").Label("刷新消费组").Style(iconBtn).
						Disabled(func() bool { return !active() || gd.Loading.Get() }).
						OnClick(func() { st.LoadGroups(ui.Current()) })
				})
				ui.Show(func() bool { return gd.GroupsProfile.Get() == p.ID }, func() {
					ui.For(func() []kafka.GroupSummary { return groupsFor(gd, p.ID) },
						func(g kafka.GroupSummary) string { return p.ID + ":" + g.Group }, func(g kafka.GroupSummary) {
							ui.Row().Style(clickRow).OnClick(func() { st.OpenGroupsTab(ui.Current(), g.Group) }).Children(func() {
								ui.Text(g.Group).Style(s.Grow(1), small, s.SingleLine(true))
								ui.Text(g.State).Style(hintStyle)
								ui.Text(formatCount(g.TotalLag)).Style(hintStyle)
							})
						})
				}, func() {
					ui.Text("连接后自动加载消费组").Style(hintStyle, s.Padding(0, 2, 2, 2))
				})
			})
		})
	})
}

func filteredFor(st *state.AppState, filter *ui.Signal[string], profileID string) []kafka.TopicSummary {
	if st.TopicsProfile.Get() != profileID {
		return nil
	}
	all := st.Topics.Get()
	q := strings.ToLower(strings.TrimSpace(filter.Get()))
	if q == "" {
		return all
	}
	out := make([]kafka.TopicSummary, 0, len(all))
	for _, t := range all {
		if strings.Contains(strings.ToLower(t.Name), q) {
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

func toggleExpanded(expanded *ui.Signal[map[string]bool], id string) {
	expanded.Update(func(m map[string]bool) map[string]bool {
		cp := maps.Clone(m)
		if cp == nil {
			cp = map[string]bool{}
		}
		cp[id] = !cp[id]
		return cp
	})
}

func profileRow(st *state.AppState, p kafka.ClusterProfile, edit func(kafka.ClusterProfile), askDelete func(string)) {
	ui.Column().Style(
		s.Direction(s.Vertical), s.Gap(3), s.Padding(6, 10), s.Radius(6),
		s.Hover(s.Background(s.Palette.SurfaceHover)),
		s.When(func() bool { return st.ActiveProfileID.Get() == p.ID }, rowSelected),
	).Children(func() {
		ui.Row().Style(s.Gap(6), s.Align(s.Center)).Children(func() {
			statusDot(func() string { return st.ConnStateOf(p.ID).Status })
			ui.Text(p.Name).Style(s.FontWeight(s.Semibold), s.Grow(1), s.SingleLine(true))
			pill(discoveryLabel(p), "accent")
			pill(securityShort(p.SecurityProtocol), "")
		})
		ui.Text("client.id: "+p.ClientID).Style(hintStyle, s.SingleLine(true))
		ui.Text(func() string {
			cs := st.ConnStateOf(p.ID)
			switch cs.Status {
			case state.StatusConnected:
				return fmt.Sprintf("已连接 · %d Broker / %d Topic", cs.Brokers, cs.Topics)
			case state.StatusConnecting:
				return "连接中…"
			case state.StatusError:
				return "连接失败：" + cs.Message
			default:
				return "未连接"
			}
		}).Style(hintStyle)
		ui.Row().Style(s.Gap(4), s.Align(s.Center)).Children(func() {
			ui.Button(func() string {
				switch st.ConnStateOf(p.ID).Status {
				case state.StatusConnected:
					return "重新连接"
				case state.StatusConnecting:
					return "连接中…"
				default:
					return "连接"
				}
			}).Style(smallBtn).Disabled(func() bool {
				return st.ConnStateOf(p.ID).Status == state.StatusConnecting
			}).OnClick(func() { st.ConnectProfile(ui.Current(), p.ID) })
			ui.Show(func() bool { return st.ConnStateOf(p.ID).Status == state.StatusConnected }, func() {
				ui.Button("重连").Label("重新连接 " + p.Name).Style(smallBtn).OnClick(func() {
					st.ReconnectCluster(ui.Current(), p.ID)
				})
				ui.Button("断开").Label("断开连接 " + p.Name).Style(smallBtn).OnClick(func() {
					st.DisconnectCluster(ui.Current(), p.ID)
				})
			})
			ui.Button("编辑").Style(iconBtn).OnClick(func() { edit(p) })
			ui.Button("复制").Style(iconBtn).OnClick(func() { st.DuplicateProfile(ui.Current(), p.ID) })
			ui.Button("删除").Style(dangerBtn).OnClick(func() { askDelete(p.ID) })
			ui.Spacer()
			ui.Show(func() bool { return st.ConnStateOf(p.ID).Status == state.StatusConnected }, func() {
				ui.Text("●").Style(s.FontSize(9), s.TextColor(s.Palette.Success))
			})
		})
	})
}

func createTopicDialog(st *state.AppState, open *ui.Signal[bool]) {
	ui.Dialog(open, func(panel ui.Element) {
		panel.Label("创建 Topic")
		panel.Style(s.Width(460), s.Padding(18), s.Gap(12))
		c := ui.Current()
		name := ui.NewSignal("")
		parts := ui.NewSignal("3")
		repl := ui.NewSignal("1")
		errSig := ui.NewSignal("")

		submit := func() {
			n := strings.TrimSpace(name.Peek())
			if n == "" {
				errSig.Set("请填写 Topic 名称")
				return
			}
			pv, err := strconv.Atoi(strings.TrimSpace(parts.Peek()))
			if err != nil || pv < 1 || pv > 4096 {
				errSig.Set("分区数需为 1–4096 的整数")
				return
			}
			rv, err := strconv.Atoi(strings.TrimSpace(repl.Peek()))
			if err != nil || rv < 1 || rv > 64 {
				errSig.Set("副本因子需为 1–64 的整数")
				return
			}
			st.CreateTopic(c, n, pv, rv)
			open.Set(false)
		}

		ui.Text("创建 Topic").Style(s.FontSize(16), s.FontWeight(s.Bold))
		ui.Text("将在当前连接的集群中创建新 Topic。").Style(hintStyle)
		field("Topic 名称 *", "只允许字母、数字、点、下划线和短横线。", func() {
			ui.TextInput(name).Placeholder("例如 orders-events").OnSubmit(submit).Label("Topic 名称")
		})
		ui.Row().Style(s.Gap(12)).Children(func() {
			ui.Column().Style(s.Grow(1), s.Gap(4)).Children(func() {
				ui.Text("分区数 *").Style(fieldLabelStyle)
				ui.TextInput(parts).Label("分区数").Style(s.Width(s.Fill))
			})
			ui.Column().Style(s.Grow(1), s.Gap(4)).Children(func() {
				ui.Text("副本因子 *").Style(fieldLabelStyle)
				ui.TextInput(repl).Label("副本因子").Style(s.Width(s.Fill))
			})
		})
		errorBanner(func() string { return errSig.Get() })
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button("取消").Style(smallBtn).OnClick(func() { open.Set(false) })
			ui.PrimaryButton("创建").Style(smallBtn).OnClick(submit)
		})
	})
}

func confirmDeleteTopicDialog(st *state.AppState, topic *ui.Signal[string]) {
	ui.DialogFor(topic, func(name string, panel ui.Element) {
		panel.Label("删除 Topic")
		panel.Style(s.Width(440), s.Padding(18), s.Gap(12))
		c := ui.Current()
		ui.Text("删除 Topic").Style(s.FontSize(16), s.FontWeight(s.Bold))
		ui.Text(fmt.Sprintf("确定要删除 Topic “%s” 吗？该操作不可恢复，Topic 中的所有消息与消费进度都会被清除。", name)).
			Style(s.FontSize(13), s.TextColor(s.Palette.Danger))
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button("取消").Style(smallBtn).OnClick(func() { topic.Set("") })
			ui.Button("确认删除").Style(primaryDanger).OnClick(func() {
				st.DeleteTopic(c, name)
				topic.Set("")
			})
		})
	})
}

func confirmDeleteProfileDialog(st *state.AppState, profileID *ui.Signal[string]) {
	ui.DialogFor(profileID, func(id string, panel ui.Element) {
		panel.Label("删除连接")
		panel.Style(s.Width(440), s.Padding(18), s.Gap(12))
		c := ui.Current()
		name := id
		if p, ok := st.Profile(id); ok {
			name = p.Name
		}
		ui.Text("删除连接").Style(s.FontSize(16), s.FontWeight(s.Bold))
		ui.Text(fmt.Sprintf("确定删除连接 “%s” 吗？保存的配置与隔离存储的密码会一并移除，不影响 Kafka 集群本身。", name)).
			Style(s.FontSize(13))
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button("取消").Style(smallBtn).OnClick(func() { profileID.Set("") })
			ui.Button("确认删除").Style(primaryDanger).OnClick(func() {
				st.DeleteProfile(c, id)
				profileID.Set("")
			})
		})
	})
}

func importDialog(st *state.AppState, open *ui.Signal[bool]) {
	ui.Dialog(open, func(panel ui.Element) {
		panel.Label("导入连接配置")
		panel.Style(s.Width(620), s.Padding(18), s.Gap(10))
		c := ui.Current()
		text := ui.NewSignal("")
		errSig := ui.NewSignal("")

		doImport := func() {
			profiles, err := storage.Import([]byte(text.Peek()))
			if err != nil {
				errSig.Set(err.Error())
				return
			}
			existing := map[string]bool{}
			all := append([]kafka.ClusterProfile(nil), st.Profiles.Peek()...)
			for _, p := range all {
				existing[p.ID] = true
			}
			added := 0
			for _, p := range profiles {
				if existing[p.ID] {
					p.ID = kafka.NewID()
				}
				existing[p.ID] = true
				all = append(all, p)
				added++
			}
			st.Profiles.Set(all)
			st.SaveProfiles(c)
			open.Set(false)
			c.Toast(fmt.Sprintf("已导入 %d 个连接", added))
		}

		ui.Text("导入连接配置").Style(s.FontSize(16), s.FontWeight(s.Bold))
		ui.Text("粘贴导出的 JSON（连接数组或导出包），或从文件选择。导入不会覆盖已有连接，ID 冲突时会自动分配新 ID。").Style(hintStyle)
		ui.TextArea(text).Placeholder("粘贴 kafkaduo-connections.json 的内容…").Lines(6, 14).Label("连接配置 JSON").Style(s.Width(s.Fill))
		errorBanner(func() string { return errSig.Get() })
		ui.Row().Style(s.Align(s.Center), s.Gap(8)).Children(func() {
			ui.Button("从文件选择…").Style(smallBtn).OnClick(func() {
				go func() {
					paths, err := mygo.Dialog.Open(mygo.OpenDialogOptions{
						Title:   "选择连接配置 JSON",
						Filters: []mygo.FileFilter{{Name: "JSON", Extensions: []string{"json"}}},
					})
					if err != nil || len(paths) == 0 {
						return
					}
					data, rerr := os.ReadFile(paths[0])
					c.Post(func() {
						if rerr != nil {
							errSig.Set("读取文件失败：" + rerr.Error())
							return
						}
						text.Set(string(data))
						errSig.Set("")
					})
				}()
			})
			ui.Spacer()
			ui.Button("取消").Style(smallBtn).OnClick(func() { open.Set(false) })
			ui.PrimaryButton("导入").Style(smallBtn).OnClick(doImport)
		})
	})
}

func exportDialog(st *state.AppState, open *ui.Signal[bool]) {
	ui.Dialog(open, func(panel ui.Element) {
		panel.Label("导出连接配置")
		panel.Style(s.Width(520), s.Padding(18), s.Gap(10))
		c := ui.Current()
		redact := ui.NewSignal(true)
		notice := ui.NewSignal("")

		build := func() ([]byte, error) {
			return storage.Export(st.Profiles.Peek(), redact.Peek())
		}

		ui.Text("导出连接配置").Style(s.FontSize(16), s.FontWeight(s.Bold))
		ui.Text(func() string {
			return fmt.Sprintf("共 %d 个连接。导出内容包含发现方式、client.id、安全协议与扩展属性。", len(st.Profiles.Get()))
		}).Style(hintStyle)
		ui.Switch(redact, "导出时脱敏密码（推荐）")
		ui.Text("关闭脱敏后，导出的 JSON 会包含明文 SASL 密码，请谨慎保管文件。").Style(hintStyle)
		ui.Show(func() bool { return notice.Get() != "" }, func() {
			ui.Text(notice).Style(s.FontSize(12), s.TextColor(s.Palette.Success))
		})
		ui.Row().Style(s.Align(s.Center), s.Gap(8)).Children(func() {
			ui.Button("复制到剪贴板").Style(smallBtn).OnClick(func() {
				data, err := build()
				if err != nil {
					notice.Set("导出失败：" + err.Error())
					return
				}
				c.WriteClipboard(string(data))
				notice.Set("已复制到剪贴板")
			})
			ui.Button("保存到文件…").Style(smallBtn).OnClick(func() {
				data, err := build()
				if err != nil {
					notice.Set("导出失败：" + err.Error())
					return
				}
				go func() {
					path, derr := mygo.Dialog.Save(mygo.SaveDialogOptions{
						Title:       "导出连接配置",
						DefaultPath: "kafkaduo-connections.json",
					})
					if derr != nil || path == "" {
						return
					}
					werr := os.WriteFile(path, data, 0o600)
					c.Post(func() {
						if werr != nil {
							notice.Set("写入文件失败：" + werr.Error())
							return
						}
						notice.Set("已保存到 " + path)
						c.Toast("连接配置已导出")
					})
				}()
			})
			ui.Spacer()
			ui.Button("关闭").Style(smallBtn).OnClick(func() { open.Set(false) })
		})
	})
}
