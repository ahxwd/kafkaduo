// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"strings"
	"time"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

// ksqlProfile resolves a profile from the tracked Profiles signal so views
// react to ksqlDB configuration changes.
func ksqlProfile(st *state.AppState, id string) (kafka.ClusterProfile, bool) {
	for _, p := range st.Profiles.Get() {
		if p.ID == id {
			return p, true
		}
	}
	return kafka.ClusterProfile{}, false
}

func ksqlStatusLabel(status string) (string, string) {
	switch status {
	case state.KSQLStatusRunning:
		return tr("运行中"), "accent"
	case state.KSQLStatusSuccess:
		return tr("成功"), "success"
	case state.KSQLStatusError:
		return tr("失败"), "danger"
	case state.KSQLStatusStopped:
		return tr("已停止"), "warning"
	default:
		return status, ""
	}
}

func formatHistoryTime(raw string) string {
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return raw
	}
	return t.Local().Format("2006-01-02 15:04:05")
}

// KSQLDBView is the ksqlDB workspace tab: browse streams / tables / queries /
// topics, inspect their details, run ksqlDB SQL with live streaming results,
// and review query logs and history.
func KSQLDBView(st *state.AppState, tab state.WorkspaceTab) {
	krt := st.KSQLDBFor(tab.ProfileID)
	cfgOpen := ui.NewSignal(false)
	leftWidth := ui.NewSignal[float32](320)

	ui.Column().Style(fillCol).Children(func() {
		// Header.
		ui.Row().Style(topBar).Children(func() {
			ui.Text("ksqlDB").Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
			ui.Dynamic(func() {
				p, ok := ksqlProfile(st, tab.ProfileID)
				if !ok || !p.HasKSQLDB() {
					ui.Text(tr("未配置 ksqlDB 端点")).Style(hintStyle)
					return
				}
				ui.Text(p.KSQLDBURL).Style(hintStyle, s.SingleLine(true)).Tooltip(p.KSQLDBURL)
				if p.ReadOnly {
					readOnlyBadge()
				}
				if info := krt.Info.Get(); info != nil && info.Version != "" {
					ui.Text("v"+info.Version).Style(tiny, muted)
				}
				if info := krt.Info.Get(); info != nil && info.ServerStatus != "" {
					pill(info.ServerStatus, "accent")
				}
			})
			ui.Spacer()
			ui.Show(krt.Loading, func() {
				ui.Row().Style(s.Gap(6), s.Align(s.Center)).Children(func() {
					ui.Spinner().Style(s.Width(14), s.Height(14))
					ui.Text(tr("正在加载 ksqlDB 对象…")).Style(hintStyle)
				})
			})
			ui.Button(tr("刷新")).Style(smallBtn).Disabled(func() bool {
				p, ok := ksqlProfile(st, tab.ProfileID)
				return !ok || !p.HasKSQLDB() || krt.Loading.Get()
			}).OnClick(func() { st.RefreshKSQLDB(ui.Current(), tab.ProfileID) })
			ui.Button(tr("配置 ksqlDB")).Style(smallBtn).OnClick(func() { cfgOpen.Set(true) })
		})

		// Not configured yet.
		ui.Show(func() bool {
			p, ok := ksqlProfile(st, tab.ProfileID)
			return !ok || !p.HasKSQLDB()
		}, func() {
			ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center), s.Padding(24)).Children(func() {
				ui.Column().Style(s.Gap(space3), s.Align(s.Center), s.MaxWidth(560)).Children(func() {
					ui.Text(tr("尚未配置 ksqlDB 端点")).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
					ui.Text(tr("填写 ksqlDB REST 地址（如 http://localhost:8088）后，即可在此浏览 Streams / Tables / Queries / Topics、查看对象详情、执行 ksqlDB SQL 并查看实时查询结果与历史日志。")).Style(hintStyle, s.LineHeight(1.6))
					ui.Button(tr("配置 ksqlDB")).Style(smallBtn).OnClick(func() { cfgOpen.Set(true) })
				})
			})
		})

		// Configured: mode switch + panes.
		ui.Show(func() bool {
			p, ok := ksqlProfile(st, tab.ProfileID)
			return ok && p.HasKSQLDB()
		}, func() {
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(space2, space4), s.Wrap(true)).Children(func() {
				ui.Segmented(krt.Mode, tr("对象浏览"), tr("SQL 控制台"), tr("历史与日志")).Label(tr("ksqlDB 视图"))
				ui.Text(func() string {
					switch krt.Mode.Get() {
					case state.KSQLModeConsole:
						return tr("SELECT / WITH 语句走流式 /query 实时追加结果；SHOW、DESCRIBE、CREATE 等语句走 /ksql 返回表格或命令结果。")
					case state.KSQLModeHistory:
						return tr("记录每次执行的 SQL、状态、耗时、行数与日志；可一键载入到 SQL 控制台重新运行。")
					default:
						return tr("浏览 ksqlDB 的 Streams、Tables、Queries 与 Topics；选择左侧对象查看详情。")
					}
				}).Style(hintStyle)
			})
			ui.Box().Style(s.Padding(0, space4)).Children(func() {
				errorBanner(func() string { return krt.Err.Get() })
			})
			ui.Show(func() bool { return krt.Mode.Get() == state.KSQLModeObjects }, func() {
				ui.Box().Style(s.Grow(1), s.MinHeight(0), s.Padding(space2, space4, space3, space4)).Children(func() {
					ui.Split(leftWidth, func() {
						ksqlObjectsListPane(st, tab.ProfileID, krt)
					}, func() {
						ksqlDetailPane(st, tab.ProfileID, krt)
					}).Reset(320).Limits(ui.SplitLimits{FirstMin: 240, SecondMin: 420}).Style(s.Width(s.Fill), s.Height(s.Fill))
				})
			})
			ui.Show(func() bool { return krt.Mode.Get() == state.KSQLModeConsole }, func() {
				ksqlConsolePane(st, tab.ProfileID, krt)
			})
			ui.Show(func() bool { return krt.Mode.Get() == state.KSQLModeHistory }, func() {
				ksqlHistoryPane(st, krt)
			})
		})
	})

	ksqldbConfigDialog(st, cfgOpen, tab.ProfileID)
}

func ksqlObjectsListPane(st *state.AppState, profileID string, krt *state.KSQLDBRuntime) {
	ui.Column().Style(s.Width(s.Fill), s.Height(s.Fill), s.Gap(space2)).Children(func() {
		ui.Segmented(krt.Kind, "Streams", "Tables", "Queries", "Topics").Label(tr("ksqlDB 对象类型"))
		ui.Text(func() string {
			switch krt.Kind.Get() {
			case state.KSQLKindStreams:
				return fmt.Sprintf(tr("%d 个 Stream"), len(krt.Streams.Get()))
			case state.KSQLKindTables:
				return fmt.Sprintf(tr("%d 个 Table"), len(krt.Tables.Get()))
			case state.KSQLKindQueries:
				return fmt.Sprintf(tr("%d 个 Query"), len(krt.Queries.Get()))
			default:
				return fmt.Sprintf(tr("%d 个 Topic"), len(krt.Topics.Get()))
			}
		}).Style(hintStyle)
		ui.Box().Style(tableBox, s.Grow(1), s.MinHeight(0)).Children(func() {
			ui.ScrollView().Style(s.Gap(2), s.Padding(4)).Children(func() {
				ui.DynamicOn(krt.Kind.Get, func(kind int) {
					switch kind {
					case state.KSQLKindStreams:
						ksqlSourceList(st, profileID, krt, state.KSQLKindStreams)
					case state.KSQLKindTables:
						ksqlSourceList(st, profileID, krt, state.KSQLKindTables)
					case state.KSQLKindQueries:
						ksqlQueryList(st, profileID, krt)
					default:
						ksqlTopicList(st, profileID, krt)
					}
				})
			})
		})
	})
}

func ksqlSourceList(st *state.AppState, profileID string, krt *state.KSQLDBRuntime, kind int) {
	sig := krt.Streams
	empty := tr("还没有 Stream")
	if kind == state.KSQLKindTables {
		sig = krt.Tables
		empty = tr("还没有 Table")
	}
	ui.Show(func() bool { return len(sig.Get()) == 0 }, func() {
		ui.Box().Style(s.Padding(space3)).Children(func() {
			ui.Text(empty).Style(hintStyle)
		})
	})
	ui.For(sig, func(item kafka.KSQLDBSource) string { return item.Name }, func(item kafka.KSQLDBSource) {
		name := item.Name
		ui.Row().Style(clickRow, s.Padding(4, 8),
			s.When(func() bool { return krt.Selected.Get() == name }, rowSelected),
		).OnClick(func() {
			st.SelectKSQLObject(ui.Current(), profileID, kind, name)
		}).Children(func() {
			ui.Column().Style(s.Gap(1), s.Grow(1), s.MinWidth(0)).Children(func() {
				ui.Text(name).Style(small, s.FontWeight(s.Medium), s.SingleLine(true)).Tooltip(name)
				sub := item.Topic
				if item.KeyFormat != "" || item.ValueFormat != "" {
					if sub != "" {
						sub += " · "
					}
					sub += item.KeyFormat + "/" + item.ValueFormat
				}
				if item.IsWindowed {
					sub += tr(" · 窗口化")
				}
				ui.Text(sub).Style(tiny, muted, s.SingleLine(true))
			})
		})
	})
}

func ksqlQueryList(st *state.AppState, profileID string, krt *state.KSQLDBRuntime) {
	ui.Show(func() bool { return len(krt.Queries.Get()) == 0 }, func() {
		ui.Box().Style(s.Padding(space3)).Children(func() {
			ui.Text(tr("还没有 Query")).Style(hintStyle)
		})
	})
	ui.For(krt.Queries, func(q kafka.KSQLDBQuery) string { return q.ID }, func(q kafka.KSQLDBQuery) {
		id := q.ID
		ui.Column().Style(
			s.Gap(2), s.Padding(4, 8), s.Radius(radiusSm), s.Cursor(s.CursorPointer),
			s.Hover(s.Background(s.Palette.SurfaceHover)),
			s.When(func() bool { return krt.Selected.Get() == id }, rowSelected),
		).OnClick(func() {
			st.SelectKSQLObject(ui.Current(), profileID, state.KSQLKindQueries, id)
		}).Children(func() {
			ui.Row().Style(s.Align(s.Center), s.Gap(space1)).Children(func() {
				ui.Text(id).Style(small, s.FontWeight(s.Medium), s.SingleLine(true), s.Grow(1)).Tooltip(id)
				if q.State != "" {
					pill(q.State, "accent")
				}
			})
			ui.Text(q.QueryString).Style(tiny, muted, s.SingleLine(true)).Tooltip(q.QueryString)
		})
	})
}

func ksqlTopicList(st *state.AppState, profileID string, krt *state.KSQLDBRuntime) {
	ui.Show(func() bool { return len(krt.Topics.Get()) == 0 }, func() {
		ui.Box().Style(s.Padding(space3)).Children(func() {
			ui.Text(tr("还没有 Topic")).Style(hintStyle)
		})
	})
	ui.For(krt.Topics, func(t kafka.KSQLDBTopic) string { return t.Name }, func(t kafka.KSQLDBTopic) {
		name := t.Name
		ui.Row().Style(clickRow, s.Padding(4, 8),
			s.When(func() bool { return krt.Selected.Get() == name }, rowSelected),
		).OnClick(func() {
			st.SelectKSQLObject(ui.Current(), profileID, state.KSQLKindTopics, name)
		}).Children(func() {
			ui.Text(name).Style(s.Grow(1), small, s.FontWeight(s.Medium), s.SingleLine(true)).Tooltip(name)
			ui.Text(fmt.Sprintf(tr("%d 分区 / %d 副本"), t.Partitions, t.Replicas)).Style(tiny, muted, s.NoWrap(true))
		})
	})
}

func ksqlDetailPane(st *state.AppState, profileID string, krt *state.KSQLDBRuntime) {
	ui.ScrollView().Style(s.Grow(1), s.MinHeight(0), s.Padding(space3, space4)).Children(func() {
		ui.DynamicOn(krt.Kind.Get, func(kind int) {
			switch kind {
			case state.KSQLKindStreams, state.KSQLKindTables:
				ui.Dynamic(func() {
					if krt.DetailLoading.Get() {
						ui.Row().Style(s.Gap(space2), s.Align(s.Center)).Children(func() {
							ui.Spinner().Style(s.Width(14), s.Height(14))
							ui.Text(tr("正在加载详情…")).Style(hintStyle)
						})
						return
					}
					if msg := krt.DetailErr.Get(); msg != "" {
						ui.Box().Style(s.Width(s.Fill), s.Padding(space2, space3), s.Radius(radiusMd),
							s.Background(s.Palette.Danger.Alpha(0.10)), s.BorderWidth(1), s.BorderColor(s.Palette.Danger.Alpha(0.35))).Children(func() {
							ui.Text(msg).Style(s.FontSize(fs(12)), s.TextColor(s.Palette.Danger))
						})
						return
					}
					d := krt.Detail.Get()
					if d == nil {
						ui.Text(tr("选择左侧的 Stream / Table 查看详情（DESCRIBE）。")).Style(hintStyle)
						return
					}
					ksqlSourceDetail(d)
				})
			case state.KSQLKindQueries:
				ui.Dynamic(func() {
					q := krt.DetailQuery.Get()
					if q == nil {
						ui.Text(tr("选择左侧的 Query 查看详情。")).Style(hintStyle)
						return
					}
					ksqlQueryDetail(q)
				})
			default:
				ui.Dynamic(func() {
					t := krt.DetailTopic.Get()
					if t == nil {
						ui.Text(tr("选择左侧的 Topic 查看详情。")).Style(hintStyle)
						return
					}
					ksqlTopicDetail(st, profileID, t)
				})
			}
		})
	})
}

func ksqlSourceDetail(d *kafka.KSQLDBSourceDetail) {
	ui.Column().Style(s.Gap(space3)).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(d.Name).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
			if d.Kind != "" {
				pill(d.Kind, "accent")
			}
			if d.Extended {
				pill("extended", "")
			}
		})
		ui.Column().Style(cardCol).Children(func() {
			kvRow("Topic", d.Topic)
			kvRow(tr("Key 格式"), d.KeyFormat)
			kvRow(tr("Value 格式"), d.ValueFormat)
			if d.Timestamp != "" {
				kvRow("Timestamp", d.Timestamp)
			}
			if d.Statistics != "" {
				kvRow(tr("统计"), d.Statistics)
			}
		})
		ui.Text(fmt.Sprintf(tr("字段（%d）"), len(d.Fields))).Style(s.FontSize(fs(13)), s.FontWeight(s.Bold))
		if len(d.Fields) == 0 {
			ui.Text(tr("该对象没有字段信息。")).Style(hintStyle)
		} else {
			ui.Box().Style(tableBox, s.Width(s.Fill)).Children(func() {
				ui.Column().Style(s.Gap(2), s.Padding(6)).Children(func() {
					ui.Row().Style(s.Gap(space2), s.Padding(2, 4)).Children(func() {
						ui.Text(tr("字段")).Style(fieldLabelStyle, s.Width(180), s.NoShrink(true))
						ui.Text(tr("类型")).Style(fieldLabelStyle, s.Width(140), s.NoShrink(true))
						ui.Text("Schema").Style(fieldLabelStyle, s.Grow(1))
					})
					for _, f := range d.Fields {
						ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Padding(2, 4)).Children(func() {
							ui.Text(f.Name).Style(s.FontSize(fs(12)), s.FontWeight(s.Medium), s.Width(180), s.NoShrink(true), s.SingleLine(true)).Tooltip(f.Name)
							ui.Text(f.Type).Style(small, s.Width(140), s.NoShrink(true), s.SingleLine(true)).Tooltip(f.Type)
							if f.Schema != "" {
								ui.Text(f.Schema).Style(tiny, muted, s.Grow(1), s.SingleLine(true)).Tooltip(f.Schema)
							} else {
								ui.Text("-").Style(tiny, muted, s.Grow(1))
							}
						})
					}
				})
			})
		}
		if len(d.ReadQueries) > 0 {
			ui.Text(fmt.Sprintf(tr("读取查询（%d）"), len(d.ReadQueries))).Style(s.FontSize(fs(13)), s.FontWeight(s.Bold))
			ui.Column().Style(s.Gap(4)).Children(func() {
				for _, q := range d.ReadQueries {
					ui.Text(q).Style(monoStyle, s.Width(s.Fill), s.BreakAll(true))
				}
			})
		}
		if len(d.WriteQueries) > 0 {
			ui.Text(fmt.Sprintf(tr("写入查询（%d）"), len(d.WriteQueries))).Style(s.FontSize(fs(13)), s.FontWeight(s.Bold))
			ui.Column().Style(s.Gap(4)).Children(func() {
				for _, q := range d.WriteQueries {
					ui.Text(q).Style(monoStyle, s.Width(s.Fill), s.BreakAll(true))
				}
			})
		}
	})
}

func ksqlQueryDetail(q *kafka.KSQLDBQuery) {
	ui.Column().Style(s.Gap(space3)).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text("Query "+q.ID).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
			if q.State != "" {
				pill(q.State, "accent")
			}
			if q.QueryType != "" {
				pill(q.QueryType, "")
			}
		})
		ui.Column().Style(cardCol).Children(func() {
			kvRow("Query ID", q.ID)
			kvRow(tr("状态"), q.State)
			kvRow(tr("类型"), q.QueryType)
			kvRow("Sinks", strings.Join(q.Sinks, ", "))
			if q.Stats != "" {
				kvRow(tr("统计"), q.Stats)
			}
		})
		if q.Schema != "" {
			ui.Text("Schema").Style(s.FontSize(fs(13)), s.FontWeight(s.Bold))
			ui.Box().Style(insetBox).Children(func() {
				ui.Text(q.Schema).Style(monoStyle, s.Width(s.Fill), s.BreakAll(true))
			})
		}
		ui.Text("SQL").Style(s.FontSize(fs(13)), s.FontWeight(s.Bold))
		ui.Box().Style(insetBox).Children(func() {
			ui.Text(q.QueryString).Style(monoStyle, s.Width(s.Fill), s.BreakAll(true))
		})
	})
}

func ksqlTopicDetail(st *state.AppState, profileID string, t *kafka.KSQLDBTopic) {
	ui.Column().Style(s.Gap(space3)).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(t.Name).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
			ui.Spacer()
			ui.Button(tr("打开 Topic 标签页")).Style(smallBtn).OnClick(func() {
				st.ActivateProfile(ui.Current(), profileID)
				st.OpenTopicTab(ui.Current(), t.Name)
			})
		})
		ui.Column().Style(cardCol).Children(func() {
			kvRow("Topic", t.Name)
			kvRow(tr("分区数"), fmt.Sprintf("%d", t.Partitions))
			kvRow(tr("副本数"), fmt.Sprintf("%d", t.Replicas))
			if t.Description != "" {
				kvRow(tr("描述"), t.Description)
			}
		})
	})
}

func ksqlConsolePane(st *state.AppState, profileID string, krt *state.KSQLDBRuntime) {
	p, _ := st.Profile(profileID)
	readOnly := p.ReadOnly
	ui.Column().Style(s.Grow(1), s.MinHeight(0), s.Padding(space2, space4, space3, space4), s.Gap(space2)).Children(func() {
		ui.TextArea(krt.SQL).Placeholder("SELECT * FROM ORDERS EMIT CHANGES;").Lines(4, 8).Label("ksqlDB SQL").Style(s.Width(s.Fill), s.NoWrap(true))
		ui.Show(func() bool { return readOnly }, func() {
			ui.Text(tr("只读模式已开启：仅允许 SELECT / SHOW / DESCRIBE / EXPLAIN 等只读查询，写命令已禁用")).Style(hintStyle)
		})
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.PrimaryButton(tr("运行")).Style(smallBtn).Disabled(func() bool {
				return krt.Running.Get() || (readOnly && kafka.KSQLIsWrite(krt.SQL.Get()))
			}).OnClick(func() {
				st.RunKSQL(ui.Current(), profileID, krt.SQL.Peek())
			})
			ui.Button(tr("停止")).Style(smallBtn).Disabled(func() bool { return !krt.Running.Get() }).OnClick(func() {
				st.StopKSQL(profileID)
			})
			ui.Show(krt.Running, func() {
				ui.Spinner().Style(s.Width(14), s.Height(14))
			})
			ui.Text(func() string { return krt.ResultStatus.Get() }).Style(hintStyle)
			ui.Spacer()
			ui.Text(func() string {
				if q := krt.QueryID.Get(); q != "" {
					return "queryId: " + q
				}
				return ""
			}).Style(tiny, muted)
		})
		errorBanner(func() string { return krt.ResultErr.Get() })

		// Results table.
		ui.Box().Style(tableBox, s.Grow(1), s.MinHeight(140)).Children(func() {
			ui.DynamicOn(func() string { return strings.Join(krt.Columns.Get(), "\x1f") }, func(key string) {
				if key == "" {
					ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center), s.Padding(space4)).Children(func() {
						ui.Text(func() string {
							if krt.Running.Get() {
								return tr("正在等待查询结果…")
							}
							return tr("运行 SQL 后在这里查看结果；SELECT 流式查询会实时追加行。")
						}).Style(hintStyle)
					})
					return
				}
				names := strings.Split(key, "\x1f")
				cols := make([]ui.TableColumn, len(names))
				for i, n := range names {
					cols[i] = ui.TableColumn{Title: n, Width: 160}
				}
				tbl := ui.Table(krt.Rows, func(r state.KSQLRow) int { return r.ID }, cols, func(r state.KSQLRow, col int) {
					if col < len(r.Values) {
						v := r.Values[col]
						ui.Text(v).Style(small, s.SingleLine(true)).Tooltip(v)
					}
				}).RowHeight(28).Label(tr("ksqlDB 查询结果")).Style(s.Grow(1), s.MinHeight(0))
				tbl.Rows.Selectable()
			})
		})

		// Query log panel.
		ui.Column().Style(
			s.Width(s.Fill), s.Height(112), s.Gap(2), s.Padding(space1, space2),
			s.Radius(radiusMd), s.Background(s.Palette.Background),
			s.BorderWidth(1), s.BorderColor(s.Palette.Border), s.Overflow(s.Clip),
		).Children(func() {
			ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
				ui.Text(tr("查询日志")).Style(sectionTitle)
				ui.Spacer()
				ui.Text(func() string { return fmt.Sprintf(tr("%d 行"), len(krt.Logs.Get())) }).Style(tiny, muted)
			})
			ui.ScrollView().Style(s.Grow(1)).Children(func() {
				ui.Show(func() bool { return len(krt.Logs.Get()) == 0 }, func() {
					ui.Text(tr("暂无日志。运行查询后这里会显示流式开始 / 结束、行数统计与错误信息。")).Style(hintStyle)
				})
				ui.Text(func() string { return strings.Join(krt.Logs.Get(), "\n") }).
					Style(s.FontSize(fs(11)), s.LineHeight(1.5), s.Width(s.Fill), s.BreakAll(true)).Selectable()
			})
		})
	})
}

func ksqlHistoryPane(st *state.AppState, krt *state.KSQLDBRuntime) {
	ui.Column().Style(s.Grow(1), s.MinHeight(0), s.Padding(space2, space4, space3, space4), s.Gap(space2)).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
			ui.Text(func() string { return fmt.Sprintf(tr("最近 %d 条查询记录"), len(st.KSQLHistory.Get())) }).Style(hintStyle)
			ui.Spacer()
			ui.Button(tr("清空历史")).Style(smallBtn).Disabled(func() bool { return len(st.KSQLHistory.Get()) == 0 }).OnClick(func() {
				st.ClearKSQLHistory(ui.Current())
			})
		})
		ui.Show(func() bool { return len(st.KSQLHistory.Get()) == 0 }, func() {
			ui.Text(tr("暂无查询历史。在“SQL 控制台”运行语句后会自动记录 SQL、耗时、状态、行数与日志。")).Style(hintStyle)
		})
		ui.ScrollView().Style(s.Grow(1), s.Gap(space2)).Children(func() {
			ui.For(st.KSQLHistory, func(e storage.KSQLHistoryEntry) string { return e.ID }, func(e storage.KSQLHistoryEntry) {
				entry := e
				ui.Column().Style(cardCol, s.Gap(space1)).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						label, tone := ksqlStatusLabel(entry.Status)
						pill(label, tone)
						ui.Text(formatHistoryTime(entry.StartedAt)).Style(tiny, muted)
						if entry.ProfileName != "" {
							ui.Text(entry.ProfileName).Style(tiny, muted)
						}
						ui.Text(fmt.Sprintf(tr("%d ms · %d 行"), entry.DurationMs, entry.Rows)).Style(tiny, muted)
						ui.Spacer()
						ui.Button(tr("载入到控制台")).Style(smallBtn).OnClick(func() {
							krt.SQL.Set(entry.SQL)
							krt.Mode.Set(state.KSQLModeConsole)
						})
					})
					ui.Text(entry.SQL).Style(monoStyle, s.Width(s.Fill), s.BreakAll(true))
					if entry.Error != "" {
						ui.Text(tr("错误：")+entry.Error).Style(s.FontSize(fs(12)), s.TextColor(s.Palette.Danger), s.BreakAll(true))
					}
					if len(entry.Logs) > 0 {
						logs := entry.Logs
						if len(logs) > 5 {
							logs = logs[len(logs)-5:]
						}
						ui.Box().Style(insetBox).Children(func() {
							ui.Text(strings.Join(logs, "\n")).Style(s.FontSize(fs(11)), muted, s.LineHeight(1.5), s.Width(s.Fill), s.BreakAll(true))
						})
					}
				})
			})
		})
	})
}

// ksqldbConfigDialog edits the ksqlDB endpoint of one profile.
func ksqldbConfigDialog(st *state.AppState, open *ui.Signal[bool], profileID string) {
	appDialog(open, st, func(panel ui.Element) {
		panel.Label(tr("配置 ksqlDB"))
		panel.Style(s.Width(560), s.Padding(18), s.Gap(10))
		c := ui.Current()
		p, _ := st.Profile(profileID)
		urlSig := ui.NewSignal(p.KSQLDBURL)
		userSig := ui.NewSignal(p.KSQLDBUsername)
		passSig := ui.NewSignal(p.KSQLDBPassword)
		skipSig := ui.NewSignal(p.KSQLDBInsecureSkipVerify)
		errSig := ui.NewSignal("")

		save := func() {
			cfg := kafka.KSQLDBConfig{
				URL:                strings.TrimSpace(urlSig.Peek()),
				Username:           strings.TrimSpace(userSig.Peek()),
				Password:           passSig.Peek(),
				InsecureSkipVerify: skipSig.Peek(),
			}
			if cfg.URL != "" {
				if err := kafka.ValidateKSQLDBURL(cfg.URL); err != nil {
					errSig.Set(err.Error())
					return
				}
			}
			if !st.SetProfileKSQLDB(c, profileID, cfg) {
				errSig.Set(tr("保存 ksqlDB 配置失败"))
				return
			}
			errSig.Set("")
			open.Set(false)
			c.Toast(tr("ksqlDB 配置已保存"))
		}

		ui.Text(tr("配置 ksqlDB")).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
		ui.Text(tr("ksqlDB 使用独立 REST 端点（默认端口 8088）。留空 URL 可关闭该连接的 ksqlDB 集成。")).Style(hintStyle, s.LineHeight(1.5))
		field("ksqlDB URL", tr("例如 http://localhost:8088 或 https://ksqldb.example.com:8088"), func() {
			ui.TextInput(urlSig).Placeholder("http://localhost:8088").Label("ksqlDB URL").Style(s.Width(s.Fill))
		})
		ui.Row().Style(s.Gap(12), s.Align(s.Start), s.Wrap(true)).Children(func() {
			ui.Column().Style(s.Grow(1), s.MinWidth(160), s.Gap(space1)).Children(func() {
				ui.Text(tr("用户名（可选）")).Style(fieldLabelStyle)
				ui.TextInput(userSig).Label(tr("ksqlDB 用户名"))
			})
			ui.Column().Style(s.Grow(1), s.MinWidth(160), s.Gap(space1)).Children(func() {
				ui.Text(tr("密码（可选）")).Style(fieldLabelStyle)
				ui.TextInput(passSig).Password(true).Label(tr("ksqlDB 密码"))
			})
		})
		ui.Switch(skipSig, tr("跳过 TLS 证书校验（仅用于自签名 / 测试环境）"))
		ui.Text(tr("密码保存在 0600 权限的 credentials.json，不写入 connections.json。")).Style(hintStyle)
		errorBanner(func() string { return errSig.Get() })
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button(tr("取消")).Style(smallBtn).OnClick(func() { open.Set(false) })
			ui.PrimaryButton(tr("保存")).Style(smallBtn).OnClick(save)
		})
	})
}
