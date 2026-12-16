package uiapp

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

var resetModes = []string{
	string(kafka.ResetEarliest), string(kafka.ResetLatest),
	string(kafka.ResetOffset), string(kafka.ResetTimestamp),
}

func resetModeLabel(v string) string {
	switch kafka.ResetMode(v) {
	case kafka.ResetLatest:
		return "Latest（最新位点）"
	case kafka.ResetOffset:
		return "指定 Offset"
	case kafka.ResetTimestamp:
		return "指定 Timestamp"
	default:
		return "Earliest（最早位点）"
	}
}

// resetConfirm carries the request plus the concrete partitions that will be
// touched, so the confirmation dialog can show them explicitly.
type resetConfirm struct {
	Req   kafka.ResetRequest
	Parts []int32
}

func stateFilterLabel(v string) string {
	if v == "" {
		return "全部状态"
	}
	return v
}

// affectedPartitions resolves the concrete partitions of a reset request from
// the loaded group detail. Explicitly listed partitions are always included.
func affectedPartitions(detail *kafka.GroupDetail, req *kafka.ResetRequest) []int32 {
	requested := map[int32]bool{}
	for _, p := range req.Partitions {
		requested[p] = true
	}
	seen := map[int32]bool{}
	if detail != nil {
		for _, pl := range detail.Partitions {
			if pl.Topic != req.Topic {
				continue
			}
			if len(requested) > 0 && !requested[pl.Partition] {
				continue
			}
			seen[pl.Partition] = true
		}
	}
	for p := range requested {
		seen[p] = true
	}
	out := make([]int32, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

func partitionLagOf(detail *kafka.GroupDetail, topic string, partition int32) (kafka.GroupPartitionLag, bool) {
	if detail == nil {
		return kafka.GroupPartitionLag{}, false
	}
	for _, pl := range detail.Partitions {
		if pl.Topic == topic && pl.Partition == partition {
			return pl, true
		}
	}
	return kafka.GroupPartitionLag{}, false
}

func resetTargetText(req *kafka.ResetRequest, pl kafka.GroupPartitionLag) string {
	switch req.Mode {
	case kafka.ResetEarliest:
		return fmt.Sprintf("Earliest（最早位点 %d）", pl.LogStart)
	case kafka.ResetLatest:
		return fmt.Sprintf("Latest（最新位点 %d）", pl.LogEnd)
	case kafka.ResetOffset:
		return fmt.Sprintf("指定 Offset %d", req.Offset)
	case kafka.ResetTimestamp:
		return fmt.Sprintf("Timestamp %d（%s）", req.TimestampMs, formatTime(req.TimestampMs))
	default:
		return string(req.Mode)
	}
}

func parsePartitionsField(raw string) ([]int32, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, nil
	}
	s = strings.NewReplacer("，", ",", " ", ",", ";", ",", "、", ",").Replace(s)
	var out []int32
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := strconv.Atoi(part)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("分区列表无效：%q 不是非负整数", part)
		}
		out = append(out, int32(n))
	}
	return out, nil
}

func buildResetRequest(group string, gd *state.GroupsData) (*kafka.ResetRequest, error) {
	topic := strings.TrimSpace(gd.ResetTopic.Peek())
	if topic == "" {
		return nil, errors.New("请选择要重置的 Topic")
	}
	parts, err := parsePartitionsField(gd.ResetPartitions.Peek())
	if err != nil {
		return nil, err
	}
	req := &kafka.ResetRequest{Group: group, Topic: topic, Partitions: parts}
	switch kafka.ResetMode(gd.ResetMode.Peek()) {
	case kafka.ResetLatest:
		req.Mode = kafka.ResetLatest
	case kafka.ResetOffset:
		req.Mode = kafka.ResetOffset
		raw := strings.TrimSpace(gd.ResetOffset.Peek())
		n, perr := strconv.ParseInt(raw, 10, 64)
		if perr != nil || n < 0 {
			return nil, errors.New("指定 Offset 需要填写非负整数")
		}
		req.Offset = n
	case kafka.ResetTimestamp:
		req.Mode = kafka.ResetTimestamp
		ts, terr := state.ParseTimestampField(gd.ResetTimestamp.Peek())
		if terr != nil {
			return nil, terr
		}
		req.TimestampMs = ts
	default:
		req.Mode = kafka.ResetEarliest
	}
	return req, nil
}

// GroupsView renders the consumer-groups tab: group list, members, partition
// lag and the guarded offset reset panel.
func GroupsView(st *state.AppState) {
	gd := st.Groups()
	c := ui.Current()
	confirmReset := ui.NewSignal[*resetConfirm](nil)
	resetErr := ui.NewSignal("")
	leftWidth := ui.NewSignal[float32](380)

	// Load the detail whenever the selection changes; switching groups clears
	// the previous reset report.
	ui.Watch(gd.SelectedGroup.Get, func(group, prev string) {
		if prev != "" && prev != group {
			gd.ResetResult.Set(nil)
		}
		if group != "" {
			st.LoadGroupDetail(c, group)
		}
	})

	stateOptions := ui.NewMemoFunc(func() []string {
		out := []string{""}
		seen := map[string]bool{"": true}
		for _, g := range gd.Groups.Get() {
			if g.State == "" || seen[g.State] {
				continue
			}
			seen[g.State] = true
			out = append(out, g.State)
		}
		for _, common := range []string{"Stable", "Empty", "Dead", "PreparingRebalance", "CompletingRebalance", "Assigning"} {
			if !seen[common] {
				seen[common] = true
				out = append(out, common)
			}
		}
		return out
	}, nil)

	filtered := ui.NewMemoFunc(func() []kafka.GroupSummary {
		all := gd.Groups.Get()
		q := strings.ToLower(strings.TrimSpace(gd.Filter.Get()))
		state := gd.StateFilter.Get()
		out := make([]kafka.GroupSummary, 0, len(all))
		for _, g := range all {
			if q != "" && !strings.Contains(strings.ToLower(g.Group), q) {
				continue
			}
			if state != "" && !strings.EqualFold(g.State, state) {
				continue
			}
			out = append(out, g)
		}
		return out
	}, nil)

	ui.Column().Style(fillCol).Children(func() {
		// Header.
		ui.Row().Style(topBar).Children(func() {
			ui.Text("消费组").Style(s.FontSize(16), s.FontWeight(s.Bold))
			ui.Text(func() string {
				groups := gd.Groups.Get()
				var lag int64
				for _, g := range groups {
					if g.TotalLag > 0 {
						lag += g.TotalLag
					}
				}
				return fmt.Sprintf("%d 个消费组 · 总积压 %s", len(groups), formatCount(lag))
			}).Style(hintStyle)
			ui.Spacer()
			ui.Show(gd.Loading, func() {
				ui.Spinner().Style(s.Width(16), s.Height(16))
			})
			ui.Button("刷新列表").Style(smallBtn).Disabled(gd.Loading).OnClick(func() { st.LoadGroups(ui.Current()) })
		})

		ui.Box().Style(s.Padding(8, 14, 0, 14)).Children(func() {
			errorBanner(func() string { return gd.Err.Get() })
		})

		ui.Box().Style(s.Grow(1), s.MinHeight(0), s.Padding(8, 14, 12, 14)).Children(func() {
			ui.Split(leftWidth, func() {
				groupsListPane(gd, filtered, stateOptions)
			}, func() {
				groupDetailPane(st, gd, confirmReset, resetErr)
			}).Reset(380).Limits(ui.SplitLimits{FirstMin: 260, SecondMin: 420}).Style(s.Width(s.Fill), s.Height(s.Fill))
		})
	})

	// Confirm reset dialog with explicit affected partitions and mode.
	ui.DialogFor(confirmReset, func(cf *resetConfirm, panel ui.Element) {
		panel.Label("确认重置 Offset")
		panel.Style(s.Width(560), s.Padding(18), s.Gap(12))
		c := ui.Current()
		req := &cf.Req
		detail := gd.Detail.Peek() // snapshot when the confirmation opens
		ui.Text("确认重置消费组 Offset").Style(s.FontSize(16), s.FontWeight(s.Bold))
		ui.Column().Style(s.Gap(4), s.Padding(10), s.Radius(6), s.Background(s.Palette.Danger.Alpha(0.1))).Children(func() {
			ui.Text("此操作会直接修改消费组的已提交位点，属于高风险运维操作：").Style(s.FontSize(13), s.TextColor(s.Palette.Danger))
			ui.Text("• 请先停止该消费组的所有消费者，否则可能被重新提交的位点覆盖，或触发重平衡失败。").Style(small)
			ui.Text("• 重置后消费者将按新位点继续消费，可能造成消息重复消费或漏消费。").Style(small)
		})
		kvRow("消费组", req.Group)
		kvRow("Topic", req.Topic)
		kvRow("重置模式", resetModeLabel(string(req.Mode)))
		kvRow("影响分区", fmt.Sprintf("%d 个：%s", len(cf.Parts), joinInts(cf.Parts)))

		ui.Text("受影响分区与目标位点").Style(s.FontWeight(s.Bold))
		ui.Box().Style(s.Width(s.Fill), s.MaxHeight(220), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
			s.Radius(6), s.Overflow(s.Clip)).Children(func() {
			ui.ScrollView().Style(s.Gap(2), s.Padding(4)).Children(func() {
				for _, part := range cf.Parts {
					pl, _ := partitionLagOf(detail, req.Topic, part)
					current := "未提交"
					if pl.Current >= 0 {
						current = fmt.Sprintf("%d", pl.Current)
					}
					ui.Row().Style(s.Align(s.Center), s.Gap(8), s.Padding(4, 6)).Children(func() {
						ui.Text(fmt.Sprintf("分区 %d", part)).Style(s.Width(80), s.NoShrink(true), small, s.FontWeight(s.Medium))
						ui.Text("Current " + current).Style(s.Width(120), small)
						ui.Text(fmt.Sprintf("Log End %d", pl.LogEnd)).Style(s.Width(110), small)
						ui.Text(fmt.Sprintf("Lag %d", pl.Lag)).Style(s.Width(80), small)
						ui.Text(resetTargetText(req, pl)).Style(s.Grow(1), small)
					})
				}
			})
		})
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button("取消").Style(smallBtn).OnClick(func() { confirmReset.Set(nil) })
			ui.Button("确认重置").Style(primaryDanger).OnClick(func() {
				toReset := *req
				confirmReset.Set(nil)
				st.ResetGroupOffsets(c, toReset)
			})
		})
	})
}

func groupsListPane(gd *state.GroupsData, filtered *ui.Memo[[]kafka.GroupSummary], stateOptions *ui.Memo[[]string]) {
	ui.Column().Style(s.Width(s.Fill), s.Height(s.Fill), s.Gap(8)).Children(func() {
		ui.TextInput(gd.Filter).Placeholder("过滤消费组 ID…").Label("过滤消费组").Style(s.Width(s.Fill), s.FontSize(12))
		ui.Row().Style(s.Align(s.Center), s.Gap(6)).Children(func() {
			ui.Text("状态").Style(fieldLabelStyle)
			ui.SelectNamed(gd.StateFilter, stateOptions, stateFilterLabel).Label("状态过滤").Style(s.Width(180))
			ui.Text("按 Group ID 或 State 组合过滤。").Style(hintStyle)
		})
		ui.Box().Style(s.Grow(1), s.MinHeight(0), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
			s.Radius(6), s.Background(s.Palette.Surface), s.Overflow(s.Clip)).Children(func() {
			ui.Show(func() bool { return len(gd.Groups.Get()) == 0 && gd.Loaded.Get() && !gd.Loading.Get() }, func() {
				ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center), s.Padding(16)).Children(func() {
					ui.Text("该集群没有消费组（或当前账号无权限查看）").Style(hintStyle)
				})
			})
			ui.Show(func() bool { return len(gd.Groups.Get()) > 0 && len(filtered.Get()) == 0 }, func() {
				ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
					ui.Text("没有匹配的消费组（检查 Group ID 或状态过滤）").Style(hintStyle)
				})
			})
			ui.Show(func() bool { return len(gd.Groups.Get()) > 0 && len(filtered.Get()) > 0 }, func() {
				cols := []ui.TableColumn{
					{Title: "消费组", Width: 0},
					{Title: "状态", Width: 66},
					{Title: "成员", Width: 48, Align: s.End},
					{Title: "Lag", Width: 68, Align: s.End},
				}
				ui.Table(filtered, func(g kafka.GroupSummary) string { return g.Group }, cols, func(g kafka.GroupSummary, col int) {
					switch col {
					case 0:
						ui.Text(g.Group).Style(small, s.SingleLine(true))
					case 1:
						if g.Error != "" {
							ui.Text("异常").Style(small, s.TextColor(s.Palette.Danger))
						} else {
							ui.Text(g.State).Style(small, muted)
						}
					case 2:
						ui.Textf("%d", g.Members).Style(small)
					case 3:
						ui.Text(formatCount(g.TotalLag)).Style(small)
					}
				}).Select(gd.SelectedGroup).RowHeight(30).Label("消费组列表").Style(s.Grow(1), s.MinHeight(0))
			})
		})
	})
}

func groupDetailPane(st *state.AppState, gd *state.GroupsData, confirmReset *ui.Signal[*resetConfirm], resetErr *ui.Signal[string]) {
	ui.DynamicOn(gd.SelectedGroup.Get, func(group string) {
		if group == "" {
			ui.Box().Style(s.Width(s.Fill), s.Height(s.Fill), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
				ui.Text("在左侧选择一个消费组查看成员、分区 Lag 与 Offset 重置").Style(hintStyle)
			})
			return
		}
		ui.ScrollView().Style(s.Width(s.Fill), s.Height(s.Fill), s.Gap(10), s.Padding(0, 2, 12, 2)).Children(func() {
			ui.Dynamic(func() {
				loading := gd.DetailLoading.Get()
				errText := gd.DetailErr.Get()
				detail := gd.Detail.Get()
				if loading && detail == nil {
					ui.Row().Style(s.Gap(8), s.Align(s.Center), s.Padding(12)).Children(func() {
						ui.Spinner().Style(s.Width(16), s.Height(16))
						ui.Text("正在加载消费组详情…").Style(hintStyle)
					})
				}
				if errText != "" {
					ui.Box().Style(s.Width(s.Fill), s.Padding(8, 10), s.Radius(6),
						s.Background(s.Palette.Danger.Alpha(0.12)), s.BorderWidth(1), s.BorderColor(s.Palette.Danger.Alpha(0.4))).Children(func() {
						ui.Text(errText).Style(s.FontSize(12), s.TextColor(s.Palette.Danger))
					})
				}
				if detail == nil {
					return
				}
				detailHeader(detail)
				detailMembers(detail)
				detailLagTable(detail)
				detailResetPanel(gd, group, confirmReset, resetErr)
				ui.Show(func() bool { return len(gd.ResetResult.Get()) > 0 }, func() {
					detailResetResults(gd)
				})
			})
		})
	})
}

func detailHeader(d *kafka.GroupDetail) {
	ui.Column().Style(cardCol).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(8), s.Wrap(true)).Children(func() {
			ui.Text(d.Group).Style(s.FontSize(16), s.FontWeight(s.Bold), s.SingleLine(true))
			pill("State: "+d.State, stateTone(d.State))
			if d.ProtocolType != "" {
				pill(d.ProtocolType+" / "+d.Protocol, "")
			}
			ui.Spacer()
			ui.Text(fmt.Sprintf("Coordinator: #%d %s", d.CoordinatorID, d.CoordinatorHost)).Style(hintStyle)
		})
		ui.Row().Style(s.Gap(16), s.Wrap(true)).Children(func() {
			statBlock("成员", fmt.Sprintf("%d", len(d.Members)))
			statBlock("分区", fmt.Sprintf("%d", len(d.Partitions)))
			statBlock("总积压 Lag", formatCount(d.TotalLag))
			statBlock("已提交 Offset 合计", formatCount(d.TotalCurrent))
			statBlock("Log End 合计", formatCount(d.TotalEnd))
		})
	})
}

func statBlock(label, value string) {
	ui.Column().Style(s.Gap(1)).Children(func() {
		ui.Text(label).Style(hintStyle)
		ui.Text(value).Style(s.FontSize(16), s.FontWeight(s.Bold))
	})
}

func stateTone(state string) string {
	switch strings.ToLower(state) {
	case "stable":
		return "success"
	case "empty":
		return ""
	case "dead":
		return "danger"
	default:
		return "warning"
	}
}

func assignmentsText(m kafka.GroupMember) string {
	if len(m.Assignments) == 0 {
		return "（未分配）"
	}
	parts := make([]string, 0, len(m.Assignments))
	for _, a := range m.Assignments {
		parts = append(parts, fmt.Sprintf("%s[%s]", a.Topic, joinInts(a.Partitions)))
	}
	return strings.Join(parts, "  ")
}

func detailMembers(d *kafka.GroupDetail) {
	ui.Column().Style(cardCol).Children(func() {
		ui.Text(fmt.Sprintf("成员（%d）", len(d.Members))).Style(s.FontWeight(s.Bold))
		if len(d.Members) == 0 {
			ui.Text("当前没有活跃成员（消费组可能处于 Empty 状态）。").Style(hintStyle)
			return
		}
		ui.Box().Style(s.Width(s.Fill), s.Height(140), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
			s.Radius(6), s.Overflow(s.Clip)).Children(func() {
			cols := []ui.TableColumn{
				{Title: "Client ID", Width: 190},
				{Title: "Host", Width: 150},
				{Title: "分配分区", Width: 0},
			}
			ui.Table(d.Members, func(m kafka.GroupMember) string { return m.MemberID }, cols, func(m kafka.GroupMember, col int) {
				switch col {
				case 0:
					ui.Text(m.ClientID).Style(small, s.SingleLine(true))
				case 1:
					ui.Text(m.ClientHost).Style(small, s.NoWrap(true))
				case 2:
					ui.Text(assignmentsText(m)).Style(small, s.SingleLine(true))
				}
			}).RowHeight(28).Label("消费组成员").Style(s.Grow(1), s.MinHeight(0))
		})
	})
}

func detailLagTable(d *kafka.GroupDetail) {
	ui.Column().Style(cardCol).Children(func() {
		ui.Text(fmt.Sprintf("分区积压（%d）", len(d.Partitions))).Style(s.FontWeight(s.Bold))
		if len(d.Partitions) == 0 {
			ui.Text("该消费组没有已提交的位点记录。").Style(hintStyle)
			return
		}
		ui.Box().Style(s.Width(s.Fill), s.Height(210), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
			s.Radius(6), s.Overflow(s.Clip)).Children(func() {
			cols := []ui.TableColumn{
				{Title: "Topic", Width: 0},
				{Title: "Partition", Width: 74, Align: s.End},
				{Title: "Current Offset", Width: 112, Align: s.End},
				{Title: "Log End Offset", Width: 112, Align: s.End},
				{Title: "Lag", Width: 70, Align: s.End},
				{Title: "消费成员", Width: 190},
			}
			ui.Table(d.Partitions, func(p kafka.GroupPartitionLag) string {
				return fmt.Sprintf("%s-%d", p.Topic, p.Partition)
			}, cols, func(p kafka.GroupPartitionLag, col int) {
				switch col {
				case 0:
					ui.Text(p.Topic).Style(small, s.SingleLine(true))
				case 1:
					ui.Textf("%d", p.Partition).Style(small)
				case 2:
					if p.Current < 0 {
						ui.Text("未提交").Style(small, muted)
					} else {
						ui.Textf("%d", p.Current).Style(small)
					}
				case 3:
					ui.Textf("%d", p.LogEnd).Style(small)
				case 4:
					if p.Error != "" {
						ui.Text("ERR").Style(small, s.TextColor(s.Palette.Danger))
					} else if p.Lag > 0 {
						ui.Textf("%d", p.Lag).Style(small, s.FontWeight(s.Medium), s.TextColor(s.Palette.Warning))
					} else {
						ui.Text("0").Style(small, muted)
					}
				case 5:
					if p.ClientID != "" {
						ui.Text(p.ClientID+" @ "+p.ClientHost).Style(small, s.SingleLine(true))
					} else {
						ui.Text("-").Style(small, muted)
					}
				}
			}).RowHeight(28).Label("分区积压").Style(s.Grow(1), s.MinHeight(0))
		})
	})
}

func detailResetPanel(gd *state.GroupsData, group string, confirmReset *ui.Signal[*resetConfirm], resetErr *ui.Signal[string]) {
	ui.Column().Style(cardCol).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(8)).Children(func() {
			ui.Text("重置消费组 Offset").Style(s.FontWeight(s.Bold))
			pill("高风险操作", "danger")
			ui.Dynamic(func() { pill(resetModeLabel(gd.ResetMode.Get()), "accent") })
		})
		ui.Text("重置会直接改写该消费组已提交的位点。请先停止消费组内所有消费者；确认弹窗会列出受影响分区与每个分区的目标位点。").Style(hintStyle)
		ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.End), s.Gap(8), s.Wrap(true)).Children(func() {
			ui.Column().Style(s.Gap(4)).Children(func() {
				ui.Text("Topic").Style(fieldLabelStyle)
				ui.SelectNamed(gd.ResetTopic, func() []string {
					return state.DetailTopics(gd.Detail.Get())
				}, func(v string) string { return v }).Label("重置 Topic").Style(s.Width(210))
			})
			ui.Column().Style(s.Gap(4)).Children(func() {
				ui.Text("分区（可选）").Style(fieldLabelStyle)
				ui.TextInput(gd.ResetPartitions).Placeholder("留空=全部分区；或 0,1,2").Label("重置分区").Style(s.Width(190))
			})
			ui.Column().Style(s.Gap(4)).Children(func() {
				ui.Text("重置方式").Style(fieldLabelStyle)
				ui.SelectNamed(gd.ResetMode, resetModes, resetModeLabel).Label("重置方式").Style(s.Width(170))
			})
			ui.Show(func() bool { return gd.ResetMode.Get() == string(kafka.ResetOffset) }, func() {
				ui.Column().Style(s.Gap(4)).Children(func() {
					ui.Text("目标 Offset").Style(fieldLabelStyle)
					ui.TextInput(gd.ResetOffset).Placeholder("非负整数").Label("目标 Offset").Style(s.Width(120))
				})
			})
			ui.Show(func() bool { return gd.ResetMode.Get() == string(kafka.ResetTimestamp) }, func() {
				ui.Column().Style(s.Gap(4)).Children(func() {
					ui.Text("目标 Timestamp").Style(fieldLabelStyle)
					ui.TextInput(gd.ResetTimestamp).Placeholder("毫秒时间戳 或 2026-01-02 15:04:05").Label("目标 Timestamp").Style(s.Width(240))
				})
			})
			ui.Show(gd.Resetting, func() {
				ui.Spinner().Style(s.Width(16), s.Height(16))
			})
			ui.Button("重置 Offset…").Style(primaryDanger).Disabled(gd.Resetting).OnClick(func() {
				req, err := buildResetRequest(group, gd)
				if err != nil {
					resetErr.Set(err.Error())
					return
				}
				resetErr.Set("")
				parts := affectedPartitions(gd.Detail.Peek(), req)
				if len(parts) == 0 {
					resetErr.Set("未找到受影响分区：请检查 Topic 与分区输入")
					return
				}
				confirmReset.Set(&resetConfirm{Req: *req, Parts: parts})
			})
		})
		errorBanner(func() string { return resetErr.Get() })
	})
}

func detailResetResults(gd *state.GroupsData) {
	ui.Column().Style(cardCol).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(8)).Children(func() {
			ui.Text("最近一次重置结果").Style(s.FontWeight(s.Bold))
			ui.Dynamic(func() { pill(resetModeLabel(gd.ResetMode.Get()), "accent") })
			ui.Text(func() string {
				results := gd.ResetResult.Get()
				failed := 0
				for _, r := range results {
					if r.Error != "" {
						failed++
					}
				}
				if failed > 0 {
					return fmt.Sprintf("成功 %d / 失败 %d（共 %d 个分区）", len(results)-failed, failed, len(results))
				}
				return fmt.Sprintf("全部成功：%d 个分区", len(results))
			}).Style(hintStyle)
		})
		ui.For(gd.ResetResult, func(r kafka.ResetPartitionResult) string {
			return fmt.Sprintf("%s-%d", r.Topic, r.Partition)
		}, func(r kafka.ResetPartitionResult) {
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(8)).Children(func() {
				ui.Text(fmt.Sprintf("%s [%d]", r.Topic, r.Partition)).Style(small, s.Width(220), s.SingleLine(true))
				if r.Error != "" {
					ui.Text("失败："+r.Error).Style(small, s.TextColor(s.Palette.Danger))
				} else {
					old := "未提交"
					if r.OldOffset >= 0 {
						old = fmt.Sprintf("%d", r.OldOffset)
					}
					ui.Text(fmt.Sprintf("%s → %d", old, r.NewOffset)).Style(small, s.TextColor(s.Palette.Success))
				}
			})
		})
	})
}
