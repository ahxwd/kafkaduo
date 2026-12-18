package uiapp

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

var resetModes = []string{
	string(kafka.ResetEarliest), string(kafka.ResetLatest),
	string(kafka.ResetOffset), string(kafka.ResetTimestamp),
	string(kafka.ResetPerPartition),
}

func resetModeLabel(v string) string {
	switch kafka.ResetMode(v) {
	case kafka.ResetLatest:
		return tr("Latest（最新位点）")
	case kafka.ResetOffset:
		return tr("指定 Offset")
	case kafka.ResetTimestamp:
		return tr("指定 Timestamp")
	case kafka.ResetPerPartition:
		return tr("逐分区指定 Offset")
	default:
		return tr("Earliest（最早位点）")
	}
}

// resetConfirm carries the request plus the concrete partitions that will be
// touched, so the confirmation dialog can show them explicitly.
type resetConfirm struct {
	Req   kafka.ResetRequest
	Parts []int32
}

// affectedPartitions resolves the concrete partitions of a reset request from
// the loaded group detail. Explicitly listed partitions are always included.
func affectedPartitions(detail *kafka.GroupDetail, req *kafka.ResetRequest) []int32 {
	if len(req.Targets) > 0 {
		out := make([]int32, 0, len(req.Targets))
		for p := range req.Targets {
			out = append(out, p)
		}
		slices.Sort(out)
		return out
	}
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
		return fmt.Sprintf(tr("Earliest（最早位点 %d）"), pl.LogStart)
	case kafka.ResetLatest:
		return fmt.Sprintf(tr("Latest（最新位点 %d）"), pl.LogEnd)
	case kafka.ResetOffset:
		return fmt.Sprintf(tr("指定 Offset %d"), req.Offset)
	case kafka.ResetTimestamp:
		return fmt.Sprintf("Timestamp %d（%s）", req.TimestampMs, formatTime(req.TimestampMs))
	case kafka.ResetPerPartition:
		at, ok := req.Targets[pl.Partition]
		if !ok {
			return tr("未指定")
		}
		txt := fmt.Sprintf(tr("指定 Offset %d"), at)
		if pl.LogEnd > 0 && at > pl.LogEnd {
			txt += tr("（超过 Log End）")
		}
		return txt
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
			return nil, fmt.Errorf(tr("分区列表无效：%q 不是非负整数"), part)
		}
		out = append(out, int32(n))
	}
	return out, nil
}

func buildResetRequest(group string, gd *state.GroupsData) (*kafka.ResetRequest, error) {
	topic := strings.TrimSpace(gd.ResetTopic.Peek())
	if topic == "" {
		return nil, errors.New(tr("请选择要修改的 Topic"))
	}
	mode := kafka.ResetMode(gd.ResetMode.Peek())
	if mode == kafka.ResetPerPartition {
		detail := gd.Detail.Peek()
		if detail == nil {
			return nil, errors.New(tr("消费组详情尚未加载"))
		}
		targets := map[int32]int64{}
		for _, pl := range detail.Partitions {
			if pl.Topic != topic {
				continue
			}
			input, ok := gd.TargetInputs[state.PartitionTargetKey(pl.Topic, pl.Partition)]
			if !ok {
				continue
			}
			raw := strings.TrimSpace(input.Peek())
			if raw == "" {
				continue
			}
			n, perr := strconv.ParseInt(raw, 10, 64)
			if perr != nil || n < 0 {
				return nil, fmt.Errorf(tr("分区 %d 的目标 Offset 需要填写非负整数"), pl.Partition)
			}
			if pl.Current >= 0 && n == pl.Current {
				continue // unchanged
			}
			targets[pl.Partition] = n
		}
		if len(targets) == 0 {
			return nil, errors.New(tr("请至少为一个分区填写与当前不同的目标 Offset"))
		}
		return &kafka.ResetRequest{Group: group, Topic: topic, Mode: kafka.ResetPerPartition, Targets: targets}, nil
	}
	parts, err := parsePartitionsField(gd.ResetPartitions.Peek())
	if err != nil {
		return nil, err
	}
	req := &kafka.ResetRequest{Group: group, Topic: topic, Partitions: parts}
	switch mode {
	case kafka.ResetLatest:
		req.Mode = kafka.ResetLatest
	case kafka.ResetOffset:
		req.Mode = kafka.ResetOffset
		raw := strings.TrimSpace(gd.ResetOffset.Peek())
		n, perr := strconv.ParseInt(raw, 10, 64)
		if perr != nil || n < 0 {
			return nil, errors.New(tr("指定 Offset 需要填写非负整数"))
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

// GroupsView renders the consumer-groups tab: group detail, members,
// partition lag and the guarded offset reset panel (shown on demand from the
// edit icon next to the group name). Group selection and filtering live in
// the sidebar tree.
func GroupsView(st *state.AppState) {
	gd := st.Groups()
	c := ui.Current()
	confirmReset := ui.NewSignal[*resetConfirm](nil)
	resetErr := ui.NewSignal("")
	showReset := ui.NewSignal(false)

	// Load the detail whenever the selection changes; switching groups clears
	// the previous reset report and collapses the offset editor again.
	ui.Watch(gd.SelectedGroup.Get, func(group, prev string) {
		if prev != group {
			gd.ResetResult.Set(nil)
			gd.LagFilter.Set("")
			showReset.Set(false)
		}
		if group != "" {
			st.LoadGroupDetail(c, group)
		}
	})

	ui.Column().Style(fillCol).Children(func() {
		ui.Show(func() bool { return gd.Err.Get() != "" }, func() {
			ui.Box().Style(s.Padding(space2, space4, 0, space4)).Children(func() {
				errorBanner(func() string { return gd.Err.Get() })
			})
		})
		ui.Box().Style(s.Grow(1), s.MinHeight(0)).Children(func() {
			groupDetailPane(st, gd, confirmReset, resetErr, showReset)
		})
	})

	resetConfirmDialog(st, gd, confirmReset)
}

// resetConfirmDialog shows the guarded confirmation with the affected
// partitions and each partition's target offset.
func resetConfirmDialog(st *state.AppState, gd *state.GroupsData, confirmReset *ui.Signal[*resetConfirm]) {
	ui.DialogFor(confirmReset, func(cf *resetConfirm, panel ui.Element) {
		panel.Label(tr("确认修改 Offset"))
		panel.Style(s.Width(560), s.Padding(18), s.Gap(12))
		c := ui.Current()
		req := &cf.Req
		detail := gd.Detail.Peek() // snapshot when the confirmation opens
		ui.Text(tr("确认修改消费组 Offset")).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold))
		ui.Column().Style(s.Gap(4), s.Padding(10), s.Radius(6), s.Background(s.Palette.Danger.Alpha(0.1))).Children(func() {
			ui.Text(tr("此操作会直接修改消费组的已提交位点，属于高风险运维操作：")).Style(s.FontSize(fs(13)), s.TextColor(s.Palette.Danger))
			ui.Text(tr("• 请先停止该消费组的所有消费者，否则可能被重新提交的位点覆盖，或触发重平衡失败。")).Style(small)
			ui.Text(tr("• 修改后消费者将按新位点继续消费，可能造成消息重复消费或漏消费。")).Style(small)
		})
		kvRow(tr("消费组"), req.Group)
		kvRow("Topic", req.Topic)
		kvRow(tr("修改方式"), resetModeLabel(string(req.Mode)))
		kvRow(tr("影响分区"), fmt.Sprintf(tr("%d 个：%s"), len(cf.Parts), joinInts(cf.Parts)))

		ui.Text(tr("受影响分区与目标位点")).Style(s.FontWeight(s.Bold))
		ui.Box().Style(s.Width(s.Fill), s.MaxHeight(220), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
			s.Radius(6), s.Overflow(s.Clip)).Children(func() {
			ui.ScrollView().Style(s.Gap(2), s.Padding(4)).Children(func() {
				for _, part := range cf.Parts {
					pl, _ := partitionLagOf(detail, req.Topic, part)
					current := tr("未提交")
					if pl.Current >= 0 {
						current = fmt.Sprintf("%d", pl.Current)
					}
					ui.Row().Style(s.Align(s.Center), s.Gap(8), s.Padding(4, 6)).Children(func() {
						ui.Text(fmt.Sprintf(tr("分区 %d"), part)).Style(s.Width(80), s.NoShrink(true), small, s.FontWeight(s.Medium))
						ui.Text("Current "+current).Style(s.Width(120), small)
						ui.Text(fmt.Sprintf("Log End %d", pl.LogEnd)).Style(s.Width(110), small)
						ui.Text(fmt.Sprintf("Lag %d", pl.Lag)).Style(s.Width(80), small)
						ui.Text(resetTargetText(req, pl)).Style(s.Grow(1), small)
					})
				}
			})
		})
		ui.Row().Style(s.Justify(s.End), s.Gap(8)).Children(func() {
			ui.Button(tr("取消")).Style(smallBtn).OnClick(func() { confirmReset.Set(nil) })
			ui.Button(tr("确认修改")).Style(primaryDanger).OnClick(func() {
				toReset := *req
				confirmReset.Set(nil)
				st.ResetGroupOffsets(c, toReset)
			})
		})
	})
}

func groupDetailPane(st *state.AppState, gd *state.GroupsData, confirmReset *ui.Signal[*resetConfirm], resetErr *ui.Signal[string], showReset *ui.Signal[bool]) {
	ui.DynamicOn(gd.SelectedGroup.Get, func(group string) {
		if group == "" {
			ui.Box().Style(s.Width(s.Fill), s.Height(s.Fill), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
				ui.Text(tr("在左侧边栏选择一个消费组查看成员与分区积压")).Style(hintStyle)
			})
			return
		}
		ui.Dynamic(func() {
			loading := gd.DetailLoading.Get()
			errText := gd.DetailErr.Get()
			detail := gd.Detail.Get()
			editing := showReset.Get()
			detailErrBanner := func() {
				if errText == "" {
					return
				}
				ui.Box().Style(s.Width(s.Fill), s.Padding(space2, space3), s.Radius(radiusMd),
					s.Background(s.Palette.Danger.Alpha(0.10)), s.BorderWidth(1), s.BorderColor(s.Palette.Danger.Alpha(0.35))).Children(func() {
					ui.Text(errText).Style(s.FontSize(fs(12)), s.TextColor(s.Palette.Danger))
				})
			}
			if detail == nil {
				ui.Column().Style(fillCol, s.Padding(space2, space4, space3, space4), s.Gap(space3)).Children(func() {
					if loading {
						ui.Row().Style(s.Gap(space2), s.Align(s.Center), s.Padding(space3)).Children(func() {
							ui.Spinner().Style(s.Width(16), s.Height(16))
							ui.Text(tr("正在加载消费组详情…")).Style(hintStyle)
						})
					}
					detailErrBanner()
				})
				return
			}
			if editing {
				// While the offset editor is expanded, scroll the whole detail so
				// the long form and per-partition inputs stay reachable at any
				// window size.
				ui.ScrollView().Style(s.Width(s.Fill), s.Height(s.Fill), s.Gap(space3), s.Padding(space2, space4, space3, space4)).Children(func() {
					detailErrBanner()
					detailHeader(st, gd, detail, showReset)
					detailMembers(detail)
					detailLagTable(st, gd, detail, false)
					detailResetPanel(gd, group, confirmReset, resetErr)
					ui.Show(func() bool { return len(gd.ResetResult.Get()) > 0 }, func() {
						detailResetResults(gd)
					})
				})
				return
			}
			// Default view: a bounded flex column so the partition lag card
			// stretches to fill the remaining workspace height and adapts to
			// window resize / maximize / restore.
			ui.Column().Style(fillCol, s.Padding(space2, space4, space3, space4), s.Gap(space3)).Children(func() {
				detailErrBanner()
				detailHeader(st, gd, detail, showReset)
				detailMembers(detail)
				detailLagTable(st, gd, detail, true)
			})
		})
	})
}

func detailHeader(st *state.AppState, gd *state.GroupsData, d *kafka.GroupDetail, showReset *ui.Signal[bool]) {
	ui.Column().Style(cardCol).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(d.Group).Style(s.FontSize(fs(16)), s.FontWeight(s.Bold), s.SingleLine(true)).Selectable()
			ui.Button("↻").Label(tr("刷新当前消费组")).Tooltip(tr("刷新消费组")).Style(sidebarIconBtn).
				Disabled(func() bool { return gd.DetailLoading.Get() }).
				OnClick(func() { st.LoadGroupDetail(ui.Current(), d.Group) })
			ui.Button("✎").Label(tr("修改消费组 Offset")).Tooltip(tr("修改或收起消费组 Offset 修改面板")).Style(sidebarIconBtn).OnClick(func() {
				showReset.Set(!showReset.Peek())
			})
			pill("State: "+d.State, stateTone(d.State))
			if d.ProtocolType != "" {
				pill(d.ProtocolType+" / "+d.Protocol, "")
			}
			ui.Spacer()
			ui.Text(fmt.Sprintf("Coordinator: #%d %s", d.CoordinatorID, d.CoordinatorHost)).Style(hintStyle)
		})
		ui.Row().Style(s.Gap(space4), s.Wrap(true)).Children(func() {
			statBlock(tr("成员"), fmt.Sprintf("%d", len(d.Members)))
			statBlock(tr("分区"), fmt.Sprintf("%d", len(d.Partitions)))
			statBlock(tr("总积压 Lag"), formatCount(d.TotalLag))
			statBlock(tr("已提交 Offset 合计"), formatCount(d.TotalCurrent))
			statBlock(tr("Log End 合计"), formatCount(d.TotalEnd))
		})
	})
}

func statBlock(label, value string) {
	ui.Column().Style(s.Gap(1)).Children(func() {
		ui.Text(label).Style(hintStyle)
		ui.Text(value).Style(s.FontSize(fs(17)), s.FontWeight(s.Bold))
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
		return tr("（未分配）")
	}
	parts := make([]string, 0, len(m.Assignments))
	for _, a := range m.Assignments {
		parts = append(parts, fmt.Sprintf("%s[%s]", a.Topic, joinInts(a.Partitions)))
	}
	return strings.Join(parts, "  ")
}

func detailMembers(d *kafka.GroupDetail) {
	ui.Column().Style(cardCol).Children(func() {
		ui.Text(fmt.Sprintf(tr("成员（%d）"), len(d.Members))).Style(s.FontSize(fs(13)), s.FontWeight(s.Bold))
		if len(d.Members) == 0 {
			ui.Text(tr("当前没有活跃成员（消费组可能处于 Empty 状态）。")).Style(hintStyle)
			return
		}
		rows := len(d.Members)
		if rows > 6 {
			rows = 6
		}
		height := float32(38 + rows*30)
		if height < 76 {
			height = 76
		}
		ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(height)).Children(func() {
			cols := []ui.TableColumn{
				{Title: "Client ID", Width: 190},
				{Title: "Host", Width: 150},
				{Title: tr("分配分区"), Width: 0},
			}
			tbl := ui.Table(d.Members, func(m kafka.GroupMember) string { return m.MemberID }, cols, func(m kafka.GroupMember, col int) {
				switch col {
				case 0:
					ui.Text(m.ClientID).Style(small, s.SingleLine(true))
				case 1:
					ui.Text(m.ClientHost).Style(small, muted, s.NoWrap(true))
				case 2:
					ui.Text(assignmentsText(m)).Style(small, s.SingleLine(true))
				}
			}).RowHeight(30).Label(tr("消费组成员")).Style(s.Grow(1), s.MinHeight(0))
			tbl.Rows.Selectable()
		})
	})
}

func detailLagTable(st *state.AppState, gd *state.GroupsData, d *kafka.GroupDetail, fill bool) {
	cardStyle := s.Of(cardCol)
	if fill {
		cardStyle = s.Of(cardStyle, s.Grow(1), s.MinHeight(0))
	}
	filtered := ui.NewMemoFunc(func() []kafka.GroupPartitionLag {
		all := d.Partitions
		q := strings.ToLower(strings.TrimSpace(gd.LagFilter.Get()))
		if q == "" {
			return all
		}
		terms := strings.Fields(q)
		out := make([]kafka.GroupPartitionLag, 0, len(all))
		for _, pl := range all {
			if groupLagMatches(pl, terms) {
				out = append(out, pl)
			}
		}
		return out
	}, nil)
	ui.Column().Style(cardStyle).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(fmt.Sprintf(tr("分区积压（%d）"), len(d.Partitions))).Style(s.FontSize(fs(13)), s.FontWeight(s.Bold))
			ui.Text(tr("导出包含各分区 Current / Log End / Lag 与导出时间，可用于估算消费完成时间")).Style(hintStyle)
			ui.Spacer()
			ui.TextInput(gd.LagFilter).Placeholder(tr("模糊搜索 Topic / 分区 / Offset / 成员…")).Label(tr("模糊过滤分区积压")).
				Style(s.Width(250), s.FontSize(fs(12)))
			ui.Button(tr("导出 JSON")).Style(smallBtn).Disabled(func() bool { return len(d.Partitions) == 0 }).OnClick(func() {
				exportGroupLag(ui.Current(), d.Group, d, "json")
			})
			ui.Button(tr("导出 CSV")).Style(smallBtn).Disabled(func() bool { return len(d.Partitions) == 0 }).OnClick(func() {
				exportGroupLag(ui.Current(), d.Group, d, "csv")
			})
		})
		if len(d.Partitions) == 0 {
			ui.Text(tr("该消费组没有已提交的位点记录。")).Style(hintStyle)
			return
		}
		tableStyle := s.Of(tableBox, s.Width(s.Fill))
		if fill {
			tableStyle = s.Of(tableStyle, s.Grow(1), s.MinHeight(0))
		} else {
			tableStyle = s.Of(tableStyle, s.Height(210))
		}
		ui.Show(func() bool { return len(filtered.Get()) == 0 }, func() {
			ui.Box().Style(s.Width(s.Fill), s.Padding(space3, space2), s.Radius(radiusMd),
				s.Background(s.Palette.Background), s.BorderWidth(1), s.BorderColor(s.Palette.Border)).Children(func() {
				ui.Text(tr("没有匹配的分区积压")).Style(hintStyle)
			})
		})
		ui.Show(func() bool { return len(filtered.Get()) > 0 }, func() {
			ui.Box().Style(tableStyle).Children(func() {
				cols := []ui.TableColumn{
					{Title: "Topic", Width: 0},
					{Title: "Partition", Width: 96, Align: s.End},
					{Title: "Current Offset", Width: 140, Align: s.End},
					{Title: "Log End Offset", Width: 150, Align: s.End},
					{Title: "Lag", Width: 88, Align: s.End},
					{Title: tr("消费成员"), Width: 230},
				}
				tbl := ui.Table(filtered, func(p kafka.GroupPartitionLag) string {
					return fmt.Sprintf("%s-%d", p.Topic, p.Partition)
				}, cols, func(p kafka.GroupPartitionLag, col int) {
					switch col {
					case 0:
						ui.Text(p.Topic).Style(small, s.SingleLine(true)).Tooltip(p.Topic)
					case 1:
						ui.Textf("%d", p.Partition).Style(small, s.NoWrap(true))
					case 2:
						if p.Current < 0 {
							ui.Text(tr("未提交")).Style(small, muted)
						} else {
							ui.Textf("%d", p.Current).Style(small, s.NoWrap(true))
						}
					case 3:
						ui.Textf("%d", p.LogEnd).Style(small, s.NoWrap(true))
					case 4:
						if p.Error != "" {
							ui.Text("ERR").Style(small, s.TextColor(s.Palette.Danger))
						} else if p.Lag > 0 {
							ui.Textf("%d", p.Lag).Style(
								small, s.NoWrap(true),
								s.When(func() bool { return p.Lag >= st.Prefs.Get().EffectiveLagWarnThreshold() },
									s.Of(s.FontWeight(s.Medium), s.TextColor(s.Palette.Warning))),
							)
						} else {
							ui.Text("0").Style(small, muted)
						}
					case 5:
						if p.ClientID != "" {
							member := p.ClientID + " @ " + p.ClientHost
							ui.Text(member).Style(small, s.SingleLine(true)).Tooltip(member)
						} else {
							ui.Text("-").Style(small, muted)
						}
					}
				}).RowHeight(30).Label(tr("分区积压")).Style(s.Grow(1), s.MinHeight(0))
				tbl.Rows.Selectable()
			})
		})
	})
}

// groupLagMatches reports whether a partition lag row matches every
// lower-case term across its Topic, partition, offsets, lag, consuming
// member and error. Empty terms match everything.
func groupLagMatches(p kafka.GroupPartitionLag, terms []string) bool {
	if len(terms) == 0 {
		return true
	}
	current := "-"
	if p.Current >= 0 {
		current = fmt.Sprintf("%d", p.Current)
	}
	member := ""
	if p.ClientID != "" {
		member = p.ClientID + " @ " + p.ClientHost
	}
	hay := strings.ToLower(fmt.Sprintf("%s %d %s %d %d %s %s",
		p.Topic, p.Partition, current, p.LogEnd, p.Lag, member, p.Error))
	for _, term := range terms {
		if !strings.Contains(hay, term) {
			return false
		}
	}
	return true
}

func detailResetPanel(gd *state.GroupsData, group string, confirmReset *ui.Signal[*resetConfirm], resetErr *ui.Signal[string]) {
	ui.Column().Style(cardCol, s.Gap(space2)).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("修改消费组 Offset")).Style(s.FontSize(fs(13)), s.FontWeight(s.Bold))
			pill(tr("高风险操作"), "danger")
			ui.Dynamic(func() { pill(resetModeLabel(gd.ResetMode.Get()), "accent") })
		})
		ui.Text(tr("修改会直接改写该消费组已提交的位点。请先停止消费组内所有消费者；确认弹窗会列出受影响分区与每个分区的目标位点。选择“逐分区指定 Offset”可为每个分区填写不同的目标 Offset。")).Style(hintStyle, s.LineHeight(1.5))
		ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.End), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Column().Style(s.Gap(space1)).Children(func() {
				ui.Text("Topic").Style(fieldLabelStyle)
				ui.SelectNamed(gd.ResetTopic, func() []string {
					return state.DetailTopics(gd.Detail.Get())
				}, func(v string) string { return v }).Label(tr("修改 Topic")).Style(s.Width(210))
			})
			ui.Show(func() bool { return gd.ResetMode.Get() != string(kafka.ResetPerPartition) }, func() {
				ui.Column().Style(s.Gap(space1)).Children(func() {
					ui.Text(tr("分区（可选）")).Style(fieldLabelStyle)
					ui.TextInput(gd.ResetPartitions).Placeholder(tr("留空=全部分区；或 0,1,2")).Label(tr("修改分区")).Style(s.Width(190))
				})
			})
			ui.Column().Style(s.Gap(space1)).Children(func() {
				ui.Text(tr("修改方式")).Style(fieldLabelStyle)
				ui.SelectNamed(gd.ResetMode, resetModes, resetModeLabel).Label(tr("修改方式")).Style(s.Width(190))
			})
			ui.Show(func() bool { return gd.ResetMode.Get() == string(kafka.ResetOffset) }, func() {
				ui.Column().Style(s.Gap(space1)).Children(func() {
					ui.Text(tr("目标 Offset")).Style(fieldLabelStyle)
					ui.TextInput(gd.ResetOffset).Placeholder(tr("非负整数")).Label(tr("目标 Offset")).Style(s.Width(120))
				})
			})
			ui.Show(func() bool { return gd.ResetMode.Get() == string(kafka.ResetTimestamp) }, func() {
				ui.Column().Style(s.Gap(space1)).Children(func() {
					ui.Text(tr("目标 Timestamp")).Style(fieldLabelStyle)
					ui.TextInput(gd.ResetTimestamp).Placeholder(tr("毫秒时间戳 或 2026-01-02 15:04:05")).Label(tr("目标 Timestamp")).Style(s.Width(240))
				})
			})
			ui.Show(gd.Resetting, func() {
				ui.Spinner().Style(s.Width(16), s.Height(16))
			})
			ui.Button(tr("修改 Offset…")).Style(primaryDanger).Disabled(gd.Resetting).OnClick(func() {
				req, err := buildResetRequest(group, gd)
				if err != nil {
					resetErr.Set(err.Error())
					return
				}
				resetErr.Set("")
				parts := affectedPartitions(gd.Detail.Peek(), req)
				if len(parts) == 0 {
					resetErr.Set(tr("未找到受影响分区：请检查 Topic 与分区输入"))
					return
				}
				confirmReset.Set(&resetConfirm{Req: *req, Parts: parts})
			})
		})
		ui.Show(func() bool { return gd.ResetMode.Get() == string(kafka.ResetPerPartition) }, func() {
			ui.Dynamic(func() {
				topic := gd.ResetTopic.Get()
				detail := gd.Detail.Get()
				var parts []kafka.GroupPartitionLag
				if detail != nil {
					for _, pl := range detail.Partitions {
						if pl.Topic == topic {
							parts = append(parts, pl)
						}
					}
				}
				ui.Box().Style(insetBox).Children(func() {
					ui.Column().Style(s.Gap(3)).Children(func() {
						ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
							ui.Text(tr("逐分区目标 Offset")).Style(small, s.FontWeight(s.Medium))
							ui.Text(tr("留空或保持当前值表示不修改该分区")).Style(hintStyle)
							ui.Spacer()
							ui.Button(tr("全部设为 Log End")).Style(ghostBtn).OnClick(func() {
								fillPartitionTargets(gd, topic, true)
							})
							ui.Button(tr("全部设为 Current")).Style(ghostBtn).OnClick(func() {
								fillPartitionTargets(gd, topic, false)
							})
						})
						if len(parts) == 0 {
							ui.Text(tr("该 Topic 没有分区信息")).Style(hintStyle)
							return
						}
						ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
							gridCell(tr("分区"), 64, true)
							gridCell("Current", 96, true)
							gridCell("Log End", 96, true)
							gridCell("Lag", 72, true)
							gridCell(tr("目标 Offset"), 130, true)
							gridCell(tr("说明"), 0, true)
						})
						for _, pl := range parts {
							key := state.PartitionTargetKey(pl.Topic, pl.Partition)
							input, ok := gd.TargetInputs[key]
							ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
								gridCell(fmt.Sprintf("%d", pl.Partition), 64, false)
								if pl.Current < 0 {
									ui.Text(tr("未提交")).Style(tiny, muted, s.Width(96), s.NoShrink(true))
								} else {
									ui.Textf("%d", pl.Current).Style(tiny, s.Width(96), s.NoShrink(true))
								}
								ui.Textf("%d", pl.LogEnd).Style(tiny, s.Width(96), s.NoShrink(true))
								ui.Textf("%d", pl.Lag).Style(tiny, s.Width(72), s.NoShrink(true))
								if ok {
									ui.TextInput(input).Placeholder(tr("目标 Offset")).Label(fmt.Sprintf(tr("分区 %d 目标 Offset"), pl.Partition)).Style(s.Width(130))
								} else {
									ui.Text("-").Style(tiny, muted, s.Width(130))
								}
								ui.Text(fmt.Sprintf("Log Start %d", pl.LogStart)).Style(tiny, muted, s.Grow(1), s.SingleLine(true))
							})
						}
					})
				})
			})
		})
		errorBanner(func() string { return resetErr.Get() })
	})
}

// fillPartitionTargets sets every per-partition target input of one topic to
// either its log end offset or its current committed offset.
func fillPartitionTargets(gd *state.GroupsData, topic string, toEnd bool) {
	detail := gd.Detail.Peek()
	if detail == nil {
		return
	}
	for _, pl := range detail.Partitions {
		if pl.Topic != topic {
			continue
		}
		input, ok := gd.TargetInputs[state.PartitionTargetKey(pl.Topic, pl.Partition)]
		if !ok {
			continue
		}
		if toEnd {
			input.Set(strconv.FormatInt(pl.LogEnd, 10))
		} else if pl.Current >= 0 {
			input.Set(strconv.FormatInt(pl.Current, 10))
		} else {
			input.Set("")
		}
	}
}

func detailResetResults(gd *state.GroupsData) {
	ui.Column().Style(cardCol, s.Gap(space2)).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
			ui.Text(tr("最近一次修改结果")).Style(s.FontSize(fs(13)), s.FontWeight(s.Bold))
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
					return fmt.Sprintf(tr("成功 %d / 失败 %d（共 %d 个分区）"), len(results)-failed, failed, len(results))
				}
				return fmt.Sprintf(tr("全部成功：%d 个分区"), len(results))
			}).Style(hintStyle)
		})
		ui.For(gd.ResetResult, func(r kafka.ResetPartitionResult) string {
			return fmt.Sprintf("%s-%d", r.Topic, r.Partition)
		}, func(r kafka.ResetPartitionResult) {
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(2, 0)).Children(func() {
				ui.Text(fmt.Sprintf("%s [%d]", r.Topic, r.Partition)).Style(small, s.Width(220), s.SingleLine(true))
				if r.Error != "" {
					ui.Text(tr("失败：")+r.Error).Style(small, s.TextColor(s.Palette.Danger))
				} else {
					old := tr("未提交")
					if r.OldOffset >= 0 {
						old = fmt.Sprintf("%d", r.OldOffset)
					}
					ui.Text(fmt.Sprintf("%s → %d", old, r.NewOffset)).Style(small, s.TextColor(s.Palette.Success))
				}
			})
		})
	})
}

// exportGroupLag saves the current consumer group's partition lag as JSON or
// CSV so it can be used to estimate when consumption will catch up.
func exportGroupLag(c *ui.Context, group string, d *kafka.GroupDetail, format string) {
	data, err := kafka.ExportGroupLag(d, format)
	if err != nil {
		c.AddToast(ui.Toast{Title: tr("导出失败"), Description: err.Error(), Type: "error"})
		return
	}
	go func() {
		path, derr := mygo.Dialog.Save(mygo.SaveDialogOptions{
			Title:       tr("导出分区积压"),
			DefaultPath: fmt.Sprintf("%s-lag.%s", sanitizeFilename(group), format),
		})
		if derr != nil || path == "" {
			return
		}
		werr := os.WriteFile(path, data, 0o644)
		c.Post(func() {
			if werr != nil {
				c.AddToast(ui.Toast{Title: tr("导出失败"), Description: werr.Error(), Type: "error"})
				return
			}
			c.Toast(fmt.Sprintf(tr("已导出 %d 条分区积压到 %s"), len(d.Partitions), path))
		})
	}()
}
