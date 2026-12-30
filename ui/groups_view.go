// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"encoding/json"
	"errors"
	"fmt"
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
		n, err := state.ParsePartition(part)
		if err != nil {
			return nil, fmt.Errorf(tr("分区列表无效：%q 不是非负整数"), part)
		}
		out = append(out, n)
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
func GroupsView(st *state.AppState, tab state.WorkspaceTab) {
	profileID := tab.ProfileID
	var gd *state.GroupsData
	if profileID != "" {
		if _, ok := st.Profile(profileID); !ok {
			ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
				ui.Text(tr("连接配置已被删除")).Style(hintStyle)
			})
			return
		}
		gd = st.GroupsFor(profileID)
	} else {
		gd = st.Groups()
	}
	c := ui.Current()
	confirmReset := ui.NewSignal[*resetConfirm](nil)
	resetErr := ui.NewSignal("")
	showReset := ui.NewSignal(false)
	confirmDelete := ui.NewSignal("")
	resetTyped := ui.NewSignal("")
	deleteTyped := ui.NewSignal("")

	// Clear the production typed-confirmation input whenever a dialog opens.
	ui.Watch(confirmReset.Get, func(cf, _ *resetConfirm) {
		if cf != nil {
			resetTyped.Set("")
		}
	})
	ui.Watch(confirmDelete.Get, func(group, _ string) {
		if group != "" {
			deleteTyped.Set("")
		}
	})

	// Load the detail whenever the selection changes; switching groups clears
	// the previous reset report and collapses the offset editor again.
	ui.Watch(gd.SelectedGroup.Get, func(group, prev string) {
		if prev != group {
			gd.ResetResult.Set(nil)
			gd.LagFilter.Set("")
			gd.LagSelected.Set("")
			showReset.Set(false)
		}
		if group != "" {
			st.LoadGroupDetailFor(c, groupsPaneProfileID(st, profileID), group)
		}
	})

	ui.Column().Style(fillCol).Children(func() {
		ui.Show(func() bool { return gd.Err.Get() != "" }, func() {
			ui.Box().Style(s.Padding(space2, space4, 0, space4)).Children(func() {
				errorBanner(func() string { return gd.Err.Get() })
			})
		})
		ui.Box().Style(s.Grow(1), s.MinHeight(0)).Children(func() {
			groupDetailPaneFor(st, profileID, gd, confirmReset, resetErr, showReset, confirmDelete)
		})
	})

	resetConfirmDialogFor(st, profileID, gd, confirmReset, resetTyped)
	deleteGroupDialogFor(st, profileID, gd, confirmDelete, deleteTyped)
	snapshotDialogFor(st, profileID, gd)
}

// groupsProfile resolves the target profile of a groups dialog, optionally
// falling back to the active profile for legacy/test entry points.
func groupsProfile(st *state.AppState, profileID string) (kafka.ClusterProfile, bool) {
	if profileID != "" {
		return st.Profile(profileID)
	}
	return st.ActiveProfileSnapshot()
}

// groupsPaneProfileID binds a groups view operation to the tab's profile,
// falling back to the active profile only for legacy entry points that pass
// an empty ID.
func groupsPaneProfileID(st *state.AppState, profileID string) string {
	if strings.TrimSpace(profileID) != "" {
		return profileID
	}
	return st.ActiveProfileID.Peek()
}

func groupDetailPane(st *state.AppState, gd *state.GroupsData, confirmReset *ui.Signal[*resetConfirm], resetErr *ui.Signal[string], showReset *ui.Signal[bool], confirmDelete *ui.Signal[string]) {
	groupDetailPaneFor(st, "", gd, confirmReset, resetErr, showReset, confirmDelete)
}

// deleteGroupDialog is the active-profile convenience wrapper for tests and
// callers without a tab context.
func deleteGroupDialog(st *state.AppState, gd *state.GroupsData, confirmDelete, typed *ui.Signal[string]) {
	deleteGroupDialogFor(st, "", gd, confirmDelete, typed)
}

// deleteGroupDialogFor asks for confirmation before deleting an empty consumer
// group of one explicit profile. Production connections require typing the
// exact group name; other environments require typing the confirmation word.
// The target profile never changes if another connection becomes active while
// the dialog is open.
func deleteGroupDialogFor(st *state.AppState, profileID string, gd *state.GroupsData, confirmDelete, typed *ui.Signal[string]) {
	appDialogFor(confirmDelete, st, func(group string, panel ui.Element) {
		panel.Label(tr("删除消费组"))
		panel.Style(s.Width(460), s.Padding(space4), s.Gap(space3))
		c := ui.Current()
		p, _ := groupsProfile(st, profileID)
		needTyped := p.RequiresTypedConfirm(kafka.WriteDeleteGroup)
		confirmOK := func() bool {
			if needTyped {
				return typedConfirmOK(typed, group)
			}
			return deleteConfirmOK(typed)
		}
		ui.Text(tr("删除消费组")).Style(pageTitle)
		ui.Text(fmt.Sprintf(tr("删除消费组 “%s”？"), group)).
			Style(s.FontSize(fs(fontSection)), s.TextColor(s.Palette.Danger)).
			Tooltip(tr("仅非活跃的空消费组可以删除，删除后其已提交的 Offset 记录将被清除且不可恢复。"))
		if detail := gd.Detail.Peek(); detail != nil && detail.Group == group {
			kvRow(tr("当前状态"), fmt.Sprintf(tr("%s · %d 个成员"), detail.State, len(detail.Members)))
		}
		if needTyped {
			prodConfirmField(typed, tr("消费组"), group)
		} else {
			deleteConfirmField(typed, tr("消费组"), group)
		}
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { confirmDelete.Set("") })
			ui.Button(tr("确认删除")).Style(primaryDanger).Disabled(func() bool {
				return !confirmOK()
			}).OnClick(func() {
				if !confirmOK() {
					return
				}
				confirmDelete.Set("")
				if profileID != "" {
					st.DeleteGroupFor(c, profileID, group)
				} else {
					st.DeleteGroup(c, group)
				}
			})
		})
	})
}

// resetConfirmDialog is the active-profile convenience wrapper for reset.
func resetConfirmDialog(st *state.AppState, gd *state.GroupsData, confirmReset *ui.Signal[*resetConfirm], typed *ui.Signal[string]) {
	resetConfirmDialogFor(st, "", gd, confirmReset, typed)
}

// resetConfirmDialogFor shows the guarded confirmation with the affected
// partitions and each partition's target offset, bound to one profile.
func resetConfirmDialogFor(st *state.AppState, profileID string, gd *state.GroupsData, confirmReset *ui.Signal[*resetConfirm], typed *ui.Signal[string]) {
	appDialogFor(confirmReset, st, func(cf *resetConfirm, panel ui.Element) {
		panel.Label(tr("确认修改 Offset"))
		panel.Style(s.Width(560), s.Padding(space4), s.Gap(space3))
		c := ui.Current()
		req := &cf.Req
		detail := gd.Detail.Peek() // snapshot when the confirmation opens
		p, _ := groupsProfile(st, profileID)
		needTyped := p.RequiresTypedConfirm(kafka.WriteResetGroupOffsets)
		ui.Text(tr("确认修改消费组 Offset")).Style(pageTitle)
		ui.Column().Style(s.Gap(space1), s.Padding(space3), s.Radius(radiusMd), s.Background(s.Palette.Danger.Alpha(0.1))).Children(func() {
			ui.Text(tr("高风险：将改写已提交位点")).Style(s.FontSize(fs(fontSection)), s.TextColor(s.Palette.Danger)).
				Tooltip(tr("此操作会直接修改消费组的已提交位点：请先停止该消费组的所有消费者，否则可能被重新提交的位点覆盖或触发重平衡失败；修改后消费者将按新位点继续消费，可能造成消息重复消费或漏消费。"))
		})
		kvRow(tr("消费组"), req.Group)
		kvRow("Topic", req.Topic)
		kvRow(tr("修改方式"), resetModeLabel(string(req.Mode)))
		kvRow(tr("影响分区"), fmt.Sprintf(tr("%d 个：%s"), len(cf.Parts), joinInts(cf.Parts)))

		ui.Text(tr("受影响分区与目标位点")).Style(s.FontWeight(s.Bold))
		ui.Box().Style(s.Width(s.Fill), s.MaxHeight(220), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
			s.Radius(radiusMd), s.Overflow(s.Clip)).Children(func() {
			ui.ScrollView().Style(s.Gap(space0), s.Padding(space1)).Children(func() {
				for _, part := range cf.Parts {
					pl, _ := partitionLagOf(detail, req.Topic, part)
					current := tr("未提交")
					if pl.Current >= 0 {
						current = fmt.Sprintf("%d", pl.Current)
					}
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Padding(space1, space2)).Children(func() {
						ui.Text(fmt.Sprintf(tr("分区 %d"), part)).Style(s.Width(80), s.NoShrink(true), small, s.FontWeight(s.Medium))
						ui.Text("Current "+current).Style(s.Width(120), small)
						ui.Text(fmt.Sprintf("Log End %d", pl.LogEnd)).Style(s.Width(110), small)
						ui.Text(fmt.Sprintf("Lag %d", pl.Lag)).Style(s.Width(80), small)
						ui.Text(resetTargetText(req, pl)).Style(s.Grow(1), small)
					})
				}
			})
		})
		if needTyped {
			prodConfirmField(typed, tr("消费组"), req.Group)
		}
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { confirmReset.Set(nil) })
			ui.Button(tr("确认修改")).Style(primaryDanger).Disabled(func() bool {
				return needTyped && !typedConfirmOK(typed, req.Group)
			}).OnClick(func() {
				if needTyped && !typedConfirmOK(typed, req.Group) {
					return
				}
				toReset := *req
				confirmReset.Set(nil)
				if profileID != "" {
					st.ResetGroupOffsetsFor(c, profileID, toReset)
				} else {
					st.ResetGroupOffsets(c, toReset)
				}
			})
		})
	})
}

func groupDetailPaneFor(st *state.AppState, profileID string, gd *state.GroupsData, confirmReset *ui.Signal[*resetConfirm], resetErr *ui.Signal[string], showReset *ui.Signal[bool], confirmDelete *ui.Signal[string]) {
	// The group detail page is a flat, page-scrolling layout: the header
	// (group name + Lag / TPS heartbeat) and the partition lag section are
	// always shown, while the visualization and member list start collapsed
	// and can be expanded independently.
	vizOpen := ui.NewSignal(false)
	vizExpand := ui.NewSignal(false)
	membersOpen := ui.NewSignal(false)
	ui.DynamicOn(gd.SelectedGroup.Get, func(group string) {
		if group == "" {
			ui.Box().Style(s.Width(s.Fill), s.Height(s.Fill), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
				ui.Text(tr("选择消费组")).Style(hintStyle)
			})
			return
		}
		ui.Dynamic(func() {
			loading := gd.DetailLoading.Get()
			errText := gd.DetailErr.Get()
			detail := gd.Detail.Get()
			detailErrBanner := func() {
				if errText == "" {
					return
				}
				ui.Box().Style(s.Width(s.Fill), s.Padding(space2, space3), s.Radius(radiusMd),
					s.Background(s.Palette.Danger.Alpha(0.10)), s.BorderWidth(1), s.BorderColor(s.Palette.Danger.Alpha(0.35))).Children(func() {
					ui.Text(errText).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Danger))
				})
			}
			if detail == nil {
				ui.Column().Style(fillCol, s.Padding(space2, space4, space3, space4), s.Gap(space3)).Children(func() {
					if loading {
						ui.Row().Style(s.Gap(space2), s.Align(s.Center), s.Padding(space3)).Children(func() {
							ui.Spinner().Style(s.Width(16), s.Height(16))
							ui.Text(tr("加载中…")).Style(hintStyle)
						})
					}
					detailErrBanner()
				})
				return
			}
			ui.ScrollView().Style(s.Width(s.Fill), s.Height(s.Fill), s.Gap(space3),
				s.Padding(space2, space4, space3, space4)).Children(func() {
				detailErrBanner()
				detailHeader(st, profileID, gd, detail, showReset, confirmDelete)
				ui.Show(showReset, func() {
					detailResetPanel(st, profileID, gd, group, confirmReset, resetErr)
					ui.Show(func() bool { return len(gd.ResetResult.Get()) > 0 }, func() {
						detailResetResults(gd)
					})
				})
				groupVizCard(st, gd, detail, vizOpen, vizExpand)
				detailMembers(detail, membersOpen)
				detailLagTable(st, profileID, gd, detail)
			})
		})
	})
}

// groupProtocolLabel joins the protocol type and protocol name without
// leaving a dangling " / " when a group (for example an empty one) reports no
// protocol name.
func groupProtocolLabel(protocolType, protocol string) string {
	pt := strings.TrimSpace(protocolType)
	p := strings.TrimSpace(protocol)
	switch {
	case pt == "":
		return p
	case p == "":
		return pt
	default:
		return pt + " / " + p
	}
}

// laggingTopic summarizes one topic's nonzero lag inside a consumer group.
type laggingTopic struct {
	Topic string
	Lag   int64
}

// laggingTopics returns the distinct topics carrying nonzero lag, largest
// lag first (ties by topic name).
func laggingTopics(d *kafka.GroupDetail) []laggingTopic {
	if d == nil {
		return nil
	}
	byTopic := map[string]int64{}
	for _, pl := range d.Partitions {
		if pl.Lag > 0 {
			byTopic[pl.Topic] += pl.Lag
		}
	}
	if len(byTopic) == 0 {
		return nil
	}
	out := make([]laggingTopic, 0, len(byTopic))
	for topic, lag := range byTopic {
		out = append(out, laggingTopic{Topic: topic, Lag: lag})
	}
	slices.SortFunc(out, func(a, b laggingTopic) int {
		if a.Lag != b.Lag {
			if a.Lag > b.Lag {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Topic, b.Topic)
	})
	return out
}

func detailHeader(st *state.AppState, profileID string, gd *state.GroupsData, d *kafka.GroupDetail, showReset *ui.Signal[bool], confirmDelete *ui.Signal[string]) {
	p, _ := groupsProfile(st, profileID)
	readOnly := p.ReadOnly
	// Only non-active / empty groups may be deleted.
	deletable := len(d.Members) == 0 && (d.State == "" || strings.EqualFold(d.State, "Empty") || strings.EqualFold(d.State, "Dead"))
	resetTip := tr("修改或收起消费组 Offset 修改面板")
	if readOnly {
		resetTip = tr("只读模式已开启，禁止修改消费组 Offset")
	}
	deleteTip := tr("删除空消费组（存在活跃成员时不可删除）")
	if readOnly {
		deleteTip = tr("只读模式已开启，禁止删除消费组")
	} else if !deletable {
		deleteTip = tr("消费组存在活跃成员，无法删除")
	}
	ui.Column().Style(cardCol, s.Gap(space3)).Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(d.Group).Style(pageTitle, s.SingleLine(true)).Selectable()
			connectionContext(st, p)
			ui.Button("↻").Label(tr("刷新当前消费组")).Tooltip(tr("刷新消费组")).Style(sidebarIconBtn).
				Disabled(func() bool { return gd.DetailLoading.Get() }).
				OnClick(func() { st.LoadGroupDetailFor(ui.Current(), groupsPaneProfileID(st, profileID), d.Group) })
			ui.Button("✎").Label(tr("修改消费组 Offset")).Tooltip(resetTip).Style(sidebarIconBtn).Disabled(readOnly).OnClick(func() {
				showReset.Set(!showReset.Peek())
			})
			ui.Button("🗑").Label(tr("删除消费组")).Tooltip(deleteTip).Style(sidebarIconBtn).Disabled(readOnly || !deletable).OnClick(func() {
				confirmDelete.Set(d.Group)
			})
			stateLabel := strings.TrimSpace(d.State)
			if stateLabel == "" {
				stateLabel = "-"
			}
			pill("State: "+stateLabel, stateTone(d.State))
			if protocolLabel := groupProtocolLabel(d.ProtocolType, d.Protocol); protocolLabel != "" {
				pill(protocolLabel, "")
			}
			ui.Spacer()
			ui.Text(fmt.Sprintf("Coordinator: #%d %s", d.CoordinatorID, d.CoordinatorHost)).Style(hintStyle, s.NoWrap(true))
		})
		ui.Row().Style(s.Width(s.Fill), s.Gap(space4), s.Wrap(true)).Children(func() {
			statBlock(tr("成员"), fmt.Sprintf("%d", len(d.Members)))
			statBlock(tr("分区"), fmt.Sprintf("%d", len(d.Partitions)))
			statBlock(tr("总积压 Lag"), formatCount(d.TotalLag))
			statBlock(tr("已提交 Offset 合计"), formatCount(d.TotalCurrent))
			statBlock(tr("Log End 合计"), formatCount(d.TotalEnd))
		})
		ui.Box().Style(s.Width(s.Fill), s.Height(1), s.Background(s.Palette.Border))
		heartbeatInline(st, gd, d.Group)
	})
}

func statBlock(label, value string) {
	ui.Column().Style(s.Gap(space0), s.Grow(1), s.MinWidth(96), s.NoShrink(true)).Children(func() {
		ui.Text(label).Style(hintStyle, s.NoWrap(true))
		ui.Text(value).Style(pageTitle, s.NoWrap(true))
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

func detailMembers(d *kafka.GroupDetail, open *ui.Signal[bool]) {
	if len(d.Members) == 0 {
		// Empty state collapses into a single compact line so the height goes
		// back to the partition lag table.
		ui.Row().Style(cardCol, s.Padding(space2, space3), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Label("card:members").Children(func() {
			ui.Text(fmt.Sprintf(tr("成员（%d）"), 0)).Style(cardTitle, s.NoWrap(true))
			ui.Text(tr("无活跃成员")).Style(hintStyle).Tooltip(tr("当前没有活跃成员（消费组可能处于 Empty 状态）。"))
		})
		return
	}
	diag := kafka.BuildGroupDiagnostics(d)
	diagFor := func(m kafka.GroupMember) kafka.GroupMemberDiagnostic {
		for _, md := range diag.MemberDiagnostics {
			if md.MemberID != "" && md.MemberID == m.MemberID {
				return md
			}
		}
		for _, md := range diag.MemberDiagnostics {
			if md.ClientID == m.ClientID && md.ClientHost == m.ClientHost {
				return md
			}
		}
		return kafka.GroupMemberDiagnostic{
			MemberID: m.MemberID, GroupInstanceID: m.GroupInstanceID,
			ClientID: m.ClientID, ClientHost: m.ClientHost,
			Static: strings.TrimSpace(m.GroupInstanceID) != "",
		}
	}
	// Collapsing keeps the header row only and trims the card padding so the
	// folded section stays a slim line instead of a tall empty card.
	ui.Column().Style(cardCol, s.Gap(space2),
		s.When(func() bool { return !open.Get() }, s.Gap(0), s.Padding(space2, space3))).Label("card:members").Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(fmt.Sprintf(tr("成员（%d）"), len(d.Members))).Style(cardTitle, s.NoWrap(true))
			collapseToggle(open, tr("展开或收起成员"), tr("展开或收起成员"))
		})
		ui.Show(open, func() {
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				gen := "-"
				if diag.GenerationID > 0 {
					gen = strconv.Itoa(int(diag.GenerationID))
				}
				assignor := strings.TrimSpace(diag.Assignor)
				if assignor == "" {
					assignor = "-"
				}
				pill(fmt.Sprintf(tr("Generation ID：%s"), gen), "")
				pill(fmt.Sprintf(tr("分配策略：%s"), assignor), "")
				pill(fmt.Sprintf(tr("静态 %d · 动态 %d"), diag.StaticMembers, diag.DynamicMembers), "")
				if diag.Cooperative {
					pill(tr("协作式重平衡"), "accent")
				} else if diag.Assignor != "" {
					pill(tr("主动式重平衡"), "")
				}
				if diag.MixedMembership {
					pill(tr("混合静态/动态成员"), "warning").Tooltip(tr("同一消费组同时存在静态成员（group.instance.id）与动态成员，重启或重平衡时容易发生成员抖动"))
				}
				if diag.IdleMembers > 0 {
					pill(fmt.Sprintf(tr("空闲成员 %d"), diag.IdleMembers), "warning")
				}
				if diag.AssignmentSkew > 1 {
					pill(fmt.Sprintf(tr("分区分配差 %d"), diag.AssignmentSkew), "warning").Tooltip(tr("成员已分配分区数的最大值与最小值之差；差值过大可能出现消费热点"))
				}
			})
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.Text(fmt.Sprintf(tr("分区分配：最少 %d · 最多 %d · 合计 %d"), diag.MinAssigned, diag.MaxAssigned, diag.TotalPartitions)).Style(hintStyle)
			})
			ui.Dynamic(func() {
				rows := len(d.Members)
				// Height follows the member count and caps at the detail row cap so
				// a large group scrolls inside the table instead of stretching.
				height := fitTableHeight(rows, 30, 1, fitCap(detailTableMaxRows, detailTableMaxRowsNarrow))
				ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(height)).Children(func() {
					cols := []ui.TableColumn{
						{Title: "Client ID", Width: 130},
						{Title: "group.instance.id", Width: 140},
						{Title: tr("Host"), Width: 106},
						{Title: tr("分配分区"), Width: 0},
						{Title: tr("分区"), Width: 48, Align: s.End},
						{Title: tr("成员 Lag"), Width: 78, Align: s.End},
						{Title: tr("最大分区 Lag"), Width: 96, Align: s.End},
						{Title: tr("类型"), Width: 54},
					}
					tbl := ui.Table(d.Members, func(m kafka.GroupMember) string { return m.MemberID }, cols, func(m kafka.GroupMember, col int) {
						md := diagFor(m)
						switch col {
						case 0:
							ui.Text(m.ClientID).Style(small, s.SingleLine(true)).Tooltip("Member ID: " + m.MemberID)
						case 1:
							instance := md.GroupInstanceID
							if instance == "" {
								instance = "-"
							}
							ui.Text(instance).Style(small, muted, s.SingleLine(true))
						case 2:
							ui.Text(m.ClientHost).Style(small, muted, s.NoWrap(true))
						case 3:
							ui.Text(assignmentsText(m)).Style(small, s.SingleLine(true))
						case 4:
							ui.Text(strconv.Itoa(md.AssignedPartitions)).Style(monoStyle, s.NoWrap(true))
						case 5:
							ui.Text(formatCount(md.TotalLag)).Style(monoStyle, s.NoWrap(true))
						case 6:
							tip := "-"
							if md.MaxLagTopic != "" {
								tip = fmt.Sprintf("%s-%d", md.MaxLagTopic, md.MaxLagPartition)
							}
							ui.Text(formatCount(md.MaxPartitionLag)).Style(monoStyle, s.NoWrap(true)).Tooltip(tip)
						case 7:
							if md.Static {
								ui.Text(tr("静态")).Style(tiny, muted, s.NoWrap(true))
							} else {
								ui.Text(tr("动态")).Style(tiny, muted, s.NoWrap(true))
							}
						}
					}).RowHeight(30).Label(tr("消费组成员")).Style(s.Grow(1), s.MinHeight(0))
					tbl.Rows.Selectable()
				})
			})
		})
	})
}

func detailLagTable(st *state.AppState, profileID string, gd *state.GroupsData, d *kafka.GroupDetail) {
	cardStyle := cardCol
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
		barBtn := secondaryBtn
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(fmt.Sprintf(tr("分区积压（%d）"), len(d.Partitions))).Style(cardTitle, s.NoWrap(true))
			ui.Text(tr("分区积压明细")).Style(hintStyle, s.Grow(1), s.MinWidth(60)).Tooltip(tr("导出包含各分区 Current / Log End / Lag 与导出时间，可用于估算消费完成时间"))
			// Actions stay grouped so a narrow window or long English labels
			// wrap the whole action bar onto a second line instead of
			// splitting individual buttons.
			ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true), s.Grow(0), s.NoShrink(true)).Children(func() {
				ui.Button(tr("保存 Lag 快照")).Style(barBtn).Disabled(func() bool { return len(d.Partitions) == 0 }).
					Tooltip(tr("保存当前分区积压作为基线；保存后可在“查看快照…”中对比明细、导出或清除")).OnClick(func() {
					st.SaveGroupLagSnapshotFor(ui.Current(), groupsPaneProfileID(st, profileID), d.Group)
				})
				ui.Button(tr("查看快照…")).Style(barBtn).Disabled(func() bool {
					return gd.LagSnapshots.Get()[d.Group] == nil
				}).Tooltip(tr("查看当前消费组的基线快照与当前 Lag 逐分区对比，可导出 JSON 或清除快照")).OnClick(func() {
					gd.SnapshotOpen.Set(true)
				})
				ui.Show(func() bool {
					return gd.LagSnapshots.Get()[d.Group] != nil
				}, func() {
					ui.Button(tr("清除快照")).Style(s.Of(barBtn, s.Of(ghostBtn))).Tooltip(tr("清除当前消费组的 Lag 基线")).OnClick(func() {
						st.ClearGroupLagSnapshotFor(groupsPaneProfileID(st, profileID), d.Group)
					})
				})
				ui.TextInput(gd.LagFilter).Placeholder(tr("模糊搜索 Topic / 分区 / Offset / 成员…")).Label(tr("模糊过滤分区积压")).
					Style(s.Width(230), s.MinHeight(26), s.FontSize(fs(fontBody)))
				ui.Button(tr("导出 JSON")).Style(barBtn).Disabled(func() bool { return len(d.Partitions) == 0 }).OnClick(func() {
					exportGroupLag(ui.Current(), d.Group, d, "json")
				})
				ui.Button(tr("导出 CSV")).Style(barBtn).Disabled(func() bool { return len(d.Partitions) == 0 }).OnClick(func() {
					exportGroupLag(ui.Current(), d.Group, d, "csv")
				})
			})
		})
		if topics := laggingTopics(d); len(topics) > 0 {
			ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.Text(tr("滞后 Topic")).Style(tiny, muted, s.NoShrink(true))
				for _, item := range topics {
					it := item
					ui.Button(fmt.Sprintf("%s · %d", it.Topic, it.Lag)).
						Label(tr("查看滞后 Topic ") + it.Topic).
						Tooltip(fmt.Sprintf(tr("打开 Topic %s 的消息浏览（该消费组在此 Topic 积压 %d）"), it.Topic, it.Lag)).
						Style(chipBtn).OnClick(func() {
						pid := profileID
						if pid == "" {
							pid = st.ActiveProfileID.Peek()
						}
						c := ui.Current()
						st.OpenTopicTabFor(c, pid, it.Topic)
						if tab, ok := st.TabByID(st.ActiveTabID.Peek()); ok && tab.Kind == state.TabTopic && tab.Topic == it.Topic {
							if td := st.TopicDataFor(tab.ID, tab.Topic); td != nil && td.SubTab != nil {
								td.SubTab.Set(state.SubTabMessages)
							}
							requestSidebarLocate(st, pid, state.TabTopic, it.Topic)
						}
					})
				}
			})
		}
		ui.Dynamic(func() {
			snap := gd.LagSnapshots.Get()[d.Group]
			if snap == nil {
				ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
					pill(tr("基线：未设置"), "")
					ui.Text(tr("保存 Lag 快照后可对比 Lag Δ")).Style(hintStyle)
				})
				return
			}
			delta := snap.TotalDelta(d.TotalLag)
			ui.Column().Style(s.Width(s.Fill), s.Gap(space0)).Children(func() {
				ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
					pill(tr("Lag 基线"), "accent")
					ui.Text(fmt.Sprintf(tr("保存于 %s · 基线总 Lag %d · 当前 %d"), formatTime(snap.SavedAt), snap.TotalLag, d.TotalLag)).Style(hintStyle)
					pill(fmt.Sprintf(tr("总 Lag Δ %+d"), delta), lagDeltaTone(delta))
				})
				ui.Text(tr("Δ = 当前 − 基线")).Style(hintStyle).Tooltip(tr("表中“Lag Δ”= 当前 Lag − 基线 Lag（正数表示积压增长）；点击“查看快照…”可查看逐分区基线明细、导出 JSON 或清除基线。"))
			})
		})
		if len(d.Partitions) == 0 {
			ui.Text(tr("该消费组没有已提交的位点记录。")).Style(hintStyle)
			return
		}
		tableHeight := func() float32 {
			return fitTableHeight(len(filtered.Get()), 30, 1, fitCap(detailTableMaxRows, detailTableMaxRowsNarrow))
		}
		ui.Show(func() bool { return len(filtered.Get()) == 0 }, func() {
			ui.Box().Style(s.Width(s.Fill), s.Padding(space3, space2), s.Radius(radiusMd),
				s.Background(s.Palette.Background)).Children(func() {
				ui.Text(tr("没有匹配的分区积压")).Style(hintStyle)
			})
		})
		ui.Show(func() bool { return len(filtered.Get()) > 0 }, func() {
			// The lag baseline is read inside a Dynamic so the delta column
			// re-renders as soon as a snapshot is saved or cleared.
			ui.Dynamic(func() {
				snap := gd.LagSnapshots.Get()[d.Group]
				ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(tableHeight())).Children(func() {
					cols := []ui.TableColumn{
						{Title: "Topic", Width: 0},
						{Title: "Partition", Width: 88, Align: s.End},
						{Title: "Current Offset", Width: 130, Align: s.End},
						{Title: "Log End Offset", Width: 140, Align: s.End},
						{Title: "Lag", Width: 80, Align: s.End},
						{Title: "Lag Δ", Width: 96, Align: s.End},
						{Title: tr("消费成员"), Width: 220},
					}
					tbl := ui.Table(filtered, func(p kafka.GroupPartitionLag) string {
						return fmt.Sprintf("%s-%d", p.Topic, p.Partition)
					}, cols, func(p kafka.GroupPartitionLag, col int) {
						numStyle := s.Of(monoStyle, s.NoWrap(true))
						switch col {
						case 0:
							rowKey := fmt.Sprintf("%s-%d", p.Topic, p.Partition)
							ui.Text(p.Topic).Style(small, s.SingleLine(true), s.When(func() bool {
								return gd.LagSelected != nil && gd.LagSelected.Get() == rowKey
							}, s.TextColor(s.Palette.Accent), s.FontWeight(s.Medium))).Tooltip(p.Topic)
						case 1:
							ui.Textf("%d", p.Partition).Style(numStyle)
						case 2:
							if p.Current < 0 {
								ui.Text(tr("未提交")).Style(s.Of(monoStyle, s.NoWrap(true), s.TextColor(s.Palette.TextMuted), s.Italic(true)))
							} else {
								ui.Textf("%d", p.Current).Style(numStyle)
							}
						case 3:
							ui.Textf("%d", p.LogEnd).Style(numStyle)
						case 4:
							if p.Error != "" {
								ui.Text("ERR").Style(s.Of(numStyle, s.TextColor(s.Palette.Danger)))
							} else if p.Lag > 0 {
								ui.Textf("%d", p.Lag).Style(
									s.Of(numStyle, s.FontWeight(s.Medium)),
									s.When(func() bool { return p.Lag >= st.Prefs.Get().EffectiveLagWarnThreshold() },
										s.TextColor(s.Palette.Warning)),
								)
							} else {
								ui.Text("0").Style(s.Of(numStyle, s.TextColor(s.Palette.TextMuted)))
							}
						case 5:
							if snap == nil {
								ui.Text("—").Style(s.Of(numStyle, s.TextColor(s.Palette.TextMuted)))
							} else if delta, ok := snap.Delta(p.Topic, p.Partition, p.Lag); !ok {
								ui.Text(tr("新增")).Style(s.Of(numStyle, s.TextColor(s.Palette.TextMuted)))
							} else if delta > 0 {
								ui.Textf("%+d", delta).Style(s.Of(numStyle, s.FontWeight(s.Medium), s.TextColor(s.Palette.Warning)))
							} else if delta < 0 {
								ui.Textf("%+d", delta).Style(s.Of(numStyle, s.TextColor(s.Palette.Success)))
							} else {
								ui.Text("0").Style(s.Of(numStyle, s.TextColor(s.Palette.TextMuted)))
							}
						case 6:
							if p.ClientID != "" {
								member := p.ClientID + " @ " + p.ClientHost
								ui.Text(member).Style(small, s.SingleLine(true)).Tooltip(member)
							} else {
								ui.Text("-").Style(small, muted)
							}
						}
					}).RowHeight(30).Label(tr("分区积压")).Style(s.Grow(1), s.MinHeight(0))
					if snap == nil {
						tbl.HeaderCell(func(cell ui.Element, col int) {
							if col == 5 {
								cell.Style(s.TextColor(s.Palette.TextMuted), s.Opacity(0.55))
							}
						})
					}
					tbl.Rows.Selectable()
					if gd.LagSelected != nil {
						table := tbl
						ui.Watch(gd.LagSelected.Get, func(key, prev string) {
							if key == "" {
								return
							}
							for i, pl := range filtered.Peek() {
								if fmt.Sprintf("%s-%d", pl.Topic, pl.Partition) == key {
									idx := i
									ui.AfterFrame(func() { table.Rows.ScrollTo(idx, s.Start) })
									break
								}
							}
						})
					}
				})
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

func detailResetPanel(st *state.AppState, profileID string, gd *state.GroupsData, group string, confirmReset *ui.Signal[*resetConfirm], resetErr *ui.Signal[string]) {
	p, _ := groupsProfile(st, profileID)
	readOnly := p.ReadOnly
	ui.Column().Style(cardCol, s.Gap(space2)).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("修改消费组 Offset")).Style(cardTitle)
			pill(tr("高风险操作"), "danger")
			ui.Dynamic(func() { pill(resetModeLabel(gd.ResetMode.Get()), "accent") })
		})
		ui.Text(tr("确认弹窗会列出目标位点；写入前请停止消费者")).Style(hintStyle).
			Tooltip(tr("修改会直接改写该消费组已提交的位点。请先停止消费组内所有消费者；确认弹窗会列出受影响分区与每个分区的目标位点。选择“逐分区指定 Offset”可为每个分区填写不同的目标 Offset。"))
		ui.Show(func() bool { return readOnly }, func() {
			ui.Text(tr("只读模式 · 已禁用")).Style(hintStyle).Tooltip(tr("只读模式已开启：修改消费组 Offset 已禁用"))
		})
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
			ui.Button(tr("修改 Offset…")).Style(primaryDanger).Disabled(func() bool { return gd.Resetting.Get() || readOnly }).OnClick(func() {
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
					ui.Column().Style(s.Gap(space1)).Children(func() {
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
			ui.Text(tr("最近一次修改结果")).Style(cardTitle)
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

// snapshotRow is one row of the lag snapshot comparison dialog: the baseline
// lag saved for a partition, its current lag (when the partition still exists)
// and the delta between them.
type snapshotRow struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	HasBase   bool   `json:"has_base"`
	BaseLag   int64  `json:"baseline_lag"`
	HasCur    bool   `json:"has_current"`
	CurLag    int64  `json:"current_lag"`
	Delta     int64  `json:"delta"`
	Status    string `json:"status"` // unchanged | grown | shrunk | new | gone
}

// buildSnapshotRows merges a baseline snapshot with the currently loaded group
// detail into a sorted per-partition comparison.
func buildSnapshotRows(snap *kafka.GroupLagSnapshot, detail *kafka.GroupDetail) []snapshotRow {
	if snap == nil {
		return nil
	}
	byKey := map[string]*snapshotRow{}
	order := []string{}
	keyOf := func(topic string, part int32) string {
		return fmt.Sprintf("%s-%d", topic, part)
	}
	for _, pl := range snap.Partitions {
		k := keyOf(pl.Topic, pl.Partition)
		byKey[k] = &snapshotRow{Topic: pl.Topic, Partition: pl.Partition, HasBase: true, BaseLag: pl.Lag}
		order = append(order, k)
	}
	if detail != nil && detail.Group == snap.Group {
		for _, pl := range detail.Partitions {
			k := keyOf(pl.Topic, pl.Partition)
			row, ok := byKey[k]
			if !ok {
				row = &snapshotRow{Topic: pl.Topic, Partition: pl.Partition}
				byKey[k] = row
				order = append(order, k)
			}
			row.HasCur = true
			row.CurLag = pl.Lag
		}
	}
	out := make([]snapshotRow, 0, len(order))
	for _, k := range order {
		row := *byKey[k]
		switch {
		case row.HasBase && row.HasCur:
			row.Delta = row.CurLag - row.BaseLag
			switch {
			case row.Delta > 0:
				row.Status = "grown"
			case row.Delta < 0:
				row.Status = "shrunk"
			default:
				row.Status = "unchanged"
			}
		case row.HasCur:
			row.Status = "new"
		default:
			row.Status = "gone"
		}
		out = append(out, row)
	}
	slices.SortFunc(out, func(a, b snapshotRow) int {
		if a.Topic != b.Topic {
			return strings.Compare(a.Topic, b.Topic)
		}
		return int(a.Partition - b.Partition)
	})
	return out
}

// snapshotDialog is the active-profile convenience wrapper for legacy tests.
func snapshotDialog(st *state.AppState, gd *state.GroupsData) {
	snapshotDialogFor(st, "", gd)
}

// snapshotDialogFor shows the baseline vs current comparison of the selected
// consumer group's saved lag snapshot, bound to one profile for its actions.
func snapshotDialogFor(st *state.AppState, profileID string, gd *state.GroupsData) {
	targetProfileID := groupsPaneProfileID(st, profileID)
	appDialog(gd.SnapshotOpen, st, func(panel ui.Element) {
		panel.Label(tr("Lag 快照对比"))
		panel.Style(s.Width(780), s.MaxWidth(900), s.MaxHeight(720), s.Padding(space4), s.Gap(space3))
		c := ui.Current()
		ui.Dynamic(func() {
			group := gd.SelectedGroup.Get()
			snap := gd.LagSnapshots.Get()[group]
			var history []*kafka.GroupLagSnapshot
			if gd.LagHistory != nil {
				history = gd.LagHistory.Get()[group]
			}
			detail := gd.Detail.Get()
			ui.Text(tr("Lag 快照对比")).Style(pageTitle)
			if snap == nil {
				ui.Text(tr("暂无 Lag 快照")).Style(hintStyle).
					Tooltip(tr("关闭此窗口后点击“保存 Lag 快照”，即可把当前各分区积压记录为基线，之后可在此对比 Lag 变化。"))
				ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
					ui.Button(tr("关闭")).Style(secondaryBtn).OnClick(func() { gd.SnapshotOpen.Set(false) })
				})
				return
			}
			if len(history) == 0 {
				history = []*kafka.GroupLagSnapshot{snap}
			}
			var curTotal int64
			if detail != nil && detail.Group == group {
				curTotal = detail.TotalLag
			}
			delta := snap.TotalDelta(curTotal)
			ui.Text(fmt.Sprintf(tr("消费组 %s · 保存于 %s"), group, formatTime(snap.SavedAt))).Style(hintStyle)
			ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				pill(tr("Lag 基线"), "accent")
				ui.Text(fmt.Sprintf(tr("基线总 Lag %d · 当前总 Lag %d"), snap.TotalLag, curTotal)).Style(small)
				pill(fmt.Sprintf(tr("总 Lag Δ %+d"), delta), lagDeltaTone(delta))
			})
			// Write / consume rate and catch-up ETA derived from all saved
			// snapshots of this group.
			keep := st.Prefs.Get().EffectiveLagSnapshotKeep()
			rate := kafka.AnalyzeGroupSnapshots(history, curTotal)
			ui.Column().Style(s.Width(s.Fill), s.Padding(space2, space3), s.Gap(space1), s.Radius(radiusMd),
				s.Background(s.Palette.Background)).Children(func() {
				ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
					ui.Text(tr("写入 / 消费速率与追平估算")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.NoWrap(true))
					pill(fmt.Sprintf(tr("快照 %d / %d 份"), len(history), keep), "")
				})
				if rate.Samples < 2 || !rate.CatchUpKnown {
					ui.Text(fmt.Sprintf(tr("快照 %d / %d · 至少 2 份估算速率"), len(history), keep)).Style(hintStyle, s.Width(s.Fill))
				} else {
					ui.Text(fmt.Sprintf(tr("写入 %.1f 条/秒 · 消费 %.1f 条/秒 · 净追赶 %+.1f 条/秒（统计区间 %s）"),
						rate.ProduceRate, rate.ConsumeRate, rate.NetRate, formatDurationSeconds(int64(rate.DurationSecs)))).Style(small, s.NoWrap(true))
					etaText := tr("按当前速率无法追平积压")
					switch {
					case rate.CurrentLag <= 0:
						etaText = tr("当前没有积压")
					case rate.ETASeconds >= 0:
						etaText = fmt.Sprintf(tr("预计追平时间：%s（当前 Lag %d）"), formatDurationSeconds(rate.ETASeconds), rate.CurrentLag)
					}
					ui.Text(etaText).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.NoWrap(true))
				}
				ui.Text(tr("快照历史（最早 → 最新）")).Style(tiny, muted, s.NoWrap(true))
				rowsShown := 0
				for i := len(history) - 1; i >= 0; i-- {
					sn := history[i]
					if sn == nil {
						continue
					}
					rowsShown++
					if rowsShown > 6 {
						break
					}
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						ui.Text(formatTime(sn.SavedAt)).Style(s.Of(monoStyle, s.NoWrap(true), tiny))
						ui.Text(fmt.Sprintf(tr("总 Lag %d · 已提交 %d · Log End %d"), sn.TotalLag, sn.CommittedTotal(), sn.LogEndTotal())).Style(tiny, muted, s.NoWrap(true))
					})
				}
			})
			ui.Text(tr("Δ = 当前 − 基线 · 不修改 Kafka 数据")).Style(hintStyle).
				Tooltip(tr("“基线”为最新一次保存快照时各分区的 Lag，“当前”为最新一次刷新详情后的 Lag，“Δ”= 当前 − 基线（正数表示积压增长）。保存或清除快照都不会修改 Kafka 数据。"))
			rows := buildSnapshotRows(snap, detail)
			ui.Dynamic(func() {
				snapHeight := fitRowsHeight(len(rows), 1, fitCap(8, 5), 28, 40, 80)
				ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(snapHeight)).Children(func() {
					ui.ScrollView().Style(s.Width(s.Fill), s.Height(s.Fill), s.Padding(space2)).Children(func() {
						ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Padding(space1, space2)).Children(func() {
							gridCell("Topic", 0, true)
							gridCell("Partition", 74, true)
							gridCell(tr("基线 Lag"), 100, true)
							gridCell(tr("当前 Lag"), 100, true)
							gridCell("Lag Δ", 90, true)
							gridCell(tr("状态"), 96, true)
						})
						if len(rows) == 0 {
							ui.Text(tr("快照中没有分区记录")).Style(hintStyle, s.Padding(space2))
						}
						for _, row := range rows {
							ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Padding(space1, space2)).Children(func() {
								gridCell(row.Topic, 0, false)
								gridCell(fmt.Sprintf("%d", row.Partition), 74, false)
								base := "—"
								if row.HasBase {
									base = fmt.Sprintf("%d", row.BaseLag)
								}
								gridCell(base, 100, false)
								cur := "—"
								if row.HasCur {
									cur = fmt.Sprintf("%d", row.CurLag)
								}
								gridCell(cur, 100, false)
								switch {
								case row.Status == "new":
									ui.Text(tr("新增")).Style(small, muted, s.Width(90), s.NoShrink(true))
								case row.Status == "gone":
									ui.Text("—").Style(small, muted, s.Width(90), s.NoShrink(true))
								case row.Delta > 0:
									ui.Textf("%+d", row.Delta).Style(small, s.Width(90), s.NoShrink(true), s.FontWeight(s.Medium), s.TextColor(s.Palette.Warning))
								case row.Delta < 0:
									ui.Textf("%+d", row.Delta).Style(small, s.Width(90), s.NoShrink(true), s.TextColor(s.Palette.Success))
								default:
									ui.Text("0").Style(small, muted, s.Width(90), s.NoShrink(true))
								}
								status := "-"
								switch row.Status {
								case "new":
									status = tr("新增分区")
								case "gone":
									status = tr("分区已消失")
								case "grown":
									status = tr("积压增加")
								case "shrunk":
									status = tr("积压减少")
								case "unchanged":
									status = tr("持平")
								}
								ui.Text(status).Style(small, muted, s.Width(96), s.NoShrink(true))
							})
						}
					})
				})
			})
			ui.Row().Style(s.Justify(s.End), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.Button(tr("导出快照 JSON")).Style(secondaryBtn).Tooltip(tr("导出该快照的基线与当前对比明细（JSON）")).OnClick(func() {
					exportLagSnapshot(c, snap, curTotal, rows)
				})
				ui.Button(tr("清除快照")).Style(dangerBtn).OnClick(func() {
					st.ClearGroupLagSnapshotFor(targetProfileID, group)
					gd.SnapshotOpen.Set(false)
				})
				ui.Button(tr("关闭")).Style(secondaryBtn).OnClick(func() { gd.SnapshotOpen.Set(false) })
			})
		})
	})
}

// formatDurationSeconds renders a duration in seconds as a compact Chinese /
// English friendly string (days / hours / minutes / seconds).
func formatDurationSeconds(sec int64) string {
	if sec < 0 {
		return "—"
	}
	if sec < 60 {
		return fmt.Sprintf("%d 秒", sec)
	}
	d := sec / 86400
	h := (sec % 86400) / 3600
	m := (sec % 3600) / 60
	s := sec % 60
	switch {
	case d > 0:
		if h > 0 {
			return fmt.Sprintf("%d 天 %d 小时", d, h)
		}
		return fmt.Sprintf("%d 天", d)
	case h > 0:
		if m > 0 {
			return fmt.Sprintf("%d 小时 %d 分钟", h, m)
		}
		return fmt.Sprintf("%d 小时", h)
	default:
		if s > 0 {
			return fmt.Sprintf("%d 分 %d 秒", m, s)
		}
		return fmt.Sprintf("%d 分钟", m)
	}
}

// snapshotExport is the JSON document written by "导出快照 JSON".
type snapshotExport struct {
	Group         string        `json:"group"`
	SavedAt       string        `json:"saved_at"`
	SavedAtUnixMs int64         `json:"saved_at_unix_ms"`
	BaselineTotal int64         `json:"baseline_total_lag"`
	CurrentTotal  int64         `json:"current_total_lag"`
	TotalDelta    int64         `json:"total_delta"`
	Partitions    []snapshotRow `json:"partitions"`
}

// exportLagSnapshot saves a snapshot comparison as pretty-printed JSON.
func exportLagSnapshot(c *ui.Context, snap *kafka.GroupLagSnapshot, curTotal int64, rows []snapshotRow) {
	doc := snapshotExport{
		Group:         snap.Group,
		SavedAt:       formatTime(snap.SavedAt),
		SavedAtUnixMs: snap.SavedAt,
		BaselineTotal: snap.TotalLag,
		CurrentTotal:  curTotal,
		TotalDelta:    snap.TotalDelta(curTotal),
		Partitions:    rows,
	}
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		c.AddToast(ui.Toast{Title: tr("导出失败"), Description: err.Error(), Type: "error"})
		return
	}
	go func() {
		path, derr := mygo.Dialog.Save(mygo.SaveDialogOptions{
			Title:       tr("导出 Lag 快照"),
			DefaultPath: fmt.Sprintf("%s-lag-snapshot.json", sanitizeFilename(snap.Group)),
		})
		if derr != nil || path == "" {
			return
		}
		werr := writePrivateFile(path, data)
		c.Post(func() {
			if werr != nil {
				c.AddToast(ui.Toast{Title: tr("导出失败"), Description: werr.Error(), Type: "error"})
				return
			}
			c.Toast(fmt.Sprintf(tr("已导出 Lag 快照到 %s"), path))
		})
	}()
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
		werr := writePrivateFile(path, data)
		c.Post(func() {
			if werr != nil {
				c.AddToast(ui.Toast{Title: tr("导出失败"), Description: werr.Error(), Type: "error"})
				return
			}
			c.Toast(fmt.Sprintf(tr("已导出 %d 条分区积压到 %s"), len(d.Partitions), path))
		})
	}()
}
