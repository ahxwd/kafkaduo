// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// ReassignData is the per-profile reactive state of the partition reassignment
// workspace. Each connection owns its own instance, so several clusters can
// have independent plans, drafts and polling progress at the same time.
type ReassignData struct {
	// Topic is the topic context of the reassignment workspace (may be empty
	// before a context topic is chosen).
	Topic   *ui.Signal[string]
	Plan    *ui.Signal[*kafka.ReassignPlan]
	Loading *ui.Signal[bool]
	Loaded  *ui.Signal[bool]
	Err     *ui.Signal[string]

	// Targets holds the per-partition replica draft; partitions missing from
	// the map keep their current replicas.
	Targets    *ui.Signal[map[int32][]int32]
	Preview    *ui.Signal[*kafka.ReassignPreview]
	PreviewErr *ui.Signal[string]

	Executing *ui.Signal[bool]
	Canceling *ui.Signal[bool]
	// Result carries the last successful execute / cancel notice; Err carries
	// the last failure (including guard rejections).
	Result *ui.Signal[string]

	Progress    *ui.Signal[[]kafka.ReassignmentProgress]
	ProgressErr *ui.Signal[string]
	Polling     *ui.Signal[bool]

	// gen discards stale plan loads; pollGen discards stale poll callbacks and
	// cancels the pending polling timer; opGen discards execute / cancel
	// callbacks after the tab closes, the connection resets or WSClock evicts
	// the workspace.
	gen      int
	pollGen  int
	opGen    int
	pollStop func()
}

func reassignTargetsEqual(a, b map[int32][]int32) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		bv, ok := b[k]
		if !ok || !slices.Equal(v, bv) {
			return false
		}
	}
	return true
}

func newReassignData() *ReassignData {
	return &ReassignData{
		Topic:       ui.NewSignal(""),
		Plan:        ui.NewSignal[*kafka.ReassignPlan](nil),
		Loading:     ui.NewSignal(false),
		Loaded:      ui.NewSignal(false),
		Err:         ui.NewSignal(""),
		Targets:     ui.NewSignalFunc(map[int32][]int32{}, reassignTargetsEqual),
		Preview:     ui.NewSignal[*kafka.ReassignPreview](nil),
		PreviewErr:  ui.NewSignal(""),
		Executing:   ui.NewSignal(false),
		Canceling:   ui.NewSignal(false),
		Result:      ui.NewSignal(""),
		Progress:    ui.NewSignalFunc([]kafka.ReassignmentProgress{}, nil),
		ProgressErr: ui.NewSignal(""),
		Polling:     ui.NewSignal(false),
	}
}

func (rd *ReassignData) stopPoll() {
	if rd == nil {
		return
	}
	rd.pollGen++
	if rd.pollStop != nil {
		rd.pollStop()
		rd.pollStop = nil
	}
	if rd.Polling != nil {
		rd.Polling.Set(false)
	}
}

func (rd *ReassignData) clearDraft() {
	if rd == nil {
		return
	}
	rd.Targets.Set(map[int32][]int32{})
	rd.Preview.Set(nil)
	rd.PreviewErr.Set("")
}

func resetReassignData(rd *ReassignData) {
	if rd == nil {
		return
	}
	rd.gen++
	rd.opGen++
	rd.stopPoll()
	rd.Topic.Set("")
	rd.Plan.Set(nil)
	rd.Loading.Set(false)
	rd.Loaded.Set(false)
	rd.Err.Set("")
	rd.Targets.Set(map[int32][]int32{})
	rd.Preview.Set(nil)
	rd.PreviewErr.Set("")
	rd.Executing.Set(false)
	rd.Canceling.Set(false)
	rd.Result.Set("")
	rd.Progress.Set(nil)
	rd.ProgressErr.Set("")
}

// Reassigns returns the reassignment state of the active profile, falling
// back to a shared instance when no profile is selected.
func (s *AppState) Reassigns() *ReassignData {
	id := s.ActiveProfileID.Peek()
	if id == "" {
		if s.reassignData == nil {
			s.reassignData = newReassignData()
		}
		return s.reassignData
	}
	return s.Runtime(id).Reassign
}

// OpenReassignTab opens (or focuses) the partition reassignment tab of the
// active profile with an optional topic context. Entry points: the Topic
// detail partitions pane, the sidebar Topic context menu and the overview
// health diagnostic strip.
func (s *AppState) OpenReassignTab(c *ui.Context, topic string) {
	p, ok := s.connectedActiveProfile()
	if !ok {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先连接集群"), Description: tr("在左侧选择一个连接并点击“连接”")})
		}
		return
	}
	s.OpenReassignTabFor(c, p.ID, topic)
}

// OpenReassignTabFor opens (or focuses) the reassignment tab of one connected
// profile and loads the plan for topic when one is given.
func (s *AppState) OpenReassignTabFor(c *ui.Context, profileID, topic string) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先连接集群"), Description: tr("在左侧选择一个连接并点击“连接”")})
		}
		return
	}
	s.ActivateProfile(c, p.ID)
	s.SettingsOpen.Set(false)
	if s.GovernanceOpen != nil {
		s.GovernanceOpen.Set(false)
	}
	_, created := s.ensureSingletonTab(TabReassign, p.ID, "reassign:"+p.ID, tr("分区副本重分配"))
	rd := s.Runtime(p.ID).Reassign
	// While an execute / cancel request is in flight its topic context is
	// locked: switching contexts would hide the operation's outcome and start
	// a conflicting load.
	if rd.Executing.Peek() || rd.Canceling.Peek() {
		return
	}
	topic = strings.TrimSpace(topic)
	if topic != "" {
		// Switching context reloads the plan and discards the previous draft.
		// Re-focusing the tab for the same already-loaded topic keeps the
		// in-progress draft and preview intact; explicit reloads go through
		// ReloadReassign / the refresh button.
		alreadyFocused := rd.Loaded.Peek() && rd.Plan.Peek() != nil && rd.Topic.Peek() == topic
		if !alreadyFocused && !(rd.Loading.Peek() && rd.Topic.Peek() == topic) {
			s.loadReassignPlanFor(c, p.ID, topic, true, true)
		}
		return
	}
	if rd.Plan.Peek() == nil && !rd.Loading.Peek() {
		if t := strings.TrimSpace(rd.Topic.Peek()); t != "" {
			s.loadReassignPlanFor(c, p.ID, t, created || !rd.Loaded.Peek(), true)
		}
	}
}

// SetReassignTopic switches the context topic of a profile's reassignment
// workspace and loads its plan. It backs the topic selector in the tab.
func (s *AppState) SetReassignTopic(c *ui.Context, profileID, topic string) {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return
	}
	rd := s.Runtime(profileID).Reassign
	if rd.Executing.Peek() || rd.Canceling.Peek() {
		return
	}
	if rd.Loading.Peek() && rd.Topic.Peek() == topic {
		return
	}
	s.loadReassignPlanFor(c, profileID, topic, true, true)
}

// ReloadReassign refreshes the current topic's plan, discarding the draft.
// When the reloaded plan contains in-flight reassignments polling is armed so
// the progress list keeps updating after a manual refresh.
func (s *AppState) ReloadReassign(c *ui.Context, profileID string) {
	rd := s.Runtime(profileID).Reassign
	if rd.Executing.Peek() || rd.Canceling.Peek() {
		return
	}
	topic := strings.TrimSpace(rd.Topic.Peek())
	if topic == "" {
		return
	}
	s.loadReassignPlanFor(c, profileID, topic, true, true)
}

// loadReassignPlanFor loads the reassignment plan of one profile. resetDraft
// clears the draft and notices (manual open/refresh); startPoll starts
// progress polling when the plan already contains in-flight reassignments.
func (s *AppState) loadReassignPlanFor(c *ui.Context, profileID, topic string, resetDraft, startPoll bool) {
	if c == nil {
		return
	}
	p, ok := s.connectedProfile(profileID)
	if !ok {
		return
	}
	rd := s.Runtime(profileID).Reassign
	rd.stopPoll()
	rd.gen++
	gen := rd.gen
	if resetDraft {
		rd.clearDraft()
		rd.Result.Set("")
		rd.Err.Set("")
		rd.ProgressErr.Set("")
		rd.Progress.Set(nil)
	} else {
		rd.clearDraft()
	}
	rd.Loading.Set(true)
	rd.Topic.Set(topic)
	s.Debugf("reassign", tr("加载重分配计划 %s：%s"), p.Name, topic)
	s.RunProfileAsync(c, profileID, 30*time.Second, func(ctx context.Context) (*kafka.ReassignPlan, error) {
		return kafka.CollectReassignPlan(ctx, p, topic)
	}, func(plan *kafka.ReassignPlan, err error) {
		if rd.gen != gen {
			return
		}
		rd.Loading.Set(false)
		if err != nil {
			msg := kafka.FriendlyError(err)
			rd.Err.Set(msg)
			rd.Plan.Set(nil)
			rd.Loaded.Set(false)
			s.Debugf("reassign", tr("加载重分配计划失败：%s"), msg)
			return
		}
		rd.Plan.Set(plan)
		rd.Loaded.Set(true)
		rd.Err.Set("")
		if len(plan.Active) > 0 {
			rd.Progress.Set(plan.Active)
			if startPoll {
				s.startReassignPoll(c, profileID)
			}
		} else {
			rd.Progress.Set(nil)
			rd.ProgressErr.Set("")
		}
		s.Debugf("reassign", tr("加载重分配计划成功：%s，%d 个分区，%d 个进行中"), topic, len(plan.Partitions), len(plan.Active))
	})
}

// ToggleReassignTarget toggles one broker in the target replica list of one
// partition in the draft, then recomputes the change preview. Partitions with
// an in-flight reassignment cannot be edited.
func (s *AppState) ToggleReassignTarget(profileID string, partition, broker int32) {
	rd := s.Runtime(profileID).Reassign
	plan := rd.Plan.Peek()
	if plan == nil || rd.Executing.Peek() || rd.Canceling.Peek() {
		return
	}
	pa, ok := plan.Partition(partition)
	if !ok {
		return
	}
	if _, active := plan.ActiveFor(partition); active {
		rd.PreviewErr.Set(fmt.Sprintf(tr("分区 %d 正在进行重分配，不能修改目标副本"), partition))
		return
	}
	cur := rd.Targets.Peek()
	base := pa.Replicas
	if t, ok := cur[partition]; ok {
		base = t
	}
	next := make([]int32, 0, len(base)+1)
	found := false
	for _, id := range base {
		if id == broker {
			found = true
			continue
		}
		next = append(next, id)
	}
	if !found {
		next = append(next, broker)
	}
	cp := make(map[int32][]int32, len(cur))
	for k, v := range cur {
		cp[k] = append([]int32(nil), v...)
	}
	if slices.Equal(next, pa.Replicas) {
		delete(cp, partition)
	} else {
		cp[partition] = next
	}
	rd.Targets.Set(cp)
	s.recomputeReassignPreview(rd)
}

// SetReassignTargets replaces the whole draft atomically (used by tests and
// bulk reset helpers) and recomputes the preview.
func (s *AppState) SetReassignTargets(profileID string, targets map[int32][]int32) {
	rd := s.Runtime(profileID).Reassign
	cp := make(map[int32][]int32, len(targets))
	for k, v := range targets {
		cp[k] = append([]int32(nil), v...)
	}
	rd.Targets.Set(cp)
	s.recomputeReassignPreview(rd)
}

// ResetReassignTargets discards the draft and its preview.
func (s *AppState) ResetReassignTargets(profileID string) {
	rd := s.Runtime(profileID).Reassign
	rd.clearDraft()
	rd.Result.Set("")
}

func (s *AppState) recomputeReassignPreview(rd *ReassignData) {
	plan := rd.Plan.Peek()
	if plan == nil {
		rd.Preview.Set(nil)
		return
	}
	pv, err := kafka.BuildReassignPreview(plan, rd.Targets.Peek())
	if err != nil {
		rd.Preview.Set(nil)
		rd.PreviewErr.Set(err.Error())
		return
	}
	rd.PreviewErr.Set("")
	rd.Preview.Set(pv)
}

func summarizeReassignResults(results []kafka.ReassignResult) (int, []string) {
	ok := 0
	var failures []string
	for _, r := range results {
		if r.OK {
			ok++
			continue
		}
		msg := r.Err
		if msg == "" {
			msg = tr("未知错误")
		}
		failures = append(failures, fmt.Sprintf(tr("分区 %d：%s"), r.Partition, msg))
	}
	return ok, failures
}

func (s *AppState) guardReassignProd(c *ui.Context, p kafka.ClusterProfile, rd *ReassignData, topic, typed string) bool {
	if !p.RequiresTypedConfirm(kafka.WriteReassignPartitions) {
		return true
	}
	if strings.TrimSpace(typed) == topic {
		return true
	}
	msg := fmt.Sprintf(tr("生产环境需要输入 Topic 名称“%s”以确认"), topic)
	rd.Err.Set(msg)
	if c != nil {
		c.AddToast(ui.Toast{Title: tr("需要二次确认"), Description: msg, Type: "error"})
	}
	return false
}

// ExecuteReassign applies the validated preview of one profile. It enforces
// the read-only guard first (a blocked call never reaches the broker and
// records an inline error), then requires the typed topic name for prod
// profiles, then calls the Kafka admin API. On completion it refreshes the
// plan and starts progress polling.
func (s *AppState) ExecuteReassign(c *ui.Context, profileID, typed string) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		return
	}
	rd := s.Runtime(profileID).Reassign
	if s.writeBlocked(c, p, kafka.WriteReassignPartitions) {
		rd.Err.Set(tr("只读模式已开启，禁止执行副本重分配"))
		s.Debugf("reassign", tr("只读模式阻止重分配：连接=%s"), p.Name)
		return
	}
	topic := strings.TrimSpace(rd.Topic.Peek())
	if topic == "" {
		rd.Err.Set(tr("请先选择 Topic"))
		return
	}
	if !s.guardReassignProd(c, p, rd, topic, typed) {
		return
	}
	pv := rd.Preview.Peek()
	if pv == nil || !pv.HasChanges() {
		rd.Err.Set(tr("没有待执行的重分配变更"))
		return
	}
	if rd.Executing.Peek() || rd.Canceling.Peek() {
		return
	}
	rd.opGen++
	opGen := rd.opGen
	rd.Executing.Set(true)
	rd.Err.Set("")
	rd.Result.Set("")
	rd.PreviewErr.Set("")
	changes := append([]kafka.ReassignChange(nil), pv.Changes...)
	endWork := s.BeginMemoryWork(profileID, "reassign")
	s.Debugf("reassign", tr("执行重分配 %s：%d 个分区"), topic, len(changes))
	s.RunProfileAsync(c, profileID, 60*time.Second, func(ctx context.Context) ([]kafka.ReassignResult, error) {
		return kafka.ApplyReassign(ctx, p, topic, changes)
	}, func(results []kafka.ReassignResult, err error) {
		endWork()
		if rd.opGen != opGen {
			return
		}
		rd.Executing.Set(false)
		reassignDetail := fmt.Sprintf("partitions=%d", len(changes))
		if err != nil {
			msg := kafka.FriendlyError(err)
			rd.Err.Set(msg)
			s.auditWrite(p, string(kafka.WriteReassignPartitions), "topic", topic, AuditResultFailed, reassignDetail, err)
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("副本重分配失败"), Description: msg, Type: "error"})
			}
			s.Debugf("reassign", tr("执行重分配失败：%s"), msg)
			return
		}
		okCount, failures := summarizeReassignResults(results)
		if len(failures) > 0 {
			msg := fmt.Sprintf(tr("重分配未完全成功：%d 个成功，%d 个失败：%s"), okCount, len(failures), strings.Join(failures, "；"))
			rd.Err.Set(msg)
			s.auditWrite(p, string(kafka.WriteReassignPartitions), "topic", topic, AuditResultFailed, reassignDetail, fmt.Errorf("%s", strings.Join(failures, "; ")))
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("重分配部分失败"), Description: strings.Join(failures, "；"), Type: "error"})
			}
			s.Debugf("reassign", "%s", msg)
		} else {
			msg := fmt.Sprintf(tr("已完成 %d 个分区的副本重分配"), okCount)
			rd.Result.Set(msg)
			s.auditWrite(p, string(kafka.WriteReassignPartitions), "topic", topic, AuditResultOK, reassignDetail, nil)
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("副本重分配已提交"), Description: msg})
			}
			s.Debugf("reassign", "%s", msg)
		}
		if strings.TrimSpace(rd.Topic.Peek()) == topic {
			rd.clearDraft()
			s.loadReassignPlanFor(c, profileID, topic, false, true)
		}
	})
}

// CancelReassign cancels in-flight reassignments of the given partitions.
// Like ExecuteReassign it enforces read-only and prod typed confirmation.
func (s *AppState) CancelReassign(c *ui.Context, profileID string, partitions []int32, typed string) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		return
	}
	rd := s.Runtime(profileID).Reassign
	if s.writeBlocked(c, p, kafka.WriteReassignPartitions) {
		rd.Err.Set(tr("只读模式已开启，禁止取消副本重分配"))
		s.Debugf("reassign", tr("只读模式阻止取消重分配：连接=%s"), p.Name)
		return
	}
	topic := strings.TrimSpace(rd.Topic.Peek())
	if topic == "" {
		rd.Err.Set(tr("请先选择 Topic"))
		return
	}
	if len(partitions) == 0 {
		rd.Err.Set(tr("没有可取消的重分配分区"))
		return
	}
	if !s.guardReassignProd(c, p, rd, topic, typed) {
		return
	}
	if rd.Canceling.Peek() || rd.Executing.Peek() {
		return
	}
	rd.opGen++
	opGen := rd.opGen
	rd.Canceling.Set(true)
	rd.Err.Set("")
	rd.Result.Set("")
	parts := append([]int32(nil), partitions...)
	endWork := s.BeginMemoryWork(profileID, "reassign_cancel")
	s.Debugf("reassign", tr("取消重分配 %s：分区 %v"), topic, parts)
	s.RunProfileAsync(c, profileID, 60*time.Second, func(ctx context.Context) ([]kafka.ReassignResult, error) {
		return kafka.CancelReassign(ctx, p, topic, parts)
	}, func(results []kafka.ReassignResult, err error) {
		endWork()
		if rd.opGen != opGen {
			return
		}
		rd.Canceling.Set(false)
		cancelDetail := fmt.Sprintf("partitions=%d", len(parts))
		if err != nil {
			msg := kafka.FriendlyError(err)
			rd.Err.Set(msg)
			s.auditWrite(p, "cancel_reassign", "topic", topic, AuditResultFailed, cancelDetail, err)
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("取消重分配失败"), Description: msg, Type: "error"})
			}
			s.Debugf("reassign", tr("取消重分配失败：%s"), msg)
			return
		}
		okCount, failures := summarizeReassignResults(results)
		if len(failures) > 0 {
			msg := fmt.Sprintf(tr("取消未完全成功：%d 个成功，%d 个失败：%s"), okCount, len(failures), strings.Join(failures, "；"))
			rd.Err.Set(msg)
			s.auditWrite(p, "cancel_reassign", "topic", topic, AuditResultFailed, cancelDetail, fmt.Errorf("%s", strings.Join(failures, "; ")))
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("取消重分配部分失败"), Description: strings.Join(failures, "；"), Type: "error"})
			}
			s.Debugf("reassign", "%s", msg)
		} else {
			msg := fmt.Sprintf(tr("已取消 %d 个分区的重分配"), okCount)
			rd.Result.Set(msg)
			s.auditWrite(p, "cancel_reassign", "topic", topic, AuditResultOK, cancelDetail, nil)
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("已取消重分配"), Description: msg})
			}
			s.Debugf("reassign", "%s", msg)
		}
		if strings.TrimSpace(rd.Topic.Peek()) == topic {
			s.loadReassignPlanFor(c, profileID, topic, false, true)
		}
	})
}

// startReassignPoll starts (or restarts) the progress polling loop of one
// profile. Polling stops automatically once no reassignment is in flight or
// the profile/tab is reset.
func (s *AppState) startReassignPoll(c *ui.Context, profileID string) {
	if c == nil {
		return
	}
	rd := s.Runtime(profileID).Reassign
	rd.stopPoll()
	gen := rd.pollGen
	rd.Polling.Set(true)
	s.scheduleReassignPoll(c, profileID, gen)
}

func (s *AppState) scheduleReassignPoll(c *ui.Context, profileID string, gen int) {
	if c == nil {
		return
	}
	rd := s.Runtime(profileID).Reassign
	if rd.pollStop != nil {
		rd.pollStop()
		rd.pollStop = nil
	}
	rd.pollStop = c.After(time.Second, func() {
		rd.pollStop = nil
		if rd.pollGen != gen {
			return
		}
		s.PollReassignOnce(c, profileID)
	})
}

// PollReassignOnce fetches the in-flight reassignments of the current topic
// once and updates the progress signals. When any reassignment is still
// running it schedules the next poll; when none remain it refreshes the plan
// once so the final assignment is reflected.
func (s *AppState) PollReassignOnce(c *ui.Context, profileID string) {
	if c == nil {
		return
	}
	rd := s.Runtime(profileID).Reassign
	plan := rd.Plan.Peek()
	topic := strings.TrimSpace(rd.Topic.Peek())
	if plan == nil || topic == "" {
		rd.Polling.Set(false)
		return
	}
	parts := plan.PartitionNumbers()
	if len(parts) == 0 {
		rd.Polling.Set(false)
		return
	}
	p, ok := s.connectedProfile(profileID)
	if !ok {
		rd.Polling.Set(false)
		return
	}
	gen := rd.pollGen
	s.RunProfileAsync(c, profileID, 15*time.Second, func(ctx context.Context) ([]kafka.ReassignmentProgress, error) {
		return kafka.ListReassignments(ctx, p, topic, parts)
	}, func(list []kafka.ReassignmentProgress, err error) {
		if rd.pollGen != gen {
			return
		}
		if err != nil {
			rd.ProgressErr.Set(kafka.FriendlyError(err))
			rd.Polling.Set(false)
			return
		}
		rd.ProgressErr.Set("")
		if len(list) > 0 {
			rd.Progress.Set(list)
			rd.Polling.Set(true)
			s.scheduleReassignPoll(c, profileID, gen)
			return
		}
		rd.Progress.Set(nil)
		rd.Polling.Set(false)
		if rd.Plan.Peek() != nil && topic == strings.TrimSpace(rd.Topic.Peek()) {
			s.loadReassignPlanFor(c, profileID, topic, false, false)
		}
	})
}

// clearReassignCaches releases the heavy data of one profile's reassignment
// workspace under WSClock eviction while keeping its Topic context signal and
// other profiles' state untouched.
func (s *AppState) clearReassignCaches(profileID string) {
	rt, ok := s.runtimes[profileID]
	if !ok || rt == nil || rt.Reassign == nil {
		return
	}
	rd := rt.Reassign
	rd.stopPoll()
	rd.gen++
	rd.opGen++
	rd.Plan.Set(nil)
	rd.Loaded.Set(false)
	rd.Loading.Set(false)
	rd.Executing.Set(false)
	rd.Canceling.Set(false)
	rd.Preview.Set(nil)
	rd.PreviewErr.Set("")
	rd.Targets.Set(map[int32][]int32{})
	rd.Progress.Set(nil)
	rd.ProgressErr.Set("")
	rd.Err.Set("")
	rd.Result.Set("")
}
