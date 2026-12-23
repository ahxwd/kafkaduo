// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	"mygo-kafkatool/kafka"
)

func sampleReassignPlanForState(topic string, rf int) *kafka.ReassignPlan {
	return &kafka.ReassignPlan{
		Topic: topic,
		Brokers: []kafka.BrokerInfo{
			{ID: 1, Host: "10.0.0.1", Port: 9092},
			{ID: 2, Host: "10.0.0.2", Port: 9092},
		},
		Partitions: []kafka.PartitionAssignment{
			{Topic: topic, Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
		},
	}
}

// TestControllerChangeDetection verifies per-profile baselines: the first
// observation only seeds, repeated identical observations are silent, a
// change emits exactly one event with old/new ids, other profiles keep their
// own baseline, negative ids are ignored and resetRuntime resets the baseline.
func TestControllerChangeDetection(t *testing.T) {
	a := v016Profile("ctrl-a", "集群A")
	b := v016Profile("ctrl-b", "集群B")
	st, _ := newV016State(t, a, b)
	st.setConnState(b.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	ra, rb := st.Runtime(a.ID), st.Runtime(b.ID)

	st.noteController(ra, a.ID, a.Name, 1)
	if ev := st.ControllerChange.Peek(); ev.Seq != 0 {
		t.Fatalf("first observation must only seed the baseline, got %+v", ev)
	}
	st.noteController(ra, a.ID, a.Name, 1)
	if ev := st.ControllerChange.Peek(); ev.Seq != 0 {
		t.Fatalf("unchanged controller emitted event %+v", ev)
	}
	st.noteController(ra, a.ID, a.Name, 2)
	ev := st.ControllerChange.Peek()
	if ev.Seq != 1 || ev.ProfileID != a.ID || ev.ProfileName != a.Name || ev.Old != 1 || ev.New != 2 || ev.At.IsZero() {
		t.Fatalf("controller change event = %+v", ev)
	}
	st.noteController(ra, a.ID, a.Name, 2)
	if got := st.ControllerChange.Peek(); got.Seq != 1 {
		t.Fatalf("repeated change emitted new event %+v", got)
	}

	// Profile B has its own baseline: its first observation is silent.
	st.noteController(rb, b.ID, b.Name, 5)
	if got := st.ControllerChange.Peek(); got.Seq != 1 {
		t.Fatalf("profile B first observation should not emit, got %+v", got)
	}
	st.noteController(rb, b.ID, b.Name, 6)
	ev = st.ControllerChange.Peek()
	if ev.Seq != 2 || ev.ProfileID != b.ID || ev.Old != 5 || ev.New != 6 || ev.ProfileName != b.Name {
		t.Fatalf("profile B change event = %+v", ev)
	}

	// Unknown / negative controllers are ignored and resetRuntime re-seeds.
	st.noteController(ra, a.ID, a.Name, -1)
	if got := st.ControllerChange.Peek(); got.Seq != 2 {
		t.Fatalf("negative controller must be ignored, got %+v", got)
	}
	st.resetRuntime(a.ID)
	st.noteController(st.Runtime(a.ID), a.ID, a.Name, 9)
	if got := st.ControllerChange.Peek(); got.Seq != 2 {
		t.Fatalf("after resetRuntime the first observation must only seed, got %+v", got)
	}
	st.noteController(st.Runtime(a.ID), a.ID, a.Name, 10)
	if ev := st.ControllerChange.Peek(); ev.Seq != 3 || ev.Old != 9 || ev.New != 10 {
		t.Fatalf("change after reset = %+v", ev)
	}

	if id, ok := controllerFromBrokers([]kafka.BrokerInfo{{ID: 1}, {ID: 2, IsController: true}}); !ok || id != 2 {
		t.Errorf("controllerFromBrokers = (%d, %v), want (2, true)", id, ok)
	}
	if _, ok := controllerFromBrokers([]kafka.BrokerInfo{{ID: 1}}); ok {
		t.Error("controllerFromBrokers should report false without a controller")
	}
}

// TestReassignGuardsReadOnlyAndProdTypedConfirm verifies the state-level
// write guards: a read-only profile never starts execution or cancellation,
// and a production profile rejects execution/cancellation without the typed
// topic name while accepting the guard when the name matches.
func TestReassignGuardsReadOnlyAndProdTypedConfirm(t *testing.T) {
	ro := v016Profile("guard-ro", "只读连接")
	ro.ReadOnly = true
	st, _ := newV016State(t, ro)
	rd := st.Runtime(ro.ID).Reassign
	rd.Topic.Set("orders")
	rd.Plan.Set(sampleReassignPlanForState("orders", 1))
	rd.Preview.Set(&kafka.ReassignPreview{
		Topic: "orders", RF: 1,
		Changes: []kafka.ReassignChange{{Topic: "orders", Partition: 0, From: []int32{1}, To: []int32{2}, Action: kafka.ReassignActionMove}},
	})

	tt := ui.NewTester(func() {
		ui.Row().Children(func() {
			ui.Button("exec").OnClick(func() { st.ExecuteReassign(ui.Current(), ro.ID, "") })
			ui.Button("cancel").OnClick(func() { st.CancelReassign(ui.Current(), ro.ID, []int32{0}, "") })
		})
	}, 360, 140)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("exec"); err != nil {
		t.Fatalf("click exec: %v", err)
	}
	tt.Frame()
	if rd.Executing.Peek() {
		t.Error("read-only ExecuteReassign must not start execution")
	}
	if err := rd.Err.Peek(); !strings.Contains(err, "只读模式已开启") || !strings.Contains(err, "禁止执行副本重分配") {
		t.Fatalf("read-only execute err = %q", err)
	}
	rd.Err.Set("")
	if err := tt.Click("cancel"); err != nil {
		t.Fatalf("click cancel: %v", err)
	}
	tt.Frame()
	if rd.Canceling.Peek() {
		t.Error("read-only CancelReassign must not start cancellation")
	}
	if err := rd.Err.Peek(); !strings.Contains(err, "只读模式已开启") || !strings.Contains(err, "禁止取消副本重分配") {
		t.Fatalf("read-only cancel err = %q", err)
	}

	prod := v016Profile("guard-prod", "生产连接")
	prod.Env = kafka.EnvProd
	st2, _ := newV016State(t, prod)
	rd2 := st2.Runtime(prod.ID).Reassign
	rd2.Topic.Set("orders")
	rd2.Plan.Set(sampleReassignPlanForState("orders", 1))
	rd2.Preview.Set(&kafka.ReassignPreview{
		Topic: "orders", RF: 1,
		Changes: []kafka.ReassignChange{{Topic: "orders", Partition: 0, From: []int32{1}, To: []int32{2}, Action: kafka.ReassignActionMove}},
	})
	if !prod.RequiresTypedConfirm(kafka.WriteReassignPartitions) {
		t.Fatal("prod profile must require typed confirmation for reassignment")
	}
	tt2 := ui.NewTester(func() {
		ui.Row().Children(func() {
			ui.Button("exec").OnClick(func() { st2.ExecuteReassign(ui.Current(), prod.ID, "") })
			ui.Button("exec-wrong").OnClick(func() { st2.ExecuteReassign(ui.Current(), prod.ID, "payments") })
			ui.Button("cancel").OnClick(func() { st2.CancelReassign(ui.Current(), prod.ID, []int32{0}, "") })
		})
	}, 400, 140)
	t.Cleanup(tt2.Close)
	tt2.Frame()

	if err := tt2.Click("exec"); err != nil {
		t.Fatalf("click prod exec: %v", err)
	}
	tt2.Frame()
	if rd2.Executing.Peek() {
		t.Error("prod ExecuteReassign without typed confirmation must not start")
	}
	if msg := rd2.Err.Peek(); !strings.Contains(msg, "生产环境需要输入 Topic 名称") || !strings.Contains(msg, "orders") {
		t.Fatalf("prod exec err = %q", msg)
	}
	rd2.Err.Set("")
	if err := tt2.Click("exec-wrong"); err != nil {
		t.Fatalf("click prod exec-wrong: %v", err)
	}
	tt2.Frame()
	if rd2.Executing.Peek() {
		t.Error("prod ExecuteReassign with wrong typed name must not start")
	}
	rd2.Err.Set("")
	if err := tt2.Click("cancel"); err != nil {
		t.Fatalf("click prod cancel: %v", err)
	}
	tt2.Frame()
	if rd2.Canceling.Peek() {
		t.Error("prod CancelReassign without typed confirmation must not start")
	}
	if msg := rd2.Err.Peek(); !strings.Contains(msg, "生产环境需要输入 Topic 名称") {
		t.Fatalf("prod cancel err = %q", msg)
	}

	// The guard itself accepts the exact typed topic name.
	if !st2.guardReassignProd(nil, prod, rd2, "orders", "orders") {
		t.Error("guardReassignProd should accept the matching typed topic name")
	}
}

// TestLogDirsAndReassignStateIsolationAndEviction verifies that LogDirs and
// reassignment state are isolated per connection, that WSClock eviction of an
// idle connection releases only its own drill-down caches while keeping its
// Topic context, and that closing a tab releases only that tab kind's data.
func TestLogDirsAndReassignStateIsolationAndEviction(t *testing.T) {
	a := v016Profile("iso-a", "连接A")
	b := v016Profile("iso-b", "连接B")
	st, _ := newV016State(t, a, b)
	st.setConnState(b.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	now := time.Unix(1_700_000_000, 0)
	st.memorySched = NewMemoryScheduler(MemorySchedulerOptions{
		WarmAfter:  5 * time.Second,
		ColdAfter:  10 * time.Second,
		EvictAfter: 15 * time.Second,
		Now:        func() time.Time { return now },
	})
	st.SetActiveProfile(nil, a.ID)

	ra, rb := st.Runtime(a.ID), st.Runtime(b.ID)
	ra.LogDirs.Snapshot.Set(&kafka.LogDirSnapshot{ClusterID: "ca", Brokers: []int32{1}, Dirs: []kafka.DiskDir{{Broker: 1, Dir: "/data/a"}}})
	rb.LogDirs.Snapshot.Set(&kafka.LogDirSnapshot{ClusterID: "cb", Brokers: []int32{2}, Dirs: []kafka.DiskDir{{Broker: 2, Dir: "/data/b"}}})
	ra.Reassign.Topic.Set("orders")
	ra.Reassign.Plan.Set(sampleReassignPlanForState("orders", 1))
	rb.Reassign.Topic.Set("payments")
	rb.Reassign.Plan.Set(sampleReassignPlanForState("payments", 1))
	// Give B an in-flight draft preview so eviction has something to clear.
	rb.Reassign.Targets.Set(map[int32][]int32{0: {2}})
	rbRecompute := func() {
		pv, err := kafka.BuildReassignPreview(rb.Reassign.Plan.Peek(), rb.Reassign.Targets.Peek())
		if err != nil {
			t.Fatalf("build preview: %v", err)
		}
		rb.Reassign.Preview.Set(pv)
	}
	rbRecompute()
	if rb.Reassign.Preview.Peek() == nil || !rb.Reassign.Preview.Peek().HasChanges() {
		t.Fatal("test setup: B preview should have changes")
	}

	// Per-profile drafts, previews and health filters stay independent.
	st.SetReassignTargets(a.ID, map[int32][]int32{0: {2}})
	if pv := ra.Reassign.Preview.Peek(); pv == nil || len(pv.Changes) != 1 {
		t.Fatalf("A preview = %+v", pv)
	}
	if len(rb.Reassign.Targets.Peek()) != 1 || rb.Reassign.Targets.Peek()[0][0] != 2 {
		t.Fatalf("A draft write leaked into B targets: %+v", rb.Reassign.Targets.Peek())
	}
	st.TopicHealthFilterFor(a.ID).Set(kafka.TopicAnomalyOffline)
	if got := st.TopicHealthFilterFor(b.ID).Peek(); got != "" {
		t.Fatalf("health filter leaked to B: %q", got)
	}
	if got := st.TopicHealthFilterFor(a.ID).Peek(); got != kafka.TopicAnomalyOffline {
		t.Fatalf("A health filter = %q", got)
	}

	// Evict idle connection B; A is selected/pinned and must stay intact.
	for i := 0; i < 6; i++ {
		st.TickMemoryScheduler(now.Add(20 * time.Second))
	}
	if tier := st.MemoryScheduler().Tier(b.ID); tier != MemoryEvicted {
		t.Fatalf("B tier = %v, want evicted", tier)
	}
	if rb.LogDirs.Snapshot.Peek() != nil || rb.LogDirs.Loaded.Peek() {
		t.Error("eviction should release B log directory snapshot")
	}
	if rb.Reassign.Plan.Peek() != nil || rb.Reassign.Preview.Peek() != nil || len(rb.Reassign.Targets.Peek()) != 0 {
		t.Error("eviction should release B reassignment plan/preview/draft")
	}
	if rb.Reassign.Topic.Peek() != "payments" {
		t.Errorf("eviction should keep B Topic context, got %q", rb.Reassign.Topic.Peek())
	}
	if got := st.TopicHealthFilterFor(b.ID).Peek(); got != "" {
		t.Errorf("eviction changed B health filter to %q", got)
	}
	if ra.LogDirs.Snapshot.Peek() == nil || ra.Reassign.Plan.Peek() == nil || ra.Reassign.Preview.Peek() == nil {
		t.Error("evicting B must not touch the active connection A's caches")
	}
	if ra.Reassign.Topic.Peek() != "orders" || st.TopicHealthFilterFor(a.ID).Peek() != kafka.TopicAnomalyOffline {
		t.Error("evicting B must not touch A's context/filter")
	}

	// Closing a tab releases only the cache of that tab kind for that profile.
	st.Tabs.Set([]WorkspaceTab{
		{ID: "reassign:" + a.ID, Kind: TabReassign, Title: "分区副本重分配", ProfileID: a.ID},
		{ID: "logdirs:" + a.ID, Kind: TabLogDirs, Title: "日志目录分析", ProfileID: a.ID},
		{ID: "logdirs:" + b.ID, Kind: TabLogDirs, Title: "日志目录分析", ProfileID: b.ID},
	})
	st.ActiveTabID.Set("reassign:" + a.ID)
	st.CloseTab("reassign:" + a.ID)
	if ra.Reassign.Topic.Peek() != "" || ra.Reassign.Plan.Peek() != nil || ra.Reassign.Preview.Peek() != nil {
		t.Error("closing the reassignment tab should reset A reassignment state")
	}
	if ra.LogDirs.Snapshot.Peek() == nil {
		t.Error("closing the reassignment tab must not clear A LogDirs state")
	}
	if st.ActiveTabID.Peek() != "logdirs:"+a.ID {
		t.Fatalf("active tab after close = %q, want logdirs of A", st.ActiveTabID.Peek())
	}
}

// TestReassignExecuteStateIntegrationKfake drives the whole state path
// (plan load -> draft toggle -> preview -> ExecuteReassign -> plan reload)
// against a real kfake cluster, verifying the draft clears and the new
// assignment is observed.
func TestReassignExecuteStateIntegrationKfake(t *testing.T) {
	cluster := kfake.MustCluster(kfake.NumBrokers(3))
	defer cluster.Close()
	p := v016Profile("reassign-exec", "重分配执行")
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.KafkaVersion = "3.7"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := kafka.CreateTopic(ctx, p, "orders", 1, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	st, _ := newV016State(t, p)
	rd := st.Runtime(p.ID).Reassign

	tt := ui.NewTester(func() {
		ui.Row().Children(func() {
			ui.Button("load").OnClick(func() { st.loadReassignPlanFor(ui.Current(), p.ID, "orders", true, true) })
			ui.Button("exec").OnClick(func() { st.ExecuteReassign(ui.Current(), p.ID, "") })
		})
	}, 400, 140)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("load"); err != nil {
		t.Fatalf("click load: %v", err)
	}
	waitFolderCondition(t, tt, "reassign plan loaded", func() bool {
		return rd.Plan.Peek() != nil && !rd.Loading.Peek()
	})
	plan := rd.Plan.Peek()
	if len(plan.Brokers) != 3 {
		t.Fatalf("plan brokers = %+v", plan.Brokers)
	}
	pa, ok := plan.Partition(0)
	if !ok || len(pa.Replicas) != 1 {
		t.Fatalf("partition 0 assignment = %+v (ok=%v)", pa, ok)
	}
	cur := pa.Replicas[0]
	target := int32(-1)
	for _, id := range plan.BrokerIDs() {
		if id != cur {
			target = id
			break
		}
	}
	if target < 0 {
		t.Fatal("no alternative broker in plan")
	}
	st.SetReassignTargets(p.ID, map[int32][]int32{0: {target}})
	if pv := rd.Preview.Peek(); pv == nil || pv.MoveCount() != 1 {
		t.Fatalf("preview after target toggle = %+v", pv)
	}
	if err := tt.Click("exec"); err != nil {
		t.Fatalf("click exec: %v", err)
	}
	waitFolderCondition(t, tt, "reassignment executed and plan refreshed", func() bool {
		if rd.Executing.Peek() || rd.Loading.Peek() {
			return false
		}
		plan := rd.Plan.Peek()
		if plan == nil {
			return false
		}
		pa, ok := plan.Partition(0)
		return ok && len(pa.Replicas) == 1 && pa.Replicas[0] == target
	})
	if res := rd.Result.Peek(); !strings.Contains(res, "已完成 1 个分区的副本重分配") {
		t.Fatalf("execute result = %q", res)
	}
	if len(rd.Targets.Peek()) != 0 || rd.Preview.Peek() != nil {
		t.Fatal("draft should be cleared after a successful execution")
	}
	if rd.Err.Peek() != "" {
		t.Fatalf("unexpected execute error: %q", rd.Err.Peek())
	}
}

// TestReassignPollAndCancelStateIntegrationKfake exercises progress polling
// and confirmed cancellation through the state layer with a controlled in-
// flight reassignment: polling keeps the progress list fresh, cancelling
// clears the in-flight state, stops polling and reloads the plan.
func TestReassignPollAndCancelStateIntegrationKfake(t *testing.T) {
	cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"))
	defer cluster.Close()
	p := v016Profile("reassign-cancel", "重分配取消")
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.KafkaVersion = "3.7"

	var active atomic.Bool
	active.Store(true)
	var listCalls atomic.Int32
	cluster.ControlKey(int16(kmsg.ListPartitionReassignments), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		listCalls.Add(1)
		req := kreq.(*kmsg.ListPartitionReassignmentsRequest)
		resp := req.ResponseKind().(*kmsg.ListPartitionReassignmentsResponse)
		if active.Load() {
			st := kmsg.NewListPartitionReassignmentsResponseTopic()
			st.Topic = "orders"
			sp := kmsg.NewListPartitionReassignmentsResponseTopicPartition()
			sp.Partition = 0
			sp.Replicas = []int32{0}
			sp.AddingReplicas = []int32{0}
			sp.RemovingReplicas = []int32{}
			st.Partitions = append(st.Partitions, sp)
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})
	cluster.ControlKey(int16(kmsg.AlterPartitionAssignments), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		req := kreq.(*kmsg.AlterPartitionAssignmentsRequest)
		isCancel := true
		for _, rt := range req.Topics {
			for _, rp := range rt.Partitions {
				if rp.Replicas != nil {
					isCancel = false
				}
			}
		}
		if !isCancel {
			return nil, nil, false
		}
		cluster.KeepControl()
		active.Store(false)
		resp := req.ResponseKind().(*kmsg.AlterPartitionAssignmentsResponse)
		for _, rt := range req.Topics {
			st := kmsg.NewAlterPartitionAssignmentsResponseTopic()
			st.Topic = rt.Topic
			for _, rp := range rt.Partitions {
				sp := kmsg.NewAlterPartitionAssignmentsResponseTopicPartition()
				sp.Partition = rp.Partition
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})

	st, _ := newV016State(t, p)
	rd := st.Runtime(p.ID).Reassign
	tt := ui.NewTester(func() {
		ui.Row().Children(func() {
			ui.Button("load").OnClick(func() { st.loadReassignPlanFor(ui.Current(), p.ID, "orders", true, true) })
			ui.Button("cancel").OnClick(func() { st.CancelReassign(ui.Current(), p.ID, []int32{0}, "") })
		})
	}, 420, 140)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("load"); err != nil {
		t.Fatalf("click load: %v", err)
	}
	waitFolderCondition(t, tt, "active reassignment visible after load", func() bool {
		plan := rd.Plan.Peek()
		return plan != nil && !rd.Loading.Peek() && len(rd.Progress.Peek()) == 1 && rd.Polling.Peek()
	})
	if len(rd.Progress.Peek()) != 1 || rd.Progress.Peek()[0].Partition != 0 {
		t.Fatalf("progress after load = %+v", rd.Progress.Peek())
	}
	if rd.Polling.Peek() != true || rd.pollStop == nil {
		t.Fatal("progress polling should be armed when plan has in-flight reassignments")
	}

	// The scheduled poll fires after one second and refreshes the progress.
	before := listCalls.Load()
	tt.Advance(1200 * time.Millisecond)
	waitFolderCondition(t, tt, "progress poll fired", func() bool {
		return listCalls.Load() > before
	})
	waitFolderCondition(t, tt, "progress refreshed after poll", func() bool {
		return len(rd.Progress.Peek()) == 1 && rd.Polling.Peek()
	})
	if rd.ProgressErr.Peek() != "" {
		t.Fatalf("unexpected poll error: %q", rd.ProgressErr.Peek())
	}

	if err := tt.Click("cancel"); err != nil {
		t.Fatalf("click cancel: %v", err)
	}
	waitFolderCondition(t, tt, "reassignment cancelled and plan reloaded", func() bool {
		return !rd.Canceling.Peek() && !rd.Loading.Peek() && rd.Plan.Peek() != nil &&
			strings.Contains(rd.Result.Peek(), "已取消 1 个分区的重分配") && len(rd.Progress.Peek()) == 0
	})
	if active.Load() {
		t.Error("cancel request should have cleared the simulated active reassignment")
	}
	if rd.Polling.Peek() || rd.pollStop != nil {
		t.Error("polling should stop after cancel")
	}
	if rd.Err.Peek() != "" {
		t.Fatalf("unexpected cancel error: %q", rd.Err.Peek())
	}

	// clearReassignCaches stops the polling timer and releases heavy data
	// while keeping the Topic context and other profiles untouched.
	st.Tabs.Set([]WorkspaceTab{{ID: "reassign:" + p.ID, Kind: TabReassign, Title: "分区副本重分配", ProfileID: p.ID}})
	st.ActiveTabID.Set("reassign:" + p.ID)
	st.clearReassignCaches(p.ID)
	if rd.Plan.Peek() != nil || rd.Preview.Peek() != nil || rd.Progress.Peek() != nil || rd.Polling.Peek() || rd.pollStop != nil {
		t.Error("clearReassignCaches should release plan/preview/progress and stop polling")
	}
	if rd.Topic.Peek() != "orders" {
		t.Errorf("clearReassignCaches should keep Topic context, got %q", rd.Topic.Peek())
	}
}
