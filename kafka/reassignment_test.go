// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func sampleReassignPlan() *ReassignPlan {
	return &ReassignPlan{
		Topic: "orders",
		Brokers: []BrokerInfo{
			{ID: 1, Host: "10.0.0.1", Port: 9092},
			{ID: 2, Host: "10.0.0.2", Port: 9092},
			{ID: 3, Host: "10.0.0.3", Port: 9092},
		},
		Partitions: []PartitionAssignment{
			{Topic: "orders", Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}},
			{Topic: "orders", Partition: 1, Leader: 2, Replicas: []int32{2, 3}, ISR: []int32{2, 3}},
		},
	}
}

func TestBuildReassignPreviewValidatesTargets(t *testing.T) {
	plan := sampleReassignPlan()

	pv, err := BuildReassignPreview(plan, nil)
	if err != nil {
		t.Fatalf("nil targets: %v", err)
	}
	if pv.HasChanges() || pv.Unchanged != 2 || pv.RF != 2 {
		t.Fatalf("nil targets preview = %+v", pv)
	}

	// Move partition 0 from [1 2] to [2 3]; partition 1 stays.
	pv, err = BuildReassignPreview(plan, map[int32][]int32{0: {2, 3}})
	if err != nil {
		t.Fatalf("valid target: %v", err)
	}
	if pv.MoveCount() != 1 || pv.Unchanged != 1 || pv.RF != 2 {
		t.Fatalf("preview counts = %+v", pv)
	}
	ch := pv.Changes[0]
	if ch.Partition != 0 || ch.Action != ReassignActionMove {
		t.Fatalf("change = %+v", ch)
	}
	if len(ch.Adding) != 1 || ch.Adding[0] != 3 || len(ch.Removing) != 1 || ch.Removing[0] != 1 {
		t.Fatalf("adding/removing = %v / %v", ch.Adding, ch.Removing)
	}
	if len(ch.From) != 2 || ch.From[0] != 1 || len(ch.To) != 2 || ch.To[0] != 2 || ch.To[1] != 3 {
		t.Fatalf("from/to = %v -> %v", ch.From, ch.To)
	}

	// Same replicas in a different order is a leader preference change.
	pv, err = BuildReassignPreview(plan, map[int32][]int32{0: {2, 1}})
	if err != nil {
		t.Fatalf("reorder: %v", err)
	}
	if pv.MoveCount() != 1 || len(pv.Changes[0].Adding) != 0 || len(pv.Changes[0].Removing) != 0 {
		t.Fatalf("reorder preview = %+v", pv)
	}

	cases := []struct {
		name    string
		targets map[int32][]int32
		want    string
	}{
		{"rf change", map[int32][]int32{0: {1, 2, 3}}, "副本因子"},
		{"empty", map[int32][]int32{0: {}}, "至少需要保留 1 个副本"},
		{"duplicate", map[int32][]int32{0: {2, 2}}, "重复 Broker"},
		{"unknown broker", map[int32][]int32{0: {2, 9}}, "不存在的 Broker 9"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := BuildReassignPreview(plan, tc.targets); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want contains %q", err, tc.want)
			}
		})
	}

	if _, err := BuildReassignPreview(nil, nil); err == nil {
		t.Error("nil plan should error")
	}

	// A partition with an in-flight reassignment cannot be moved again.
	active := sampleReassignPlan()
	active.Active = []ReassignmentProgress{{Topic: "orders", Partition: 0, Adding: []int32{3}, Removing: []int32{1}}}
	if _, err := BuildReassignPreview(active, map[int32][]int32{0: {2, 3}}); err == nil || !strings.Contains(err.Error(), "正在进行重分配") {
		t.Fatalf("active partition error = %v", err)
	}
}

func TestReassignReadOnlyGuard(t *testing.T) {
	p := plainProfile(nil)
	p.ReadOnly = true
	if _, err := ApplyReassign(context.Background(), p, "orders", []ReassignChange{{Partition: 0, To: []int32{1}, Action: ReassignActionMove}}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("ApplyReassign read-only error = %v, want ErrReadOnly", err)
	}
	if _, err := CancelReassign(context.Background(), p, "orders", []int32{0}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("CancelReassign read-only error = %v, want ErrReadOnly", err)
	}
	if !p.RequiresTypedConfirm(WriteReassignPartitions) {
		// read-only profile still has default env dev; prod check is separate.
		t.Log("dev profile does not require typed confirm")
	}
	prod := plainProfile(nil)
	prod.Env = EnvProd
	if !prod.RequiresTypedConfirm(WriteReassignPartitions) {
		t.Error("prod profile must require typed confirmation for reassignment")
	}
	staging := plainProfile(nil)
	staging.Env = EnvStaging
	if staging.RequiresTypedConfirm(WriteReassignPartitions) {
		t.Error("staging profile must not require typed confirmation")
	}
}

func TestIntegrationReassignKfake(t *testing.T) {
	cluster := kfake.MustCluster(kfake.NumBrokers(3))
	defer cluster.Close()
	p := plainProfile(cluster.ListenAddrs())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := CreateTopic(ctx, p, "single", 1, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	plan, err := CollectReassignPlan(ctx, p, "single")
	if err != nil {
		t.Fatalf("CollectReassignPlan: %v", err)
	}
	if len(plan.Brokers) != 3 || len(plan.Partitions) != 1 {
		t.Fatalf("plan = %+v", plan)
	}
	pa := plan.Partitions[0]
	if len(pa.Replicas) != 1 || pa.Leader < 0 {
		t.Fatalf("partition assignment = %+v", pa)
	}
	cur := pa.Replicas[0]
	var target int32 = -1
	for _, b := range plan.BrokerIDs() {
		if b != cur {
			target = b
			break
		}
	}
	if target < 0 {
		t.Fatal("no alternative broker")
	}
	pv, err := BuildReassignPreview(plan, map[int32][]int32{0: {target}, 1: {target}})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	if pv.MoveCount() != 1 || pv.Changes[0].Partition != 0 {
		t.Fatalf("preview changes = %+v", pv.Changes)
	}
	res, err := ApplyReassign(ctx, p, "single", pv.Changes)
	if err != nil {
		t.Fatalf("ApplyReassign: %v", err)
	}
	if len(res) != 1 || !res[0].OK {
		t.Fatalf("ApplyReassign results = %+v", res)
	}
	after, err := CollectReassignPlan(ctx, p, "single")
	if err != nil {
		t.Fatalf("CollectReassignPlan after apply: %v", err)
	}
	pa2 := after.Partitions[0]
	if pa2.Leader != target {
		t.Errorf("leader after reassignment = %d, want %d", pa2.Leader, target)
	}

	// A target replicating onto an unknown broker is rejected per partition.
	bad := []ReassignChange{{Topic: "single", Partition: 0, To: []int32{99}, Action: ReassignActionMove}}
	res, err = ApplyReassign(ctx, p, "single", bad)
	if err != nil {
		t.Fatalf("ApplyReassign with invalid broker returned transport error: %v", err)
	}
	if len(res) != 1 || res[0].OK || !strings.Contains(res[0].Err, "副本分配无效") {
		t.Fatalf("invalid broker results = %+v", res)
	}

	// No-op apply is rejected before any broker call.
	if _, err := ApplyReassign(ctx, p, "single", nil); err == nil {
		t.Error("empty changes should error")
	}

	// Cancel on kfake (no reassignment in progress) reports per-partition failure.
	cres, err := CancelReassign(ctx, p, "single", []int32{0})
	if err != nil {
		t.Fatalf("CancelReassign transport error: %v", err)
	}
	if len(cres) != 1 || cres[0].OK || !strings.Contains(cres[0].Err, "没有进行中的重分配") {
		t.Fatalf("cancel results = %+v", cres)
	}
}

func TestIntegrationReassignActiveListAndCancelWithControl(t *testing.T) {
	cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"))
	defer cluster.Close()
	p := plainProfile(cluster.ListenAddrs())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var active atomic.Bool
	active.Store(true)
	cluster.ControlKey(int16(kmsg.ListPartitionReassignments), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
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

	plan, err := CollectReassignPlan(ctx, p, "orders")
	if err != nil {
		t.Fatalf("CollectReassignPlan: %v", err)
	}
	if plan.ActiveErr != "" || len(plan.Active) != 1 {
		t.Fatalf("active list = %+v err=%q", plan.Active, plan.ActiveErr)
	}
	if a := plan.Active[0]; a.Partition != 0 || len(a.Replicas) != 1 || a.Replicas[0] != 0 {
		t.Fatalf("active entry = %+v", a)
	}
	if _, ok := plan.ActiveFor(0); !ok {
		t.Error("ActiveFor(0) should report the in-flight reassignment")
	}
	if _, err := BuildReassignPreview(plan, map[int32][]int32{0: {0}}); err != nil {
		// unchanged target stays allowed even while an active reassignment runs
		t.Errorf("unchanged target should not be rejected: %v", err)
	}

	cres, err := CancelReassign(ctx, p, "orders", []int32{0})
	if err != nil {
		t.Fatalf("CancelReassign: %v", err)
	}
	if len(cres) != 1 || !cres[0].OK {
		t.Fatalf("cancel results = %+v", cres)
	}
	if active.Load() {
		t.Error("cancel should clear the simulated active reassignment")
	}
	list, err := ListReassignments(ctx, p, "orders", []int32{0})
	if err != nil {
		t.Fatalf("ListReassignments: %v", err)
	}
	if len(list) != 0 {
		t.Errorf("reassignments after cancel = %+v", list)
	}
	plan2, err := CollectReassignPlan(ctx, p, "orders")
	if err != nil {
		t.Fatalf("CollectReassignPlan after cancel: %v", err)
	}
	if len(plan2.Active) != 0 {
		t.Errorf("plan after cancel still active: %+v", plan2.Active)
	}
}
