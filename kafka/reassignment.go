// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// Reassignment action kinds of one previewed change.
const (
	ReassignActionMove   = "move"
	ReassignActionNoop   = "noop"
	ReassignActionCancel = "cancel"
)

// PartitionAssignment is the current metadata assignment of one partition.
type PartitionAssignment struct {
	Topic     string  `json:"topic"`
	Partition int32   `json:"partition"`
	Leader    int32   `json:"leader"`
	Replicas  []int32 `json:"replicas"`
	ISR       []int32 `json:"isr,omitempty"`
}

// ReassignmentProgress is one active (in-flight) partition reassignment as
// reported by ListPartitionReassignments.
type ReassignmentProgress struct {
	Topic     string  `json:"topic"`
	Partition int32   `json:"partition"`
	Replicas  []int32 `json:"replicas,omitempty"`
	Adding    []int32 `json:"adding,omitempty"`
	Removing  []int32 `json:"removing,omitempty"`
}

// ReassignPlan is the read-only snapshot used by the partition reassignment
// workspace: broker list, current assignments and any in-flight reassignments.
type ReassignPlan struct {
	Topic      string                 `json:"topic"`
	ClusterID  string                 `json:"cluster_id,omitempty"`
	Brokers    []BrokerInfo           `json:"brokers"`
	Partitions []PartitionAssignment  `json:"partitions"`
	Active     []ReassignmentProgress `json:"active,omitempty"`
	// ActiveErr records a non-fatal failure of ListPartitionReassignments
	// (for example an older broker that does not implement KIP-455). The
	// assignment snapshot itself stays usable.
	ActiveErr string    `json:"active_error,omitempty"`
	LoadedAt  time.Time `json:"loaded_at"`
}

// BrokerIDs returns the sorted broker IDs known to the plan.
func (p *ReassignPlan) BrokerIDs() []int32 {
	if p == nil {
		return nil
	}
	out := make([]int32, 0, len(p.Brokers))
	for _, b := range p.Brokers {
		out = append(out, b.ID)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Partition returns the assignment of one partition.
func (p *ReassignPlan) Partition(partition int32) (PartitionAssignment, bool) {
	if p == nil {
		return PartitionAssignment{}, false
	}
	for _, pa := range p.Partitions {
		if pa.Partition == partition {
			return pa, true
		}
	}
	return PartitionAssignment{}, false
}

// ActiveFor returns the in-flight reassignment of one partition.
func (p *ReassignPlan) ActiveFor(partition int32) (ReassignmentProgress, bool) {
	if p == nil {
		return ReassignmentProgress{}, false
	}
	for _, a := range p.Active {
		if a.Partition == partition {
			return a, true
		}
	}
	return ReassignmentProgress{}, false
}

// PartitionNumbers returns the sorted partition numbers of the plan.
func (p *ReassignPlan) PartitionNumbers() []int32 {
	if p == nil {
		return nil
	}
	out := make([]int32, 0, len(p.Partitions))
	for _, pa := range p.Partitions {
		out = append(out, pa.Partition)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// ReassignChange is one previewed change: move a partition to To replicas.
type ReassignChange struct {
	Topic     string  `json:"topic"`
	Partition int32   `json:"partition"`
	From      []int32 `json:"from"`
	To        []int32 `json:"to"`
	Adding    []int32 `json:"adding,omitempty"`
	Removing  []int32 `json:"removing,omitempty"`
	Action    string  `json:"action"`
}

// ReassignPreview is the validated diff between current replicas and the
// desired targets. Only partitions whose target differs appear in Changes.
type ReassignPreview struct {
	Topic     string           `json:"topic"`
	Changes   []ReassignChange `json:"changes"`
	Unchanged int              `json:"unchanged"`
	RF        int              `json:"rf,omitempty"`
	LoadedAt  time.Time        `json:"loaded_at"`
}

// HasChanges reports whether the preview contains at least one move.
func (p *ReassignPreview) HasChanges() bool {
	return p != nil && len(p.Changes) > 0
}

// MoveCount returns the number of partitions to move.
func (p *ReassignPreview) MoveCount() int {
	if p == nil {
		return 0
	}
	return len(p.Changes)
}

// ReassignResult is the per-partition outcome of applying or cancelling a
// reassignment.
type ReassignResult struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	OK        bool   `json:"ok"`
	Err       string `json:"error,omitempty"`
}

// CollectReassignPlan loads the broker list, current partition assignments and
// in-flight reassignments of one topic. It is read-only and never touches the
// read-only guard.
func CollectReassignPlan(ctx context.Context, p ClusterProfile, topic string) (*ReassignPlan, error) {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return nil, errors.New("缺少 Topic")
	}
	cl, target, err := BuildClient(ctx, p)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()

	adm := kadm.NewClient(cl)
	meta, err := adm.Metadata(cctx)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	td, ok := meta.Topics[topic]
	if !ok {
		return nil, fmt.Errorf("Topic 或分区不存在：%s", topic)
	}
	if td.Err != nil {
		return nil, errors.New(FriendlyError(td.Err))
	}
	plan := &ReassignPlan{
		Topic:     topic,
		ClusterID: meta.Cluster,
		LoadedAt:  time.Now(),
	}
	rewriteHost := loopbackRewriteHost(target.Bootstrap)
	brokers := make([]BrokerInfo, 0, len(meta.Brokers))
	for _, b := range meta.Brokers {
		host := b.Host
		if rewriteHost != "" && isLoopbackHost(host) {
			host = rewriteHost
		}
		bi := BrokerInfo{ID: b.NodeID, Host: host, Port: b.Port, IsController: b.NodeID == meta.Controller}
		if b.Rack != nil {
			bi.Rack = *b.Rack
		}
		brokers = append(brokers, bi)
	}
	sort.Slice(brokers, func(i, j int) bool { return brokers[i].ID < brokers[j].ID })
	plan.Brokers = brokers

	set := make(kadm.TopicsSet)
	set[topic] = make(map[int32]struct{})
	for _, pd := range td.Partitions.Sorted() {
		plan.Partitions = append(plan.Partitions, PartitionAssignment{
			Topic: topic, Partition: pd.Partition, Leader: pd.Leader,
			Replicas: append([]int32(nil), pd.Replicas...),
			ISR:      append([]int32(nil), pd.ISR...),
		})
		set[topic][pd.Partition] = struct{}{}
	}
	if len(set[topic]) == 0 {
		return nil, fmt.Errorf("Topic 或分区不存在：%s 没有分区", topic)
	}
	if active, aerr := adm.ListPartitionReassignments(cctx, set); aerr != nil {
		plan.ActiveErr = FriendlyError(aerr)
	} else {
		for _, r := range active.Sorted() {
			if r.Topic != topic {
				continue
			}
			plan.Active = append(plan.Active, ReassignmentProgress{
				Topic: r.Topic, Partition: r.Partition,
				Replicas: append([]int32(nil), r.Replicas...),
				Adding:   append([]int32(nil), r.AddingReplicas...),
				Removing: append([]int32(nil), r.RemovingReplicas...),
			})
		}
		sort.Slice(plan.Active, func(i, j int) bool { return plan.Active[i].Partition < plan.Active[j].Partition })
	}
	return plan, nil
}

// BuildReassignPreview validates desired replica targets against the plan and
// builds the change preview. Partitions missing from targets keep their
// current replicas; an empty target slice is rejected. The replication factor
// must stay identical to the current assignment (KafkaDuo never changes RF
// through reassignment), duplicates and unknown brokers are rejected, and a
// partition with an in-flight reassignment cannot be moved again.
func BuildReassignPreview(plan *ReassignPlan, targets map[int32][]int32) (*ReassignPreview, error) {
	if plan == nil || len(plan.Partitions) == 0 {
		return nil, errors.New("没有可重分配的分区")
	}
	known := make(map[int32]bool, len(plan.Brokers))
	for _, b := range plan.Brokers {
		known[b.ID] = true
	}
	pv := &ReassignPreview{Topic: plan.Topic, LoadedAt: time.Now()}
	rf := -1
	uniformRF := true
	for _, pa := range plan.Partitions {
		current := pa.Replicas
		target := current
		if t, ok := targets[pa.Partition]; ok {
			if len(t) == 0 {
				return nil, fmt.Errorf("分区 %d 至少需要保留 1 个副本", pa.Partition)
			}
			seen := make(map[int32]bool, len(t))
			clean := make([]int32, 0, len(t))
			for _, id := range t {
				if !known[id] {
					return nil, fmt.Errorf("分区 %d 的目标副本包含不存在的 Broker %d", pa.Partition, id)
				}
				if seen[id] {
					return nil, fmt.Errorf("分区 %d 的目标副本存在重复 Broker %d", pa.Partition, id)
				}
				seen[id] = true
				clean = append(clean, id)
			}
			if len(clean) != len(current) {
				return nil, fmt.Errorf("分区 %d 重分配不能修改副本因子（当前 %d 个副本，目标 %d 个）",
					pa.Partition, len(current), len(clean))
			}
			target = clean
		}
		if rf < 0 {
			rf = len(current)
		} else if len(current) != rf {
			uniformRF = false
		}
		if slices.Equal(current, target) {
			pv.Unchanged++
			continue
		}
		if _, active := plan.ActiveFor(pa.Partition); active {
			return nil, fmt.Errorf("分区 %d 正在进行重分配，请等待完成或先取消", pa.Partition)
		}
		adding := make([]int32, 0)
		for _, id := range target {
			if !slices.Contains(current, id) {
				adding = append(adding, id)
			}
		}
		removing := make([]int32, 0)
		for _, id := range current {
			if !slices.Contains(target, id) {
				removing = append(removing, id)
			}
		}
		pv.Changes = append(pv.Changes, ReassignChange{
			Topic: plan.Topic, Partition: pa.Partition,
			From: append([]int32(nil), current...), To: append([]int32(nil), target...),
			Adding: adding, Removing: removing, Action: ReassignActionMove,
		})
	}
	if uniformRF && rf > 0 {
		pv.RF = rf
	}
	return pv, nil
}

// ApplyReassign executes the move changes on the cluster. The read-only guard
// is the last line of defence: state and UI block earlier. Individual
// partition failures are reported per result; a transport or request-level
// error is returned as error.
func ApplyReassign(ctx context.Context, p ClusterProfile, topic string, changes []ReassignChange) ([]ReassignResult, error) {
	if err := p.GuardWrite(WriteReassignPartitions); err != nil {
		return nil, err
	}
	var req kadm.AlterPartitionAssignmentsReq
	for _, ch := range changes {
		if ch.Action == ReassignActionCancel {
			req.CancelAssign(topic, ch.Partition)
			continue
		}
		if ch.Action != "" && ch.Action != ReassignActionMove {
			continue
		}
		if len(ch.To) == 0 {
			continue
		}
		req.Assign(topic, ch.Partition, append([]int32(nil), ch.To...))
	}
	if len(req) == 0 {
		return nil, errors.New("没有需要执行的重分配变更")
	}
	return alterAssignments(ctx, p, req)
}

// CancelReassign cancels in-flight reassignments of the given partitions.
func CancelReassign(ctx context.Context, p ClusterProfile, topic string, partitions []int32) ([]ReassignResult, error) {
	if err := p.GuardWrite(WriteReassignPartitions); err != nil {
		return nil, err
	}
	if len(partitions) == 0 {
		return nil, errors.New("没有可取消的重分配分区")
	}
	var req kadm.AlterPartitionAssignmentsReq
	for _, part := range partitions {
		req.CancelAssign(topic, part)
	}
	return alterAssignments(ctx, p, req)
}

func alterAssignments(ctx context.Context, p ClusterProfile, req kadm.AlterPartitionAssignmentsReq) ([]ReassignResult, error) {
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()
	adm := kadm.NewClient(cl)
	resp, err := adm.AlterPartitionAssignments(kadm.ForbidAlterRf(cctx), req)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	out := make([]ReassignResult, 0)
	for _, r := range resp.Sorted() {
		res := ReassignResult{Topic: r.Topic, Partition: r.Partition, OK: r.Err == nil}
		if r.Err != nil {
			res.Err = FriendlyError(r.Err)
			if r.ErrMessage != "" {
				res.Err += "（" + r.ErrMessage + "）"
			}
		}
		out = append(out, res)
	}
	if len(out) == 0 {
		return nil, errors.New("Broker 未返回重分配结果")
	}
	return out, nil
}

// ListReassignments polls the in-flight reassignments of one topic's
// partitions. It is used by the progress polling loop after applying or
// cancelling a reassignment.
func ListReassignments(ctx context.Context, p ClusterProfile, topic string, partitions []int32) ([]ReassignmentProgress, error) {
	if len(partitions) == 0 {
		return nil, nil
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 15*time.Second)
	defer cancel()
	adm := kadm.NewClient(cl)
	set := make(kadm.TopicsSet)
	set[topic] = make(map[int32]struct{}, len(partitions))
	for _, part := range partitions {
		set[topic][part] = struct{}{}
	}
	resp, err := adm.ListPartitionReassignments(cctx, set)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	out := make([]ReassignmentProgress, 0)
	for _, r := range resp.Sorted() {
		if r.Topic != topic {
			continue
		}
		out = append(out, ReassignmentProgress{
			Topic: r.Topic, Partition: r.Partition,
			Replicas: append([]int32(nil), r.Replicas...),
			Adding:   append([]int32(nil), r.AddingReplicas...),
			Removing: append([]int32(nil), r.RemovingReplicas...),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Partition < out[j].Partition })
	return out, nil
}
