// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"math"
	"strings"
	"testing"
	"time"
)

func healthyPartition(id, leader int32, replicas []int32, start, end int64) PartitionWatermark {
	return PartitionWatermark{
		Partition: id, Leader: leader, Replicas: replicas, ISR: append([]int32(nil), replicas...),
		Start: start, End: end, Count: end - start,
	}
}

func TestBuildTopicVizSnapshotEmpty(t *testing.T) {
	snap := BuildTopicVizSnapshot("orders", nil, 0, false)
	if snap.PartitionCount != 0 || snap.TotalMessages != 0 {
		t.Fatalf("empty snapshot = %+v", snap)
	}
	if snap.SkewLevel != SkewLevelBalanced || snap.SkewScore != 100 {
		t.Errorf("empty skew = %s/%d, want balanced/100", snap.SkewLevel, snap.SkewScore)
	}
	if snap.DiagnosisCode != VizDiagNoPartitions || snap.Diagnosis == "" {
		t.Errorf("empty diagnosis = %q %q", snap.DiagnosisCode, snap.Diagnosis)
	}
	if len(snap.PartitionBars) != 0 || len(snap.BrokerMatrix) != 0 || len(snap.BrokerIDs) != 0 {
		t.Errorf("empty visualization should have no bars/matrix: %+v", snap)
	}
	if snap.HasDelta || snap.DeltaMessages != 0 {
		t.Errorf("empty snapshot delta = %v/%d, want none", snap.HasDelta, snap.DeltaMessages)
	}
	if snap.DiagnosisPartition != -1 {
		t.Errorf("empty DiagnosisPartition = %d, want -1", snap.DiagnosisPartition)
	}

	// A topic with partitions but no messages reports the no-messages
	// diagnosis and never flags a partition as skewed.
	parts := []PartitionWatermark{
		healthyPartition(0, 1, []int32{1}, 0, 0),
		healthyPartition(1, 1, []int32{1}, 0, 0),
	}
	zero := BuildTopicVizSnapshot("orders", parts, 0, false)
	if zero.DiagnosisCode != VizDiagNoMessages {
		t.Errorf("zero-message diagnosis = %q, want %q", zero.DiagnosisCode, VizDiagNoMessages)
	}
	if zero.SkewLevel != SkewLevelBalanced || zero.SkewScore != 100 {
		t.Errorf("zero-message skew = %s/%d", zero.SkewLevel, zero.SkewScore)
	}
	for _, bar := range zero.PartitionBars {
		if bar.Skewed || bar.SharePct != 0 {
			t.Errorf("zero-message bar = %+v, want no share/skew", bar)
		}
	}
}

func TestBuildTopicVizSnapshotBalanced(t *testing.T) {
	parts := []PartitionWatermark{
		healthyPartition(0, 1, []int32{1, 2}, 0, 25),
		healthyPartition(1, 2, []int32{2, 1}, 10, 35),
		healthyPartition(2, 1, []int32{1, 2}, 20, 45),
		healthyPartition(3, 2, []int32{2, 1}, 30, 55),
	}
	snap := BuildTopicVizSnapshot("orders", parts, 80, true)
	if snap.PartitionCount != 4 || snap.TotalMessages != 100 {
		t.Fatalf("total = %d/%d, want 4/100", snap.PartitionCount, snap.TotalMessages)
	}
	if !snap.HasDelta || snap.DeltaMessages != 20 {
		t.Errorf("delta = %v/%d, want true/20", snap.HasDelta, snap.DeltaMessages)
	}
	if snap.SkewLevel != SkewLevelBalanced || snap.SkewScore != 100 {
		t.Errorf("skew = %s/%d, want balanced/100", snap.SkewLevel, snap.SkewScore)
	}
	if snap.DiagnosisCode != VizDiagBalanced || !strings.Contains(snap.Diagnosis, "均衡") {
		t.Errorf("diagnosis = %q %q, want balanced", snap.DiagnosisCode, snap.Diagnosis)
	}
	if snap.UnderReplicated != 0 || snap.OfflinePartitions != 0 || snap.HealthyPartitions != 4 {
		t.Errorf("health counts = under=%d offline=%d healthy=%d", snap.UnderReplicated, snap.OfflinePartitions, snap.HealthyPartitions)
	}
	if snap.WatermarkSpan != 55 {
		t.Errorf("WatermarkSpan = %d, want 55", snap.WatermarkSpan)
	}
	if len(snap.PartitionBars) != 4 {
		t.Fatalf("bars = %d, want 4", len(snap.PartitionBars))
	}
	for _, bar := range snap.PartitionBars {
		if bar.SharePct != 25 {
			t.Errorf("partition %d share = %v, want 25", bar.PartitionID, bar.SharePct)
		}
		if bar.Skewed {
			t.Errorf("partition %d should not be skewed", bar.PartitionID)
		}
	}
	if len(snap.BrokerIDs) != 2 || snap.BrokerIDs[0] != 1 || snap.BrokerIDs[1] != 2 {
		t.Fatalf("broker IDs = %v, want [1 2]", snap.BrokerIDs)
	}
	roles := map[[2]int32]string{}
	for _, c := range snap.BrokerMatrix {
		roles[[2]int32{c.BrokerID, c.PartitionID}] = c.Role
	}
	want := map[[2]int32]string{
		{1, 0}: VizRoleLeader,
		{2, 0}: VizRoleISR,
		{1, 1}: VizRoleISR,
		{2, 1}: VizRoleLeader,
		{1, 2}: VizRoleLeader,
		{2, 2}: VizRoleISR,
		{1, 3}: VizRoleISR,
		{2, 3}: VizRoleLeader,
	}
	for key, role := range want {
		if got := roles[key]; got != role {
			t.Errorf("broker %d partition %d role = %q, want %q", key[0], key[1], got, role)
		}
	}
	if len(roles) != len(want) {
		t.Errorf("matrix cells = %d, want %d", len(roles), len(want))
	}
}

func TestBuildTopicVizSnapshotSkewed(t *testing.T) {
	parts := []PartitionWatermark{
		healthyPartition(0, 1, []int32{1}, 0, 10),
		healthyPartition(1, 1, []int32{1}, 0, 10),
		healthyPartition(2, 1, []int32{1}, 0, 80),
	}
	snap := BuildTopicVizSnapshot("orders", parts, 0, false)
	if snap.SkewLevel != SkewLevelSevere {
		t.Fatalf("SkewLevel = %q, want severe", snap.SkewLevel)
	}
	if snap.SkewScore >= 70 {
		t.Errorf("SkewScore = %d, want clearly below 70", snap.SkewScore)
	}
	if snap.DiagnosisCode != VizDiagSevereSkew {
		t.Fatalf("DiagnosisCode = %q, want severe_skew", snap.DiagnosisCode)
	}
	if snap.DiagnosisPartition != 2 {
		t.Errorf("DiagnosisPartition = %d, want 2", snap.DiagnosisPartition)
	}
	if math.Abs(snap.DiagnosisSharePct-80) > 0.01 {
		t.Errorf("DiagnosisSharePct = %v, want 80", snap.DiagnosisSharePct)
	}
	for _, want := range []string{"分区 2", "80.0%", "明显倾斜"} {
		if !strings.Contains(snap.Diagnosis, want) {
			t.Errorf("Diagnosis %q missing %q", snap.Diagnosis, want)
		}
	}
	if len(snap.PartitionBars) != 3 {
		t.Fatalf("bars = %d, want 3", len(snap.PartitionBars))
	}
	if snap.PartitionBars[0].Skewed || snap.PartitionBars[1].Skewed || !snap.PartitionBars[2].Skewed {
		t.Errorf("skewed flags = %v/%v/%v, want only partition 2",
			snap.PartitionBars[0].Skewed, snap.PartitionBars[1].Skewed, snap.PartitionBars[2].Skewed)
	}
	if math.Abs(snap.PartitionBars[2].SharePct-80) > 0.01 {
		t.Errorf("partition 2 share = %v, want 80", snap.PartitionBars[2].SharePct)
	}

	// Mild skew: 4 partitions with one at 2x the fair share.
	mildParts := []PartitionWatermark{
		healthyPartition(0, 1, []int32{1}, 0, 5),
		healthyPartition(1, 1, []int32{1}, 0, 5),
		healthyPartition(2, 1, []int32{1}, 0, 10),
		healthyPartition(3, 1, []int32{1}, 0, 20),
	}
	mild := BuildTopicVizSnapshot("orders", mildParts, 0, false)
	if mild.SkewLevel != SkewLevelMild {
		t.Fatalf("mild SkewLevel = %q, want mild (score=%d diag=%q)", mild.SkewLevel, mild.SkewScore, mild.Diagnosis)
	}
	if mild.DiagnosisCode != VizDiagMildSkew || !strings.Contains(mild.Diagnosis, "略有倾斜") {
		t.Errorf("mild diagnosis = %q %q", mild.DiagnosisCode, mild.Diagnosis)
	}
	if mild.DiagnosisPartition != 3 {
		t.Errorf("mild DiagnosisPartition = %d, want 3", mild.DiagnosisPartition)
	}
	if !mild.PartitionBars[3].Skewed {
		t.Errorf("partition 3 should be highlighted as skewed")
	}
}

func TestBuildTopicVizSnapshotISRAndLeader(t *testing.T) {
	// Under-replicated: broker 3 is a replica but not in the ISR.
	under := []PartitionWatermark{
		{Partition: 0, Leader: 1, Replicas: []int32{1, 2, 3}, ISR: []int32{1, 2}, Start: 0, End: 10, Count: 10},
		healthyPartition(1, 1, []int32{1}, 0, 10),
	}
	snap := BuildTopicVizSnapshot("orders", under, 0, false)
	if snap.UnderReplicated != 1 || snap.HealthyPartitions != 1 || snap.OfflinePartitions != 0 {
		t.Errorf("under-replicated counts = under=%d healthy=%d offline=%d",
			snap.UnderReplicated, snap.HealthyPartitions, snap.OfflinePartitions)
	}
	if snap.DiagnosisCode != VizDiagUnderReplicated {
		t.Fatalf("DiagnosisCode = %q, want under_replicated", snap.DiagnosisCode)
	}
	if snap.DiagnosisCount != 1 || !strings.Contains(snap.Diagnosis, "ISR 不足") {
		t.Errorf("diagnosis = %q count=%d", snap.Diagnosis, snap.DiagnosisCount)
	}
	if got := matrixRole(snap, 3, 0); got != VizRoleFollower {
		t.Errorf("broker 3 partition 0 role = %q, want follower", got)
	}
	if got := matrixRole(snap, 1, 0); got != VizRoleLeader {
		t.Errorf("broker 1 partition 0 role = %q, want leader", got)
	}

	// No leader: leader -1 is reported before under-replication.
	noLeader := []PartitionWatermark{
		{Partition: 0, Leader: -1, Replicas: []int32{1, 2}, ISR: nil, Start: 0, End: 10, Count: 10},
		healthyPartition(1, 1, []int32{1}, 0, 10),
	}
	nl := BuildTopicVizSnapshot("orders", noLeader, 0, false)
	if nl.OfflinePartitions != 1 {
		t.Errorf("no-leader OfflinePartitions = %d, want 1", nl.OfflinePartitions)
	}
	if nl.DiagnosisCode != VizDiagNoLeader || nl.DiagnosisPartition != 0 {
		t.Fatalf("no-leader diagnosis = %q partition=%d, want no_leader/0", nl.DiagnosisCode, nl.DiagnosisPartition)
	}
	if !strings.Contains(nl.Diagnosis, "分区 0 无 Leader") {
		t.Errorf("no-leader diagnosis = %q", nl.Diagnosis)
	}

	// Offline replica: broker 2 is offline and missing from the matrix.
	offline := []PartitionWatermark{
		{Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1}, OfflineReplicas: []int32{2}, Start: 0, End: 10, Count: 10},
		healthyPartition(1, 1, []int32{1}, 0, 10),
	}
	off := BuildTopicVizSnapshot("orders", offline, 0, false)
	if off.OfflinePartitions != 1 {
		t.Errorf("offline OfflinePartitions = %d, want 1", off.OfflinePartitions)
	}
	if off.DiagnosisCode != VizDiagOffline || !strings.Contains(off.Diagnosis, "离线副本") {
		t.Errorf("offline diagnosis = %q %q", off.DiagnosisCode, off.Diagnosis)
	}
	if got := matrixRole(off, 2, 0); got != VizRoleMissing {
		t.Errorf("offline broker 2 role = %q, want missing", got)
	}
}

func matrixRole(snap TopicVizSnapshot, broker, partition int32) string {
	for _, c := range snap.BrokerMatrix {
		if c.BrokerID == broker && c.PartitionID == partition {
			return c.Role
		}
	}
	return ""
}

func TestBuildTopicVizSnapshotTinyVolume(t *testing.T) {
	parts := []PartitionWatermark{
		healthyPartition(0, 1, []int32{1}, 0, 0),
		healthyPartition(1, 1, []int32{1}, 0, 0),
		healthyPartition(2, 1, []int32{1}, 0, 1),
	}
	snap := BuildTopicVizSnapshot("orders", parts, 0, false)
	if snap.SkewLevel != SkewLevelBalanced {
		t.Errorf("tiny-volume SkewLevel = %q, want balanced", snap.SkewLevel)
	}
	if snap.SkewScore != 100 {
		t.Errorf("tiny-volume SkewScore = %d, want 100", snap.SkewScore)
	}
	if snap.DiagnosisCode != VizDiagTinyVolume {
		t.Fatalf("DiagnosisCode = %q, want tiny_volume", snap.DiagnosisCode)
	}
	if !strings.Contains(snap.Diagnosis, "消息量较少（1 条）") {
		t.Errorf("tiny-volume diagnosis = %q", snap.Diagnosis)
	}
	for _, bar := range snap.PartitionBars {
		if bar.Skewed {
			t.Errorf("tiny-volume partition %d should not be flagged skewed", bar.PartitionID)
		}
	}
}

func TestBuildConsumerVizSnapshotEmpty(t *testing.T) {
	snap := BuildConsumerVizSnapshot(nil, nil, 100)
	if snap.StateLabel != ConsumerStateEmpty || snap.DiagnosisCode != VizDiagEmptyGroup {
		t.Fatalf("nil detail snapshot = %+v", snap)
	}
	if snap.MemberCoverage != "0 / 0 分区已覆盖" || snap.ProgressPct != 0 {
		t.Errorf("empty coverage/progress = %q/%v", snap.MemberCoverage, snap.ProgressPct)
	}
	if snap.HasBaseline || snap.DeltaLag != 0 {
		t.Errorf("empty delta = %v/%d", snap.HasBaseline, snap.DeltaLag)
	}
	if len(snap.LagBars) != 0 || len(snap.AssignmentRows) != 0 {
		t.Errorf("empty snapshot should have no bars/assignments: %+v", snap)
	}

	detail := &GroupDetail{Group: "empty-group", State: "Empty"}
	got := BuildConsumerVizSnapshot(detail, nil, 100)
	if got.StateLabel != ConsumerStateEmpty || got.DiagnosisCode != VizDiagEmptyGroup {
		t.Errorf("empty group snapshot = %+v", got)
	}
	if got.Diagnosis == "" {
		t.Errorf("empty group diagnosis is empty")
	}
}

func TestBuildConsumerVizSnapshotLagRankingAndDelta(t *testing.T) {
	detail := &GroupDetail{
		Group: "orders-group", State: "Stable",
		Members: []GroupMember{
			{MemberID: "m1", ClientID: "consumer-1", ClientHost: "10.0.0.1", Assignments: []MemberAssignment{{Topic: "orders", Partitions: []int32{1, 0}}}},
			{MemberID: "m2", ClientID: "consumer-2", ClientHost: "10.0.0.2", Assignments: []MemberAssignment{{Topic: "orders", Partitions: []int32{2}}}},
			{MemberID: "m3", ClientID: "consumer-3", ClientHost: "10.0.0.3"},
		},
		Partitions: []GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 40, LogStart: 0, LogEnd: 100, Lag: 60, MemberID: "m1", ClientID: "consumer-1"},
			{Topic: "orders", Partition: 1, Current: 90, LogStart: 0, LogEnd: 100, Lag: 10, MemberID: "m1", ClientID: "consumer-1"},
			{Topic: "orders", Partition: 2, Current: 70, LogStart: 0, LogEnd: 100, Lag: 30, MemberID: "m2", ClientID: "consumer-2"},
		},
		TotalLag: 100, TotalCurrent: 200, TotalEnd: 300,
	}
	baseline := &GroupLagSnapshot{Group: "orders-group", SavedAt: time.Now().UnixMilli(), TotalLag: 120}
	snap := BuildConsumerVizSnapshot(detail, baseline, 50)
	if snap.StateLabel != ConsumerStateStable || snap.State != "Stable" {
		t.Errorf("state = %q/%q", snap.State, snap.StateLabel)
	}
	if !snap.HasBaseline || snap.DeltaLag != -20 {
		t.Errorf("delta = %v/%d, want true/-20", snap.HasBaseline, snap.DeltaLag)
	}
	if snap.TotalLag != 100 || snap.CommittedTotal != 200 || snap.LogEndTotal != 300 {
		t.Errorf("totals = lag=%d committed=%d end=%d", snap.TotalLag, snap.CommittedTotal, snap.LogEndTotal)
	}
	if math.Abs(snap.ProgressPct-200.0/300.0*100) > 0.01 {
		t.Errorf("ProgressPct = %v, want 66.67", snap.ProgressPct)
	}
	if snap.CoveredPartitions != 3 || snap.MemberCoverage != "3 / 3 分区已覆盖" {
		t.Errorf("coverage = %d %q", snap.CoveredPartitions, snap.MemberCoverage)
	}
	if len(snap.LagBars) != 3 {
		t.Fatalf("lag bars = %d, want 3", len(snap.LagBars))
	}
	wantOrder := []struct {
		part int32
		lag  int64
		pct  float64
		over bool
	}{
		{0, 60, 60, true},
		{2, 30, 30, false},
		{1, 10, 10, false},
	}
	for i, want := range wantOrder {
		bar := snap.LagBars[i]
		if bar.Partition != want.part || bar.Lag != want.lag {
			t.Errorf("bar %d = partition %d lag %d, want %d/%d", i, bar.Partition, bar.Lag, want.part, want.lag)
		}
		if math.Abs(bar.SharePct-want.pct) > 0.01 {
			t.Errorf("bar %d share = %v, want %v", i, bar.SharePct, want.pct)
		}
		if bar.ExceedsThreshold != want.over {
			t.Errorf("bar %d exceeds = %v, want %v", i, bar.ExceedsThreshold, want.over)
		}
	}
	if snap.LagBars[0].ClientID != "consumer-1" || snap.LagBars[0].MemberID != "m1" {
		t.Errorf("bar 0 member = %q/%q", snap.LagBars[0].MemberID, snap.LagBars[0].ClientID)
	}
	if len(snap.AssignmentRows) != 3 {
		t.Fatalf("assignment rows = %d, want 3", len(snap.AssignmentRows))
	}
	if got := snap.AssignmentRows[0].Partitions; len(got) != 2 || got[0] != 0 || got[1] != 1 {
		t.Errorf("member 1 partitions = %v, want [0 1]", got)
	}
	if !snap.AssignmentRows[2].Idle || snap.IdleMembers != 1 {
		t.Errorf("idle member = %+v (idle count %d)", snap.AssignmentRows[2], snap.IdleMembers)
	}
	if snap.DiagnosisCode != VizDiagLagHigh {
		t.Errorf("DiagnosisCode = %q, want lag_high", snap.DiagnosisCode)
	}

	// Without a baseline the delta is explicitly unavailable.
	noBase := BuildConsumerVizSnapshot(detail, nil, 500)
	if noBase.HasBaseline || noBase.DeltaLag != 0 {
		t.Errorf("no-baseline delta = %v/%d", noBase.HasBaseline, noBase.DeltaLag)
	}
	if noBase.DiagnosisCode != VizDiagIdleMembers || !strings.Contains(noBase.Diagnosis, "1 个成员未分配") {
		t.Errorf("idle diagnosis = %q %q", noBase.DiagnosisCode, noBase.Diagnosis)
	}

	// A snapshot taken from the detail yields the delta against its total.
	snapBase := SnapshotGroupLag(&GroupDetail{Group: "orders-group", TotalLag: 100}, time.Now())
	grown := *detail
	grown.TotalLag = 160
	deltaSnap := BuildConsumerVizSnapshot(&grown, snapBase, 50)
	if !deltaSnap.HasBaseline || deltaSnap.DeltaLag != 60 {
		t.Errorf("snapshot delta = %v/%d, want true/60", deltaSnap.HasBaseline, deltaSnap.DeltaLag)
	}
}

func TestBuildConsumerVizSnapshotDiagnosisStates(t *testing.T) {
	base := func(state string, members []GroupMember, parts []GroupPartitionLag) *GroupDetail {
		return &GroupDetail{Group: "g", State: state, Members: members, Partitions: parts}
	}
	member := GroupMember{MemberID: "m1", ClientID: "c1", Assignments: []MemberAssignment{{Topic: "t", Partitions: []int32{0}}}}
	lagged := []GroupPartitionLag{{Topic: "t", Partition: 0, Current: 10, LogEnd: 100, Lag: 90, MemberID: "m1", ClientID: "c1"}}

	if got := BuildConsumerVizSnapshot(base("PreparingRebalance", []GroupMember{member}, lagged), nil, 100); got.StateLabel != ConsumerStateRebalancing || got.DiagnosisCode != VizDiagRebalancing {
		t.Errorf("rebalancing = %q %q", got.StateLabel, got.DiagnosisCode)
	}
	if got := BuildConsumerVizSnapshot(base("Stable", nil, lagged), nil, 100); got.StateLabel != ConsumerStateEmpty || got.DiagnosisCode != VizDiagNoMembers {
		t.Errorf("no members = %q %q", got.StateLabel, got.DiagnosisCode)
	}
	caughtUp := []GroupPartitionLag{{Topic: "t", Partition: 0, Current: 100, LogEnd: 100, Lag: 0, MemberID: "m1", ClientID: "c1"}}
	if got := BuildConsumerVizSnapshot(base("Stable", []GroupMember{member}, caughtUp), nil, 100); got.DiagnosisCode != VizDiagNoLag {
		t.Errorf("no lag = %q %q", got.DiagnosisCode, got.Diagnosis)
	}
	if got := BuildConsumerVizSnapshot(base("Stable", []GroupMember{member}, lagged), nil, 500); got.DiagnosisCode != VizDiagLagNormal {
		t.Errorf("normal = %q %q", got.DiagnosisCode, got.Diagnosis)
	}

	// State label mapping.
	cases := []struct {
		state string
		count int
		want  StateLabel
	}{
		{"Stable", 2, ConsumerStateStable},
		{"Empty", 0, ConsumerStateEmpty},
		{"Dead", 0, ConsumerStateEmpty},
		{"PreparingRebalance", 2, ConsumerStateRebalancing},
		{"CompletingRebalance", 2, ConsumerStateRebalancing},
		{"Assigning", 2, ConsumerStateRebalancing},
		{"", 0, ConsumerStateEmpty},
		{"", 1, ConsumerStateRebalancing},
		{"UnknownState", 0, ConsumerStateEmpty},
	}
	for _, tc := range cases {
		if got := ConsumerStateLabel(tc.state, tc.count); got != tc.want {
			t.Errorf("ConsumerStateLabel(%q, %d) = %q, want %q", tc.state, tc.count, got, tc.want)
		}
	}
}
