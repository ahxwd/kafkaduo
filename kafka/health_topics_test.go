// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
)

func healthyMetaPartition(part, leader int32, replicas ...int32) kadm.PartitionDetail {
	return kadm.PartitionDetail{
		Partition: part, Leader: leader,
		Replicas: append([]int32(nil), replicas...),
		ISR:      append([]int32(nil), replicas...),
	}
}

func TestBuildTopicHealthClassifiesAnomalies(t *testing.T) {
	// Offline + under-replicated partition.
	offlineParts := []kadm.PartitionDetail{
		{Partition: 0, Leader: -1, Replicas: []int32{1, 2}, ISR: []int32{2}},
		healthyMetaPartition(1, 1, 1, 2),
	}
	off := BuildTopicHealth("offline-topic", false, offlineParts, 3)
	if off.Offline != 1 || off.UnderReplicated != 1 || off.LeaderSkew != 0 {
		t.Fatalf("offline topic health = %+v", off)
	}
	if len(off.Anomalies) != 1 || !off.Anomalies[0].Offline || !off.Anomalies[0].UnderReplicated {
		t.Fatalf("offline anomalies = %+v", off.Anomalies)
	}
	if !off.MatchesFilter(TopicAnomalyOffline) || off.MatchesFilter(TopicAnomalyLeaderSkew) {
		t.Errorf("offline filter mismatch: %+v", off)
	}
	if got := off.AnomaliesFor(TopicAnomalyUnderReplicated); len(got) != 1 {
		t.Errorf("AnomaliesFor under_replicated = %+v", got)
	}
	if got := off.AnomaliesFor(TopicAnomalyLeaderSkew); len(got) != 0 {
		t.Errorf("AnomaliesFor leader_skew = %+v", got)
	}
	if off.AnomalyCount() != 1 {
		t.Errorf("AnomalyCount = %d, want 1 (partition 0 carries two kinds)", off.AnomalyCount())
	}

	// Leader skew: 6 partitions all led by broker 1 over 3 brokers.
	var skewParts []kadm.PartitionDetail
	for i := int32(0); i < 6; i++ {
		skewParts = append(skewParts, healthyMetaPartition(i, 1, 1, 2, 3))
	}
	skew := BuildTopicHealth("skew-topic", false, skewParts, 3)
	if skew.LeaderSkew != 6 || skew.Offline != 0 || skew.UnderReplicated != 0 {
		t.Fatalf("skew topic health = %+v", skew)
	}
	if !skew.MatchesFilter(TopicAnomalyLeaderSkew) || skew.AnomalyCount() != 6 {
		t.Errorf("skew filter / count mismatch: %+v", skew)
	}
	if !strings.Contains(skew.Anomalies[0].Detail, "Leader 集中在 Broker 1") {
		t.Errorf("skew detail = %q", skew.Anomalies[0].Detail)
	}

	// Balanced leaders never trigger skew.
	balanced := []kadm.PartitionDetail{
		healthyMetaPartition(0, 1, 1, 2, 3), healthyMetaPartition(1, 2, 1, 2, 3),
		healthyMetaPartition(2, 3, 1, 2, 3), healthyMetaPartition(3, 1, 1, 2, 3),
		healthyMetaPartition(4, 2, 1, 2, 3), healthyMetaPartition(5, 3, 1, 2, 3),
	}
	if got := BuildTopicHealth("balanced", false, balanced, 3); got.HasAnomaly() || len(got.Anomalies) != 0 {
		t.Fatalf("balanced topic flagged: %+v", got)
	}
	// Four partitions over three brokers is still balanced enough.
	four := []kadm.PartitionDetail{
		healthyMetaPartition(0, 1, 1, 2), healthyMetaPartition(1, 1, 1, 2),
		healthyMetaPartition(2, 2, 2, 3), healthyMetaPartition(3, 3, 3, 1),
	}
	if got := BuildTopicHealth("four", false, four, 3); got.LeaderSkew != 0 {
		t.Errorf("four balanced partitions flagged as skew: %+v", got)
	}
	// A single broker cluster can never be skewed.
	single := []kadm.PartitionDetail{healthyMetaPartition(0, 0, 0), healthyMetaPartition(1, 0, 0), healthyMetaPartition(2, 0, 0)}
	if got := BuildTopicHealth("single", false, single, 1); got.LeaderSkew != 0 {
		t.Errorf("single broker cluster flagged as skew: %+v", got)
	}
}

func TestClusterHealthAnomalyHelpers(t *testing.T) {
	h := &ClusterHealth{
		OfflinePartitions: 1, UnderReplicated: 2, LeaderSkew: 3,
		TopicHealth: []TopicHealth{
			{Topic: "b-topic", Offline: 1, UnderReplicated: 1, Anomalies: []PartitionAnomaly{{Partition: 0, Offline: true, UnderReplicated: true}}},
			{Topic: "a-topic", LeaderSkew: 3, Anomalies: []PartitionAnomaly{{Partition: 0, LeaderSkew: true}, {Partition: 1, LeaderSkew: true}, {Partition: 2, LeaderSkew: true}}},
			{Topic: "healthy", Partitions: 2},
		},
	}
	if h.AnomalyTopicCount() != 2 || h.AnomalyPartitionCount() != 4 {
		t.Errorf("counts = topics %d partitions %d", h.AnomalyTopicCount(), h.AnomalyPartitionCount())
	}
	if h.AnomalyCount(TopicAnomalyOffline) != 1 || h.AnomalyCount(TopicAnomalyUnderReplicated) != 2 || h.AnomalyCount(TopicAnomalyLeaderSkew) != 3 {
		t.Errorf("per-kind anomaly counts mismatch")
	}
	if h.AnomalyCount("") != 4 {
		t.Errorf("total anomaly count = %d", h.AnomalyCount(""))
	}
	topics := h.AnomalousTopics(TopicAnomalyLeaderSkew)
	if len(topics) != 1 || topics[0].Topic != "a-topic" {
		t.Errorf("AnomalousTopics(leader_skew) = %+v", topics)
	}
	all := h.AnomalousTopics("")
	if len(all) != 2 || all[0].Topic != "a-topic" || all[1].Topic != "b-topic" {
		t.Errorf("AnomalousTopics(all) = %+v (want sorted)", all)
	}
	if th, ok := h.TopicHealthFor("healthy"); !ok || th.HasAnomaly() {
		t.Errorf("TopicHealthFor(healthy) = %+v ok=%v", th, ok)
	}
	if _, ok := h.TopicHealthFor("missing"); ok {
		t.Error("TopicHealthFor(missing) should be false")
	}
	var nilHealth *ClusterHealth
	if nilHealth.AnomalyTopicCount() != 0 || nilHealth.AnomalyCount(TopicAnomalyOffline) != 0 || len(nilHealth.AnomalousTopics("")) != 0 {
		t.Error("nil health helpers should be zero-safe")
	}
	if _, ok := nilHealth.TopicHealthFor("x"); ok {
		t.Error("nil health helpers should be zero-safe")
	}
}

func TestCollectHealthTopicHealthKfake(t *testing.T) {
	cluster := kfake.MustCluster(kfake.NumBrokers(3), kfake.SeedTopics(2, "orders", "payments"))
	defer cluster.Close()
	p := plainProfile(cluster.ListenAddrs())
	h, _, err := CollectHealth(context.Background(), p, "", nil)
	if err != nil {
		t.Fatalf("CollectHealth: %v", err)
	}
	if len(h.TopicHealth) != 2 {
		t.Fatalf("TopicHealth = %+v", h.TopicHealth)
	}
	for _, th := range h.TopicHealth {
		if th.Partitions != 2 {
			t.Errorf("topic %s partitions = %d, want 2", th.Topic, th.Partitions)
		}
		if th.HasAnomaly() {
			t.Errorf("healthy seeded topic flagged: %+v", th)
		}
	}
	if h.LeaderSkew != 0 || h.AnomalyTopicCount() != 0 {
		t.Errorf("leader skew = %d anomaly topics = %d", h.LeaderSkew, h.AnomalyTopicCount())
	}
	if th, ok := h.TopicHealthFor("orders"); !ok || th.Partitions != 2 {
		t.Errorf("TopicHealthFor(orders) = %+v ok=%v", th, ok)
	}
}

func TestEvaluateClusterHealthLeaderSkewIssue(t *testing.T) {
	h := &ClusterHealth{
		ControllerOnline: true,
		Brokers:          3,
		Partitions:       6,
		LeaderPartitions: 6,
		LeaderSkew:       6,
		TopicHealth: []TopicHealth{{
			Topic: "hot", Partitions: 6, LeaderSkew: 6,
			Anomalies: []PartitionAnomaly{{Partition: 0, LeaderSkew: true}},
		}},
	}
	evaluateClusterHealth(h)
	if h.Status != HealthWarning {
		t.Errorf("status = %s, want warning for leader skew", h.Status)
	}
	found := false
	for _, issue := range h.Issues {
		if issue.Title == "Leader 分布不均" {
			found = true
		}
	}
	if !found {
		t.Errorf("leader skew issue missing: %+v", h.Issues)
	}
}

// TestRecordTopicHealthAggregatesLeaderSkew guards the cluster-level
// aggregation path: leader skew is classified per topic, then folded into
// ClusterHealth.LeaderSkew so the overview strip, sidebar badge and health
// evaluation agree with the per-topic detail and downgrade the status/score.
func TestRecordTopicHealthAggregatesLeaderSkew(t *testing.T) {
	var skewParts []kadm.PartitionDetail
	for i := int32(0); i < 6; i++ {
		skewParts = append(skewParts, healthyMetaPartition(i, 1, 1, 2, 3))
	}
	th := BuildTopicHealth("hot", false, skewParts, 3)
	h := &ClusterHealth{
		Controller: 1, ControllerOnline: true, Brokers: 3, ExpectedBrokers: 3,
		Topics: 1, Partitions: 6, LeaderPartitions: 6,
		Disk: DiskSummary{Usage: -1},
	}
	h.recordTopicHealth(th)
	if len(h.TopicHealth) != 1 || h.TopicHealth[0].Topic != "hot" {
		t.Fatalf("TopicHealth = %+v", h.TopicHealth)
	}
	if h.LeaderSkew != 6 {
		t.Fatalf("aggregated LeaderSkew = %d, want 6", h.LeaderSkew)
	}
	if got := h.AnomalyCount(TopicAnomalyLeaderSkew); got != 6 {
		t.Errorf("AnomalyCount(leader_skew) = %d, want 6", got)
	}
	if got := h.AnomalyPartitionCount(); got != 6 {
		t.Errorf("AnomalyPartitionCount = %d, want 6", got)
	}
	evaluateClusterHealth(h)
	if h.Status != HealthWarning {
		t.Errorf("status = %s, want warning for leader skew", h.Status)
	}
	if h.Score >= 100 {
		t.Errorf("leader-skew warning score = %d, want a deduction below 100", h.Score)
	}
	found := false
	for _, is := range h.Issues {
		if is.Title == "Leader 分布不均" {
			found = true
		}
	}
	if !found {
		t.Errorf("leader skew issue missing: %+v", h.Issues)
	}

	// Healthy topics contribute no skew and keep the score at 100.
	balanced := &ClusterHealth{Controller: 1, ControllerOnline: true, Brokers: 3, ExpectedBrokers: 3, Topics: 1, Partitions: 6, LeaderPartitions: 6, Disk: DiskSummary{Usage: -1}}
	var balancedParts []kadm.PartitionDetail
	for i := int32(0); i < 6; i++ {
		balancedParts = append(balancedParts, healthyMetaPartition(i, i%3+1, 1, 2, 3))
	}
	balanced.recordTopicHealth(BuildTopicHealth("ok", false, balancedParts, 3))
	if balanced.LeaderSkew != 0 {
		t.Errorf("balanced LeaderSkew = %d, want 0", balanced.LeaderSkew)
	}
	evaluateClusterHealth(balanced)
	if balanced.Status != HealthHealthy || balanced.Score != 100 {
		t.Errorf("balanced health = %s/%d, want healthy/100", balanced.Status, balanced.Score)
	}
}
