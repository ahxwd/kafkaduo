// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"fmt"
	"sort"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
)

// Topic health anomaly categories used by the overview diagnostic strip, the
// Topics health filter and the sidebar badge.
const (
	TopicAnomalyOffline         = "offline"
	TopicAnomalyUnderReplicated = "under_replicated"
	TopicAnomalyLeaderSkew      = "leader_skew"
)

// TopicAnomalyFilters lists the filter values accepted by the Topics views in
// display order. "" means no filter.
var TopicAnomalyFilters = []string{"", TopicAnomalyOffline, TopicAnomalyUnderReplicated, TopicAnomalyLeaderSkew}

// PartitionAnomaly is the read-only health classification of one partition.
// A partition can carry more than one anomaly (for example an offline
// partition is usually also under-replicated).
type PartitionAnomaly struct {
	Partition       int32   `json:"partition"`
	Leader          int32   `json:"leader"`
	Replicas        []int32 `json:"replicas,omitempty"`
	ISR             []int32 `json:"isr,omitempty"`
	Offline         bool    `json:"offline,omitempty"`
	UnderReplicated bool    `json:"under_replicated,omitempty"`
	LeaderSkew      bool    `json:"leader_skew,omitempty"`
	Detail          string  `json:"detail,omitempty"`
}

// HasAnomaly reports whether any anomaly category matches the partition.
func (p PartitionAnomaly) HasAnomaly() bool {
	return p.Offline || p.UnderReplicated || p.LeaderSkew
}

// Matches reports whether the partition carries the given anomaly kind ("" or
// any unknown value matches every anomalous partition).
func (p PartitionAnomaly) Matches(filter string) bool {
	switch filter {
	case TopicAnomalyOffline:
		return p.Offline
	case TopicAnomalyUnderReplicated:
		return p.UnderReplicated
	case TopicAnomalyLeaderSkew:
		return p.LeaderSkew
	default:
		return p.HasAnomaly()
	}
}

// TopicHealth aggregates the read-only anomaly classification of one topic.
type TopicHealth struct {
	Topic           string `json:"topic"`
	Internal        bool   `json:"internal,omitempty"`
	Partitions      int    `json:"partitions"`
	Offline         int    `json:"offline"`
	UnderReplicated int    `json:"under_replicated"`
	LeaderSkew      int    `json:"leader_skew"`
	// Anomalies holds only the anomalous partitions, sorted by partition.
	Anomalies []PartitionAnomaly `json:"anomalies,omitempty"`
}

// HasAnomaly reports whether the topic has at least one anomaly partition.
func (t TopicHealth) HasAnomaly() bool {
	return t.Offline > 0 || t.UnderReplicated > 0 || t.LeaderSkew > 0
}

// AnomalyCount returns the number of anomalous partitions: a partition that
// carries several anomaly kinds is still one partition.
func (t TopicHealth) AnomalyCount() int {
	n := 0
	for _, a := range t.Anomalies {
		if a.HasAnomaly() {
			n++
		}
	}
	return n
}

// PrimaryAnomalyFilter returns the most severe anomaly filter value carried
// by the topic (offline > under-replicated > leader skew), or "" when the
// topic has no anomaly.
func (t TopicHealth) PrimaryAnomalyFilter() string {
	switch {
	case t.Offline > 0:
		return TopicAnomalyOffline
	case t.UnderReplicated > 0:
		return TopicAnomalyUnderReplicated
	case t.LeaderSkew > 0:
		return TopicAnomalyLeaderSkew
	default:
		return ""
	}
}

// MatchesFilter reports whether the topic should be shown under one health
// filter value ("" matches every topic).
func (t TopicHealth) MatchesFilter(filter string) bool {
	switch filter {
	case "":
		return true
	case TopicAnomalyOffline:
		return t.Offline > 0
	case TopicAnomalyUnderReplicated:
		return t.UnderReplicated > 0
	case TopicAnomalyLeaderSkew:
		return t.LeaderSkew > 0
	default:
		return true
	}
}

// AnomaliesFor returns the anomalous partitions matching filter.
func (t TopicHealth) AnomaliesFor(filter string) []PartitionAnomaly {
	out := make([]PartitionAnomaly, 0, len(t.Anomalies))
	for _, a := range t.Anomalies {
		if filter == "" || a.Matches(filter) {
			out = append(out, a)
		}
	}
	return out
}

// BuildTopicHealth classifies one topic's partitions from metadata. brokerCount
// is the number of online brokers in the cluster and drives the leader skew
// heuristic: with P online partitions spread over B brokers the ideal leader
// count per broker is ceil(P/B); a broker is considered overloaded when it
// leads more than ideal + max(1, ideal/2) partitions, and every online
// partition led by such a broker is marked LeaderSkew.
func BuildTopicHealth(topic string, internal bool, parts []kadm.PartitionDetail, brokerCount int) TopicHealth {
	th := TopicHealth{Topic: topic, Internal: internal, Partitions: len(parts)}
	leaderCounts := make(map[int32]int, len(parts))
	online := 0
	for _, pd := range parts {
		if pd.Leader >= 0 {
			online++
			leaderCounts[pd.Leader]++
		}
	}
	skewLeaders := map[int32]bool{}
	if brokerCount > 1 && online > 0 {
		ideal := (online + brokerCount - 1) / brokerCount
		threshold := ideal + ideal/2
		if threshold < ideal+1 {
			threshold = ideal + 1
		}
		maxCount := 0
		for _, n := range leaderCounts {
			if n > maxCount {
				maxCount = n
			}
		}
		if maxCount > threshold {
			for id, n := range leaderCounts {
				if n > threshold {
					skewLeaders[id] = true
				}
			}
		}
	}

	var anomalies []PartitionAnomaly
	for _, pd := range parts {
		var (
			offline, under, skew bool
			details              []string
		)
		if pd.Leader < 0 {
			offline = true
			th.Offline++
			details = append(details, "无 Leader（分区不可用）")
		}
		if len(pd.Replicas) > 0 && len(pd.ISR) < len(pd.Replicas) {
			under = true
			th.UnderReplicated++
			details = append(details, fmt.Sprintf("ISR %d/%d 少于副本数", len(pd.ISR), len(pd.Replicas)))
		}
		if pd.Leader >= 0 && skewLeaders[pd.Leader] {
			skew = true
			th.LeaderSkew++
			details = append(details, fmt.Sprintf("Leader 集中在 Broker %d（该 Topic 共 %d/%d 个分区由它领导）",
				pd.Leader, leaderCounts[pd.Leader], online))
		}
		if !offline && !under && !skew {
			// Avoid copying Replicas/ISR for every healthy partition; large
			// clusters can have tens of thousands of them per refresh.
			continue
		}
		anomalies = append(anomalies, PartitionAnomaly{
			Partition:       pd.Partition,
			Leader:          pd.Leader,
			Replicas:        append([]int32(nil), pd.Replicas...),
			ISR:             append([]int32(nil), pd.ISR...),
			Offline:         offline,
			UnderReplicated: under,
			LeaderSkew:      skew,
			Detail:          strings.Join(details, "；"),
		})
	}
	if len(anomalies) > 0 {
		sort.Slice(anomalies, func(i, j int) bool { return anomalies[i].Partition < anomalies[j].Partition })
		th.Anomalies = anomalies
	}
	return th
}

// recordTopicHealth appends one topic's classification and folds its
// LeaderSkew counter into the cluster-level total (offline and under-replicated
// counts are already tallied partition-by-partition in CollectHealth). Without
// this aggregation the overview strip, sidebar badge and health evaluation
// would all see a zero leader-skew count for live metadata.
func (h *ClusterHealth) recordTopicHealth(th TopicHealth) {
	if h == nil {
		return
	}
	h.TopicHealth = append(h.TopicHealth, th)
	h.LeaderSkew += th.LeaderSkew
}

// TopicHealthFor returns the health classification of one topic. The boolean
// is false when no health snapshot classified that topic.
func (h *ClusterHealth) TopicHealthFor(topic string) (TopicHealth, bool) {
	if h == nil {
		return TopicHealth{}, false
	}
	for _, th := range h.TopicHealth {
		if th.Topic == topic {
			return th, true
		}
	}
	return TopicHealth{}, false
}

// AnomalyTopicCount counts topics with at least one anomalous partition.
func (h *ClusterHealth) AnomalyTopicCount() int {
	if h == nil {
		return 0
	}
	n := 0
	for _, th := range h.TopicHealth {
		if th.HasAnomaly() {
			n++
		}
	}
	return n
}

// AnomalyPartitionCount counts partitions with at least one anomaly.
func (h *ClusterHealth) AnomalyPartitionCount() int {
	if h == nil {
		return 0
	}
	n := 0
	for _, th := range h.TopicHealth {
		n += th.AnomalyCount()
	}
	return n
}

// AnomalyCount returns the cluster-wide count of one anomaly category ("" or
// unknown values return the total number of anomalous partitions).
func (h *ClusterHealth) AnomalyCount(kind string) int {
	if h == nil {
		return 0
	}
	switch kind {
	case TopicAnomalyOffline:
		return h.OfflinePartitions
	case TopicAnomalyUnderReplicated:
		return h.UnderReplicated
	case TopicAnomalyLeaderSkew:
		return h.LeaderSkew
	default:
		return h.AnomalyPartitionCount()
	}
}

// AnomalousTopics returns the health classification of topics carrying the
// given anomaly kind ("" returns every anomalous topic), sorted by topic name.
func (h *ClusterHealth) AnomalousTopics(kind string) []TopicHealth {
	if h == nil {
		return nil
	}
	out := make([]TopicHealth, 0)
	for _, th := range h.TopicHealth {
		if !th.HasAnomaly() || !th.MatchesFilter(kind) {
			continue
		}
		out = append(out, th)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Topic < out[j].Topic })
	return out
}
