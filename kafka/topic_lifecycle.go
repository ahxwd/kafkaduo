// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Topic lifecycle filter keys. Empty string means no filter.
const (
	TopicLifecycleAll         = ""
	TopicLifecycleEmpty       = "empty"
	TopicLifecycleCold        = "cold"
	TopicLifecycleReplication = "replication"
	TopicLifecyclePolicy      = "policy"
)

// TopicLifecycleFilters lists the lifecycle filters in display order.
var TopicLifecycleFilters = []string{
	TopicLifecycleEmpty, TopicLifecycleCold, TopicLifecycleReplication, TopicLifecyclePolicy,
}

// DefaultColdTopicDays is the default no-write window used to flag cold topics.
const DefaultColdTopicDays = 7

// Topic lifecycle policy issue codes.
const (
	TopicPolicyCompactedFiniteRetention = "compacted_finite_retention"
	TopicPolicyDeleteInfiniteRetention  = "delete_infinite_retention"
)

// TopicLifecycle is the read-only lifecycle diagnostic of one topic.
type TopicLifecycle struct {
	Topic                string `json:"topic"`
	MessageCount         int64  `json:"message_count"`
	Empty                bool   `json:"empty"`
	Cold                 bool   `json:"cold"`
	ReplicationFactor    int    `json:"replication_factor"`
	ClusterDefaultRF     int    `json:"cluster_default_rf"`
	ReplicationDeviation bool   `json:"replication_deviation"`
	CleanupPolicy        string `json:"cleanup_policy,omitempty"`
	RetentionMs          string `json:"retention_ms,omitempty"`
	PolicyIssue          string `json:"policy_issue,omitempty"`
}

// MatchesFilter reports whether the topic satisfies a lifecycle filter.
func (l TopicLifecycle) MatchesFilter(filter string) bool {
	switch filter {
	case TopicLifecycleEmpty:
		return l.Empty
	case TopicLifecycleCold:
		return l.Cold
	case TopicLifecycleReplication:
		return l.ReplicationDeviation
	case TopicLifecyclePolicy:
		return l.PolicyIssue != ""
	default:
		return true
	}
}

// HasIssue reports whether any lifecycle anomaly applies.
func (l TopicLifecycle) HasIssue() bool {
	return l.Empty || l.Cold || l.ReplicationDeviation || l.PolicyIssue != ""
}

// clusterDefaultRF derives the cluster default replication factor as the
// most common RF among user topics (ties prefer the larger RF).
func clusterDefaultRF(topics []TopicSummary) int {
	counts := map[int]int{}
	for _, t := range topics {
		if t.Internal || t.ReplicationFactor <= 0 {
			continue
		}
		counts[t.ReplicationFactor]++
	}
	best, bestCount := 0, 0
	for rf, count := range counts {
		if count > bestCount || (count == bestCount && rf > best) {
			best, bestCount = rf, count
		}
	}
	return best
}

// BuildTopicLifecycle derives lifecycle diagnostics from topic metadata,
// effective topic configs and a map of topics with no writes since the cold
// cutoff. It is pure and never talks to a broker.
func BuildTopicLifecycle(topics []TopicSummary, configs map[string][]TopicConfig, inactive map[string]bool) map[string]TopicLifecycle {
	out := make(map[string]TopicLifecycle, len(topics))
	defaultRF := clusterDefaultRF(topics)
	for _, t := range topics {
		if t.Internal {
			continue
		}
		lc := TopicLifecycle{
			Topic:             t.Name,
			MessageCount:      t.MessageCount,
			Empty:             t.MessageCount == 0,
			ReplicationFactor: t.ReplicationFactor,
			ClusterDefaultRF:  defaultRF,
		}
		if defaultRF > 0 && t.ReplicationFactor > 0 && t.ReplicationFactor != defaultRF {
			lc.ReplicationDeviation = true
		}
		lc.Cold = !lc.Empty && inactive[t.Name]
		cfgs := configs[t.Name]
		policy, havePolicy := topicConfigValue(cfgs, "cleanup.policy")
		retention, haveRetention := topicConfigValue(cfgs, "retention.ms")
		if havePolicy {
			lc.CleanupPolicy = normalizeTopicCleanupPolicy(policy)
		}
		if haveRetention {
			lc.RetentionMs = strings.TrimSpace(retention)
		}
		lc.PolicyIssue = topicPolicyIssue(lc.CleanupPolicy, lc.RetentionMs)
		out[t.Name] = lc
	}
	return out
}

func topicConfigValue(list []TopicConfig, key string) (string, bool) {
	for _, c := range list {
		if c.Name == key {
			if !c.HasValue {
				return "", false
			}
			return c.Value, true
		}
	}
	return "", false
}

func normalizeTopicCleanupPolicy(raw string) string {
	parts := strings.Split(strings.ToLower(strings.TrimSpace(raw)), ",")
	seen := map[string]bool{}
	var out []string
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" || seen[p] {
			continue
		}
		seen[p] = true
		out = append(out, p)
	}
	return strings.Join(out, ",")
}

func topicPolicyIssue(policy, retention string) string {
	policy = normalizeTopicCleanupPolicy(policy)
	if policy == "" {
		return ""
	}
	retention = strings.TrimSpace(retention)
	if retention == "" {
		return ""
	}
	ms, err := strconv.ParseInt(retention, 10, 64)
	if err != nil {
		return ""
	}
	hasCompact := strings.Contains(policy, "compact")
	hasDelete := strings.Contains(policy, "delete")
	switch {
	case hasCompact && !hasDelete && ms >= 0:
		return TopicPolicyCompactedFiniteRetention
	case policy == "delete" && ms < 0:
		return TopicPolicyDeleteInfiniteRetention
	default:
		return ""
	}
}

// DetectInactiveTopics returns topics whose non-empty partitions have no
// record written at or after since. It uses one ListOffsets timestamp lookup
// over the given topics and degrades to an empty map on error.
func DetectInactiveTopics(ctx context.Context, cl *kgo.Client, topics []TopicSummary, since time.Time) (map[string]bool, error) {
	inactive := map[string]bool{}
	if cl == nil || len(topics) == 0 {
		return inactive, nil
	}
	names := make([]string, 0, len(topics))
	byName := make(map[string]TopicSummary, len(topics))
	for _, t := range topics {
		if t.Internal || t.Name == "" || t.MessageCount == 0 {
			continue
		}
		names = append(names, t.Name)
		byName[t.Name] = t
	}
	if len(names) == 0 {
		return inactive, nil
	}
	listed, err := listOffsetsCompat(ctx, cl, since.UnixMilli(), names...)
	if err != nil {
		return inactive, err
	}
	// Fetch current log ends with the same request portion of the lifecycle
	// check so records produced after the Topic list snapshot cannot make a
	// live partition look cold.
	ends, err := listOffsetsCompat(ctx, cl, -1, names...)
	if err != nil {
		return inactive, err
	}
	for _, name := range names {
		t := byName[name]
		recent := false
		checked := 0
		allKnown := true
		for _, pw := range t.Partitions {
			if pw.End <= pw.Start {
				continue
			}
			lo, ok := listed.Lookup(name, pw.Partition)
			end, endOK := ends.Lookup(name, pw.Partition)
			if !ok || lo.Err != nil || !endOK || end.Err != nil || end.Offset < 0 {
				allKnown = false
				continue
			}
			checked++
			// An offset below the current log end means a record exists at
			// or after the cutoff; -1 or current log end means none.
			if lo.Offset >= 0 && lo.Offset < end.Offset {
				recent = true
				break
			}
		}
		// A topic is cold only when at least one non-empty partition was
		// checked and every checked/lookup partition was resolved; partial
		// ListOffsets errors must never flag a live topic as cold.
		if !recent && checked > 0 && allKnown {
			inactive[name] = true
		}
	}
	return inactive, nil
}
