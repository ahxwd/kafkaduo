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
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestBuildTopicLifecycleDiagnostics(t *testing.T) {
	topics := []TopicSummary{
		{Name: "orders", PartitionCount: 2, ReplicationFactor: 2, MessageCount: 100},
		{Name: "payments", PartitionCount: 1, ReplicationFactor: 2, MessageCount: 50},
		{Name: "empty-topic", PartitionCount: 1, ReplicationFactor: 1, MessageCount: 0},
		{Name: "cold-topic", PartitionCount: 1, ReplicationFactor: 2, MessageCount: 10},
		{Name: "single-rf", PartitionCount: 1, ReplicationFactor: 1, MessageCount: 5},
		{Name: "__internal", Internal: true, PartitionCount: 1, ReplicationFactor: 1, MessageCount: 1},
	}
	configs := map[string][]TopicConfig{
		"orders":      {{Name: "cleanup.policy", Value: "delete", HasValue: true}, {Name: "retention.ms", Value: "604800000", HasValue: true}},
		"payments":    {{Name: "cleanup.policy", Value: "compact", HasValue: true}, {Name: "retention.ms", Value: "86400000", HasValue: true}},
		"cold-topic":  {{Name: "cleanup.policy", Value: "delete", HasValue: true}, {Name: "retention.ms", Value: "-1", HasValue: true}},
		"empty-topic": {{Name: "cleanup.policy", Value: "compact,delete", HasValue: true}, {Name: "retention.ms", Value: "-1", HasValue: true}},
		"single-rf":   {{Name: "cleanup.policy", Value: "delete", HasValue: true}, {Name: "retention.ms", Value: "3600000", HasValue: true}},
	}
	rows := BuildTopicLifecycle(topics, configs, map[string]bool{"cold-topic": true})
	if _, ok := rows["__internal"]; ok {
		t.Error("internal topic should be skipped")
	}
	if got := rows["orders"]; got.Empty || got.Cold || got.ReplicationDeviation || got.PolicyIssue != "" || got.ClusterDefaultRF != 2 {
		t.Errorf("orders = %+v", got)
	}
	if got := rows["payments"]; got.PolicyIssue != TopicPolicyCompactedFiniteRetention {
		t.Errorf("payments policy issue = %q, want compacted finite retention", got.PolicyIssue)
	}
	if got := rows["empty-topic"]; !got.Empty || !got.ReplicationDeviation || got.Cold {
		t.Errorf("empty-topic = %+v", got)
	}
	if got := rows["cold-topic"]; !got.Cold || got.PolicyIssue != TopicPolicyDeleteInfiniteRetention {
		t.Errorf("cold-topic = %+v", got)
	}
	if got := rows["single-rf"]; !got.ReplicationDeviation || got.ReplicationFactor != 1 || got.ClusterDefaultRF != 2 {
		t.Errorf("single-rf = %+v", got)
	}
	for _, filter := range TopicLifecycleFilters {
		count := 0
		for _, row := range rows {
			if row.MatchesFilter(filter) {
				count++
			}
		}
		if count == 0 {
			t.Errorf("filter %q matched nothing", filter)
		}
	}
}

func TestDetectInactiveTopicsKfake(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()
	p := plainProfile(cluster.ListenAddrs())
	cl, _, err := BuildClient(context.Background(), p)
	if err != nil {
		t.Fatalf("BuildClient: %v", err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: "orders", Value: []byte("hello")}).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
	topics, err := ListTopicsWithClient(ctx, cl)
	if err != nil {
		t.Fatalf("ListTopicsWithClient: %v", err)
	}
	// Produce a record after the topic snapshot: cold detection must compare
	// against the current log end, not the stale snapshot end.
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: "orders", Value: []byte("newer")}).FirstErr(); err != nil {
		t.Fatalf("produce newer: %v", err)
	}
	recent, err := DetectInactiveTopics(ctx, cl, topics, time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatalf("DetectInactiveTopics recent: %v", err)
	}
	if recent["orders"] {
		t.Errorf("topic with a recent record flagged cold: %+v", recent)
	}
	old, err := DetectInactiveTopics(ctx, cl, topics, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("DetectInactiveTopics old: %v", err)
	}
	if !old["orders"] {
		t.Errorf("topic with no records after future cutoff not flagged cold: %+v", old)
	}
	// Empty topics are neither recent nor cold.
	empty := []TopicSummary{{Name: "empty", PartitionCount: 1, ReplicationFactor: 1, MessageCount: 0}}
	got, err := DetectInactiveTopics(ctx, cl, empty, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("empty DetectInactiveTopics: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("empty topic should not be classified: %+v", got)
	}
	for name := range old {
		if strings.TrimSpace(name) == "" {
			t.Error("blank topic key in result")
		}
	}
}
