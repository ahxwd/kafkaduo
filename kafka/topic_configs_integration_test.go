// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
)

// TestIntegrationTopicConfigs exercises DescribeConfigs and incremental alter
// against kfake: set a topic-level override, observe its source, then remove
// the override and confirm the default is back.
func TestIntegrationTopicConfigs(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())

	find := func(list []TopicConfig, name string) (TopicConfig, bool) {
		for _, c := range list {
			if c.Name == name {
				return c, true
			}
		}
		return TopicConfig{}, false
	}

	initial, err := DescribeTopicConfigs(ctx, p, "orders")
	if err != nil {
		t.Fatalf("describe initial: %v", err)
	}
	if len(initial) == 0 {
		t.Fatal("no topic configs returned")
	}
	for i := 1; i < len(initial); i++ {
		if initial[i-1].Name > initial[i].Name {
			t.Fatalf("configs not sorted: %q before %q", initial[i-1].Name, initial[i].Name)
		}
	}
	retention, ok := find(initial, "retention.ms")
	if !ok {
		t.Fatal("retention.ms missing from initial configs")
	}
	if retention.IsCustom {
		t.Fatalf("retention.ms should not be a custom override initially: %+v", retention)
	}
	if retention.SourceLabel == "" {
		t.Errorf("source label missing: %+v", retention)
	}

	// Set a topic-level override.
	if err := AlterTopicConfigs(ctx, p, "orders", []TopicConfigChange{
		{Name: "retention.ms", OldValue: retention.Value, OldSource: retention.SourceLabel, NewValue: "123456"},
	}); err != nil {
		t.Fatalf("alter set: %v", err)
	}
	afterSet, err := DescribeTopicConfigs(ctx, p, "orders")
	if err != nil {
		t.Fatalf("describe after set: %v", err)
	}
	custom, ok := find(afterSet, "retention.ms")
	if !ok {
		t.Fatal("retention.ms missing after set")
	}
	if custom.Value != "123456" || !custom.IsCustom || custom.SourceLabel != "Topic" {
		t.Fatalf("custom config = %+v", custom)
	}
	if !custom.HasValue {
		t.Error("HasValue should be true for a set value")
	}

	// Remove the override so the broker default applies again.
	if err := AlterTopicConfigs(ctx, p, "orders", []TopicConfigChange{
		{Name: "retention.ms", OldValue: custom.Value, OldSource: custom.SourceLabel, Remove: true},
	}); err != nil {
		t.Fatalf("alter remove: %v", err)
	}
	afterRemove, err := DescribeTopicConfigs(ctx, p, "orders")
	if err != nil {
		t.Fatalf("describe after remove: %v", err)
	}
	restored, ok := find(afterRemove, "retention.ms")
	if !ok {
		t.Fatal("retention.ms missing after remove")
	}
	if restored.IsCustom || restored.SourceLabel == "Topic" {
		t.Fatalf("override was not removed: %+v", restored)
	}

	// A second batch with several changes is applied deterministically.
	if err := AlterTopicConfigs(ctx, p, "orders", []TopicConfigChange{
		{Name: "cleanup.policy", NewValue: "compact"},
		{Name: "min.insync.replicas", NewValue: "1"},
	}); err != nil {
		t.Fatalf("alter batch: %v", err)
	}
	batch, err := DescribeTopicConfigs(ctx, p, "orders")
	if err != nil {
		t.Fatalf("describe batch: %v", err)
	}
	for name, want := range map[string]string{"cleanup.policy": "compact", "min.insync.replicas": "1"} {
		got, ok := find(batch, name)
		if !ok || got.Value != want {
			t.Errorf("%s = %q (found=%v), want %q", name, got.Value, ok, want)
		}
	}
}

func TestTopicConfigValidationAndErrors(t *testing.T) {
	if err := ValidateConfigChanges(nil); err == nil {
		t.Fatal("empty changes should be rejected")
	}
	if err := ValidateConfigChanges([]TopicConfigChange{{Name: "a", NewValue: "1"}, {Name: "a", NewValue: "2"}}); err == nil {
		t.Fatal("duplicate names should be rejected")
	}
	if err := ValidateConfigChanges([]TopicConfigChange{{Name: "a", NewValue: " "}}); err == nil {
		t.Fatal("empty value should be rejected")
	}
	if err := ValidateConfigChanges([]TopicConfigChange{{Name: "a", Remove: true}}); err != nil {
		t.Fatalf("remove-only change should be valid: %v", err)
	}
	if err := ValidateConfigChanges([]TopicConfigChange{{Name: "  ", NewValue: "1"}}); err == nil {
		t.Fatal("blank name should be rejected")
	}

	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())
	if _, err := DescribeTopicConfigs(ctx, p, "  "); err == nil || !strings.Contains(err.Error(), "Topic 名称") {
		t.Errorf("blank topic error = %v", err)
	}
	if _, err := DescribeTopicConfigs(ctx, p, "does-not-exist"); err == nil {
		t.Error("unknown topic should fail")
	}
	if err := AlterTopicConfigs(ctx, p, "orders", nil); err == nil {
		t.Error("alter with no changes should fail")
	}
}

// TestIntegrationDescribeTopicsConfigsBatchesTopics verifies the batch
// describe path used by the Topic list export returns every requested topic.
func TestIntegrationDescribeTopicsConfigsBatchesTopics(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders", "payments"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())
	configs, errs, err := DescribeTopicsConfigs(ctx, p, []string{"orders", "payments"})
	if err != nil {
		t.Fatalf("DescribeTopicsConfigs: %v", err)
	}
	for _, topic := range []string{"orders", "payments"} {
		if e := errs[topic]; e != nil {
			t.Errorf("%s error: %v", topic, e)
		}
		found := false
		for _, c := range configs[topic] {
			if c.Name == "retention.ms" && c.HasValue {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("%s configs missing retention.ms: %+v", topic, configs[topic])
		}
	}
}
