// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mygo-kafkatool/kafka"
)

func compareMeta(name string, partitions, replication int, isrCounts ...int) kafka.TopicSummary {
	ts := kafka.TopicSummary{Name: name, PartitionCount: partitions, ReplicationFactor: replication}
	for i, n := range isrCounts {
		isr := make([]int32, n)
		for j := range isr {
			isr[j] = int32(j)
		}
		ts.Partitions = append(ts.Partitions, kafka.PartitionWatermark{Partition: int32(i), ISR: isr})
	}
	if len(isrCounts) == 0 {
		for i := 0; i < partitions; i++ {
			isr := make([]int32, replication)
			ts.Partitions = append(ts.Partitions, kafka.PartitionWatermark{Partition: int32(i), ISR: isr})
		}
	}
	return ts
}

func compareConfigs(values map[string]string) []kafka.TopicConfig {
	out := make([]kafka.TopicConfig, 0, len(values))
	for k, v := range values {
		out = append(out, kafka.TopicConfig{Name: k, Value: v, HasValue: true})
	}
	return out
}

func TestBuildTopicDiffRowsHighlightsDrift(t *testing.T) {
	baselineMeta := map[string]kafka.TopicSummary{
		"orders":    compareMeta("orders", 3, 2, 2, 2, 2),
		"broken":    compareMeta("broken", 1, 1, 1),
		"only-base": compareMeta("only-base", 2, 2, 2, 2),
	}
	targetMeta := map[string]kafka.TopicSummary{
		"orders":    compareMeta("orders", 6, 3, 3, 2, 2, 3, 2, 2),
		"broken":    compareMeta("broken", 1, 1, 1),
		"new-topic": compareMeta("new-topic", 1, 1, 1),
	}
	baselineConfigs := map[string][]kafka.TopicConfig{
		"orders": compareConfigs(map[string]string{
			"min.insync.replicas": "2",
			"compression.type":    "none",
			"cleanup.policy":      "delete",
			"retention.ms":        "604800000",
		}),
	}
	targetConfigs := map[string][]kafka.TopicConfig{
		"orders": compareConfigs(map[string]string{
			"min.insync.replicas": "2",
			"compression.type":    "lz4",
			"cleanup.policy":      "compact,delete",
			"retention.ms":        "86400000",
		}),
	}
	fetch := func(ctx context.Context, side, topic string) ([]kafka.TopicConfig, error) {
		if topic == "broken" && side == "target" {
			return nil, errors.New("describe failed")
		}
		if side == "baseline" {
			return baselineConfigs[topic], nil
		}
		return targetConfigs[topic], nil
	}
	res := BuildTopicDiffRows(context.Background(), "staging", "prod", baselineMeta, targetMeta, fetch)
	if res.BaselineName != "staging" || res.TargetName != "prod" {
		t.Errorf("names = %q/%q", res.BaselineName, res.TargetName)
	}
	if res.Common != 2 || res.Diffs != 1 || res.OnlyBaseline != 1 || res.OnlyTarget != 1 {
		t.Errorf("counts = common %d diffs %d onlyB %d onlyT %d",
			res.Common, res.Diffs, res.OnlyBaseline, res.OnlyTarget)
	}
	if len(res.Rows) != 4 {
		t.Fatalf("rows = %d, want 4", len(res.Rows))
	}
	rows := map[string]TopicDiffRow{}
	for _, r := range res.Rows {
		rows[r.Topic] = r
	}
	orders := rows["orders"]
	if !orders.Diff || orders.OnlyIn != "" {
		t.Fatalf("orders row = %+v", orders)
	}
	if orders.Baseline.Partitions != 3 || orders.Target.Partitions != 6 ||
		orders.Baseline.Replication != 2 || orders.Target.Replication != 3 {
		t.Errorf("partition/replication values wrong: %+v -> %+v", orders.Baseline, orders.Target)
	}
	if orders.Baseline.ISR != "2" || orders.Target.ISR != "2" {
		t.Errorf("ISR min = %q / %q, want 2/2", orders.Baseline.ISR, orders.Target.ISR)
	}
	if orders.Baseline.Compression != "none" || orders.Target.Compression != "lz4" ||
		orders.Baseline.Cleanup != "delete" || orders.Target.Cleanup != "compact,delete" ||
		orders.Baseline.RetentionMs != "604800000" || orders.Target.RetentionMs != "86400000" {
		t.Errorf("config values wrong: %+v -> %+v", orders.Baseline, orders.Target)
	}
	wantFields := map[string]bool{
		"分区数": true, "副本数": true, "compression.type": true,
		"cleanup.policy": true, "retention.ms": true,
	}
	for _, f := range orders.Fields {
		if !wantFields[f] {
			t.Errorf("unexpected diff field %q in %v", f, orders.Fields)
		}
		delete(wantFields, f)
	}
	for f := range wantFields {
		t.Errorf("missing diff field %q in %v", f, orders.Fields)
	}
	for _, f := range orders.Fields {
		if f == "ISR" || f == "min.insync.replicas" {
			t.Errorf("equal fields reported as diff: %v", orders.Fields)
		}
	}

	if r := rows["only-base"]; r.OnlyIn != "baseline" || r.Diff {
		t.Errorf("only-base row = %+v", r)
	}
	if r := rows["new-topic"]; r.OnlyIn != "target" || r.Diff || r.Target.Partitions != 1 {
		t.Errorf("new-topic row = %+v", r)
	}
	broken := rows["broken"]
	if broken.Diff {
		t.Errorf("broken topic should only differ by config error: %+v", broken)
	}
	if len(broken.Errors) == 0 || !strings.Contains(broken.Errors[0], "目标：") ||
		!strings.Contains(broken.Errors[0], "describe failed") {
		t.Errorf("broken errors = %v", broken.Errors)
	}
}

func TestTopicSideMinISRNumericMinimum(t *testing.T) {
	ts := compareMeta("min-isr", 3, 3, 10, 2, 11)
	side := topicSideFromSummary(ts)
	if side.ISR != "2" {
		t.Errorf("ISR = %q, want numeric minimum 2", side.ISR)
	}
	// Config overrides min.insync.replicas without clobbering the live ISR.
	side = buildTopicSide(ts, compareConfigs(map[string]string{"min.insync.replicas": "5"}))
	if side.ISR != "2" || side.MinISR != "5" {
		t.Errorf("side = %+v, want ISR=2 MinISR=5", side)
	}
}

func TestBuildTopicDiffRowsConcurrentRunsAreIsolated(t *testing.T) {
	const workers = 8
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			baseMeta := map[string]kafka.TopicSummary{"t": compareMeta("t", 1, 1, 1)}
			targetMeta := map[string]kafka.TopicSummary{"t": compareMeta("t", 1, 1, 1)}
			fetch := func(ctx context.Context, side, topic string) ([]kafka.TopicConfig, error) {
				time.Sleep(time.Duration((workers-i)%3) * time.Millisecond)
				val := fmt.Sprintf("base-%d", i)
				if side == "target" {
					val = fmt.Sprintf("target-%d", i)
				}
				return compareConfigs(map[string]string{"compression.type": val}), nil
			}
			res := BuildTopicDiffRows(context.Background(), "b", "t", baseMeta, targetMeta, fetch)
			if len(res.Rows) != 1 || !res.Rows[0].Diff {
				errCh <- fmt.Errorf("worker %d rows=%+v", i, res.Rows)
				return
			}
			if res.Rows[0].Baseline.Compression != fmt.Sprintf("base-%d", i) ||
				res.Rows[0].Target.Compression != fmt.Sprintf("target-%d", i) {
				errCh <- fmt.Errorf("worker %d saw foreign config: %+v", i, res.Rows[0])
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

func TestBuildTopicDiffRowsCancellation(t *testing.T) {
	baseMeta := map[string]kafka.TopicSummary{"t": compareMeta("t", 1, 1, 1)}
	targetMeta := map[string]kafka.TopicSummary{"t": compareMeta("t", 2, 1, 1, 1)}

	// Pre-canceled context skips config fetches entirely and still returns
	// the metadata comparison with a cancellation warning.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var calls atomic.Int32
	res := BuildTopicDiffRows(ctx, "b", "t", baseMeta, targetMeta, func(ctx context.Context, side, topic string) ([]kafka.TopicConfig, error) {
		calls.Add(1)
		return nil, nil
	})
	if calls.Load() != 0 {
		t.Errorf("pre-canceled run issued %d config fetches", calls.Load())
	}
	if len(res.Warnings) == 0 || !strings.Contains(strings.Join(res.Warnings, " "), "取消") {
		t.Errorf("warnings = %v", res.Warnings)
	}
	if res.Diffs != 1 || len(res.Rows) != 1 || res.Rows[0].Baseline.Partitions != 1 || res.Rows[0].Target.Partitions != 2 {
		t.Errorf("metadata rows missing on canceled run: %+v", res.Rows)
	}

	// Cancellation while fetches are in flight returns promptly with the
	// per-topic error recorded.
	ctx2, cancel2 := context.WithCancel(context.Background())
	started := make(chan struct{}, 2)
	done := make(chan struct{})
	go func() {
		defer close(done)
		res := BuildTopicDiffRows(ctx2, "b", "t", baseMeta, targetMeta, func(ctx context.Context, side, topic string) ([]kafka.TopicConfig, error) {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		})
		if len(res.Warnings) == 0 {
			t.Errorf("mid-flight cancel warnings = %v", res.Warnings)
		}
		if len(res.Rows) != 1 || len(res.Rows[0].Errors) == 0 {
			t.Errorf("mid-flight cancel rows = %+v", res.Rows)
		}
	}()
	<-started
	cancel2()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("comparison did not return after cancellation")
	}
}

func TestCompareTopicConfigsRejectsInvalidInputs(t *testing.T) {
	st := New(nil)
	a := governanceProfile("cmp-a", "A", "")
	b := governanceProfile("cmp-b", "B", "")
	st.Profiles.Set([]kafka.ClusterProfile{a, b})

	if _, err := st.CompareTopicConfigs(context.Background(), "cmp-a", "cmp-a", ""); err == nil {
		t.Error("same baseline/target must be rejected")
	}
	if _, err := st.CompareTopicConfigs(context.Background(), "missing", "cmp-b", ""); err == nil {
		t.Error("missing baseline must be rejected")
	}
	if _, err := st.CompareTopicConfigs(context.Background(), "cmp-a", "missing", ""); err == nil {
		t.Error("missing target must be rejected")
	}
}
