// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"mygo-kafkatool/kafka"
)

// Lightweight read-only comparison of topic parameters between two
// connections (for example staging vs prod) so configuration drift becomes
// visible before a release. Nothing is written to either cluster.

// TopicCompareConcurrency caps the parallel DescribeTopicConfigs requests of
// one comparison run.
const TopicCompareConcurrency = 4

// topicConfigTimeout bounds one per-topic config request.
const topicConfigTimeout = 20 * time.Second

// TopicSide is one topic's parameters on one connection.
type TopicSide struct {
	Partitions  int `json:"partitions"`
	Replication int `json:"replication"`
	// ISR is the smallest live in-sync replica count across the topic's
	// partitions (from cluster metadata); empty when metadata is missing.
	ISR string `json:"isr,omitempty"`
	// MinISR is the topic-level min.insync.replicas override when present.
	MinISR      string `json:"min_isr,omitempty"`
	Compression string `json:"compression,omitempty"`
	Cleanup     string `json:"cleanup,omitempty"`
	RetentionMs string `json:"retention_ms,omitempty"`
}

// TopicDiffRow is one topic in the comparison table.
type TopicDiffRow struct {
	Topic    string    `json:"topic"`
	Baseline TopicSide `json:"baseline"`
	Target   TopicSide `json:"target"`
	OnlyIn   string    `json:"only_in,omitempty"` // "" | "baseline" | "target"
	Diff     bool      `json:"diff"`
	Fields   []string  `json:"fields,omitempty"` // labels of the differing fields
	Errors   []string  `json:"errors,omitempty"` // per-side config read errors
}

// TopicCompareResult is the full outcome of one comparison run.
type TopicCompareResult struct {
	BaselineName string         `json:"baseline_name"`
	TargetName   string         `json:"target_name"`
	Rows         []TopicDiffRow `json:"rows"`
	Common       int            `json:"common"`
	Diffs        int            `json:"diffs"`
	OnlyBaseline int            `json:"only_baseline"`
	OnlyTarget   int            `json:"only_target"`
	ElapsedMs    int64          `json:"elapsed_ms"`
	Warnings     []string       `json:"warnings,omitempty"`
}

// topicCompareKeys lists the topic-level config keys that participate in the
// comparison.
var topicCompareKeys = []string{
	"min.insync.replicas",
	"compression.type",
	"cleanup.policy",
	"retention.ms",
}

// findTopicConfig returns the value of one config key.
func findTopicConfig(list []kafka.TopicConfig, key string) (string, bool) {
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

// topicSideFromSummary converts a topic's metadata summary into a TopicSide.
func topicSideFromSummary(ts kafka.TopicSummary) TopicSide {
	side := TopicSide{
		Partitions:  ts.PartitionCount,
		Replication: ts.ReplicationFactor,
	}
	smallest := 0
	for _, pw := range ts.Partitions {
		if n := len(pw.ISR); n > 0 && (smallest == 0 || n < smallest) {
			smallest = n
		}
	}
	if smallest > 0 {
		side.ISR = strconv.Itoa(smallest)
	}
	return side
}

// buildTopicSide merges topic metadata and per-topic config overrides into
// one TopicSide.
func buildTopicSide(meta kafka.TopicSummary, configs []kafka.TopicConfig) TopicSide {
	side := topicSideFromSummary(meta)
	for _, key := range topicCompareKeys {
		v, ok := findTopicConfig(configs, key)
		if !ok {
			continue
		}
		switch key {
		case "min.insync.replicas":
			side.MinISR = v
		case "compression.type":
			side.Compression = v
		case "cleanup.policy":
			side.Cleanup = v
		case "retention.ms":
			side.RetentionMs = v
		}
	}
	return side
}

// diffTopicSides computes the display labels of the differing fields.
func diffTopicSides(a, b TopicSide) []string {
	var fields []string
	if a.Partitions != b.Partitions {
		fields = append(fields, tr("分区数"))
	}
	if a.Replication != b.Replication {
		fields = append(fields, tr("副本数"))
	}
	pair := func(label, x, y string) {
		if x != y {
			fields = append(fields, label)
		}
	}
	pair("ISR", a.ISR, b.ISR)
	pair("min.insync.replicas", a.MinISR, b.MinISR)
	pair("compression.type", a.Compression, b.Compression)
	pair("cleanup.policy", a.Cleanup, b.Cleanup)
	pair("retention.ms", a.RetentionMs, b.RetentionMs)
	return fields
}

// topicDiffKey identifies one side of one topic in the per-run config cache.
type topicDiffKey struct {
	side  string
	topic string
}

// topicConfigFetch is one cached config lookup outcome.
type topicConfigFetch struct {
	configs []kafka.TopicConfig
	err     error
}

// BuildTopicDiffRows assembles the comparison table from both sides' topic
// metadata and a per-side config fetcher. It is the pure core of the
// comparison so tests can exercise drift highlighting without live clusters.
// Config lookups run with bounded concurrency and are cached per run (no
// package-level state), so concurrent comparisons never interfere.
func BuildTopicDiffRows(
	ctx context.Context,
	baselineName, targetName string,
	baselineMeta, targetMeta map[string]kafka.TopicSummary,
	fetchConfigs func(ctx context.Context, side, topic string) ([]kafka.TopicConfig, error),
) *TopicCompareResult {
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()
	res := &TopicCompareResult{BaselineName: baselineName, TargetName: targetName}

	names := map[string]bool{}
	for name := range baselineMeta {
		names[name] = true
	}
	for name := range targetMeta {
		names[name] = true
	}
	ordered := make([]string, 0, len(names))
	for name := range names {
		ordered = append(ordered, name)
	}
	sort.Strings(ordered)

	// Collect the topics that need configs: common topics only. Topics that
	// exist on just one side are reported as single-side rows.
	var pending []topicDiffKey
	for _, name := range ordered {
		_, inB := baselineMeta[name]
		_, inT := targetMeta[name]
		if inB && inT {
			pending = append(pending,
				topicDiffKey{"baseline", name},
				topicDiffKey{"target", name},
			)
		}
	}

	cache := map[topicDiffKey]topicConfigFetch{}
	var cacheMu sync.Mutex
	if fetchConfigs != nil && len(pending) > 0 {
		sem := make(chan struct{}, TopicCompareConcurrency)
		var wg sync.WaitGroup
	launch:
		for _, item := range pending {
			select {
			case <-ctx.Done():
				break launch
			case sem <- struct{}{}:
			}
			if ctx.Err() != nil {
				<-sem
				break launch
			}
			wg.Add(1)
			go func(k topicDiffKey) {
				defer wg.Done()
				defer func() { <-sem }()
				cctx, cancel := context.WithTimeout(ctx, topicConfigTimeout)
				configs, err := fetchConfigs(cctx, k.side, k.topic)
				cancel()
				cacheMu.Lock()
				cache[k] = topicConfigFetch{configs: configs, err: err}
				cacheMu.Unlock()
			}(item)
		}
		wg.Wait()
	}
	if ctx.Err() != nil {
		res.Warnings = append(res.Warnings, tr("对比已取消"))
	}

	for _, name := range ordered {
		metaB, inB := baselineMeta[name]
		metaT, inT := targetMeta[name]
		row := TopicDiffRow{Topic: name}
		switch {
		case !inB:
			row.OnlyIn = "target"
			row.Target = topicSideFromSummary(metaT)
			res.OnlyTarget++
			res.Rows = append(res.Rows, row)
			continue
		case !inT:
			row.OnlyIn = "baseline"
			row.Baseline = topicSideFromSummary(metaB)
			res.OnlyBaseline++
			res.Rows = append(res.Rows, row)
			continue
		}
		res.Common++

		cacheMu.Lock()
		entryB, okB := cache[topicDiffKey{"baseline", name}]
		entryT, okT := cache[topicDiffKey{"target", name}]
		cacheMu.Unlock()
		var cfgB, cfgT []kafka.TopicConfig
		if okB {
			cfgB = entryB.configs
			if entryB.err != nil {
				row.Errors = append(row.Errors, tr("基线：")+entryB.err.Error())
			}
		}
		if okT {
			cfgT = entryT.configs
			if entryT.err != nil {
				row.Errors = append(row.Errors, tr("目标：")+entryT.err.Error())
			}
		}
		row.Baseline = buildTopicSide(metaB, cfgB)
		row.Target = buildTopicSide(metaT, cfgT)
		row.Fields = diffTopicSides(row.Baseline, row.Target)
		row.Diff = len(row.Fields) > 0
		if row.Diff {
			res.Diffs++
		}
		res.Rows = append(res.Rows, row)
	}
	res.ElapsedMs = time.Since(start).Milliseconds()
	return res
}

// CompareTopicConfigs fetches the topic lists of both connections and
// produces a drift table. filter, when non-empty, keeps only topics whose
// name contains it (case-insensitive). Internal topics are skipped. The
// comparison is strictly read-only: only metadata and config descriptions
// are requested.
func (s *AppState) CompareTopicConfigs(ctx context.Context, baselineID, targetID, filter string) (*TopicCompareResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if baselineID == targetID {
		return nil, fmt.Errorf("%s", tr("基准连接和目标连接不能相同"))
	}
	baseline, ok := s.Profile(baselineID)
	if !ok {
		return nil, fmt.Errorf("%s", tr("基准连接不存在"))
	}
	target, ok := s.Profile(targetID)
	if !ok {
		return nil, fmt.Errorf("%s", tr("目标连接不存在"))
	}

	var (
		metaB, metaT map[string]kafka.TopicSummary
		errB, errT   error
		wg           sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		list, err := kafka.ListTopics(ctx, baseline)
		if err != nil {
			errB = err
			return
		}
		metaB = topicMetaMap(list)
	}()
	go func() {
		defer wg.Done()
		list, err := kafka.ListTopics(ctx, target)
		if err != nil {
			errT = err
			return
		}
		metaT = topicMetaMap(list)
	}()
	wg.Wait()
	if errB != nil {
		return nil, fmt.Errorf("%s（%s）：%v", tr("读取基准连接 Topic 失败"), baseline.Name, errB)
	}
	if errT != nil {
		return nil, fmt.Errorf("%s（%s）：%v", tr("读取目标连接 Topic 失败"), target.Name, errT)
	}

	if q := strings.ToLower(strings.TrimSpace(filter)); q != "" {
		for name := range metaB {
			if !strings.Contains(strings.ToLower(name), q) {
				delete(metaB, name)
			}
		}
		for name := range metaT {
			if !strings.Contains(strings.ToLower(name), q) {
				delete(metaT, name)
			}
		}
	}
	return BuildTopicDiffRows(ctx, baseline.Name, target.Name, metaB, metaT,
		func(ctx context.Context, side, topic string) ([]kafka.TopicConfig, error) {
			p := baseline
			if side == "target" {
				p = target
			}
			return kafka.DescribeTopicConfigs(ctx, p, topic)
		}), nil
}

// topicMetaMap indexes topic summaries by name, skipping internal topics.
func topicMetaMap(list []kafka.TopicSummary) map[string]kafka.TopicSummary {
	out := make(map[string]kafka.TopicSummary, len(list))
	for _, ts := range list {
		if ts.Internal {
			continue
		}
		out[ts.Name] = ts
	}
	return out
}
