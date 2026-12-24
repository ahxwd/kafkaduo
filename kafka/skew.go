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
	"math"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// SkewRatioThreshold is the share ratio above which a partition is flagged as
// skewed: a partition holding at least twice its fair share (1/N) of the
// topic's messages or bytes triggers the warning.
const SkewRatioThreshold = 2.0

// Partition skew severity values.
const (
	SkewHealthy  = "healthy"
	SkewWarning  = "warning"
	SkewCritical = "critical"
)

// Partition skew hint codes. The UI maps them to localized explanations.
const (
	SkewHintNone  = ""
	SkewHintKey   = "key"   // uneven message counts: likely key distribution issue
	SkewHintSize  = "size"  // uneven bytes but even counts: large message variance
	SkewHintMixed = "mixed" // both counts and bytes are skewed
)

// PartitionSkewItem is one partition's contribution to a topic.
type PartitionSkewItem struct {
	Partition  int32   `json:"partition"`
	Count      int64   `json:"count"`
	Bytes      int64   `json:"bytes"`
	HasBytes   bool    `json:"has_bytes"`
	CountShare float64 `json:"count_share"`
	BytesShare float64 `json:"bytes_share"`
	CountRatio float64 `json:"count_ratio"`
	BytesRatio float64 `json:"bytes_ratio"`
	Skewed     bool    `json:"skewed"`
	SkewCount  bool    `json:"skew_count,omitempty"`
	SkewBytes  bool    `json:"skew_bytes,omitempty"`
}

// PartitionSkewReport is the result of a one-click partition skew diagnosis.
type PartitionSkewReport struct {
	Topic          string              `json:"topic"`
	Partitions     []PartitionSkewItem `json:"partitions"`
	TotalCount     int64               `json:"total_count"`
	TotalBytes     int64               `json:"total_bytes"`
	BytesKnown     bool                `json:"bytes_known"`
	Skewed         []int32             `json:"skewed"`
	Severity       string              `json:"severity"`
	Hint           string              `json:"hint"`
	MaxCountShare  float64             `json:"max_count_share"`
	MaxBytesShare  float64             `json:"max_bytes_share"`
	Threshold      float64             `json:"threshold"`
	BytesError     string              `json:"bytes_error,omitempty"`
	CheckedAt      time.Time           `json:"checked_at"`
	DiagnosisBasis string              `json:"diagnosis_basis"` // "count+bytes" or "count"
}

// DiagnosePartitionSkew computes the message count and on-disk byte size
// distribution of every partition of a topic and flags partitions that hold
// an outsized share of the data. Counts come from ListOffsets watermarks;
// sizes come from DescribeLogDirs (when the cluster supports it).
func DiagnosePartitionSkew(ctx context.Context, p ClusterProfile, topic string) (*PartitionSkewReport, error) {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return nil, errors.New("请选择要诊断的 Topic")
	}
	p.Normalize()
	if problems := p.Validate(); len(problems) > 0 {
		return nil, errors.New(problems[0])
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()
	adm := kadm.NewClient(cl)

	meta, err := freshMetadata(cctx, cl, false, topic)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	td, ok := meta.Topics[topic]
	if !ok {
		return nil, fmt.Errorf("Topic %q 不存在", topic)
	}
	if td.Err != nil {
		return nil, errors.New(FriendlyError(td.Err))
	}
	var partitions []int32
	for _, pd := range td.Partitions.Sorted() {
		partitions = append(partitions, pd.Partition)
	}
	if len(partitions) == 0 {
		return nil, fmt.Errorf("Topic %q 没有分区", topic)
	}
	starts, err := listOffsetsCompat(cctx, cl, -2, topic)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	ends, err := listOffsetsCompat(cctx, cl, -1, topic)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	report := &PartitionSkewReport{
		Topic: topic, Threshold: SkewRatioThreshold, CheckedAt: time.Now(),
	}
	counts := make(map[int32]int64, len(partitions))
	for _, part := range partitions {
		start, end, offErr := offsetRangeChecked(starts, ends, topic, part)
		if offErr != nil {
			return nil, fmt.Errorf("读取分区 %d 的 Offset 失败：%s", part, FriendlyError(offErr))
		}
		cnt := end - start
		if cnt < 0 {
			cnt = 0
		}
		counts[part] = cnt
		report.TotalCount += cnt
	}

	// Per-partition sizes. Every replica of a partition reports the same
	// size, so the largest value across brokers/dirs is used instead of
	// summing replicas.
	sizes := map[int32]int64{}
	dirs, dirErr := adm.DescribeAllLogDirs(cctx, nil)
	if dirErr != nil {
		report.BytesError = FriendlyError(dirErr)
	}
	for _, d := range dirs.Sorted() {
		if d.Err != nil {
			continue
		}
		for _, pd := range d.Topics.Sorted() {
			if pd.Topic != topic {
				continue
			}
			if pd.Size > sizes[pd.Partition] {
				sizes[pd.Partition] = pd.Size
			}
		}
	}
	report.BytesKnown = len(sizes) > 0
	for _, part := range partitions {
		if b, ok := sizes[part]; ok {
			report.TotalBytes += b
		}
	}
	if report.BytesKnown {
		report.DiagnosisBasis = "count+bytes"
	} else {
		report.DiagnosisBasis = "count"
	}

	n := float64(len(partitions))
	expected := 1 / n
	for _, part := range partitions {
		it := PartitionSkewItem{Partition: part, Count: counts[part]}
		if report.TotalCount > 0 {
			it.CountShare = float64(it.Count) / float64(report.TotalCount)
		}
		it.CountRatio = it.CountShare / expected
		if b, ok := sizes[part]; ok {
			it.Bytes = b
			it.HasBytes = true
			if report.TotalBytes > 0 {
				it.BytesShare = float64(b) / float64(report.TotalBytes)
			}
			it.BytesRatio = it.BytesShare / expected
		}
		// A partition needs a meaningful absolute volume before it can be
		// called skewed: tiny topics with a few messages are noise.
		it.SkewCount = report.TotalCount >= int64(len(partitions))*4 && it.CountRatio >= SkewRatioThreshold
		it.SkewBytes = report.BytesKnown && report.TotalBytes >= int64(len(partitions))*1024 && it.BytesRatio >= SkewRatioThreshold
		it.Skewed = it.SkewCount || it.SkewBytes
		if it.Skewed {
			report.Skewed = append(report.Skewed, part)
		}
		if it.CountShare > report.MaxCountShare {
			report.MaxCountShare = it.CountShare
		}
		if it.BytesShare > report.MaxBytesShare {
			report.MaxBytesShare = it.BytesShare
		}
		report.Partitions = append(report.Partitions, it)
	}

	// Severity: any partition holding half the topic or 3x its fair share
	// escalates to critical.
	report.Severity = SkewHealthy
	if len(report.Skewed) > 0 {
		report.Severity = SkewWarning
		for _, it := range report.Partitions {
			if it.Skewed && (it.CountRatio >= 3 || it.BytesRatio >= 3 || it.CountShare >= 0.5 || it.BytesShare >= 0.5) {
				report.Severity = SkewCritical
				break
			}
		}
	}
	anyCount, anyBytes := false, false
	for _, it := range report.Partitions {
		if it.SkewCount {
			anyCount = true
		}
		if it.SkewBytes {
			anyBytes = true
		}
	}
	switch {
	case anyCount && anyBytes:
		report.Hint = SkewHintMixed
	case anyCount:
		report.Hint = SkewHintKey
	case anyBytes:
		report.Hint = SkewHintSize
	default:
		report.Hint = SkewHintNone
	}
	debugf("skew", "DiagnosePartitionSkew topic=%q partitions=%d skewed=%v severity=%s bytesKnown=%v",
		topic, len(partitions), report.Skewed, report.Severity, report.BytesKnown)
	return report, nil
}

// SharePercent renders a 0..1 share as a percentage string.
func SharePercent(share float64) string {
	if math.IsNaN(share) || math.IsInf(share, 0) {
		return "-"
	}
	return fmt.Sprintf("%.1f%%", share*100)
}
