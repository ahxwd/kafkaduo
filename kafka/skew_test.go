// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"fmt"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
)

func TestDiagnosePartitionSkew(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(3, "skew-topic", "balanced-topic"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())

	// Skewed: 10 / 1 / 1 across three partitions.
	for _, part := range []int32{0, 1, 2} {
		count := 1
		if part == 0 {
			count = 10
		}
		for i := 0; i < count; i++ {
			if _, err := ProduceMessages(ctx, p, ProduceRequest{
				Topic: "skew-topic", Partition: part, Value: fmt.Sprintf("v-%d", i), Count: 1,
			}); err != nil {
				t.Fatalf("produce p%d: %v", part, err)
			}
		}
	}
	rep, err := DiagnosePartitionSkew(ctx, p, "skew-topic")
	if err != nil {
		t.Fatalf("DiagnosePartitionSkew: %v", err)
	}
	if rep.TotalCount != 12 {
		t.Errorf("total count = %d, want 12", rep.TotalCount)
	}
	if len(rep.Skewed) != 1 || rep.Skewed[0] != 0 {
		t.Errorf("skewed = %v, want [0]", rep.Skewed)
	}
	if rep.Hint != SkewHintKey {
		t.Errorf("hint = %q, want key", rep.Hint)
	}
	if rep.Severity != SkewCritical {
		t.Errorf("severity = %q, want critical", rep.Severity)
	}
	if len(rep.Partitions) != 3 {
		t.Fatalf("partitions = %d", len(rep.Partitions))
	}
	if rep.Partitions[0].Count != 10 || rep.Partitions[0].CountRatio < 2.4 {
		t.Errorf("partition 0 = %+v", rep.Partitions[0])
	}
	if got := SharePercent(rep.Partitions[0].CountShare); got != "83.3%" {
		t.Errorf("SharePercent = %q, want 83.3%%", got)
	}

	// Balanced: 4 / 4 / 4.
	for part := int32(0); part < 3; part++ {
		if _, err := ProduceMessages(ctx, p, ProduceRequest{
			Topic: "balanced-topic", Partition: part, Value: "x", Count: 4,
		}); err != nil {
			t.Fatalf("produce balanced p%d: %v", part, err)
		}
	}
	bal, err := DiagnosePartitionSkew(ctx, p, "balanced-topic")
	if err != nil {
		t.Fatalf("DiagnosePartitionSkew balanced: %v", err)
	}
	if bal.Severity != SkewHealthy || len(bal.Skewed) != 0 || bal.Hint != SkewHintNone {
		t.Errorf("balanced report = %+v", bal)
	}

	if _, err := DiagnosePartitionSkew(ctx, p, "missing-topic"); err == nil {
		t.Error("missing topic should return an error")
	}
}
