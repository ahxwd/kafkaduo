// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

func TestOffsetRangeCheckedReportsPerPartitionErrors(t *testing.T) {
	starts := kadm.ListedOffsets{
		"t": {
			0: {Topic: "t", Partition: 0, Offset: 10},
			1: {Topic: "t", Partition: 1, Err: kerr.NotLeaderForPartition},
		},
	}
	ends := kadm.ListedOffsets{
		"t": {
			0: {Topic: "t", Partition: 0, Offset: 20},
			1: {Topic: "t", Partition: 1, Offset: 30},
		},
	}
	start, end, err := offsetRangeChecked(starts, ends, "t", 0)
	if err != nil || start != 10 || end != 20 {
		t.Fatalf("partition 0: got (%d,%d,%v), want (10,20,nil)", start, end, err)
	}
	start, end, err = offsetRangeChecked(starts, ends, "t", 1)
	if err == nil || !errors.Is(err, kerr.NotLeaderForPartition) {
		t.Fatalf("partition 1: expected NotLeaderForPartition, got (%d,%d,%v)", start, end, err)
	}
	if start != 0 || end != 0 {
		t.Fatalf("failed partition must return zero range, got (%d,%d)", start, end)
	}
	if _, _, err := offsetRangeChecked(starts, ends, "t", 2); err == nil {
		t.Fatal("missing partition must report an error")
	}
}
