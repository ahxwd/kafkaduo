// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestMergeListOffsetsResponseV0(t *testing.T) {
	// Kafka 0.10.0 answers ListOffsets v0 with OldStyleOffsets and leaves the
	// v1+ Offset field at -1. The v0 offsets must be used instead.
	resp := kmsg.NewPtrListOffsetsResponse()
	resp.Version = 0
	rt := kmsg.NewListOffsetsResponseTopic()
	rt.Topic = "orders"
	p0 := kmsg.NewListOffsetsResponseTopicPartition()
	p0.Partition = 0
	p0.OldStyleOffsets = []int64{42}
	p1 := kmsg.NewListOffsetsResponseTopicPartition()
	p1.Partition = 1
	p1.OldStyleOffsets = []int64{7}
	p2 := kmsg.NewListOffsetsResponseTopicPartition()
	p2.Partition = 2
	p2.ErrorCode = kerr.NotLeaderForPartition.Code
	rt.Partitions = []kmsg.ListOffsetsResponseTopicPartition{p0, p1, p2}
	resp.Topics = []kmsg.ListOffsetsResponseTopic{rt}

	list := make(kadm.ListedOffsets)
	mergeListOffsetsResponse(list, resp)

	if lo, ok := list.Lookup("orders", 0); !ok || lo.Err != nil || lo.Offset != 42 {
		t.Fatalf("partition 0 = %+v (ok=%v), want offset 42", lo, ok)
	}
	if lo, ok := list.Lookup("orders", 1); !ok || lo.Err != nil || lo.Offset != 7 {
		t.Fatalf("partition 1 = %+v (ok=%v), want offset 7", lo, ok)
	}
	if lo, ok := list.Lookup("orders", 2); !ok || lo.Err == nil {
		t.Fatalf("partition 2 = %+v (ok=%v), want NotLeaderForPartition", lo, ok)
	}
}

func TestApplyCompatOffsetsToGroupLags(t *testing.T) {
	// Simulate kadm.Lag on a Kafka 0.10.0 broker: end offsets came back as -1
	// (parsed from the v1+ field that is absent in v0 responses), so the UI
	// showed Log End 0 and lag 0.
	lags := kadm.DescribedGroupLags{
		"g1": {
			Group: "g1",
			Lag: kadm.GroupLag{
				"orders": {
					0: {
						Topic:     "orders",
						Partition: 0,
						Commit:    kadm.Offset{Topic: "orders", Partition: 0, At: 40},
						Start:     kadm.ListedOffset{Topic: "orders", Partition: 0, Offset: -1},
						End:       kadm.ListedOffset{Topic: "orders", Partition: 0, Offset: -1},
						Lag:       0,
					},
					1: {
						Topic:     "orders",
						Partition: 1,
						Commit:    kadm.Offset{Topic: "orders", Partition: 1, At: -1},
						Start:     kadm.ListedOffset{Topic: "orders", Partition: 1, Offset: -1},
						End:       kadm.ListedOffset{Topic: "orders", Partition: 1, Offset: -1},
						Lag:       0,
					},
				},
			},
		},
	}
	if !groupLagsNeedOffsetRepair(lags) {
		t.Fatal("unset end offsets should trigger repair")
	}
	starts := kadm.ListedOffsets{
		"orders": {
			0: {Topic: "orders", Partition: 0, Offset: 5},
			1: {Topic: "orders", Partition: 1, Offset: 0},
		},
	}
	ends := kadm.ListedOffsets{
		"orders": {
			0: {Topic: "orders", Partition: 0, Offset: 100},
			1: {Topic: "orders", Partition: 1, Offset: 60},
		},
	}
	applyCompatOffsetsToGroupLags(lags, starts, ends)

	p0 := lags["g1"].Lag["orders"][0]
	if p0.End.Offset != 100 || p0.Start.Offset != 5 || p0.Lag != 60 {
		t.Fatalf("partition 0 = end %d start %d lag %d, want end 100 start 5 lag 60",
			p0.End.Offset, p0.Start.Offset, p0.Lag)
	}
	if got := lags["g1"].Lag.Total(); got != 120 {
		t.Fatalf("total lag = %d, want 120", got)
	}
	if groupLagsNeedOffsetRepair(lags) {
		t.Fatal("repaired lags should no longer need repair")
	}

	// A genuinely valid lag must not trigger the extra ListOffsets calls.
	ok := kadm.DescribedGroupLags{
		"g2": {Group: "g2", Lag: kadm.GroupLag{
			"orders": {0: {
				Topic: "orders", Partition: 0,
				End: kadm.ListedOffset{Topic: "orders", Partition: 0, Offset: 100},
				Lag: 10,
			}},
		}},
	}
	if groupLagsNeedOffsetRepair(ok) {
		t.Fatal("valid end offsets must not trigger repair")
	}
}

func TestMergeListOffsetsResponseV1(t *testing.T) {
	resp := kmsg.NewPtrListOffsetsResponse()
	resp.Version = 1
	rt := kmsg.NewListOffsetsResponseTopic()
	rt.Topic = "orders"
	p0 := kmsg.NewListOffsetsResponseTopicPartition()
	p0.Partition = 0
	p0.Offset = 99
	rt.Partitions = []kmsg.ListOffsetsResponseTopicPartition{p0}
	resp.Topics = []kmsg.ListOffsetsResponseTopic{rt}

	list := make(kadm.ListedOffsets)
	mergeListOffsetsResponse(list, resp)

	if lo, ok := list.Lookup("orders", 0); !ok || lo.Err != nil || lo.Offset != 99 {
		t.Fatalf("partition 0 = %+v (ok=%v), want offset 99", lo, ok)
	}
}
