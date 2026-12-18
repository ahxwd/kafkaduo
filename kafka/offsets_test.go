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
