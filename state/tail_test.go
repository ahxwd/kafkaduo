package state

import (
	"testing"

	"mygo-kafkatool/kafka"
)

func TestTrimTailWindow(t *testing.T) {
	msgs := make([]kafka.MessageRecord, 0, 8)
	for i := 0; i < 5; i++ {
		msgs = append(msgs, kafka.MessageRecord{Partition: 0, Offset: int64(i), ValueSize: i})
	}

	trimmed := trimTailWindow(msgs, 3)
	if len(trimmed) != 3 || trimmed[0].Offset != 2 || trimmed[2].Offset != 4 {
		t.Fatalf("trimTailWindow kept %+v, want offsets 2..4", trimmed)
	}
	if len(msgs) != 5 || msgs[0].Offset != 0 {
		t.Fatalf("trimTailWindow mutated its input: %+v", msgs)
	}
	// Trimming must not alias the input backing array, otherwise dropped
	// payloads would stay reachable through the new slice.
	if &trimmed[0] == &msgs[2] {
		t.Fatal("trimTailWindow aliased the input slice")
	}

	if got := trimTailWindow(msgs, 5); len(got) != 5 {
		t.Fatalf("trimTailWindow at exact limit = %d, want 5", len(got))
	}
	if got := trimTailWindow(msgs, 10); len(got) != 5 {
		t.Fatalf("trimTailWindow below limit = %d, want 5", len(got))
	}
}

func TestContainsMessageKey(t *testing.T) {
	msgs := []kafka.MessageRecord{
		{Partition: 0, Offset: 7},
		{Partition: 1, Offset: 8},
	}
	if !containsMessageKey(msgs, MessageKey(msgs[1])) {
		t.Error("existing key not found")
	}
	if containsMessageKey(msgs, MessageKey(kafka.MessageRecord{Partition: 0, Offset: 99})) {
		t.Error("missing key reported present")
	}
}
