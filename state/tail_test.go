// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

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

func TestTrimTailWindowBytes(t *testing.T) {
	size := kafka.MessageRetainedBytes(kafka.MessageRecord{Value: []byte("keep")})
	msgs := make([]kafka.MessageRecord, 0, 6)
	for i := 0; i < 6; i++ {
		msgs = append(msgs, kafka.MessageRecord{Partition: 0, Offset: int64(i), Value: []byte("keep")})
	}
	if got := kafka.MessageRetainedBytes(msgs[0]); got != size {
		t.Fatalf("record size %d != %d", got, size)
	}
	// Byte budget allows two records even though the count limit is 10.
	trimmed := trimTailWindowBytes(msgs, 10, size*2+size/2)
	if len(trimmed) != 2 || trimmed[0].Offset != 4 || trimmed[1].Offset != 5 {
		t.Fatalf("byte trim kept %d records (%v..%v), want offsets 4..5", len(trimmed), trimmed[0].Offset, trimmed[len(trimmed)-1].Offset)
	}
	if &trimmed[0] == &msgs[4] {
		t.Fatal("byte trim aliased the input slice")
	}
	// A single oversized record is always kept (newest wins).
	single := trimTailWindowBytes(msgs, 10, 1)
	if len(single) != 1 || single[0].Offset != 5 {
		t.Fatalf("oversized budget kept %+v, want only newest offset 5", single)
	}
	// Count limit still applies when the byte budget is generous.
	count := trimTailWindowBytes(msgs, 3, 1<<20)
	if len(count) != 3 || count[0].Offset != 3 || count[2].Offset != 5 {
		t.Fatalf("count trim kept %+v, want offsets 3..5", count)
	}
}

func TestMessageWindowBoundsAndReleasesDroppedSlots(t *testing.T) {
	rec := func(offset int64) kafka.MessageRecord {
		return kafka.MessageRecord{Partition: 0, Offset: offset, Value: []byte("payload")}
	}
	maxBytes := kafka.MessageRetainedBytes(rec(0))*3 + 1
	w := newMessageWindow(3, maxBytes)
	for i := int64(0); i < 6; i++ {
		w.add([]kafka.MessageRecord{rec(i)})
	}
	snap := w.snapshot()
	if len(snap) != 3 || snap[0].Offset != 3 || snap[2].Offset != 5 {
		t.Fatalf("window kept %d offsets %v..%v, want 3..5", len(snap), snap[0].Offset, snap[len(snap)-1].Offset)
	}
	if want := kafka.MessageRetainedBytes(snap[0]) * 3; w.bytes != want {
		t.Errorf("window bytes = %d, want %d", w.bytes, want)
	}
	// Dropped slots must not keep payload references before compaction.
	for i := 0; i < w.start; i++ {
		if w.buf[i].Value != nil {
			t.Errorf("dropped slot %d still references payload", i)
		}
	}

	// Count limit dominates when the byte budget is large.
	w = newMessageWindow(3, 1<<20)
	for i := int64(0); i < 10; i++ {
		w.add([]kafka.MessageRecord{rec(i)})
	}
	snap = w.snapshot()
	if len(snap) != 3 || snap[0].Offset != 7 || snap[2].Offset != 9 {
		t.Fatalf("count window kept %+v, want offsets 7..9", snap)
	}

	// Byte budget keeps fewer than the count limit; an oversized record is
	// still retained alone.
	w = newMessageWindow(10, kafka.MessageRetainedBytes(rec(0)))
	w.add([]kafka.MessageRecord{rec(0), rec(1)})
	snap = w.snapshot()
	if len(snap) != 1 || snap[0].Offset != 1 {
		t.Fatalf("byte-limited window kept %d offsets, want only newest 1", len(snap))
	}
	if w.bytes != kafka.MessageRetainedBytes(rec(1)) {
		t.Errorf("byte-limited window bytes = %d, want one record", w.bytes)
	}

	// Batched appends keep only the newest records of the batch.
	w = newMessageWindow(2, 1<<20)
	batch := make([]kafka.MessageRecord, 5)
	for i := range batch {
		batch[i] = rec(int64(i))
	}
	w.add(batch)
	snap = w.snapshot()
	if len(snap) != 2 || snap[0].Offset != 3 || snap[1].Offset != 4 {
		t.Fatalf("batch window kept %+v, want offsets 3..4", snap)
	}
}
