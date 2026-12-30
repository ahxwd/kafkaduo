// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"fmt"
	"testing"
	"time"

	"mygo-kafkatool/kafka"
)

func TestFilterMessagesRegexParallelPreservesOrder(t *testing.T) {
	msgs := make([]kafka.MessageRecord, 3000)
	for i := range msgs {
		msgs[i] = kafka.MessageRecord{
			Topic: "orders", Partition: int32(i % 4), Offset: int64(i),
			Value: []byte(fmt.Sprintf(`{"orderId":"order-%06d","status":"PAID"}`, i)),
		}
	}
	out, re, err := FilterMessagesMode(msgs, `"order-00001\d"`, FilterRegex)
	if err != nil || re == nil {
		t.Fatalf("FilterMessagesMode regex error = %v re=%v", err, re)
	}
	if len(out) != 10 {
		t.Fatalf("parallel regex matched %d records, want 10", len(out))
	}
	for i, m := range out {
		if m.Offset != int64(10+i) {
			t.Fatalf("match %d offset = %d, want %d (order not preserved)", i, m.Offset, 10+i)
		}
	}
	// Compiling the same expression reuses the cached regexp.
	re2, err := CompileFilter(`"order-00001\d"`, FilterRegex)
	if err != nil || re2 != re {
		t.Fatalf("CompileFilter cache return = %p, want %p (err=%v)", re2, re, err)
	}
}

func TestFilterMessagesModeContextCancels(t *testing.T) {
	msgs := make([]kafka.MessageRecord, 20000)
	for i := range msgs {
		msgs[i] = kafka.MessageRecord{
			Topic: "orders", Partition: 0, Offset: int64(i),
			Value: []byte(fmt.Sprintf(`{"orderId":"order-%06d","status":"PAID"}`, i)),
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	if _, err := FilterMessagesModeContext(ctx, msgs, `orderId.*order-000001`, FilterRegex); err == nil {
		t.Fatal("cancelled regex filter should return context error")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("cancelled regex filter took %s, want prompt cancellation", elapsed)
	}
	if _, err := FilterMessagesModeContext(ctx, msgs, "paid", FilterKeyword); err == nil {
		t.Fatal("cancelled keyword filter should return context error")
	}
}
