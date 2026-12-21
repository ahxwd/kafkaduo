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

func benchWindowRecords(n int) []kafka.MessageRecord {
	msgs := make([]kafka.MessageRecord, n)
	for i := range msgs {
		msgs[i] = kafka.MessageRecord{
			Partition:  0,
			Offset:     int64(i),
			Key:        []byte("user-0001"),
			Value:      []byte(`{"orderId":"order-000001","status":"PAID","amount":13}`),
			KeyPreview: "user-0001",
			ValPreview: `{"orderId":"order-000001","status":"PAID","amount":13}`,
		}
	}
	return msgs
}

func BenchmarkMessageWindowAdd(b *testing.B) {
	batch := benchWindowRecords(50)
	w := newMessageWindow(1000, 48<<20)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.add(batch)
	}
}

func BenchmarkMessageWindowAddRolling(b *testing.B) {
	// A window that is already full and keeps evicting its oldest records is
	// the steady state of a busy live tail.
	batch := benchWindowRecords(10)
	w := newMessageWindow(500, 48<<20)
	w.add(benchWindowRecords(500))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.add(batch)
	}
}

func BenchmarkMessageWindowSnapshot(b *testing.B) {
	w := newMessageWindow(1000, 48<<20)
	w.add(benchWindowRecords(1000))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := len(w.snapshot()); got != 1000 {
			b.Fatalf("snapshot = %d", got)
		}
	}
}

func BenchmarkTrimTailWindow(b *testing.B) {
	msgs := benchWindowRecords(2000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := trimTailWindow(msgs, 500); len(got) != 500 {
			b.Fatalf("trimmed = %d", len(got))
		}
	}
}

func BenchmarkTrimTailWindowBytes(b *testing.B) {
	msgs := benchWindowRecords(2000)
	maxBytes := 500 * kafka.MessageRetainedBytes(msgs[0])
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := trimTailWindowBytes(msgs, 100000, maxBytes); len(got) == 0 {
			b.Fatal("trimmed to empty")
		}
	}
}

func BenchmarkFetchMatcherKeyword(b *testing.B) {
	match, err := compileFetchMatcher("paid", FilterKeyword)
	if err != nil || match == nil {
		b.Fatalf("compile: %v", err)
	}
	rec := kafka.ScanRecord{
		Key:   []byte("user-0001"),
		Value: []byte(`{"orderId":"order-000001","userId":"user-00001","status":"PAID","amount":13}`),
		Headers: []kafka.MessageHeader{
			{Key: "trace-id", Value: []byte("trace-0001")},
		},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !match(rec) {
			b.Fatal("miss")
		}
	}
}

func BenchmarkFetchMatcherRegex(b *testing.B) {
	match, err := compileFetchMatcher(`orderId.*order-000001`, FilterRegex)
	if err != nil || match == nil {
		b.Fatalf("compile: %v", err)
	}
	rec := kafka.ScanRecord{
		Key:   []byte("user-0001"),
		Value: []byte(`{"orderId":"order-000001","userId":"user-00001","status":"PAID","amount":13}`),
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !match(rec) {
			b.Fatal("miss")
		}
	}
}
