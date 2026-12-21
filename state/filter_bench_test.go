// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"fmt"
	"strings"
	"testing"

	"mygo-kafkatool/kafka"
)

func benchMessages(n int) []kafka.MessageRecord {
	msgs := make([]kafka.MessageRecord, n)
	note := strings.Repeat("x", 120)
	for i := range msgs {
		payload := fmt.Sprintf(`{"orderId":"order-%06d","userId":"user-%05d","status":"PAID","amount":%d,"items":[{"sku":"SKU-%04d","qty":%d}],"note":"%s"}`,
			i, i%997, i*13, i%500, i%7, note)
		key := fmt.Sprintf("user-%05d", i%1000)
		msgs[i] = kafka.MessageRecord{
			Topic:      "orders",
			Partition:  int32(i % 8),
			Offset:     int64(i),
			Key:        []byte(key),
			Value:      []byte(payload),
			KeyPreview: key,
			ValPreview: payload,
			Headers:    []kafka.MessageHeader{{Key: "trace-id", Value: []byte(fmt.Sprintf("trace-%d", i))}},
		}
	}
	return msgs
}

// legacyKeywordFilter mirrors the previous implementation (build the joined
// haystack and lower-case it for every message) for comparison benchmarks.
func legacyKeywordFilter(msgs []kafka.MessageRecord, keyword string) []kafka.MessageRecord {
	q := strings.ToLower(strings.TrimSpace(keyword))
	if q == "" {
		return msgs
	}
	out := make([]kafka.MessageRecord, 0, len(msgs))
	for _, m := range msgs {
		if strings.Contains(strings.ToLower(messageSearchText(m)), q) {
			out = append(out, m)
		}
	}
	return out
}

func BenchmarkFilterKeyword(b *testing.B) {
	msgs := benchMessages(5000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = FilterMessages(msgs, "paid")
	}
}

func BenchmarkFilterKeywordLegacy(b *testing.B) {
	msgs := benchMessages(5000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = legacyKeywordFilter(msgs, "paid")
	}
}

func BenchmarkFilterKeywordMiss(b *testing.B) {
	msgs := benchMessages(5000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = FilterMessages(msgs, "not-present-anywhere")
	}
}

func BenchmarkFilterRegex(b *testing.B) {
	msgs := benchMessages(5000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, _ = FilterMessagesMode(msgs, `orderId.*order-0042`, FilterRegex)
	}
}

func BenchmarkContainsFold(b *testing.B) {
	s := `{"orderId":"order-000042","userId":"user-00042","status":"PAID","note":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !ContainsFold(s, "paid") {
			b.Fatal("miss")
		}
	}
}
