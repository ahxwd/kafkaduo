// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"bytes"
	"slices"
	"testing"
)

func TestDiscoverAndExtractMessageColumns(t *testing.T) {
	raw := []byte(`{"eventType":"order.created","orderId":"ORD-1","nested":{"a":1},"amount":6597}`)
	msgs := []MessageRecord{
		{
			Headers: []MessageHeader{
				{Key: "trace-id", Value: []byte("trace-1")},
				{Key: "eventType", Value: []byte("header-event")},
			},
			Value: raw,
		},
		{
			Headers: []MessageHeader{{Key: "trace-id", Value: []byte("trace-2")}},
			Value:   []byte(`{"eventType":"order.paid","orderId":"ORD-2"}`),
		},
		{Value: []byte(`not json`)},
	}
	cols := DiscoverMessageColumns(msgs, 0)
	want := []MessageColumn{
		{Source: MessageColumnHeader, Key: "eventType"},
		{Source: MessageColumnHeader, Key: "trace-id"},
		{Source: MessageColumnJSON, Key: "amount"},
		{Source: MessageColumnJSON, Key: "eventType"},
		{Source: MessageColumnJSON, Key: "nested"},
		{Source: MessageColumnJSON, Key: "orderId"},
	}
	if !slices.Equal(cols, want) {
		t.Fatalf("columns = %+v, want %+v", cols, want)
	}
	if got := ExtractMessageColumn(msgs[0], MessageColumn{Source: MessageColumnHeader, Key: "trace-id"}); got != "trace-1" {
		t.Errorf("header extract = %q", got)
	}
	if got := ExtractMessageColumn(msgs[0], MessageColumn{Source: MessageColumnJSON, Key: "eventType"}); got != "order.created" {
		t.Errorf("json string extract = %q", got)
	}
	if got := ExtractMessageColumn(msgs[0], MessageColumn{Source: MessageColumnJSON, Key: "amount"}); got != "6597" {
		t.Errorf("json number extract = %q", got)
	}
	if got := ExtractMessageColumn(msgs[0], MessageColumn{Source: MessageColumnJSON, Key: "nested"}); got != `{"a":1}` {
		t.Errorf("json object extract = %q", got)
	}
	if got := ExtractMessageColumn(msgs[0], MessageColumn{Source: MessageColumnJSON, Key: "missing"}); got != "" {
		t.Errorf("missing field extract = %q", got)
	}
	if got := ExtractMessageColumn(msgs[2], MessageColumn{Source: MessageColumnJSON, Key: "eventType"}); got != "" {
		t.Errorf("non-JSON extract = %q", got)
	}
	if !bytes.Equal(msgs[0].Value, raw) {
		t.Error("column extraction mutated the message value")
	}
}

func TestDiscoverMessageColumnsHonorsScanLimitAndValidation(t *testing.T) {
	msgs := []MessageRecord{
		{Headers: []MessageHeader{{Key: "first", Value: []byte("1")}}},
		{Headers: []MessageHeader{{Key: "second", Value: []byte("2")}}},
	}
	cols := DiscoverMessageColumns(msgs, 1)
	if len(cols) != 1 || cols[0].Key != "first" {
		t.Fatalf("limit 1 columns = %+v", cols)
	}
	if (MessageColumn{Source: "bogus", Key: "x"}).Valid() {
		t.Error("bogus source should be invalid")
	}
	if (MessageColumn{Source: MessageColumnJSON, Key: " "}).Valid() {
		t.Error("blank key should be invalid")
	}
	long := make([]byte, 0, 600)
	for range 600 {
		long = append(long, 'x')
	}
	got := ExtractMessageColumn(MessageRecord{Value: []byte(`{"big":"` + string(long) + `"}`)}, MessageColumn{Source: MessageColumnJSON, Key: "big"})
	if len([]rune(got)) != maxExtractedColumnRunes+1 {
		t.Errorf("long value preview len = %d runes, want capped", len([]rune(got)))
	}
}
