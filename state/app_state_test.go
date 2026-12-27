// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"strconv"
	"strings"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

func newTopicData() *TopicData {
	return &TopicData{
		FetchPartition: ui.NewSignal(""), FetchStart: ui.NewSignal(string(kafka.StartLatest)),
		FetchOffset: ui.NewSignal(""), FetchTimestamp: ui.NewSignal(""), FetchLimit: ui.NewSignal("100"),
		SendPartition: ui.NewSignal(""), SendKey: ui.NewSignal(""), SendKeyEnc: ui.NewSignal("text"),
		SendValue: ui.NewSignal(""), SendValueEnc: ui.NewSignal("text"), SendCount: ui.NewSignal("1"),
		SendHeaders: ui.NewSignalFunc([]HeaderRow{}, nil),
	}
}

func TestBuildFetchRequestModes(t *testing.T) {
	d := newTopicData()
	req, err := BuildFetchRequest("orders", d)
	if err != nil {
		t.Fatal(err)
	}
	if req.Topic != "orders" || req.Partition != -1 || req.Start != kafka.StartLatest || req.Limit != 100 {
		t.Errorf("defaults = %+v", req)
	}

	// Earliest on a specific partition.
	d.FetchStart.Set(string(kafka.StartEarliest))
	d.FetchPartition.Set("3")
	d.FetchLimit.Set("25")
	req, err = BuildFetchRequest("orders", d)
	if err != nil || req.Start != kafka.StartEarliest || req.Partition != 3 || req.Limit != 25 {
		t.Errorf("earliest = %+v err=%v", req, err)
	}

	// Explicit offset.
	d.FetchStart.Set(string(kafka.StartOffset))
	d.FetchOffset.Set("1000")
	req, err = BuildFetchRequest("orders", d)
	if err != nil || req.Start != kafka.StartOffset || req.Offset != 1000 {
		t.Errorf("offset = %+v err=%v", req, err)
	}
	d.FetchOffset.Set("abc")
	if _, err := BuildFetchRequest("orders", d); err == nil {
		t.Error("expected error for non-numeric offset")
	}
	d.FetchOffset.Set("-5")
	if _, err := BuildFetchRequest("orders", d); err == nil {
		t.Error("expected error for negative offset")
	}

	// Timestamp accepts a date-time string and milliseconds.
	d.FetchStart.Set(string(kafka.StartTimestamp))
	d.FetchTimestamp.Set("2026-01-02 03:04:05")
	req, err = BuildFetchRequest("orders", d)
	if err != nil || req.Start != kafka.StartTimestamp || req.TimestampMs == 0 {
		t.Errorf("timestamp = %+v err=%v", req, err)
	}
	d.FetchTimestamp.Set("1700000000000")
	req, err = BuildFetchRequest("orders", d)
	if err != nil || req.TimestampMs != 1700000000000 {
		t.Errorf("timestamp ms = %+v err=%v", req, err)
	}
	d.FetchTimestamp.Set("not a time")
	if _, err := BuildFetchRequest("orders", d); err == nil {
		t.Error("expected error for invalid timestamp")
	}

	// Partition values must fit Kafka's signed int32 field; a huge value
	// must not wrap to a valid-looking partition (for example 2^32 -> 0).
	d.FetchPartition.Set("4294967296")
	if _, err := BuildFetchRequest("orders", d); err == nil || !strings.Contains(err.Error(), "分区选择无效") {
		t.Errorf("overflow partition error = %v, want 分区选择无效", err)
	}
	d.FetchPartition.Set("3")

	// Limit bounds.
	d.FetchStart.Set(string(kafka.StartLatest))
	d.FetchTimestamp.Set("")
	d.FetchLimit.Set("0")
	if _, err := BuildFetchRequest("orders", d); err == nil {
		t.Error("expected error for limit 0")
	}
	d.FetchLimit.Set("2000")
	if _, err := BuildFetchRequest("orders", d); err != nil {
		t.Errorf("limit 2000 should be accepted: %v", err)
	}
	d.FetchLimit.Set(strconv.Itoa(MaxFetchLimit + 1))
	if _, err := BuildFetchRequest("orders", d); err == nil {
		t.Errorf("expected error for limit above %d", MaxFetchLimit)
	}
}

func TestFilterMessages(t *testing.T) {
	msgs := []kafka.MessageRecord{
		{Key: []byte("user-1"), Value: []byte(`{"status":"PAID"}`), Headers: []kafka.MessageHeader{{Key: "trace-id", Value: []byte("abc-123")}}},
		{Key: []byte("user-2"), Value: []byte(`{"status":"NEW"}`)},
	}
	if got := FilterMessages(msgs, ""); len(got) != 2 {
		t.Fatalf("empty filter = %d", len(got))
	}
	if got := FilterMessages(msgs, "PAID"); len(got) != 1 || string(got[0].Key) != "user-1" {
		t.Fatalf("value filter = %+v", got)
	}
	if got := FilterMessages(msgs, "abc-123"); len(got) != 1 || string(got[0].Key) != "user-1" {
		t.Fatalf("header filter = %+v", got)
	}
	if got := FilterMessages(msgs, "user-9"); len(got) != 0 {
		t.Fatalf("no-match filter = %+v", got)
	}
}

func TestFilterMessagesRegex(t *testing.T) {
	msgs := []kafka.MessageRecord{
		{Key: []byte("user-1"), Value: []byte(`{"orderId":101,"status":"PAID"}`), Headers: []kafka.MessageHeader{{Key: "trace-id", Value: []byte("abc-123")}}},
		{Key: []byte("user-2"), Value: []byte(`{"orderId":202,"status":"NEW"}`)},
	}
	out, re, err := FilterMessagesMode(msgs, `orderId.*1`, FilterRegex)
	if err != nil || re == nil {
		t.Fatalf("compile regex: %v", err)
	}
	if len(out) != 1 || string(out[0].Key) != "user-1" {
		t.Fatalf("regex filter = %+v", out)
	}
	// Header value matched with a regex.
	out, _, err = FilterMessagesMode(msgs, `abc-\d+`, FilterRegex)
	if err != nil || len(out) != 1 || string(out[0].Key) != "user-1" {
		t.Fatalf("regex header filter = %+v, err=%v", out, err)
	}
	// Keyword mode still works and is case-insensitive.
	out, _, err = FilterMessagesMode(msgs, "paid", FilterKeyword)
	if err != nil || len(out) != 1 {
		t.Fatalf("keyword filter = %+v, err=%v", out, err)
	}
	// Invalid regex reports a friendly error.
	if _, _, err := FilterMessagesMode(msgs, `[`, FilterRegex); err == nil || !strings.Contains(err.Error(), "正则表达式无效") {
		t.Fatalf("invalid regex error = %v", err)
	}
	// Empty expression matches all.
	out, _, err = FilterMessagesMode(msgs, "", FilterRegex)
	if err != nil || len(out) != 2 {
		t.Fatalf("empty filter = %+v, err=%v", out, err)
	}
}

func TestBuildProduceRequest(t *testing.T) {
	d := newTopicData()
	d.SendKey.Set("k1")
	d.SendValue.Set(`{"a":1}`)
	d.SendHeaders.Set([]HeaderRow{
		{ID: 1, Key: ui.NewSignal("trace"), Value: ui.NewSignal("t-1")},
		{ID: 2, Key: ui.NewSignal("  "), Value: ui.NewSignal("ignored")},
	})
	req, err := BuildProduceRequest("orders", d)
	if err != nil {
		t.Fatal(err)
	}
	if req.Partition != -1 || req.Count != 1 || req.Key != "k1" || len(req.Headers) != 1 || req.Headers[0].Key != "trace" {
		t.Errorf("req = %+v", req)
	}

	d.SendPartition.Set("2")
	d.SendCount.Set("5")
	req, err = BuildProduceRequest("orders", d)
	if err != nil || req.Partition != 2 || req.Count != 5 {
		t.Errorf("batch = %+v err=%v", req, err)
	}

	d.SendPartition.Set("4294967296")
	if _, err := BuildProduceRequest("orders", d); err == nil || !strings.Contains(err.Error(), "分区选择无效") {
		t.Errorf("overflow send partition error = %v, want 分区选择无效", err)
	}
	d.SendPartition.Set("2")

	d.SendCount.Set("0")
	if _, err := BuildProduceRequest("orders", d); err == nil {
		t.Error("expected count validation error")
	}
	d.SendCount.Set("1001")
	if _, err := BuildProduceRequest("orders", d); err == nil {
		t.Error("expected count upper bound error")
	}

	// Invalid hex encoding is caught early.
	d.SendCount.Set("1")
	d.SendKeyEnc.Set(string(kafka.EncodingHex))
	d.SendKey.Set("zz")
	if _, err := BuildProduceRequest("orders", d); err == nil {
		t.Error("expected hex validation error")
	}
}

func TestStartTailRejectsInvalidPartitionOverflow(t *testing.T) {
	st := newStateWithStore(t)
	p := kafka.NewProfile()
	p.ID = "tail-overflow"
	p.Name = "扩容分区边界"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-tail-overflow"
	st.Profiles.Set([]kafka.ClusterProfile{p})
	st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	tab := WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]WorkspaceTab{tab})
	d := st.TopicDataFor(tab.ID, "orders")

	for _, raw := range []string{"4294967296", "9223372036854775808", "999999999999999999999999"} {
		d.TailErr.Set("")
		d.FetchPartition.Set(raw)
		st.StartTail(nil, tab.ID)
		if d.TailRunning.Peek() {
			t.Fatalf("StartTail accepted invalid partition %q", raw)
		}
		if err := d.TailErr.Peek(); !strings.Contains(err, "分区选择无效") {
			t.Fatalf("TailErr for %q = %q, want 分区选择无效", raw, err)
		}
	}
}

func TestParsePartitionKafkaInt32ProtocolBounds(t *testing.T) {
	for _, raw := range []string{"0", "1", "2147483647"} {
		got, err := ParsePartition(raw)
		if err != nil {
			t.Errorf("ParsePartition(%q) error = %v, want valid", raw, err)
			continue
		}
		if int64(got) < 0 {
			t.Errorf("ParsePartition(%q) = %d, want non-negative", raw, got)
		}
	}
	for _, raw := range []string{
		"", " ", "-1", "abc", "1.5",
		"2147483648", // INT32 overflow at the Kafka protocol boundary
		"4294967296", // 2^32, previously wrapped to partition 0
		"9223372036854775807",
		"9223372036854775808",  // beyond int64, also beyond INT32
		"18446744073709551616", // uint64 overflow
		"999999999999999999999999999",
	} {
		if got, err := ParsePartition(raw); err == nil {
			t.Errorf("ParsePartition(%q) = %d, want rejection", raw, got)
		} else if !strings.Contains(err.Error(), "分区选择无效") {
			t.Errorf("ParsePartition(%q) error = %q, want 分区选择无效", raw, err)
		}
	}
}

func TestParseTimestampField(t *testing.T) {
	if ms, err := ParseTimestampField("1700000000000"); err != nil || ms != 1700000000000 {
		t.Errorf("ms = %d err=%v", ms, err)
	}
	if _, err := ParseTimestampField("2026-01-02 03:04:05"); err != nil {
		t.Errorf("datetime: %v", err)
	}
	if _, err := ParseTimestampField("2026-01-02T03:04:05Z"); err != nil {
		t.Errorf("rfc3339: %v", err)
	}
	for _, bad := range []string{"", "yesterday", "12.5"} {
		if _, err := ParseTimestampField(bad); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func TestDetailTopicsAndMessageKey(t *testing.T) {
	detail := &kafka.GroupDetail{Partitions: []kafka.GroupPartitionLag{
		{Topic: "b", Partition: 0}, {Topic: "a", Partition: 1}, {Topic: "a", Partition: 0}, {Topic: "b", Partition: 1},
	}}
	topics := DetailTopics(detail)
	if len(topics) != 2 || topics[0] != "a" || topics[1] != "b" {
		t.Errorf("topics = %v", topics)
	}
	if DetailTopics(nil) != nil {
		t.Error("nil detail should give nil topics")
	}
	m := kafka.MessageRecord{Partition: 3, Offset: 42}
	if MessageKey(m) != "3-42" {
		t.Errorf("key = %q", MessageKey(m))
	}
}

func TestAppStateProfileCRUDWithStore(t *testing.T) {
	st := New(nil) // nil store: no persistence, in-memory only
	p := kafka.NewProfile()
	p.Name = "test"
	p.BootstrapServers = "127.0.0.1:9092"
	st.UpsertProfile(nil, p)
	if len(st.Profiles.Peek()) != 1 || st.ActiveProfileID.Peek() != p.ID {
		t.Fatalf("after upsert: profiles=%d active=%q", len(st.Profiles.Peek()), st.ActiveProfileID.Peek())
	}
	// Editing replaces in place.
	p2 := p
	p2.Name = "renamed"
	st.UpsertProfile(nil, p2)
	if len(st.Profiles.Peek()) != 1 || st.Profiles.Peek()[0].Name != "renamed" {
		t.Errorf("edit did not replace: %+v", st.Profiles.Peek())
	}
	st.DuplicateProfile(nil, p.ID)
	if len(st.Profiles.Peek()) != 2 {
		t.Errorf("duplicate failed: %d", len(st.Profiles.Peek()))
	}
	st.DeleteProfile(nil, p.ID)
	if len(st.Profiles.Peek()) != 1 || st.Profiles.Peek()[0].ID == p.ID {
		t.Errorf("delete failed: %+v", st.Profiles.Peek())
	}
}

func TestBuildProduceRequestJSONValue(t *testing.T) {
	d := newTopicData()
	d.SendValue.Set(`{"a": 1}`)
	d.SendValueEnc.Set(string(kafka.EncodingJSON))
	req, err := BuildProduceRequest("orders", d)
	if err != nil || req.ValueEnc != kafka.EncodingJSON || req.Value != `{"a": 1}` {
		t.Fatalf("json produce request = %+v err=%v", req, err)
	}
	d.SendValue.Set(`{"a":`)
	if _, err := BuildProduceRequest("orders", d); err == nil || !strings.Contains(err.Error(), "Value") || !strings.Contains(err.Error(), "JSON") {
		t.Errorf("invalid JSON error = %v", err)
	}
}
