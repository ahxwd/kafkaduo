// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"encoding/base64"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

func newV014State(t *testing.T, p kafka.ClusterProfile) *AppState {
	t.Helper()
	st := newStateWithStore(t)
	st.Profiles.Set([]kafka.ClusterProfile{p})
	st.ActiveProfileID.Set(p.ID)
	st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	return st
}

func v014TopicTab(p kafka.ClusterProfile) WorkspaceTab {
	return WorkspaceTab{
		ID:        "topic:" + p.ID + ":orders",
		Kind:      TabTopic,
		Title:     "Topic · orders",
		Topic:     "orders",
		ProfileID: p.ID,
	}
}

func TestActiveProfileSnapshot(t *testing.T) {
	st := newStateWithStore(t)
	if _, ok := st.ActiveProfileSnapshot(); ok {
		t.Fatal("empty state should not have an active profile snapshot")
	}
	p := kafka.NewProfile()
	p.ID = "snap"
	p.Name = "快照连接"
	p.Env = kafka.EnvProd
	p.ReadOnly = true
	st.Profiles.Set([]kafka.ClusterProfile{p})
	st.ActiveProfileID.Set(p.ID)

	got, ok := st.ActiveProfileSnapshot()
	if !ok {
		t.Fatal("active profile snapshot missing")
	}
	if got.ID != p.ID || got.Env != kafka.EnvProd || !got.ReadOnly || !got.IsProd() {
		t.Fatalf("snapshot = %+v", got)
	}
	// It reads through Peek so it is safe inside one-shot view bodies.
	tt := ui.NewTester(func() { _, _ = st.ActiveProfileSnapshot() }, 200, 100)
	defer tt.Close()
	if u := tt.Untracked(); len(u) != 0 {
		t.Fatalf("ActiveProfileSnapshot registered untracked reads: %v", u)
	}
}

// TestReadOnlyBlocksMutatingStateOperations verifies every mutating state
// operation stops before touching the cluster when the connection is
// read-only, and leaves the relevant result/UI signals untouched or marked
// with the read-only message.
func TestReadOnlyBlocksMutatingStateOperations(t *testing.T) {
	p := kafka.NewProfile()
	p.ID = "ro"
	p.Name = "只读连接"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-ro"
	p.Env = kafka.EnvProd
	p.ReadOnly = true
	st := newV014State(t, p)

	tab := v014TopicTab(p)
	st.Tabs.Set([]WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, tab.Topic)
	d.SendKey.Set("k1")
	d.SendValue.Set(`{"a":1}`)
	d.Partitions.Set([]kafka.PartitionWatermark{{Partition: 0, End: 10}})

	// writeBlocked reports true and writeBlocked is a no-op for writable
	// connections.
	if !st.writeBlocked(nil, p, kafka.WriteSendMessage) {
		t.Fatal("read-only profile should be blocked")
	}
	writable := p
	writable.ReadOnly = false
	if st.writeBlocked(nil, writable, kafka.WriteSendMessage) {
		t.Fatal("writable profile should not be blocked")
	}

	// Send message.
	st.SendMessage(nil, tab.ID)
	if got := d.SendResult.Peek(); !strings.Contains(got, "只读模式已开启") {
		t.Errorf("SendResult = %q, want read-only message", got)
	}
	if d.Sending.Peek() {
		t.Error("send should not start while read-only")
	}

	// Topic configs.
	st.SaveTopicConfigs(nil, tab.ID, []kafka.TopicConfigChange{{Name: "retention.ms", NewValue: "1000"}})
	if got := d.ConfigResult.Peek(); !strings.Contains(got, "只读模式已开启") {
		t.Errorf("ConfigResult = %q, want read-only message", got)
	}
	if d.ConfigSaving.Peek() {
		t.Error("config save should not start while read-only")
	}

	// Add partitions / delete records: guarded before any async work and the
	// partitions table stays as it was.
	st.AddPartitions(nil, tab.ID, 4)
	st.DeleteRecords(nil, tab.ID, 0, 5)
	if got := d.Partitions.Peek(); len(got) != 1 || got[0].Partition != 0 {
		t.Errorf("partitions changed in read-only mode: %+v", got)
	}

	// Create / delete topic.
	st.CreateTopic(nil, "new-topic", 1, 1)
	st.DeleteTopic(nil, tab.Topic)
	if got := st.Tabs.Peek(); len(got) != 1 || got[0].ID != tab.ID {
		t.Errorf("tabs changed in read-only mode: %+v", got)
	}

	// Consumer groups: reset offsets and delete group must not clear detail.
	gd := st.Groups()
	gd.Detail.Set(&kafka.GroupDetail{Group: "g-empty", State: "Empty"})
	gd.SelectedGroup.Set("g-empty")
	st.ResetGroupOffsets(nil, kafka.ResetRequest{Group: "g-empty", Topic: "orders", Mode: kafka.ResetLatest})
	if gd.Resetting.Peek() {
		t.Error("offset reset should not start while read-only")
	}
	st.DeleteGroup(nil, "g-empty")
	if detail := gd.Detail.Peek(); detail == nil || detail.Group != "g-empty" {
		t.Errorf("group detail changed in read-only mode: %+v", detail)
	}
	if got := gd.SelectedGroup.Peek(); got != "g-empty" {
		t.Errorf("selected group changed in read-only mode: %q", got)
	}
}

// TestWriteBlockedToastAndAllowedWritable exercises writeBlocked with a real
// UI context: a read-only profile shows an error toast naming the connection
// and the blocked operation, while a writable profile is silent.
func TestWriteBlockedToastAndAllowedWritable(t *testing.T) {
	p := kafka.NewProfile()
	p.ID = "toast"
	p.Name = "只读提示"
	p.ReadOnly = true
	p.Env = kafka.EnvProd
	st := newV014State(t, p)

	blocked := false
	writableBlocked := true
	tt := ui.NewTester(func() {
		ui.Button("try-readonly").OnClick(func() {
			blocked = st.writeBlocked(ui.Current(), p, kafka.WriteDeleteTopic)
		})
		ui.Button("try-writable").OnClick(func() {
			w := p
			w.ReadOnly = false
			writableBlocked = st.writeBlocked(ui.Current(), w, kafka.WriteDeleteTopic)
		})
	}, 640, 420)
	t.Cleanup(tt.Close)

	if err := tt.Click("try-readonly"); err != nil {
		t.Fatalf("click read-only action: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !blocked {
		t.Fatal("read-only action was not blocked")
	}
	for _, want := range []string{"只读模式已开启", "连接“只读提示”已开启只读模式，已阻止：删除 Topic"} {
		if !tt.HasText(want) {
			t.Errorf("missing toast text %q; texts=%q", want, tt.Texts())
		}
	}

	if err := tt.Click("try-writable"); err != nil {
		t.Fatalf("click writable action: %v", err)
	}
	tt.Frame()
	if writableBlocked {
		t.Fatal("writable action should be allowed")
	}
}

func TestBuildComposerClone(t *testing.T) {
	msg := kafka.MessageRecord{
		Topic: "orders", Partition: 3, Offset: 7,
		Key:     []byte("user-1"),
		Value:   []byte(`{"orderId":101,"status":"PAID"}`),
		Headers: []kafka.MessageHeader{{Key: "trace-id", Value: []byte("abc-123")}},
	}
	binaryMsg := kafka.MessageRecord{
		Topic: "orders", Partition: 1,
		Key:     []byte{0xff, 0x00, 0x01},
		Value:   []byte{0xfe, 0x01},
		Headers: []kafka.MessageHeader{{Key: "bin", Value: []byte{0x00, 0xff}}},
	}

	t.Run("text auto partition", func(t *testing.T) {
		c := BuildComposerClone(msg, kafka.DecodeText, false)
		if c.Partition != "" {
			t.Errorf("Partition = %q, want auto", c.Partition)
		}
		if c.Key != "user-1" || c.KeyEnc != kafka.EncodingText {
			t.Errorf("Key = %q enc=%q", c.Key, c.KeyEnc)
		}
		if c.Value != `{"orderId":101,"status":"PAID"}` || c.ValueEnc != kafka.EncodingText {
			t.Errorf("Value = %q enc=%q", c.Value, c.ValueEnc)
		}
		if len(c.Headers) != 1 || c.Headers[0].Key != "trace-id" || string(c.Headers[0].Value) != "abc-123" {
			t.Errorf("Headers = %+v", c.Headers)
		}
	})

	t.Run("text pinned partition", func(t *testing.T) {
		c := BuildComposerClone(msg, kafka.DecodeText, true)
		if c.Partition != "3" {
			t.Errorf("Partition = %q, want 3", c.Partition)
		}
	})

	t.Run("json pretty prints valid body", func(t *testing.T) {
		c := BuildComposerClone(msg, kafka.DecodeJSON, false)
		pretty, err := kafka.FormatJSONInput(string(msg.Value))
		if err != nil {
			t.Fatal(err)
		}
		if c.Value != pretty || c.ValueEnc != kafka.EncodingJSON {
			t.Errorf("Value = %q enc=%q, want pretty JSON", c.Value, c.ValueEnc)
		}
		if c.Key != "user-1" || c.KeyEnc != kafka.EncodingText {
			t.Errorf("Key = %q enc=%q", c.Key, c.KeyEnc)
		}
	})

	t.Run("json falls back for non-JSON and binary", func(t *testing.T) {
		nonJSON := msg
		nonJSON.Value = []byte("plain text")
		c := BuildComposerClone(nonJSON, kafka.DecodeJSON, false)
		if c.Value != "plain text" || c.ValueEnc != kafka.EncodingText {
			t.Errorf("non-JSON value = %q enc=%q", c.Value, c.ValueEnc)
		}
		b := BuildComposerClone(binaryMsg, kafka.DecodeJSON, false)
		if b.Value != hex.EncodeToString(binaryMsg.Value) || b.ValueEnc != kafka.EncodingHex {
			t.Errorf("binary JSON-mode value = %q enc=%q", b.Value, b.ValueEnc)
		}
		if b.Key != hex.EncodeToString(binaryMsg.Key) || b.KeyEnc != kafka.EncodingHex {
			t.Errorf("binary JSON-mode key = %q enc=%q", b.Key, b.KeyEnc)
		}
	})

	t.Run("hex mode", func(t *testing.T) {
		c := BuildComposerClone(binaryMsg, kafka.DecodeHex, true)
		if c.Partition != "1" || c.KeyEnc != kafka.EncodingHex || c.ValueEnc != kafka.EncodingHex {
			t.Errorf("encodings = %+v", c)
		}
		if c.Key != hex.EncodeToString(binaryMsg.Key) || c.Value != hex.EncodeToString(binaryMsg.Value) {
			t.Errorf("hex payload Key=%q Value=%q", c.Key, c.Value)
		}
		if len(c.Headers) != 1 || string(c.Headers[0].Value) != "00ff" {
			t.Errorf("binary header = %+v", c.Headers)
		}
	})

	t.Run("base64 mode", func(t *testing.T) {
		c := BuildComposerClone(msg, kafka.DecodeBase64, false)
		if c.KeyEnc != kafka.EncodingBase64 || c.ValueEnc != kafka.EncodingBase64 {
			t.Errorf("encodings = %+v", c)
		}
		if c.Key != base64.StdEncoding.EncodeToString(msg.Key) ||
			c.Value != base64.StdEncoding.EncodeToString(msg.Value) {
			t.Errorf("base64 payload Key=%q Value=%q", c.Key, c.Value)
		}
	})

	t.Run("xml falls back to text", func(t *testing.T) {
		xmlMsg := kafka.MessageRecord{Value: []byte("<order id=\"1\"/>")}
		c := BuildComposerClone(xmlMsg, kafka.DecodeXML, false)
		if c.Value != `<order id="1"/>` || c.ValueEnc != kafka.EncodingText {
			t.Errorf("xml value = %q enc=%q", c.Value, c.ValueEnc)
		}
		if c.Key != "" || c.KeyEnc != kafka.EncodingText {
			t.Errorf("empty key = %q enc=%q", c.Key, c.KeyEnc)
		}
	})

	t.Run("binary fallback in text mode", func(t *testing.T) {
		c := BuildComposerClone(binaryMsg, kafka.DecodeText, false)
		if c.Value != hex.EncodeToString(binaryMsg.Value) || c.ValueEnc != kafka.EncodingHex {
			t.Errorf("binary value = %q enc=%q", c.Value, c.ValueEnc)
		}
		if c.Key != hex.EncodeToString(binaryMsg.Key) || c.KeyEnc != kafka.EncodingHex {
			t.Errorf("binary key = %q enc=%q", c.Key, c.KeyEnc)
		}
	})
}

func TestCloneMessageToComposer(t *testing.T) {
	p := kafka.NewProfile()
	p.ID = "clone"
	p.Name = "克隆连接"
	st := newV014State(t, p)
	tab := v014TopicTab(p)
	st.Tabs.Set([]WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, tab.Topic)
	d.DecodeMode.Set(DecodeModeIndex(string(kafka.DecodeJSON)))
	d.SendResult.Set("old result")
	d.SubTab.Set(SubTabMessages)

	msg := kafka.MessageRecord{
		Topic: "orders", Partition: 2, Offset: 9,
		Key:     []byte("k1"),
		Value:   []byte(`{"b":2,"a":1}`),
		Headers: []kafka.MessageHeader{{Key: "trace", Value: []byte("t-1")}, {Key: "src", Value: []byte("web")}},
	}
	st.CloneMessageToComposer(nil, tab.ID, msg, false)

	if got := d.SubTab.Peek(); got != SubTabSend {
		t.Errorf("SubTab = %d, want send tab %d", got, SubTabSend)
	}
	if got := d.SendPartition.Peek(); got != "" {
		t.Errorf("SendPartition = %q, want auto", got)
	}
	if got := d.SendKey.Peek(); got != "k1" {
		t.Errorf("SendKey = %q", got)
	}
	if got := d.SendKeyEnc.Peek(); got != string(kafka.EncodingText) {
		t.Errorf("SendKeyEnc = %q", got)
	}
	pretty, err := kafka.FormatJSONInput(string(msg.Value))
	if err != nil {
		t.Fatal(err)
	}
	if got := d.SendValue.Peek(); got != pretty {
		t.Errorf("SendValue = %q, want %q", got, pretty)
	}
	if got := d.SendValueEnc.Peek(); got != string(kafka.EncodingJSON) {
		t.Errorf("SendValueEnc = %q", got)
	}
	if got := d.SendCount.Peek(); got != "1" {
		t.Errorf("SendCount = %q", got)
	}
	if got := d.SendResult.Peek(); got != "" {
		t.Errorf("SendResult = %q, want cleared", got)
	}
	headers := d.SendHeaders.Peek()
	if len(headers) != 2 {
		t.Fatalf("SendHeaders = %+v", headers)
	}
	if headers[0].Key.Peek() != "trace" || headers[0].Value.Peek() != "t-1" ||
		headers[1].Key.Peek() != "src" || headers[1].Value.Peek() != "web" {
		t.Errorf("headers = %+v", headers)
	}

	// Pinning the original partition in Hex mode re-encodes the payload.
	d.DecodeMode.Set(DecodeModeIndex(string(kafka.DecodeHex)))
	d.SendResult.Set("stale")
	st.CloneMessageToComposer(nil, tab.ID, msg, true)
	if got := d.SendPartition.Peek(); got != "2" {
		t.Errorf("pinned SendPartition = %q, want 2", got)
	}
	if got := d.SendValueEnc.Peek(); got != string(kafka.EncodingHex) {
		t.Errorf("hex SendValueEnc = %q", got)
	}
	if got := d.SendValue.Peek(); got != hex.EncodeToString(msg.Value) {
		t.Errorf("hex SendValue = %q", got)
	}
	if got := d.SendResult.Peek(); got != "" {
		t.Errorf("SendResult = %q, want cleared after second clone", got)
	}

	// Unknown tab IDs are ignored.
	st.CloneMessageToComposer(nil, "missing-tab", msg, false)
}

func TestCloneMessageToComposerToast(t *testing.T) {
	p := kafka.NewProfile()
	p.ID = "clone-toast"
	p.Name = "克隆提示"
	st := newV014State(t, p)
	tab := v014TopicTab(p)
	st.Tabs.Set([]WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, tab.Topic)
	msg := kafka.MessageRecord{Topic: "orders", Partition: 1, Value: []byte("hello")}

	tt := ui.NewTester(func() {
		ui.Button("clone-auto").OnClick(func() { st.CloneMessageToComposer(ui.Current(), tab.ID, msg, false) })
		ui.Button("clone-pin").OnClick(func() { st.CloneMessageToComposer(ui.Current(), tab.ID, msg, true) })
	}, 900, 500)
	t.Cleanup(tt.Close)

	if err := tt.Click("clone-auto"); err != nil {
		t.Fatalf("click clone-auto: %v", err)
	}
	tt.Frame()
	for _, want := range []string{"已克隆到发送区", "已带入 Key / Headers / Value，目标：自动分区"} {
		if !tt.HasText(want) {
			t.Errorf("missing toast %q; texts=%q", want, tt.Texts())
		}
	}
	if d.SendPartition.Peek() != "" {
		t.Errorf("auto clone partition = %q", d.SendPartition.Peek())
	}

	if err := tt.Click("clone-pin"); err != nil {
		t.Fatalf("click clone-pin: %v", err)
	}
	tt.Frame()
	for _, want := range []string{"已重发到原分区", "目标：分区 1"} {
		if !tt.HasText(want) {
			t.Errorf("missing toast %q; texts=%q", want, tt.Texts())
		}
	}
	if d.SendPartition.Peek() != "1" {
		t.Errorf("pinned clone partition = %q", d.SendPartition.Peek())
	}
}

func TestGroupLagSnapshotState(t *testing.T) {
	p := kafka.NewProfile()
	p.ID = "lag"
	p.Name = "Lag 连接"
	st := newV014State(t, p)
	gd := st.Groups()
	snapOf := func(g string) *kafka.GroupLagSnapshot { return gd.LagSnapshots.Peek()[g] }
	if len(gd.LagSnapshots.Peek()) != 0 {
		t.Fatal("new groups data should start without snapshots")
	}

	// Saving without a loaded detail shows an error and stores nothing.
	tt := ui.NewTester(func() {
		ui.Button("save-missing").OnClick(func() {
			st.SaveGroupLagSnapshot(ui.Current(), "g1")
		})
		ui.Button("save").OnClick(func() {
			st.SaveGroupLagSnapshot(ui.Current(), "g1")
		})
	}, 900, 500)
	t.Cleanup(tt.Close)
	if err := tt.Click("save-missing"); err != nil {
		t.Fatalf("click save-missing: %v", err)
	}
	tt.Frame()
	if snapOf("g1") != nil {
		t.Fatalf("snapshot stored without detail: %+v", snapOf("g1"))
	}
	if !tt.HasText("消费组详情尚未加载") {
		t.Errorf("missing missing-detail toast; texts=%q", tt.Texts())
	}

	// Save a snapshot from the loaded detail.
	detail := &kafka.GroupDetail{
		Group: "g1", State: "Stable",
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 10, LogEnd: 100, Lag: 90},
			{Topic: "orders", Partition: 1, Current: 20, LogEnd: 50, Lag: 30},
		},
		TotalLag: 120, TotalCurrent: 30, TotalEnd: 150,
	}
	gd.Detail.Set(detail)
	if err := tt.Click("save"); err != nil {
		t.Fatalf("click save: %v", err)
	}
	tt.Frame()
	snap := snapOf("g1")
	if snap == nil {
		t.Fatal("snapshot not stored")
	}
	if snap.Group != "g1" || snap.TotalLag != 120 || len(snap.Partitions) != 2 {
		t.Errorf("snapshot = %+v", snap)
	}
	if snap.SavedAt <= 0 || time.Since(time.UnixMilli(snap.SavedAt)) > time.Minute {
		t.Errorf("SavedAt = %d", snap.SavedAt)
	}
	for _, want := range []string{"已保存 Lag 快照", "g1 · 总 Lag 120 · 2 个分区"} {
		if !tt.HasText(want) {
			t.Errorf("missing snapshot toast %q; texts=%q", want, tt.Texts())
		}
	}

	// A snapshot for another group does not leak into this group's delta.
	if delta, ok := snap.Delta("orders", 0, 95); !ok || delta != 5 {
		t.Errorf("delta = %d ok=%v, want 5", delta, ok)
	}
	if _, ok := snap.Delta("orders", 2, 10); ok {
		t.Error("unknown partition should not report a delta")
	}

	// Each consumer group keeps its own snapshot: saving a second group does
	// not overwrite the first one, and clearing one leaves the other intact.
	detail2 := &kafka.GroupDetail{
		Group: "g2", State: "Stable",
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "payments", Partition: 0, Current: 5, LogEnd: 25, Lag: 20},
		},
		TotalLag: 20, TotalCurrent: 5, TotalEnd: 25,
	}
	// Save a snapshot for a second group directly (the harness button always
	// saves g1) and verify the per-group map semantics.
	gd.LagSnapshots.Update(func(m map[string]*kafka.GroupLagSnapshot) map[string]*kafka.GroupLagSnapshot {
		cp := map[string]*kafka.GroupLagSnapshot{}
		for k, v := range m {
			cp[k] = v
		}
		cp["g2"] = kafka.SnapshotGroupLag(detail2, time.Now())
		return cp
	})
	st.ClearGroupLagSnapshot("g1")
	if snapOf("g1") != nil {
		t.Errorf("g1 snapshot not cleared: %+v", snapOf("g1"))
	}
	if snapOf("g2") == nil {
		t.Errorf("clearing g1 must keep g2 snapshot: %+v", gd.LagSnapshots.Peek())
	}
	st.ClearGroupLagSnapshot("g2")
	if len(gd.LagSnapshots.Peek()) != 0 {
		t.Errorf("snapshots not cleared: %+v", gd.LagSnapshots.Peek())
	}

	// Resetting the runtime (disconnect) also drops every snapshot.
	gd.LagSnapshots.Set(map[string]*kafka.GroupLagSnapshot{"g1": snap})
	st.DisconnectCluster(nil, p.ID)
	gd2 := st.Groups()
	if len(gd2.LagSnapshots.Peek()) != 0 {
		t.Errorf("snapshot survived disconnect: %+v", gd2.LagSnapshots.Peek())
	}
}
