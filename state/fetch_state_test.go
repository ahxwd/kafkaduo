// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"bytes"
	"context"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"mygo-kafkatool/kafka"
)

func TestBuildFetchRequestLimitCapAndMatcher(t *testing.T) {
	if MaxFetchLimit != 100000 || kafka.MaxFetchLimit != 100000 {
		t.Fatalf("MaxFetchLimit = %d (kafka %d), want 100000", MaxFetchLimit, kafka.MaxFetchLimit)
	}
	d := newTopicData()
	d.MessageFilter = ui.NewSignal("")
	d.FilterMode = ui.NewSignal(FilterKeyword)

	// The hard cap itself is accepted; one above is rejected.
	d.FetchLimit.Set(strconv.Itoa(MaxFetchLimit))
	req, err := BuildFetchRequest("orders", d)
	if err != nil || req.Limit != MaxFetchLimit {
		t.Fatalf("limit 100000: req=%+v err=%v", req, err)
	}
	if req.Match != nil {
		t.Error("empty filter should leave Match nil")
	}
	d.FetchLimit.Set(strconv.Itoa(MaxFetchLimit + 1))
	if _, err := BuildFetchRequest("orders", d); err == nil || !strings.Contains(err.Error(), "100000") {
		t.Errorf("limit above cap error = %v, want cap message", err)
	}
	d.FetchLimit.Set("500")

	// Keyword matcher works on raw bytes (key / value / headers),
	// case-insensitively, and never matches unrelated records.
	d.MessageFilter.Set("PAID")
	req, err = BuildFetchRequest("orders", d)
	if err != nil || req.Match == nil {
		t.Fatalf("keyword matcher: req=%+v err=%v", req, err)
	}
	match := req.Match
	if !match(kafka.ScanRecord{Key: []byte("user-1"), Value: []byte(`{"status":"paid"}`)}) {
		t.Error("keyword should match value case-insensitively")
	}
	if !match(kafka.ScanRecord{Key: []byte("paid-key"), Value: []byte("{}")}) {
		t.Error("keyword should match key")
	}
	if !match(kafka.ScanRecord{Value: []byte("{}"), Headers: []kafka.MessageHeader{{Key: "Trace", Value: []byte("paid-1")}}}) {
		t.Error("keyword should match header key/value")
	}
	if match(kafka.ScanRecord{Key: []byte("user-2"), Value: []byte(`{"status":"NEW"}`)}) {
		t.Error("keyword matched an unrelated record")
	}

	// A keyword containing a field separator or newline defers to the UI's
	// combined-text filter by keeping every record.
	d.MessageFilter.Set("status=paid")
	req, err = BuildFetchRequest("orders", d)
	if err != nil || req.Match == nil || !req.Match(kafka.ScanRecord{Value: []byte("anything")}) {
		t.Errorf("separator keyword matcher: req=%+v err=%v", req, err)
	}

	// Regex matcher checks key / value / headers and reports invalid patterns.
	d.FilterMode.Set(FilterRegex)
	d.MessageFilter.Set(`order-\d+`)
	req, err = BuildFetchRequest("orders", d)
	if err != nil || req.Match == nil {
		t.Fatalf("regex matcher: req=%+v err=%v", req, err)
	}
	if !req.Match(kafka.ScanRecord{Value: []byte("order-42")}) {
		t.Error("regex should match value")
	}
	if !req.Match(kafka.ScanRecord{Value: []byte("{}"), Headers: []kafka.MessageHeader{{Key: "trace", Value: []byte("order-7")}}}) {
		t.Error("regex should match header value")
	}
	if req.Match(kafka.ScanRecord{Value: []byte("nothing")}) {
		t.Error("regex matched an unrelated record")
	}
	d.MessageFilter.Set("[")
	if _, err := BuildFetchRequest("orders", d); err == nil {
		t.Error("invalid regex should be rejected")
	}
}

// TestDropTopicDataReleasesBuffersAndCancelsScan verifies closing a topic tab
// cancels its scan, clears every retained buffer (messages, summary, configs,
// samples) and requests a delayed trim for the released payload.
func TestDropTopicDataReleasesBuffersAndCancelsScan(t *testing.T) {
	isolateMemoryTrim(t, func() {})
	st := newStateWithStore(t)
	p := kafka.NewProfile()
	p.ID = "drop-tab"
	p.Name = "关闭标签"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-drop"
	st.Profiles.Set([]kafka.ClusterProfile{p})
	st.ActiveProfileID.Set(p.ID)
	st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接"})

	tab := WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, tab.Topic)

	// More than 8 MiB of retained payload so releasing it triggers a trim.
	value := bytes.Repeat([]byte("x"), 4096)
	msgs := make([]kafka.MessageRecord, 3000)
	for i := range msgs {
		msgs[i] = kafka.MessageRecord{Partition: 0, Offset: int64(i), Value: value}
	}
	if retained := messagesRetainedBytes(msgs); retained < MemoryTrimThresholdBytes {
		t.Fatalf("fixture retained %d bytes, want >= %d", retained, MemoryTrimThresholdBytes)
	}
	d.Messages.Set(msgs)
	d.ScanSummary.Set(&kafka.ScanSummary{Topic: "orders", Scanned: 3000, Kept: 3000})
	d.Configs.Set([]kafka.TopicConfig{{Name: "retention.ms", Value: "1000"}})
	d.ConfigInputs = map[string]*ui.Signal[string]{"retention.ms": ui.NewSignal("2000")}
	d.VizSamples.Set([]kafka.SamplePoint{{AtMs: 1, MsgPerSec: 10}})
	d.ScanRunning.Set(true)
	scanCanceled := false
	d.scanCancel = func() { scanCanceled = true }
	// A pending tail cancel must be invoked as well.
	tailCanceled := false
	d.TailRunning.Set(true)
	d.tailCancel = func() { tailCanceled = true }

	st.DropTopicData(tab.ID)

	if !scanCanceled {
		t.Error("DropTopicData did not cancel the running scan")
	}
	if !tailCanceled {
		t.Error("DropTopicData did not cancel the running tail")
	}
	if d.scanCancel != nil || d.tailCancel != nil {
		t.Error("cancel funcs not cleared on drop")
	}
	if _, ok := st.topicData[tab.ID]; ok {
		t.Error("topic data still cached after drop")
	}
	if d.Messages.Peek() != nil || d.ScanSummary.Peek() != nil || d.Configs.Peek() != nil {
		t.Errorf("buffers not released: msgs=%v summary=%v configs=%v", d.Messages.Peek(), d.ScanSummary.Peek(), d.Configs.Peek())
	}
	if len(d.ConfigInputs) != 0 {
		t.Errorf("ConfigInputs not reset: %d entries", len(d.ConfigInputs))
	}
	if len(d.VizSamples.Peek()) != 0 {
		t.Errorf("VizSamples not cleared: %d samples", len(d.VizSamples.Peek()))
	}
	if d.ScanRunning.Peek() || d.TailRunning.Peek() {
		t.Error("running flags still true after drop")
	}
	idleTrimMu.Lock()
	pending := idleTrimTimer != nil
	idleTrimMu.Unlock()
	if !pending {
		t.Error("releasing a large payload should schedule a delayed memory trim")
	}
}

// TestFetchMessagesCancelResetsStateAndGoroutines runs a real fetch against an
// in-memory broker, cancels it mid-scan, and verifies the flags, cancel handle,
// summary and goroutines settle cleanly without retaining the fetch buffers.
func TestFetchMessagesCancelResetsStateAndGoroutines(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "fetch-cancel"
	p.Name = "拉取取消"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-fetch-cancel"
	p.KafkaVersion = "3.7"
	st := newV014State(t, p)
	tab := v014TopicTab(p)
	st.Tabs.Set([]WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, tab.Topic)
	d.FetchStart.Set(string(kafka.StartEarliest))
	d.FetchLimit.Set(strconv.Itoa(MaxFetchLimit))

	// Produce ~32 MiB of payload so the scan cannot finish before StopScan.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	prod, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("x"), 16<<10)
	const total = 2000
	for i := 0; i < total; i++ {
		rec := &kgo.Record{Topic: "orders", Partition: 0, Value: payload, Key: []byte("k")}
		prod.Produce(ctx, rec, nil)
	}
	if err := prod.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	prod.Close()

	tt := ui.NewTester(func() {
		ui.Button("fetch").OnClick(func() { st.FetchMessages(ui.Current(), tab.ID) })
	}, 400, 200)
	t.Cleanup(tt.Close)
	baseGoroutines := runtime.NumGoroutine()

	if err := tt.Click("fetch"); err != nil {
		t.Fatalf("click fetch: %v", err)
	}
	if !d.Loading.Peek() || !d.ScanRunning.Peek() {
		t.Fatalf("fetch did not start: loading=%v scanning=%v", d.Loading.Peek(), d.ScanRunning.Peek())
	}
	if d.scanCancel == nil {
		t.Fatal("scanCancel not registered")
	}
	st.StopScan(tab.ID)

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		tt.Frame()
		if !d.Loading.Peek() && !d.ScanRunning.Peek() && d.ScanSummary.Peek() != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if d.Loading.Peek() || d.ScanRunning.Peek() {
		t.Fatalf("flags not reset after cancel: loading=%v scanning=%v", d.Loading.Peek(), d.ScanRunning.Peek())
	}
	sum := d.ScanSummary.Peek()
	if sum == nil {
		t.Fatal("ScanSummary not set after cancel")
	}
	if !sum.Canceled {
		t.Fatalf("summary.Canceled = false, want true (scanned=%d kept=%d)", sum.Scanned, sum.Kept)
	}
	if d.scanCancel != nil {
		t.Error("scanCancel not cleared by the completion handler")
	}
	if got := d.Err.Peek(); got != "" {
		t.Errorf("Err after cancel = %q, want empty", got)
	}
	if !d.Fetched.Peek() {
		t.Error("Fetched not set after a canceled fetch delivered partial results")
	}
	if prog := d.ScanProgress.Peek(); !prog.Done || int(prog.Scanned) != int(sum.Scanned) {
		t.Errorf("ScanProgress = %+v, want Done with scanned=%d", prog, sum.Scanned)
	}
	if msgs := d.Messages.Peek(); len(msgs) != sum.Kept {
		t.Errorf("retained messages = %d, summary.Kept = %d", len(msgs), sum.Kept)
	}
	if sum.Kept > total {
		t.Errorf("kept %d records, more than the %d produced", sum.Kept, total)
	}

	// The fetch goroutine, its kgo client and heavy-work marker must be gone.
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		tt.Frame()
		if heavyOps.Load() == 0 && runtime.NumGoroutine() <= baseGoroutines+8 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := heavyOps.Load(); got != 0 {
		t.Errorf("heavyOps = %d after canceled fetch, want 0", got)
	}
	if got := runtime.NumGoroutine(); got > baseGoroutines+8 {
		t.Errorf("goroutines after canceled fetch = %d, baseline %d (leak?)", got, baseGoroutines)
	}

	// Closing the tab must release the partial payload as well.
	st.DropTopicData(tab.ID)
	if d.Messages.Peek() != nil || d.ScanSummary.Peek() != nil {
		t.Error("drop after cancel did not clear buffers")
	}
	stopIdleTrimTimer()
}
