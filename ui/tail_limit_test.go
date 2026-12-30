// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestEndToEndLiveTailLimitAndFollowEnd verifies that live tailing uses the
// left "条数" input as its bounded window, keeps only the newest records,
// reports totals separately from the retained count, and auto-follows the
// end so the newest rows stay visible while records keep arriving.
func TestEndToEndLiveTailLimitAndFollowEnd(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "tail-limit"
	p.Name = "实时限流"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-tail-limit"
	p.KafkaVersion = "3.7"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "connected", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected
	})
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("open topic: %v", err)
	}
	waitFor(t, tt, "topic tab", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopic
	})
	tab, _ := st.TabByID(st.ActiveTabID.Peek())
	d := st.TopicDataFor(tab.ID, tab.Topic)
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("browse: %v", err)
	}
	waitFor(t, tt, "initial fetch done", func() bool { return d.Fetched.Peek() && !d.Loading.Peek() })

	// Choose the 100 preset from the count dropdown; live tail must keep only
	// the newest 100 records.
	if err := tt.Click("拉取条数"); err != nil {
		t.Fatalf("open fetch limit options: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("100"); err != nil {
		t.Fatalf("choose fetch limit preset: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if d.FetchLimit.Peek() != "100" {
		t.Fatalf("fetch limit = %q, want 100", d.FetchLimit.Peek())
	}

	if err := tt.Click("实时消费"); err != nil {
		t.Fatalf("start tail: %v", err)
	}
	waitFor(t, tt, "tail running", func() bool { return d.TailRunning.Peek() })
	if !tt.HasText("实时消费中") {
		t.Errorf("tail status missing; texts=%q", tt.Texts())
	}
	// Give the background stream time to position itself at the current end
	// offsets before producing the test records into the local kfake cluster.
	time.Sleep(150 * time.Millisecond)
	tt.Frame()

	// Produce 121 records on one partition. The live view must retain the
	// newest 100 (offsets 21..120) while reporting all 121 as received.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	prod, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	const total = 121
	for i := 0; i < total; i++ {
		rec := &kgo.Record{Topic: "orders", Partition: 0, Value: []byte(fmt.Sprintf("v%03d", i))}
		if err := prod.ProduceSync(ctx, rec).FirstErr(); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}

	waitFor(t, tt, "all live records received", func() bool {
		return d.TailReceived.Peek() >= total
	})
	tt.Frame()
	msgs := d.Messages.Peek()
	if len(msgs) != 100 {
		t.Fatalf("retained messages = %d, want 100 (limit from count dropdown)", len(msgs))
	}
	if msgs[0].Offset != 21 || msgs[len(msgs)-1].Offset != 120 {
		t.Errorf("retained offsets = %d..%d, want 21..120", msgs[0].Offset, msgs[len(msgs)-1].Offset)
	}
	if d.TailReceived.Peek() != total {
		t.Errorf("tail received = %d, want %d", d.TailReceived.Peek(), total)
	}
	if !tt.HasText("已接收 121 条") || !tt.HasText("保留最近 100 条") {
		t.Errorf("tail summary missing; texts=%q", tt.Texts())
	}
	// The newest record must be in view (detail inspector also shows the
	// selected newest message v120), while the oldest retained row v021 is
	// offscreen only when the table follows the end.
	if !tt.HasText("v120") {
		t.Errorf("newest live record not visible; texts=%q", tt.Texts())
	}
	if tt.HasText("v021") {
		t.Errorf("oldest retained row still visible; table did not follow end; texts=%q", tt.Texts())
	}

	// Stopping keeps the bounded window and reports the final totals.
	if err := tt.Click("停止"); err != nil {
		t.Fatalf("stop tail: %v", err)
	}
	waitFor(t, tt, "tail stopped", func() bool { return !d.TailRunning.Peek() })
	tt.Frame()
	if !tt.HasText("实时消费已停止") || !tt.HasText("共接收 121 条") {
		t.Errorf("stopped tail summary missing; texts=%q", tt.Texts())
	}
	if got := len(d.Messages.Peek()); got != 100 {
		t.Errorf("retained messages after stop = %d, want 100", got)
	}
	checkClean(t, tt)
}
