// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"strings"
	"testing"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// The checks below inspect the cluster through independent Kafka clients
// created fresh for each check (helpers in blackbox_multi_cluster_test.go),
// deliberately not through the app under test: a black-box check must see
// what the broker really holds, not what the app claims.

// TestBlackboxDeleteTopicRefusalKeepsBrokerIntact drives the real UI against
// a real (kfake) cluster as a user would, and verifies through an independent
// client that every refused or cancelled delete leaves the broker untouched:
// the topic stays listed and its messages keep their watermarks. Only the
// fully confirmed delete reaches the broker.
func TestBlackboxDeleteTopicRefusalKeepsBrokerIntact(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders", "payments"))
	defer cluster.Close()

	seedCl, closeSeed := newSeedClient(t, cluster)
	defer closeSeed()

	// Seed three messages into orders and record the baseline.
	seed := func(vals ...string) []*kgo.Record {
		out := make([]*kgo.Record, 0, len(vals))
		for _, v := range vals {
			rec := kgo.StringRecord(v)
			rec.Topic = "orders"
			out = append(out, rec)
		}
		return out
	}
	ctx, cancel := brokerCtx(t)
	defer cancel()
	res := seedCl.ProduceSync(ctx, seed("m1", "m2", "m3")...)
	if err := res.FirstErr(); err != nil {
		t.Fatalf("seed orders: %v", err)
	}
	baseline := brokerEndOffsets(t, cluster, "orders")
	if baseline[0] != 3 {
		t.Fatalf("seed baseline = %d, want 3", baseline[0])
	}

	p := kafka.NewProfile()
	p.ID = "blackbox"
	p.Name = "线上黑盒"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-blackbox"
	p.Env = kafka.EnvProd

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "connection established with both topics", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected && len(st.Runtime(p.ID).Topics.Peek()) == 2
	})
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("open topic: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "topic tab fetched", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		if !ok || tab.Kind != state.TabTopic || tab.Topic != "orders" {
			return false
		}
		d := st.TopicDataFor(tab.ID, tab.Topic)
		return d.Fetched.Peek() && !d.Loading.Peek()
	})

	// 1) A wrong confirmation word refuses: dialog stays and the broker is
	// untouched.
	if err := tt.Click("删除 Topic"); err != nil {
		t.Fatalf("open delete dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("确定要删除 Topic “orders” 吗？") {
		t.Fatalf("delete dialog missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("输入资源名确认"); err != nil {
		t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("确认")
	tt.Frame()
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("click confirm with wrong generic word: %v", err)
	}
	tt.Frame()
	if !tt.HasText("确定要删除 Topic “orders” 吗？") {
		t.Fatalf("dialog closed with wrong confirmation word")
	}
	if got := brokerTopics(t, cluster); !got["orders"] || !got["payments"] {
		t.Errorf("broker changed after wrong word: %v", got)
	}
	if got := brokerEndOffsets(t, cluster, "orders"); got[0] != baseline[0] {
		t.Errorf("orders end offset %d, want %d after wrong word", got[0], baseline[0])
	}

	// 2) Typing the word but cancelling also leaves the broker untouched.
	if err := tt.Click("输入资源名确认"); err != nil {
		t.Fatalf("refocus typed confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Type("orders")
	tt.Frame()
	if err := tt.Click("取消"); err != nil {
		t.Fatalf("cancel delete: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("确定要删除 Topic “orders” 吗？") {
		t.Fatalf("cancel did not close the dialog")
	}
	if got := brokerTopics(t, cluster); !got["orders"] || !got["payments"] {
		t.Errorf("broker changed after cancel: %v", got)
	}
	if got := brokerEndOffsets(t, cluster, "orders"); got[0] != baseline[0] {
		t.Errorf("orders end offset %d, want %d after cancel", got[0], baseline[0])
	}

	// Reopening the dialog must start from an empty confirmation input, so a
	// stale word from the cancelled attempt cannot enable a later delete.
	if err := tt.Click("删除 Topic"); err != nil {
		t.Fatalf("reopen delete dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("确定要删除 Topic “orders” 吗？") {
		t.Fatalf("delete dialog missing after reopen; texts=%q", tt.Texts())
	}
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("click disabled confirm on reopen: %v", err)
	}
	tt.Frame()
	if !tt.HasText("确定要删除 Topic “orders” 吗？") {
		t.Fatalf("stale input enabled the delete after reopen")
	}
	if err := tt.Click("取消"); err != nil {
		t.Fatalf("cancel reopened dialog: %v", err)
	}
	tt.Frame()

	// 3) Positive control: the fully confirmed delete does reach the broker
	// and only removes the confirmed topic.
	if err := tt.Click("删除 Topic"); err != nil {
		t.Fatalf("open delete dialog for real delete: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("输入资源名确认"); err != nil {
		t.Fatalf("focus typed confirm for real delete: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("orders")
	tt.Frame()
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("click enabled confirm: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "app sees only payments", func() bool {
		return len(st.Runtime(p.ID).Topics.Peek()) == 1
	})
	waitFor(t, tt, "broker drops orders", func() bool {
		return !brokerTopics(t, cluster)["orders"]
	})
	got := brokerTopics(t, cluster)
	if got["orders"] || !got["payments"] {
		t.Errorf("broker after confirmed delete = %v, want only payments", got)
	}
	if got := brokerEndOffsets(t, cluster, "payments"); got[0] != 0 {
		t.Errorf("payments end offset = %d, want 0 (untouched)", got[0])
	}
	checkClean(t, tt)
}
