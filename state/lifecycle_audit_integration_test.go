// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
)

func TestConnectLoadsTopicLifecycleAndSendIsAudited(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()
	p := v016Profile("life-audit", "生命周期与审计")
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	st, _ := newV016State(t, p)
	st.setConnState(p.ID, ConnState{Status: StatusIdle})

	tab := WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.SendValue.Set("audited-message")

	tt := ui.NewTester(func() {
		ui.Column().Children(func() {
			ui.Button("connect").OnClick(func() { st.ConnectProfile(ui.Current(), p.ID) })
			ui.Button("send").OnClick(func() { st.SendMessage(ui.Current(), tab.ID) })
		})
	}, 360, 240)
	t.Cleanup(tt.Close)
	if err := tt.Click("connect"); err != nil {
		t.Fatalf("click connect: %v", err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		tt.Frame()
		if st.ConnStateOf(p.ID).Status == StatusConnected {
			rt := st.Runtime(p.ID)
			if !rt.TopicLifecycleLoading.Peek() && len(rt.TopicLifecycle.Peek()) > 0 {
				if lc, ok := rt.TopicLifecycle.Peek()["orders"]; !ok || lc.Topic != "orders" {
					t.Fatalf("orders lifecycle missing after connect: %+v", rt.TopicLifecycle.Peek())
				}
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for connect + lifecycle: status=%+v loading=%v lifecycle=%+v err=%q",
				st.ConnStateOf(p.ID), st.Runtime(p.ID).TopicLifecycleLoading.Peek(), st.Runtime(p.ID).TopicLifecycle.Peek(), st.Runtime(p.ID).TopicLifecycleErr.Peek())
		}
		time.Sleep(15 * time.Millisecond)
	}

	if err := tt.Click("send"); err != nil {
		t.Fatalf("click send: %v", err)
	}
	deadline = time.Now().Add(15 * time.Second)
	for {
		tt.Frame()
		if !d.Sending.Peek() && strings.Contains(d.SendResult.Peek(), "发送成功") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for send: sending=%v result=%q", d.Sending.Peek(), d.SendResult.Peek())
		}
		time.Sleep(15 * time.Millisecond)
	}
	entries := st.Audit.Snapshot()
	found := false
	for _, e := range entries {
		if e.Operation == string(kafka.WriteSendMessage) && e.Resource == "orders" && e.Result == AuditResultOK && e.ProfileID == p.ID {
			found = true
			if !strings.Contains(e.Detail, "count=1") {
				t.Errorf("send audit detail = %q", e.Detail)
			}
			if strings.Contains(e.Detail, "audited-message") {
				t.Errorf("audit leaked message payload: %q", e.Detail)
			}
		}
	}
	if !found {
		t.Fatalf("successful send not audited: %+v", entries)
	}
}
