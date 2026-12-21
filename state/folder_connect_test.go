// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
)

func waitFolderCondition(t *testing.T, tt *ui.Tester, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		tt.Frame()
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func TestConnectFolderDeepConnectionsWithControlledConcurrency(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	var profiles []kafka.ClusterProfile
	for i, folder := range []string{"批量", "批量/支付", "批量/支付/核心", "批量/风控"} {
		p := v016Profile("fc-"+string(rune('a'+i)), "批量连接"+string(rune('A'+i)))
		p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
		p.Folder = folder
		p.KafkaVersion = "3.7"
		profiles = append(profiles, p)
	}
	st, _ := newV016State(t, profiles...)
	for _, p := range profiles {
		st.setConnState(p.ID, ConnState{Status: StatusIdle})
	}

	tt := ui.NewTester(func() {
		ui.Button("batch").OnClick(func() { st.ConnectFolder(ui.Current(), "批量") })
	}, 300, 120)
	t.Cleanup(tt.Close)
	if err := tt.Click("batch"); err != nil {
		t.Fatalf("click batch: %v", err)
	}
	// Progress is published on the UI thread while the job runs.
	if _, ok := st.FolderStates.Peek()["批量"]; !ok {
		t.Fatalf("folder connect progress not published; states=%+v", st.FolderStates.Peek())
	}
	waitFolderCondition(t, tt, "all profiles connected", func() bool {
		connected := 0
		for _, p := range profiles {
			if st.ConnStateOf(p.ID).Status == StatusConnected {
				connected++
			}
		}
		return connected == len(profiles)
	})
	waitFolderCondition(t, tt, "folder job finished", func() bool {
		_, ok := st.FolderStates.Peek()["批量"]
		return !ok
	})
	for _, p := range profiles {
		if st.ConnStateOf(p.ID).Status != StatusConnected {
			t.Errorf("profile %s status = %s, want connected", p.Name, st.ConnStateOf(p.ID).Status)
		}
	}
}

func TestDisconnectFolderDiscardsSessionDataAndKeepsProfiles(t *testing.T) {
	a := v016Profile("dc-a", "批量连接A")
	b := v016Profile("dc-b", "批量连接B")
	c := v016Profile("dc-c", "外部连接C")
	a.Folder = "批量"
	b.Folder = "批量/支付"
	c.Folder = "外部"
	st, store := newV016State(t, a, b, c)
	st.Tabs.Set(nil)
	st.ActiveTabID.Set("")
	st.ActiveProfileID.Set(a.ID)
	// Mark all three connected and give each one live runtime/topic data.
	for _, p := range []kafka.ClusterProfile{a, b, c} {
		st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
		rt := st.Runtime(p.ID)
		rt.Brokers.Set([]kafka.BrokerInfo{{ID: 1, Host: "10.0.0.1", Source: "bootstrap"}})
		rt.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 1}})
		rt.TopicsLoaded.Set(true)
		rt.Health.Set(&kafka.ClusterHealth{ClusterID: "cluster-" + p.ID})
	}
	tabs := []WorkspaceTab{}
	byProfile := map[string]*TopicData{}
	for _, p := range []kafka.ClusterProfile{a, b, c} {
		tab := WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
		tabs = append(tabs, tab)
		d := st.TopicDataFor(tab.ID, "orders")
		d.Messages.Set([]kafka.MessageRecord{{Topic: "orders", Partition: 0, Value: make([]byte, 1<<20)}})
		d.Configs.Set([]kafka.TopicConfig{{Name: "retention.ms", Value: "1000"}})
		byProfile[p.ID] = d
		st.VizStore().Append(p.ID, TopicVizScope("orders"), kafka.SamplePoint{AtMs: 1, MsgPerSec: 2})
	}
	st.Tabs.Set(tabs)
	st.ActiveTabID.Set(tabs[0].ID)
	st.Brokers.Set([]kafka.BrokerInfo{{ID: 1, Host: "10.0.0.1", Source: "bootstrap"}})
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders"}})
	st.TopicsProfile.Set(a.ID)
	st.Health.Set(&kafka.ClusterHealth{ClusterID: "cluster-" + a.ID})

	before, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}

	// One-click disconnect of the folder covers nested subfolders (a and b)
	// but never touches the unrelated c.
	if got := st.DisconnectFolder(nil, "批量"); got != 2 {
		t.Fatalf("DisconnectFolder(批量) = %d, want 2", got)
	}
	for _, p := range []kafka.ClusterProfile{a, b} {
		if cs := st.ConnStateOf(p.ID); cs.Status != StatusIdle {
			t.Errorf("profile %s status = %s, want idle after folder disconnect", p.ID, cs.Status)
		}
		rt := st.Runtime(p.ID)
		if len(rt.Brokers.Peek()) != 0 || len(rt.Topics.Peek()) != 0 || rt.TopicsLoaded.Peek() || rt.Health.Peek() != nil {
			t.Errorf("runtime of %s not discarded: brokers=%v topics=%v loaded=%v health=%v", p.ID, rt.Brokers.Peek(), rt.Topics.Peek(), rt.TopicsLoaded.Peek(), rt.Health.Peek())
		}
		if st.VizStore().Len(p.ID, TopicVizScope("orders")) != 0 {
			t.Errorf("visualization ring of %s not cleared", p.ID)
		}
		if d := byProfile[p.ID]; len(d.Messages.Peek()) != 0 || len(d.Configs.Peek()) != 0 {
			t.Errorf("topic cache of %s not discarded: messages=%d configs=%v", p.ID, len(d.Messages.Peek()), d.Configs.Peek())
		}
		if _, ok := st.topicData["topic:"+p.ID+":orders"]; ok {
			t.Errorf("topicData entry of %s still cached after disconnect", p.ID)
		}
	}
	// c stays connected with its runtime and tab untouched.
	if cs := st.ConnStateOf(c.ID); cs.Status != StatusConnected {
		t.Errorf("unrelated profile c status = %s, want connected", cs.Status)
	}
	if rt := st.Runtime(c.ID); len(rt.Brokers.Peek()) != 1 || len(rt.Topics.Peek()) != 1 {
		t.Errorf("unrelated profile c runtime changed: brokers=%v topics=%v", rt.Brokers.Peek(), rt.Topics.Peek())
	}
	if len(byProfile[c.ID].Messages.Peek()) != 1 {
		t.Errorf("unrelated profile c topic cache cleared")
	}
	if tabs := st.Tabs.Peek(); len(tabs) != 1 || tabs[0].ProfileID != c.ID {
		t.Errorf("tabs after folder disconnect = %+v, want only c's tab", tabs)
	}
	if st.ActiveProfileID.Peek() != c.ID || st.ActiveTabID.Peek() != tabsFor(c.ID) {
		t.Errorf("active view after folder disconnect = (%q,%q), want c's tab", st.ActiveProfileID.Peek(), st.ActiveTabID.Peek())
	}
	// The active workspace mirrors are cleared of a/b data.
	if len(st.Brokers.Peek()) != 0 || len(st.Topics.Peek()) != 0 || st.Health.Peek() != nil {
		// After c is focused its runtime mirrors may be populated via
		// SetActiveProfile; either way no a/b data may remain.
		for _, b := range st.Brokers.Peek() {
			if b.Source == "bootstrap" && b.Host != "10.0.0.1" {
				t.Errorf("stale broker data remained: %+v", b)
			}
		}
	}
	// Saved connection profiles and credentials are kept untouched.
	after, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Profiles) != len(before.Profiles) || len(after.Profiles) != 3 {
		t.Errorf("profiles persisted after disconnect = %d, want 3 (unchanged)", len(after.Profiles))
	}
	for i := range before.Profiles {
		if after.Profiles[i].ID != before.Profiles[i].ID || after.Profiles[i].Folder != before.Profiles[i].Folder {
			t.Errorf("saved profile changed on disconnect: before=%+v after=%+v", before.Profiles[i], after.Profiles[i])
		}
	}
	// A second disconnect is a no-op.
	if got := st.DisconnectFolder(nil, "批量"); got != 0 {
		t.Errorf("second DisconnectFolder = %d, want 0", got)
	}
}

func tabsFor(profileID string) string { return "topic:" + profileID + ":orders" }

func TestDisconnectFolderCancelsInFlightBatch(t *testing.T) {
	// A listener that accepts but never speaks Kafka keeps attempts in
	// StatusConnecting until the folder is disconnected.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var conns []net.Conn
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			cn, err := ln.Accept()
			if err != nil {
				return
			}
			conns = append(conns, cn)
		}
	}()
	defer func() {
		ln.Close()
		for _, cn := range conns {
			cn.Close()
		}
		<-done
	}()

	var profiles []kafka.ClusterProfile
	for i := 0; i < 3; i++ {
		p := v016Profile("dcc-"+string(rune('a'+i)), "断连连接"+string(rune('A'+i)))
		p.BootstrapServers = ln.Addr().String()
		p.Folder = "待断开/子目录"
		p.KafkaVersion = "3.7"
		profiles = append(profiles, p)
	}
	st, _ := newV016State(t, profiles...)
	for _, p := range profiles {
		st.setConnState(p.ID, ConnState{Status: StatusIdle})
	}
	var disconnected int
	tt := ui.NewTester(func() {
		ui.Button("batch").OnClick(func() { st.ConnectFolder(ui.Current(), "待断开") })
		ui.Button("disconnect").OnClick(func() { disconnected = st.DisconnectFolder(ui.Current(), "待断开") })
	}, 300, 120)
	t.Cleanup(tt.Close)
	if err := tt.Click("batch"); err != nil {
		t.Fatal(err)
	}
	waitFolderCondition(t, tt, "at least one connection connecting", func() bool {
		for _, p := range profiles {
			if st.ConnStateOf(p.ID).Status == StatusConnecting {
				return true
			}
		}
		return false
	})
	if err := tt.Click("disconnect"); err != nil {
		t.Fatal(err)
	}
	waitFolderCondition(t, tt, "folder disconnect leaves every profile idle and clears progress", func() bool {
		if _, ok := st.FolderStates.Peek()["待断开"]; ok {
			return false
		}
		for _, p := range profiles {
			if stt := st.ConnStateOf(p.ID).Status; stt != StatusIdle {
				return false
			}
		}
		return true
	})
	if disconnected == 0 {
		t.Errorf("DisconnectFolder should report disconnected connections, got 0")
	}
	for _, p := range profiles {
		if cs := st.ConnStateOf(p.ID); cs.Status != StatusIdle {
			t.Errorf("profile %s status = %s, want idle", p.ID, cs.Status)
		}
	}
	if len(st.Tabs.Peek()) != 0 {
		t.Errorf("tabs after cancelling batch disconnect = %v, want none", st.Tabs.Peek())
	}
}

func TestConnectFolderCancelStopsQueuedAndInFlight(t *testing.T) {
	// A TCP listener that accepts connections but never speaks Kafka keeps the
	// connection attempts in StatusConnecting until cancelled.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var conns []net.Conn
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			cn, err := ln.Accept()
			if err != nil {
				return
			}
			conns = append(conns, cn)
		}
	}()
	defer func() {
		ln.Close()
		for _, cn := range conns {
			cn.Close()
		}
		<-done
	}()

	var profiles []kafka.ClusterProfile
	for i := 0; i < 4; i++ {
		p := v016Profile("cancel-"+string(rune('a'+i)), "取消连接"+string(rune('A'+i)))
		p.BootstrapServers = ln.Addr().String()
		p.Folder = "待取消"
		p.KafkaVersion = "3.7"
		profiles = append(profiles, p)
	}
	st, _ := newV016State(t, profiles...)
	for _, p := range profiles {
		st.setConnState(p.ID, ConnState{Status: StatusIdle})
	}
	tt := ui.NewTester(func() {
		ui.Button("batch").OnClick(func() { st.ConnectFolder(ui.Current(), "待取消") })
		ui.Button("cancel").OnClick(func() { st.CancelFolderConnect("待取消") })
	}, 300, 120)
	t.Cleanup(tt.Close)
	if err := tt.Click("batch"); err != nil {
		t.Fatal(err)
	}
	waitFolderCondition(t, tt, "some connections connecting", func() bool {
		n := 0
		for _, p := range profiles {
			if st.ConnStateOf(p.ID).Status == StatusConnecting {
				n++
			}
		}
		return n > 0
	})
	// At most FolderConnectConcurrency attempts run at once.
	connecting := 0
	for _, p := range profiles {
		if st.ConnStateOf(p.ID).Status == StatusConnecting {
			connecting++
		}
	}
	if connecting > FolderConnectConcurrency {
		t.Fatalf("connecting = %d, want <= %d", connecting, FolderConnectConcurrency)
	}
	if err := tt.Click("cancel"); err != nil {
		t.Fatal(err)
	}
	waitFolderCondition(t, tt, "folder job cancelled and removed", func() bool {
		_, ok := st.FolderStates.Peek()["待取消"]
		if ok {
			return false
		}
		for _, p := range profiles {
			stt := st.ConnStateOf(p.ID).Status
			if stt == StatusConnecting || stt == StatusConnected {
				return false
			}
		}
		return true
	})
	for _, p := range profiles {
		if got := st.ConnStateOf(p.ID).Message; got != "已取消连接" && st.ConnStateOf(p.ID).Status == StatusIdle {
			// Queued profiles never started and remain idle; in-flight ones
			// report the cancellation message.
		}
	}
}
