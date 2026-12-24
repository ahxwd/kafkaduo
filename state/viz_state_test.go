// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"testing"
	"time"

	"mygo-kafkatool/kafka"
)

func TestVizStoreRingFixedCapacity(t *testing.T) {
	if VizRingCapacity < 60 || VizRingCapacity > 120 {
		t.Fatalf("VizRingCapacity = %d, want within 60..120", VizRingCapacity)
	}
	if got := NewVizStore(0).Capacity(); got != VizRingCapacity {
		t.Errorf("default capacity = %d, want %d", got, VizRingCapacity)
	}

	store := NewVizStore(5)
	if store.Capacity() != 5 {
		t.Fatalf("capacity = %d, want 5", store.Capacity())
	}
	for i := 1; i <= 8; i++ {
		store.Append("conn-a", TopicVizScope("orders"), kafka.SamplePoint{AtMs: int64(i), Lag: int64(i * 10)})
	}
	if got := store.Len("conn-a", TopicVizScope("orders")); got != 5 {
		t.Fatalf("Len after overflow = %d, want 5", got)
	}
	pts := store.Samples("conn-a", TopicVizScope("orders"))
	if len(pts) != 5 {
		t.Fatalf("Samples len = %d, want 5", len(pts))
	}
	for i, p := range pts {
		want := int64(i + 4) // oldest kept sample is #4, newest is #8
		if p.AtMs != want || p.Lag != want*10 {
			t.Errorf("sample %d = %+v, want AtMs=%d", i, p, want)
		}
	}
	// Further appends keep overwriting the oldest sample, never growing.
	for i := 9; i <= 20; i++ {
		store.Append("conn-a", TopicVizScope("orders"), kafka.SamplePoint{AtMs: int64(i)})
	}
	pts = store.Samples("conn-a", TopicVizScope("orders"))
	if len(pts) != 5 {
		t.Fatalf("Samples len after many appends = %d, want 5", len(pts))
	}
	if pts[0].AtMs != 16 || pts[4].AtMs != 20 {
		t.Errorf("ring window = [%d..%d], want [16..20]", pts[0].AtMs, pts[4].AtMs)
	}
	// The returned slice is a copy: mutating it must not corrupt the ring.
	pts[0].AtMs = -1
	if again := store.Samples("conn-a", TopicVizScope("orders")); again[0].AtMs != 16 {
		t.Errorf("ring was mutated through snapshot: %+v", again[0])
	}
}

func TestVizStoreMultiConnectionIsolation(t *testing.T) {
	store := NewVizStore(10)
	scope := TopicVizScope("orders")
	store.Append("conn-a", scope, kafka.SamplePoint{AtMs: 1, Lag: 11})
	store.Append("conn-b", scope, kafka.SamplePoint{AtMs: 2, Lag: 22})
	store.Append("conn-b", GroupVizScope("g1"), kafka.SamplePoint{AtMs: 3, Lag: 33})

	a := store.Samples("conn-a", scope)
	b := store.Samples("conn-b", scope)
	if len(a) != 1 || a[0].Lag != 11 {
		t.Fatalf("conn-a samples = %+v", a)
	}
	if len(b) != 1 || b[0].Lag != 22 {
		t.Fatalf("conn-b samples = %+v", b)
	}
	if got := store.Samples("conn-a", GroupVizScope("g1")); len(got) != 0 {
		t.Errorf("conn-a should not see conn-b group samples: %+v", got)
	}

	// Clearing one connection leaves the other connection untouched.
	store.ClearCluster("conn-a")
	if got := store.Samples("conn-a", scope); len(got) != 0 {
		t.Errorf("conn-a samples after ClearCluster = %+v", got)
	}
	if got := store.Samples("conn-b", scope); len(got) != 1 || got[0].Lag != 22 {
		t.Errorf("conn-b samples after clearing conn-a = %+v", got)
	}
	if got := store.Samples("conn-b", GroupVizScope("g1")); len(got) != 1 {
		t.Errorf("conn-b group samples after clearing conn-a = %+v", got)
	}

	// Clearing one scope keeps other scopes of the same connection.
	store.ClearScope("conn-b", scope)
	if got := store.Samples("conn-b", scope); len(got) != 0 {
		t.Errorf("conn-b topic samples after ClearScope = %+v", got)
	}
	if got := store.Samples("conn-b", GroupVizScope("g1")); len(got) != 1 {
		t.Errorf("conn-b group samples should survive topic ClearScope: %+v", got)
	}

	// Topic total baselines are isolated per connection and cleared with the scope.
	if _, has := store.SwapTopicTotal("conn-a", scope, 100); has {
		t.Error("first SwapTopicTotal should have no previous total")
	}
	if _, has := store.SwapTopicTotal("conn-b", scope, 200); has {
		t.Error("conn-b first SwapTopicTotal should have no previous total")
	}
	if prev, has := store.SwapTopicTotal("conn-a", scope, 150); !has || prev != 100 {
		t.Errorf("conn-a second SwapTopicTotal = %d/%v, want 100/true", prev, has)
	}
	if prev, has := store.SwapTopicTotal("conn-b", scope, 260); !has || prev != 200 {
		t.Errorf("conn-b second SwapTopicTotal = %d/%v, want 200/true", prev, has)
	}
	store.ClearScope("conn-a", scope)
	if _, has := store.SwapTopicTotal("conn-a", scope, 10); has {
		t.Error("ClearScope should reset the topic total baseline")
	}

	store.ClearAll()
	if store.Len("conn-b", GroupVizScope("g1")) != 0 {
		t.Error("ClearAll should drop every ring")
	}
}

func TestVizStoreClusterBytesTracking(t *testing.T) {
	store := NewVizStore(3)
	// Only the first 3 appends grow the ring by 32 bytes each; overwrite
	// cycles keep the footprint flat.
	for i := 0; i < 5; i++ {
		store.Append("a", TopicVizScope("orders"), kafka.SamplePoint{AtMs: int64(i)})
	}
	store.Append("b", TopicVizScope("orders"), kafka.SamplePoint{AtMs: 1})
	store.SwapTopicTotal("a", TopicVizScope("orders"), 10) // +8
	store.SwapCommitted("a", GroupVizScope("g1"), 5)       // +8
	store.SwapTopicTotal("a", TopicVizScope("orders"), 20) // existing, +0
	if got := store.ClusterBytes("a"); got != 3*32+8+8 {
		t.Fatalf("ClusterBytes(a) = %d, want %d", got, 3*32+8+8)
	}
	if got := store.ClusterBytes("b"); got != 32 {
		t.Fatalf("ClusterBytes(b) = %d, want 32", got)
	}
	all := store.BytesByCluster()
	if all["a"] != 3*32+8+8 || all["b"] != 32 {
		t.Fatalf("BytesByCluster = %v", all)
	}
	store.ClearScope("a", TopicVizScope("orders"))
	if got := store.ClusterBytes("a"); got != 8 { // group committed baseline remains
		t.Fatalf("ClusterBytes(a) after ClearScope = %d, want 8", got)
	}
	store.ClearCluster("a")
	if got := store.ClusterBytes("a"); got != 0 {
		t.Fatalf("ClusterBytes(a) after ClearCluster = %d, want 0", got)
	}
	if got := store.ClusterBytes("b"); got != 32 {
		t.Fatalf("ClusterBytes(b) after clearing a = %d, want 32", got)
	}
	store.ClearAll()
	if len(store.BytesByCluster()) != 0 {
		t.Fatalf("BytesByCluster after ClearAll = %v", store.BytesByCluster())
	}
}

func TestVizStateDisconnectClearsCluster(t *testing.T) {
	st := newStateWithStore(t)
	a := kafka.NewProfile()
	a.ID = "conn-a"
	a.Name = "集群A"
	a.BootstrapServers = "127.0.0.1:9092"
	a.ClientID = "kafkaduo-a"
	b := kafka.NewProfile()
	b.ID = "conn-b"
	b.Name = "集群B"
	b.BootstrapServers = "127.0.0.1:9093"
	b.ClientID = "kafkaduo-b"
	st.Profiles.Set([]kafka.ClusterProfile{a, b})
	st.ActiveProfileID.Set(a.ID)
	st.setConnState(a.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	st.setConnState(b.ID, ConnState{Status: StatusConnected, Message: "已连接"})

	tabA := WorkspaceTab{ID: "topic:" + a.ID + ":orders", Kind: TabTopic, Title: "orders", Topic: "orders", ProfileID: a.ID}
	st.Tabs.Set([]WorkspaceTab{tabA})
	st.ActiveTabID.Set(tabA.ID)
	d := st.TopicDataFor(tabA.ID, "orders")

	st.recordTopicVizRefresh(tabA.ID, a.ID, "orders", 100)
	st.appendTopicVizSample(tabA.ID, a.ID, "orders", kafka.SamplePoint{AtMs: 1, MsgPerSec: 5})
	st.recordGroupVizSample(a.ID, "g1", &kafka.GroupDetail{Group: "g1", TotalLag: 7}, 0, false)
	st.recordGroupVizSample(b.ID, "g2", &kafka.GroupDetail{Group: "g2", TotalLag: 8}, 0, false)
	st.VizStore().Append(b.ID, TopicVizScope("orders"), kafka.SamplePoint{AtMs: 2, MsgPerSec: 6})

	if got := st.VizStore().Len(a.ID, TopicVizScope("orders")); got != 1 {
		t.Fatalf("conn-a topic samples = %d, want 1", got)
	}
	if len(d.VizSamples.Peek()) != 1 {
		t.Fatalf("topic tab VizSamples = %+v, want 1 sample", d.VizSamples.Peek())
	}
	if got := st.VizStore().Len(a.ID, GroupVizScope("g1")); got != 1 {
		t.Fatalf("conn-a group samples = %d, want 1", got)
	}

	st.DisconnectCluster(nil, a.ID)

	if got := st.VizStore().Len(a.ID, TopicVizScope("orders")); got != 0 {
		t.Errorf("conn-a topic samples after disconnect = %d, want 0", got)
	}
	if got := st.VizStore().Len(a.ID, GroupVizScope("g1")); got != 0 {
		t.Errorf("conn-a group samples after disconnect = %d, want 0", got)
	}
	if got := st.VizStore().Len(b.ID, TopicVizScope("orders")); got != 1 {
		t.Errorf("conn-b topic samples after conn-a disconnect = %d, want 1", got)
	}
	if got := st.VizStore().Len(b.ID, GroupVizScope("g2")); got != 1 {
		t.Errorf("conn-b group samples after conn-a disconnect = %d, want 1", got)
	}
	if len(st.VizStore().Samples(a.ID, TopicVizScope("orders"))) != 0 {
		t.Error("conn-a topic samples should be empty after disconnect")
	}
}

func TestVizStatePausesAndClearsOnTabSwitchAndStopTail(t *testing.T) {
	st := newStateWithStore(t)
	p := kafka.NewProfile()
	p.ID = "conn-p"
	p.Name = "集群P"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-p"
	st.Profiles.Set([]kafka.ClusterProfile{p})
	st.ActiveProfileID.Set(p.ID)
	st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接"})

	tabA := WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	tabB := WorkspaceTab{ID: "groups:" + p.ID, Kind: TabGroups, Title: "消费组详情", ProfileID: p.ID}
	st.Tabs.Set([]WorkspaceTab{tabA, tabB})
	st.ActiveTabID.Set(tabA.ID)
	d := st.TopicDataFor(tabA.ID, "orders")

	// The first refresh has no previous total; the second reports the delta baseline.
	st.recordTopicVizRefresh(tabA.ID, p.ID, "orders", 100)
	if got := d.VizPrevTotal.Peek(); got != -1 {
		t.Errorf("first VizPrevTotal = %d, want -1", got)
	}
	st.recordTopicVizRefresh(tabA.ID, p.ID, "orders", 140)
	if got := d.VizPrevTotal.Peek(); got != 100 {
		t.Errorf("second VizPrevTotal = %d, want 100", got)
	}

	// While the tab is active, samples are appended.
	st.appendTopicVizSample(tabA.ID, p.ID, "orders", kafka.SamplePoint{AtMs: 1, MsgPerSec: 10})
	if got := len(d.VizSamples.Peek()); got != 1 {
		t.Fatalf("active tab samples = %d, want 1", got)
	}

	// Switching to another tab pauses sampling and clears the topic ring.
	st.SelectTab(nil, tabB.ID)
	if got := st.VizStore().Len(p.ID, TopicVizScope("orders")); got != 0 {
		t.Errorf("topic ring after switching away = %d, want 0", got)
	}
	if got := len(d.VizSamples.Peek()); got != 0 {
		t.Errorf("VizSamples after switching away = %d, want 0", got)
	}
	st.appendTopicVizSample(tabA.ID, p.ID, "orders", kafka.SamplePoint{AtMs: 2, MsgPerSec: 20})
	if got := st.VizStore().Len(p.ID, TopicVizScope("orders")); got != 0 {
		t.Errorf("inactive tab should not sample: ring=%d", got)
	}

	// Switching back resumes sampling.
	st.SelectTab(nil, tabA.ID)
	st.appendTopicVizSample(tabA.ID, p.ID, "orders", kafka.SamplePoint{AtMs: 3, MsgPerSec: 30})
	if got := st.VizStore().Len(p.ID, TopicVizScope("orders")); got != 1 {
		t.Errorf("resumed tab ring = %d, want 1", got)
	}

	// Stopping live tail clears the topic ring as well.
	st.StopTail(tabA.ID)
	if got := st.VizStore().Len(p.ID, TopicVizScope("orders")); got != 0 {
		t.Errorf("topic ring after StopTail = %d, want 0", got)
	}
	if got := len(d.VizSamples.Peek()); got != 0 {
		t.Errorf("VizSamples after StopTail = %d, want 0", got)
	}
}

func TestVizStateGroupSamplesAndBaseline(t *testing.T) {
	st := newStateWithStore(t)
	p := kafka.NewProfile()
	p.ID = "conn-g"
	p.Name = "集群G"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-g"
	st.Profiles.Set([]kafka.ClusterProfile{p})
	st.ActiveProfileID.Set(p.ID)
	st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	gd := st.Groups()

	// Seed a previous committed offset and an older sample so the derived
	// consume rate is positive.
	scope := GroupVizScope("g1")
	st.VizStore().SwapCommitted(p.ID, scope, 100)
	st.VizStore().Append(p.ID, scope, kafka.SamplePoint{AtMs: time.Now().Add(-time.Second).UnixMilli(), Lag: 50})
	detail := &kafka.GroupDetail{Group: "g1", State: "Stable", TotalLag: 20, TotalCurrent: 200, TotalEnd: 220}
	st.recordGroupVizSample(p.ID, "g1", detail, 200, true)

	pts := st.VizStore().Samples(p.ID, scope)
	if len(pts) != 2 {
		t.Fatalf("group samples = %d, want 2", len(pts))
	}
	if last := pts[len(pts)-1]; last.Lag != 20 || last.MsgPerSec <= 50 {
		t.Errorf("latest group sample = %+v, want lag 20 and consume rate ~100/s", last)
	}

	// Switching groups clears only the previous group's ring.
	st.VizStore().Append(p.ID, GroupVizScope("g2"), kafka.SamplePoint{AtMs: 1, Lag: 5})
	st.clearGroupViz(p.ID, "g1")
	if got := st.VizStore().Len(p.ID, GroupVizScope("g1")); got != 0 {
		t.Errorf("g1 ring after clear = %d, want 0", got)
	}
	if got := st.VizStore().Len(p.ID, GroupVizScope("g2")); got != 1 {
		t.Errorf("g2 ring after clearing g1 = %d, want 1", got)
	}

	// ConsumerVizSnapshot uses the saved lag snapshot as baseline; without a
	// snapshot it explicitly reports no baseline.
	noBase := st.ConsumerVizSnapshot(gd, "g1", detail, 100)
	if noBase.HasBaseline || noBase.DeltaLag != 0 {
		t.Errorf("no-baseline consumer snapshot = %+v", noBase)
	}
	gd.LagSnapshots.Set(map[string]*kafka.GroupLagSnapshot{
		"g1": {Group: "g1", SavedAt: time.Now().UnixMilli(), TotalLag: 70},
	})
	withBase := st.ConsumerVizSnapshot(gd, "g1", detail, 100)
	if !withBase.HasBaseline || withBase.DeltaLag != -50 {
		t.Errorf("baseline consumer snapshot delta = %v/%d, want true/-50", withBase.HasBaseline, withBase.DeltaLag)
	}
}
