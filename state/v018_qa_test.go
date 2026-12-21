// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
)

// TestGuardMatrixKeepsTopicIntact verifies the production-safety guards at the
// state layer using only an isolated in-memory kfake cluster: a disconnected
// profile and a read-only connection never issue a delete-topic request, and
// the prod typed-confirmation matrix covers every high-risk write op.
func TestGuardMatrixKeepsTopicIntact(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := v016Profile("qa-guard", "QA 护栏集群")
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.KafkaVersion = "3.7"
	p.Env = kafka.EnvProd
	p.ReadOnly = false
	st, _ := newV016State(t, p)
	ctx := context.Background()

	hasOrders := func() bool {
		topics, err := kafka.ListTopics(ctx, p)
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		for _, tp := range topics {
			if tp.Name == "orders" {
				return true
			}
		}
		return false
	}

	// Disconnected: DeleteTopic must stop before touching the broker.
	st.setConnState(p.ID, ConnState{Status: StatusIdle})
	st.DeleteTopic(nil, "orders")
	if !hasOrders() {
		t.Fatal("disconnected profile still deleted the topic")
	}

	// Connected status + read_only: the state layer refuses the write even
	// though no typed confirmation token is passed.
	st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	ro := p
	ro.ReadOnly = true
	profiles := st.Profiles.Peek()
	profiles[0] = ro
	st.Profiles.Set(profiles)
	st.DeleteTopic(nil, "orders")
	if !hasOrders() {
		t.Fatal("read-only profile still deleted the topic")
	}

	// Prod typed-confirmation matrix: delete/alter/add/reset/delete group/ACL
	// require typing the resource name; create topic and send do not.
	mustConfirm := []kafka.WriteOp{
		kafka.WriteDeleteTopic, kafka.WriteAlterTopicConfig, kafka.WriteAddPartitions,
		kafka.WriteDeleteRecords, kafka.WriteResetGroupOffsets, kafka.WriteDeleteGroup,
		kafka.WriteModifyACL,
	}
	for _, op := range mustConfirm {
		if !p.RequiresTypedConfirm(op) {
			t.Errorf("prod RequiresTypedConfirm(%s) = false, want true", op)
		}
	}
	for _, op := range []kafka.WriteOp{kafka.WriteCreateTopic, kafka.WriteSendMessage} {
		if p.RequiresTypedConfirm(op) {
			t.Errorf("prod RequiresTypedConfirm(%s) = true, want false", op)
		}
	}
	dev := p
	dev.Env = kafka.EnvDev
	for _, op := range mustConfirm {
		if dev.RequiresTypedConfirm(op) {
			t.Errorf("dev RequiresTypedConfirm(%s) = true, want false", op)
		}
	}
}

// TestVizRingDefault90AndIsolation verifies the default 90-point ring bounds
// and per-connection isolation, including exact wrap-around ordering.
func TestVizRingDefault90AndIsolation(t *testing.T) {
	if VizRingCapacity != 90 {
		t.Fatalf("VizRingCapacity = %d, want 90", VizRingCapacity)
	}
	store := NewVizStore(0)
	if got := store.Capacity(); got != 90 {
		t.Fatalf("default capacity = %d, want 90", got)
	}
	scope := TopicVizScope("orders")
	for i := 0; i < 200; i++ {
		store.Append("conn-a", scope, kafka.SamplePoint{AtMs: int64(i)})
	}
	store.Append("conn-b", scope, kafka.SamplePoint{AtMs: 9999})
	samples := store.Samples("conn-a", scope)
	if len(samples) != 90 {
		t.Fatalf("ring length = %d, want 90", len(samples))
	}
	if samples[0].AtMs != 110 || samples[89].AtMs != 199 {
		t.Errorf("ring window = [%d..%d], want [110..199]", samples[0].AtMs, samples[89].AtMs)
	}
	b := store.Samples("conn-b", scope)
	if len(b) != 1 || b[0].AtMs != 9999 {
		t.Errorf("conn-b ring = %+v, want single sample 9999", b)
	}
	store.ClearScope("conn-a", scope)
	if got := store.Len("conn-a", scope); got != 0 {
		t.Errorf("conn-a len after ClearScope = %d, want 0", got)
	}
	if got := store.Len("conn-b", scope); got != 1 {
		t.Errorf("ClearScope affected conn-b: len=%d, want 1", got)
	}
	// Distinct scopes on the same connection never mix.
	store.Append("conn-a", GroupVizScope("orders"), kafka.SamplePoint{AtMs: 7})
	if got := store.Samples("conn-a", TopicVizScope("orders")); len(got) != 0 {
		t.Errorf("topic scope saw group scope samples: %+v", got)
	}
}

// TestProcessSamplerAndThrottle verifies the cross-platform process sampler
// reports a valid RSS footprint and the status-bar signal writes are throttled
// when CPU / memory stay within their emit thresholds.
func TestProcessSamplerAndThrottle(t *testing.T) {
	sampler := NewProcessSampler()
	now := time.Now()
	stats := sampler.Sample(now)
	if !stats.OK {
		t.Fatalf("ProcessSampler.Sample failed: %+v", stats)
	}
	if stats.MemoryBytes <= 0 {
		t.Errorf("sampled RSS = %d, want > 0", stats.MemoryBytes)
	}
	if stats.CPUPercent < 0 {
		t.Errorf("sampled CPU = %.2f, want >= 0", stats.CPUPercent)
	}
	_ = sampler.Sample(now.Add(time.Second))

	st := &AppState{}
	st.ProcessMonitorInit()
	t0 := now
	st.applyProcessStats(ProcessStats{CPUPercent: 10, MemoryBytes: 100 << 20, SampledAt: t0, OK: true})
	if got := st.ProcessCPU.Peek(); got != 10 {
		t.Fatalf("initial CPU = %.2f, want 10", got)
	}
	// Below both emit deltas and inside the max period: no signal rewrite.
	st.applyProcessStats(ProcessStats{CPUPercent: 10.2, MemoryBytes: (100 << 20) + (64 << 10), SampledAt: t0.Add(2 * time.Second), OK: true})
	if got := st.ProcessCPU.Peek(); got != 10 {
		t.Errorf("throttled write changed CPU to %.2f, want 10", got)
	}
	// A larger change emits immediately.
	st.applyProcessStats(ProcessStats{CPUPercent: 15, MemoryBytes: 101 << 20, SampledAt: t0.Add(3 * time.Second), OK: true})
	if got := st.ProcessCPU.Peek(); got != 15 {
		t.Errorf("CPU after threshold change = %.2f, want 15", got)
	}
}
