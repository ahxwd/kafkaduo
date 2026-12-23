// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"math"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestOverviewHealthyTopicHealthKeepsTopicsCardCompact verifies the dynamic
// shrink contract for a healthy cluster: a fully classified but anomaly-free
// TopicHealth snapshot must not add the health filter row or diagnostic strip.
func TestOverviewHealthyTopicHealthKeepsTopicsCardCompact(t *testing.T) {
	st, tab := v019OverviewState(t)
	h := sampleClusterHealth()
	h.TopicHealth = []kafka.TopicHealth{
		{Topic: "orders", Partitions: 2},
		{Topic: "payments", Partitions: 1},
		{Topic: "skewed", Partitions: 4},
		{Topic: "healthy", Partitions: 1},
	}
	st.Health.Set(h)
	tt := ui.NewTester(func() { BrokersView(st, tab) }, 1440, 1000)
	t.Cleanup(tt.Close)
	tt.Frame()
	for _, absent := range []string{"Topic 健康", "健康筛选"} {
		if tt.HasText(absent) {
			t.Errorf("healthy classified cluster should not render %q; texts=%q", absent, tt.Texts())
		}
	}
	if !tt.HasText("healthy") {
		t.Errorf("healthy cluster should still list every topic; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestTopicsExpandedAnomalyHidesWhenFilteredOrRemoved guards the inline anomaly
// detail against showing a topic that the active health filter or a topic
// refresh hides from the table above it.
func TestTopicsExpandedAnomalyHidesWhenFilteredOrRemoved(t *testing.T) {
	st, tab := v019OverviewState(t)
	st.Health.Set(v019AnomalyHealth())
	filter := st.TopicHealthFilterFor(tab.ProfileID)
	tt := ui.NewTester(func() { BrokersView(st, tab) }, 1440, 1000)
	t.Cleanup(tt.Close)
	tt.Frame()

	// Expand orders under the offline filter.
	filter.Set(kafka.TopicAnomalyOffline)
	tt.Frame()
	if err := tt.Click("展开或收起异常分区 orders"); err != nil {
		t.Fatalf("expand orders: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("orders 异常分区（1）") {
		t.Fatalf("inline anomaly detail missing; texts=%q", tt.Texts())
	}

	// Switching to the leader-skew filter hides orders from the table, so its
	// inline detail must disappear as well.
	filter.Set(kafka.TopicAnomalyLeaderSkew)
	tt.Frame()
	if tt.HasText("orders 异常分区（1）") {
		t.Errorf("inline detail of a filtered-out topic should be hidden; texts=%q", tt.Texts())
	}

	// Back to offline, then remove orders from the refreshed topic list.
	filter.Set(kafka.TopicAnomalyOffline)
	tt.Frame()
	if !tt.HasText("orders 异常分区（1）") {
		t.Fatalf("inline anomaly detail should return with its topic; texts=%q", tt.Texts())
	}
	st.Topics.Set([]kafka.TopicSummary{
		{Name: "payments", PartitionCount: 1},
		{Name: "skewed", PartitionCount: 4},
		{Name: "healthy", PartitionCount: 1},
	})
	tt.Frame()
	if tt.HasText("orders 异常分区（1）") {
		t.Errorf("inline detail should hide once the topic is gone; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestLogDirsRefreshErrorVisibleAndUnknownCapacity verifies two LogDirs
// defects found during the v0.1.7 QA pass: a failed refresh must stay visible
// above stale directories, and unknown volume capacity must render a dash
// placeholder instead of "0 B".
func TestLogDirsRefreshErrorVisibleAndUnknownCapacity(t *testing.T) {
	p := sampleProfile()
	p.BootstrapServers = "127.0.0.1:1"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "logdirs:" + p.ID, Kind: state.TabLogDirs, Title: "日志目录分析", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)

	ld := st.Runtime(p.ID).LogDirs
	ld.Snapshot.Set(&kafka.LogDirSnapshot{
		ClusterID: "old-broker",
		Brokers:   []int32{1},
		Dirs: []kafka.DiskDir{
			{Broker: 1, Dir: "/var/lib/kafka/logs-a", LogBytes: 2 << 30, Partitions: 4, Usage: -1},
			{Broker: 1, Dir: "/var/lib/kafka/logs-b", LogBytes: 1 << 30, Partitions: 2, Usage: -1},
		},
		Disk:        kafka.DiskSummary{LogBytes: 3 << 30, CapacityKnown: false, Dirs: 2},
		CollectedAt: time.Now(),
	})
	ld.Loaded.Set(true)

	tt := ui.NewTester(func() { LogDirsView(st, tab) }, 1040, 768)
	t.Cleanup(tt.Close)
	tt.Frame()

	if !tt.HasText("容量未知（Kafka < 3.3 或远程存储）") {
		t.Errorf("unknown capacity placeholder missing; texts=%q", tt.Texts())
	}
	if tableTextContaining(tt, "卷容量 0 B") != "" {
		t.Errorf("unknown capacity must not render 0 B volume; texts=%q", tt.Texts())
	}
	if !tt.HasText("/var/lib/kafka/logs-a") {
		t.Errorf("directories missing at narrow width; texts=%q", tt.Texts())
	}

	// A failed refresh keeps the stale directories but must show its error.
	ld.Err.Set("Broker 1: timeout")
	tt.Frame()
	if !tt.HasText("Broker 1: timeout") {
		t.Errorf("refresh error hidden while stale snapshot exists; texts=%q", tt.Texts())
	}
	if !tt.HasText("/var/lib/kafka/logs-a") {
		t.Errorf("stale directories should remain visible after refresh failure; texts=%q", tt.Texts())
	}

	// The dynamic table height follows the row count at both widths.
	tbl, ok := tt.Find("日志目录列表")
	if !ok {
		t.Fatalf("LogDirs table missing; texts=%q", tt.Texts())
	}
	wantH := fitTableHeight(2, 30, 1, detailTableMaxRowsNarrow)
	if math.Abs(float64(tbl.H-wantH)) > 4 {
		t.Errorf("narrow LogDirs table height = %.1f, want ~%.1f", tbl.H, wantH)
	}
	checkClean(t, tt)
}

// TestReassignViewNarrowLayout checks the reassignment workspace renders its
// matrix, preview and actions in a 1040px window without losing controls.
func TestReassignViewNarrowLayout(t *testing.T) {
	st, tab := v019ReassignState(t, kafka.EnvStaging, true)
	rd := st.Runtime(tab.ProfileID).Reassign
	rd.Progress.Set([]kafka.ReassignmentProgress{{
		Topic: "orders", Partition: 0, Replicas: []int32{2, 3}, Adding: []int32{3}, Removing: []int32{1},
	}})
	tt := ui.NewTester(func() { ReassignView(st, tab) }, 1040, 768)
	t.Cleanup(tt.Close)
	tt.Frame()
	for _, want := range []string{"分区副本重分配", "分布矩阵", "变更预览", "重分配进度", "取消重分配"} {
		if !tt.HasText(want) {
			t.Errorf("narrow reassign view missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}

// TestReassignViewLocksDraftWhileBusy verifies that the matrix, topic selector
// and reset action ignore input while an execute / cancel request is in
// flight, and unlock again once it completes.
func TestReassignViewLocksDraftWhileBusy(t *testing.T) {
	st, tab := v019ReassignState(t, kafka.EnvStaging, false)
	rd := st.Runtime(tab.ProfileID).Reassign
	rd.Executing.Set(true)
	tt := ui.NewTester(func() { ReassignView(st, tab) }, 1440, 1000)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("分区 0 · Broker 3"); err != nil {
		t.Logf("click disabled matrix cell: %v", err)
	}
	tt.Frame()
	if len(rd.Targets.Peek()) != 0 {
		t.Fatalf("busy matrix cell must not edit the draft: %v", rd.Targets.Peek())
	}
	if got := rd.Topic.Peek(); got != "orders" {
		t.Fatalf("busy topic selector changed context to %q", got)
	}

	// Finishing the operation unlocks drafting again.
	rd.Executing.Set(false)
	tt.Frame()
	if err := tt.Click("分区 0 · Broker 3"); err != nil {
		t.Fatalf("click unlocked matrix cell: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if len(rd.Targets.Peek()) != 1 {
		t.Fatalf("unlocked matrix cell should update the draft: targets=%v", rd.Targets.Peek())
	}
	// Adding broker 3 alone violates the fixed RF (validation error), removing
	// broker 1 completes the move and builds the preview.
	if err := tt.Click("分区 0 · Broker 1"); err != nil {
		t.Fatalf("click second matrix cell: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if pv := rd.Preview.Peek(); pv == nil || !pv.HasChanges() {
		t.Fatalf("two-cell move should build a preview: targets=%v preview=%+v err=%q", rd.Targets.Peek(), pv, rd.PreviewErr.Peek())
	}
	checkClean(t, tt)
}
