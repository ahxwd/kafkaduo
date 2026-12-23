// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// TestReassignBusyContextGuards verifies that an in-flight execute/cancel
// locks the reassignment topic context: topic switches, reloads, draft edits
// and cross-entry tab opens must not discard or mutate the active operation.
func TestReassignBusyContextGuards(t *testing.T) {
	p := v016Profile("busy-reassign", "忙碌重分配")
	p.KafkaVersion = "3.7"
	st, _ := newV016State(t, p)
	rd := st.Runtime(p.ID).Reassign
	rd.Topic.Set("orders")
	rd.Plan.Set(&kafka.ReassignPlan{
		Topic:   "orders",
		Brokers: []kafka.BrokerInfo{{ID: 1, Host: "10.0.0.1", Port: 9092}, {ID: 2, Host: "10.0.0.2", Port: 9092}},
		Partitions: []kafka.PartitionAssignment{
			{Topic: "orders", Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
		},
	})
	rd.Loaded.Set(true)

	for _, busy := range []func(bool){
		func(v bool) { rd.Executing.Set(v) },
		func(v bool) { rd.Executing.Set(false); rd.Canceling.Set(v) },
	} {
		busy(true)
		st.SetReassignTopic(nil, p.ID, "payments")
		st.ReloadReassign(nil, p.ID)
		st.ToggleReassignTarget(p.ID, 0, 2)
		st.OpenReassignTabFor(nil, p.ID, "payments")
		if got := rd.Topic.Peek(); got != "orders" {
			t.Fatalf("busy topic switched to %q, want orders", got)
		}
		if plan := rd.Plan.Peek(); plan == nil || plan.Topic != "orders" {
			t.Fatalf("busy plan was discarded: %+v", plan)
		}
		if len(rd.Targets.Peek()) != 0 {
			t.Fatalf("busy draft mutated: %v", rd.Targets.Peek())
		}
		busy(false)
	}

	// Once idle, draft edits work again.
	st.ToggleReassignTarget(p.ID, 0, 2)
	if len(rd.Targets.Peek()) != 1 {
		t.Fatalf("idle draft toggle failed: %v", rd.Targets.Peek())
	}

	// An idle selector change switches the context through the UI context.
	tt := ui.NewTester(func() {
		ui.Button("switch").OnClick(func() { st.SetReassignTopic(ui.Current(), p.ID, "payments") })
	}, 240, 90)
	t.Cleanup(tt.Close)
	tt.Frame()
	if err := tt.Click("switch"); err != nil {
		t.Fatalf("click switch: %v", err)
	}
	if got := rd.Topic.Peek(); got != "payments" {
		t.Fatalf("idle topic switch = %q, want payments", got)
	}
	st.resetRuntime(p.ID)
}

// TestReassignResetDiscardsOperationGeneration checks that closing a tab or
// resetting a runtime bumps the operation generation so a late execute/cancel
// completion can no longer write into the discarded workspace.
func TestReassignResetDiscardsOperationGeneration(t *testing.T) {
	p := v016Profile("reset-reassign", "重置重分配")
	st, _ := newV016State(t, p)
	rd := st.Runtime(p.ID).Reassign
	rd.opGen = 3
	rd.Topic.Set("orders")
	rd.Executing.Set(true)
	resetReassignData(rd)
	if rd.opGen == 3 {
		t.Error("resetReassignData must advance opGen")
	}
	if rd.Executing.Peek() || rd.Canceling.Peek() {
		t.Error("resetReassignData must clear in-flight flags")
	}

	rd2 := st.Runtime(p.ID).Reassign
	rd2.Topic.Set("orders")
	rd2.Executing.Set(true)
	rd2.Canceling.Set(true)
	rd2.opGen = 5
	st.clearReassignCaches(p.ID)
	if rd2.opGen == 5 {
		t.Error("clearReassignCaches must advance opGen")
	}
	if rd2.Executing.Peek() || rd2.Canceling.Peek() {
		t.Error("clearReassignCaches must clear in-flight flags")
	}
}
