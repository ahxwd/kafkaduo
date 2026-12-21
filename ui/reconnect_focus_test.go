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

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestReconnectSecondConnectionKeepsFocus reproduces reconnecting the second
// connection in the sidebar: its row, buttons and expanded tree must stay
// mounted while reconnecting (so the clicked button is not unmounted and
// keyboard focus does not jump back to the first connection) and the active
// profile must stay on the second connection.
func TestReconnectSecondConnectionKeepsFocus(t *testing.T) {
	clusterA := kfake.MustCluster(kfake.SeedTopics(1, "orders-a"))
	defer clusterA.Close()
	clusterB := kfake.MustCluster(kfake.SeedTopics(1, "payments-b"))
	defer clusterB.Close()

	a := kafka.NewProfile()
	a.ID = "focus-a"
	a.Name = "集群A"
	a.BootstrapServers = strings.Join(clusterA.ListenAddrs(), ",")
	a.ClientID = "kafkaduo-focus-a"
	b := kafka.NewProfile()
	b.ID = "focus-b"
	b.Name = "集群B"
	b.BootstrapServers = strings.Join(clusterB.ListenAddrs(), ",")
	b.ClientID = "kafkaduo-focus-b"

	st := newTestState(t, a, b)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, a.Name)
	waitFor(t, tt, "A connected", func() bool {
		return st.ConnStateOf(a.ID).Status == state.StatusConnected
	})
	connectProfile(t, tt, b.Name)
	waitFor(t, tt, "B connected", func() bool {
		return st.ConnStateOf(b.ID).Status == state.StatusConnected && len(st.Runtime(b.ID).Topics.Peek()) == 1
	})
	if st.ActiveProfileID.Peek() != b.ID {
		t.Fatalf("active after connect B = %q", st.ActiveProfileID.Peek())
	}

	// Simulate the reconnect window: while B is connecting, its row and
	// expanded tree must remain mounted instead of collapsing.
	states := st.ConnStates.Peek()
	next := map[string]state.ConnState{}
	for k, v := range states {
		next[k] = v
	}
	next[b.ID] = state.ConnState{Status: state.StatusConnecting, Message: "正在连接…"}
	st.ConnStates.Set(next)
	tt.Frame()
	if !tt.HasText("更多操作 " + b.Name) {
		t.Errorf("connection row unmounted while connecting; texts=%q", tt.Texts())
	}
	if !tt.HasText("payments-b") {
		t.Errorf("expanded tree collapsed while connecting; texts=%q", tt.Texts())
	}
	if st.ActiveProfileID.Peek() != b.ID {
		t.Errorf("active while connecting = %q, want %q", st.ActiveProfileID.Peek(), b.ID)
	}

	// Restore connected and drive the real reconnect through the ⋯ menu.
	states = st.ConnStates.Peek()
	next = map[string]state.ConnState{}
	for k, v := range states {
		next[k] = v
	}
	next[b.ID] = state.ConnState{Status: state.StatusConnected, Message: "已连接", Brokers: 3, Topics: 1}
	st.ConnStates.Set(next)
	tt.Frame()
	profileMenu(t, tt, b.Name, "重新连接")
	waitFor(t, tt, "B reconnected", func() bool {
		return st.ConnStateOf(b.ID).Status == state.StatusConnected
	})
	tt.Frame()
	if st.ActiveProfileID.Peek() != b.ID {
		t.Errorf("active after reconnecting B = %q, want %q", st.ActiveProfileID.Peek(), b.ID)
	}
	if !tt.HasText("payments-b") || !tt.HasText("更多操作 "+b.Name) {
		t.Errorf("B row/tree missing after reconnect; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}
