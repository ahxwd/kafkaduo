// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestSidebarRendersAtConnectionCap drives the real UI with the maximum
// number of saved connections and folders and measures the render cost. The
// app must stay interactive — no crash, no runaway frame times — with a full
// sidebar, and the profile count must be capped exactly.
func TestSidebarRendersAtConnectionCap(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)

	profiles := make([]kafka.ClusterProfile, state.MaxConnections)
	for i := range profiles {
		profiles[i] = kafka.NewProfile()
		profiles[i].ID = fmt.Sprintf("cap-%04d", i)
		profiles[i].Name = fmt.Sprintf("集群 %04d", i)
		profiles[i].BootstrapServers = fmt.Sprintf("10.%d.%d.1:9092", i/256%256, i%256)
		profiles[i].Folder = fmt.Sprintf("目录 %02d", i%state.MaxFolders)
	}
	st.Profiles.Set(profiles)

	prefs := st.Prefs.Peek()
	if prefs.LastTopic == nil {
		prefs.LastTopic = map[string]string{}
	}
	folders := make([]string, state.MaxFolders)
	for i := range folders {
		folders[i] = fmt.Sprintf("目录 %02d", i)
	}
	prefs.ConnectionFolders = folders
	st.Prefs.Set(prefs)
	st.SavePrefs(nil)

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	start := time.Now()
	tt.Frame()
	first := time.Since(start)

	const steadyFrames = 5
	start = time.Now()
	for i := 0; i < steadyFrames; i++ {
		tt.Frame()
	}
	perFrame := time.Since(start) / steadyFrames

	if first > 10*time.Second {
		t.Errorf("first frame with %d connections took %v, want <10s", state.MaxConnections, first)
	}
	if perFrame > 500*time.Millisecond {
		t.Errorf("steady-state frame took %v on average, want <500ms", perFrame)
	}
	t.Logf("cap render: first frame %v, steady %v/frame", first, perFrame)

	// The tree must actually show its content, not crash or bail out.
	if !tt.HasText("集群 0000") || !tt.HasText(fmt.Sprintf("集群 %04d", state.MaxConnections-1)) {
		t.Error("sidebar missing first/last connection rows at the cap")
	}
	// Idle rows must stay lightweight: rendering the full 2000-connection
	// sidebar must not materialize 2000 ProfileRuntime graphs with their
	// signal, group, ksqlDB, ACL, LogDirs and reassignment state.
	if got := st.AllocatedRuntimeCount(); got != 0 {
		t.Errorf("idle sidebar allocated %d per-profile runtimes, want 0", got)
	}

	// A refused over-cap add must leave the list untouched.
	extra := kafka.NewProfile()
	extra.Name = "超出上限的连接"
	extra.BootstrapServers = "10.9.9.9:9092"
	if st.UpsertProfile(nil, extra) {
		t.Error("UpsertProfile accepted a connection beyond the cap")
	}
	if got := len(st.Profiles.Peek()); got != state.MaxConnections {
		t.Fatalf("profiles after refused add = %d, want %d", got, state.MaxConnections)
	}

	checkClean(t, tt)
}
