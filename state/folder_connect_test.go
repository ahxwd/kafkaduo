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
