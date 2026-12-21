// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

func TestConnectivityTargets(t *testing.T) {
	p := NewProfile()
	p.DiscoveryMode = DiscoveryBootstrap
	p.BootstrapServers = "10.0.0.1:9092, SASL_PLAINTEXT://10.0.0.2:9093"
	got, err := ConnectivityTargets(p)
	if err != nil {
		t.Fatalf("bootstrap targets: %v", err)
	}
	if len(got) != 2 || got[0] != "10.0.0.1:9092" || got[1] != "10.0.0.2:9093" {
		t.Errorf("bootstrap targets = %v", got)
	}

	p.DiscoveryMode = DiscoveryZooKeeper
	p.ZKHosts = "zk1:2181, zk2:2181"
	got, err = ConnectivityTargets(p)
	if err != nil {
		t.Fatalf("zk targets: %v", err)
	}
	if len(got) != 2 || got[0] != "zk1:2181" || got[1] != "zk2:2181" {
		t.Errorf("zk targets = %v", got)
	}

	p.ZKHosts = "not-a-host-port"
	if _, err := ConnectivityTargets(p); err == nil {
		t.Error("expected parse error for invalid zk host")
	}
	p.ZKHosts = ""
	if _, err := ConnectivityTargets(p); err == nil {
		t.Error("expected error for empty zk hosts")
	}
}

func TestTestConnectivitySuccessAndFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	// Accept and close connections so dialing completes promptly.
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	// Reserve a port and close it so dialing is refused.
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen dead: %v", err)
	}
	deadAddr := dead.Addr().String()
	_ = dead.Close()

	okAddr := ln.Addr().String()
	p := NewProfile()
	p.DiscoveryMode = DiscoveryBootstrap
	p.BootstrapServers = okAddr + "," + deadAddr
	rep := TestConnectivity(context.Background(), p, 2*time.Second)
	if rep.Mode != DiscoveryBootstrap || len(rep.Results) != 2 {
		t.Fatalf("report = %+v", rep)
	}
	if rep.OK {
		t.Error("mixed reachability report should not be OK")
	}
	if !rep.Results[0].OK || rep.Results[0].Address != okAddr || rep.Results[0].LatencyMs < 0 {
		t.Errorf("reachable result = %+v", rep.Results[0])
	}
	if rep.Results[1].OK || rep.Results[1].Address != deadAddr || rep.Results[1].Error == "" {
		t.Errorf("unreachable result = %+v", rep.Results[1])
	}
	if !strings.Contains(rep.Results[1].Error, "连接被拒绝") && !strings.Contains(rep.Results[1].Error, "超时") {
		t.Errorf("unexpected error message: %q", rep.Results[1].Error)
	}

	// All reachable.
	p.BootstrapServers = okAddr
	rep = TestConnectivity(context.Background(), p, 2*time.Second)
	if !rep.OK || len(rep.Results) != 1 || !rep.Results[0].OK {
		t.Errorf("all reachable report = %+v", rep)
	}

	// ZooKeeper mode probes zk hosts.
	p.DiscoveryMode = DiscoveryZooKeeper
	p.ZKHosts = okAddr
	rep = TestConnectivity(context.Background(), p, 2*time.Second)
	if rep.Mode != DiscoveryZooKeeper || !rep.OK || len(rep.Results) != 1 {
		t.Errorf("zk report = %+v", rep)
	}
}

func TestTestConnectivityInvalidAddress(t *testing.T) {
	p := NewProfile()
	p.DiscoveryMode = DiscoveryBootstrap
	p.BootstrapServers = "missing-port"
	rep := TestConnectivity(context.Background(), p, time.Second)
	if rep.OK || rep.Error == "" || len(rep.Results) != 0 {
		t.Errorf("invalid report = %+v", rep)
	}
}

func TestConnectivityTargetsDualDiscovery(t *testing.T) {
	p := NewProfile()
	p.BootstrapServers = "10.0.0.1:9092,10.0.0.2:9092"
	p.ZKDiscoveryEnabled = true
	p.ZKHosts = "10.0.0.2:9092,zk1:2181"

	got, err := ConnectivityTargets(p)
	if err != nil {
		t.Fatalf("dual targets: %v", err)
	}
	want := []string{"10.0.0.1:9092", "10.0.0.2:9092", "zk1:2181"}
	if len(got) != len(want) {
		t.Fatalf("dual targets = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("targets[%d] = %q, want %q (all %v)", i, got[i], want[i], got)
		}
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	both := NewProfile()
	both.BootstrapServers = ln.Addr().String()
	both.ZKDiscoveryEnabled = true
	both.ZKHosts = ln.Addr().String()
	rep := TestConnectivity(context.Background(), both, 2*time.Second)
	if rep.Mode != ConnectivityModeBoth || !rep.OK || len(rep.Results) != 1 {
		t.Errorf("dual report = %+v, want merged single deduplicated target in %q mode", rep, ConnectivityModeBoth)
	}
}
