// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"
)

// DefaultConnectivityTimeout is the per-address TCP probe timeout used when
// the caller passes a non-positive timeout.
const DefaultConnectivityTimeout = 3 * time.Second

// ConnectivityResult is the TCP reachability probe of one discovery endpoint.
type ConnectivityResult struct {
	Address   string `json:"address"`
	OK        bool   `json:"ok"`
	LatencyMs int64  `json:"latency_ms"`
	Error     string `json:"error,omitempty"`
}

// ConnectivityReport is the outcome of probing every endpoint of a profile's
// discovery mode (bootstrap servers or ZooKeeper hosts).
type ConnectivityReport struct {
	Mode      string               `json:"mode"`
	Results   []ConnectivityResult `json:"results,omitempty"`
	OK        bool                 `json:"ok"`
	ElapsedMs int64                `json:"elapsed_ms"`
	Error     string               `json:"error,omitempty"`
}

// ConnectivityModeBoth is reported when direct bootstrap.servers and
// ZooKeeper discovery are both configured and probed together.
const ConnectivityModeBoth = "bootstrap+zookeeper"

// ConnectivityTargets returns the normalized host:port endpoints that
// TestConnectivity probes. Direct bootstrap.servers and ZooKeeper hosts are
// both included when configured (deduplicated, bootstrap first).
func ConnectivityTargets(p ClusterProfile) ([]string, error) {
	p.Normalize()
	var out []string
	seen := map[string]bool{}
	add := func(list []string) {
		for _, a := range list {
			if a == "" || seen[a] {
				continue
			}
			seen[a] = true
			out = append(out, a)
		}
	}
	if p.UsesBootstrap() {
		hosts, err := ParseHostPorts(p.BootstrapServers)
		if err != nil {
			return nil, err
		}
		add(hosts)
	}
	if p.UsesZKDiscovery() {
		hosts, err := ParseHostPorts(p.ZKHosts)
		if err != nil {
			return nil, err
		}
		add(hosts)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("至少需要一个 bootstrap 或 ZooKeeper 地址")
	}
	return out, nil
}

// TestConnectivity dials every discovery endpoint over TCP concurrently and
// reports whether each port accepts connections. It performs no Kafka or
// ZooKeeper protocol handshake, so it proves only network and port
// reachability (DNS resolution, routing, listener, firewall).
func TestConnectivity(ctx context.Context, p ClusterProfile, timeout time.Duration) ConnectivityReport {
	start := time.Now()
	p.Normalize()
	mode := DiscoveryBootstrap
	switch {
	case p.UsesBootstrap() && p.UsesZKDiscovery():
		mode = ConnectivityModeBoth
	case p.UsesZKDiscovery():
		mode = DiscoveryZooKeeper
	}
	rep := ConnectivityReport{Mode: mode}
	targets, err := ConnectivityTargets(p)
	if err != nil {
		rep.Error = err.Error()
		rep.ElapsedMs = time.Since(start).Milliseconds()
		debugf("connectivity", "TestConnectivity mode=%s targets error: %v", mode, err)
		return rep
	}
	debugf("connectivity", "TestConnectivity mode=%s timeout=%s targets=%v", mode, timeout, targets)
	if timeout <= 0 {
		timeout = DefaultConnectivityTimeout
	}
	results := make([]ConnectivityResult, len(targets))
	var wg sync.WaitGroup
	for i, addr := range targets {
		wg.Add(1)
		go func(i int, addr string) {
			defer wg.Done()
			t0 := time.Now()
			d := net.Dialer{Timeout: timeout}
			conn, derr := d.DialContext(ctx, "tcp", addr)
			latency := time.Since(t0).Milliseconds()
			if derr != nil {
				results[i] = ConnectivityResult{
					Address: addr, OK: false, LatencyMs: latency, Error: FriendlyError(derr),
				}
				return
			}
			_ = conn.Close()
			results[i] = ConnectivityResult{Address: addr, OK: true, LatencyMs: latency}
		}(i, addr)
	}
	wg.Wait()
	rep.Results = results
	rep.OK = len(results) > 0
	for _, r := range results {
		if r.OK {
			debugf("connectivity", "TestConnectivity %s ok latency=%dms", r.Address, r.LatencyMs)
		} else {
			debugf("connectivity", "TestConnectivity %s failed latency=%dms error=%s", r.Address, r.LatencyMs, r.Error)
			rep.OK = false
		}
	}
	rep.ElapsedMs = time.Since(start).Milliseconds()
	debugf("connectivity", "TestConnectivity done ok=%v elapsed=%dms", rep.OK, rep.ElapsedMs)
	return rep
}
