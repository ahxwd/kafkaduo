// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestIsLoopbackHost(t *testing.T) {
	cases := map[string]bool{
		"127.0.0.1":    true,
		"127.0.1.1":    true,
		"::1":          true,
		"[::1]":        true,
		"localhost":    true,
		"LOCALHOST":    true,
		"0.0.0.0":      true,
		"::":           true,
		"10.0.0.1":     false,
		"kafka.local":  false,
		"":             false,
		"192.168.1.10": false,
	}
	for host, want := range cases {
		if got := isLoopbackHost(host); got != want {
			t.Errorf("isLoopbackHost(%q) = %v, want %v", host, got, want)
		}
	}
}

func TestLoopbackRewriteHost(t *testing.T) {
	cases := []struct {
		name  string
		seeds []string
		want  string
	}{
		{"single remote", []string{"10.0.0.1:9092"}, "10.0.0.1"},
		{"same host different ports", []string{"10.0.0.1:9092", "10.0.0.1:9093"}, "10.0.0.1"},
		{"different remote hosts fall back to first", []string{"10.0.0.1:9092", "10.0.0.2:9092"}, "10.0.0.1"},
		{"remote plus loopback", []string{"127.0.0.1:9092", "10.0.0.1:9092"}, "10.0.0.1"},
		{"only loopback", []string{"127.0.0.1:9092", "localhost:9092"}, ""},
		{"hostname remote", []string{"kafka.example:9092", "[::1]:9092"}, "kafka.example"},
		{"empty list", nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := loopbackRewriteHost(tc.seeds); got != tc.want {
				t.Errorf("loopbackRewriteHost(%v) = %q, want %q", tc.seeds, got, tc.want)
			}
		})
	}
}

func TestLoopbackRewritePlanPrefersMatchingPort(t *testing.T) {
	// ZooKeeper discovery yields several distinct hosts; a broker advertising
	// 127.0.0.1:9092 must map onto the remote host that exposes port 9092
	// rather than the first seed host.
	plan := newLoopbackRewritePlan([]string{
		"127.0.0.1:9092",
		"53.64.51.4:9093",
		"53.64.51.5:9092",
	})
	if plan == nil {
		t.Fatal("plan should exist with remote seeds")
	}
	if plan.fallbackHost != "53.64.51.4" {
		t.Errorf("fallbackHost = %q, want 53.64.51.4", plan.fallbackHost)
	}
	if got := plan.rewrite("127.0.0.1:9092"); got != "53.64.51.5:9092" {
		t.Errorf("rewrite(127.0.0.1:9092) = %q, want 53.64.51.5:9092", got)
	}
	if got := plan.rewrite("localhost:9093"); got != "53.64.51.4:9093" {
		t.Errorf("rewrite(localhost:9093) = %q, want 53.64.51.4:9093", got)
	}
	// Unknown port falls back to the first remote seed host.
	if got := plan.rewrite("127.0.0.1:19092"); got != "53.64.51.4:19092" {
		t.Errorf("rewrite fallback = %q, want 53.64.51.4:19092", got)
	}
	// Non-loopback advertised addresses stay untouched.
	if got := plan.rewrite("10.0.0.9:9092"); got != "10.0.0.9:9092" {
		t.Errorf("non-loopback rewrite = %q, want 10.0.0.9:9092", got)
	}
	if newLoopbackRewritePlan([]string{"127.0.0.1:9092", "localhost:9093"}) != nil {
		t.Error("plan should be nil for loopback-only seeds")
	}
}

func TestLoopbackRewritePlanCandidates(t *testing.T) {
	// Mirrors a Kubernetes cluster where ZooKeeper reports internal
	// hostnames and a public port-mapped bootstrap supplies the literal IP.
	plan := newLoopbackRewritePlan([]string{
		"63.64.11.4:9093",
		"hfxlgawhbp001.bigdata.hikvision.com:9092",
		"hfxlgawhbp002.bigdata.hikvision.com:9092",
	})
	if plan == nil {
		t.Fatal("plan should exist")
	}
	if plan.fallbackHost != "63.64.11.4" {
		t.Errorf("fallbackHost = %q, want 63.64.11.4", plan.fallbackHost)
	}
	got := plan.candidateHosts("9092")
	want := []string{
		"hfxlgawhbp001.bigdata.hikvision.com",
		"hfxlgawhbp002.bigdata.hikvision.com",
		"63.64.11.4",
	}
	if len(got) != len(want) {
		t.Fatalf("candidateHosts(9092) = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("candidateHosts(9092)[%d] = %q, want %q", i, got[i], want[i])
		}
	}
	// Unknown port falls back to same order: literal host then hostnames.
	got = plan.candidateHosts("9099")
	if len(got) != 3 || got[0] != "63.64.11.4" {
		t.Errorf("candidateHosts(9099) = %v, want 63.64.11.4 first", got)
	}
}

func TestAllLoopbackIPs(t *testing.T) {
	if allLoopbackIPs(nil) {
		t.Error("empty IP list should not be treated as loopback")
	}
	if !allLoopbackIPs([]string{"127.0.0.1", "::1"}) {
		t.Error("loopback-only list should be loopback")
	}
	if allLoopbackIPs([]string{"127.0.0.1", "10.0.0.1"}) {
		t.Error("mixed list should not be loopback")
	}
}

func TestKeepRemoteSeedsDropsLoopback(t *testing.T) {
	in := []string{"127.0.0.1:9092", "53.64.51.4:9093", "localhost:9092", "53.64.51.5:9092"}
	got := keepRemoteSeeds(in)
	if len(got) != 2 || got[0] != "53.64.51.4:9093" || got[1] != "53.64.51.5:9092" {
		t.Errorf("keepRemoteSeeds = %v", got)
	}
	onlyLocal := []string{"127.0.0.1:9092", "localhost:9093"}
	if got := keepRemoteSeeds(onlyLocal); len(got) != 2 {
		t.Errorf("loopback-only seeds should stay untouched, got %v", got)
	}
}

func TestDialWithRewriteFallsBackToOriginal(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_, _ = c.Write([]byte("ok"))
			_ = c.Close()
		}
	}()
	// A separate listener used only to reserve an address that is then
	// closed, giving a reliably refused rewrite target.
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := dead.Addr().String()
	_ = dead.Close()

	dial := dialWithRewrite(func(string) string { return deadAddr }, nil, 500*time.Millisecond)
	conn, err := dial(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial should fall back to the original address: %v", err)
	}
	defer conn.Close()
	buf := make([]byte, 2)
	if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "ok" {
		t.Fatalf("read = %q, %v", buf, err)
	}
}

func TestRewriteLoopbackAddr(t *testing.T) {
	cases := []struct {
		addr string
		host string
		want string
	}{
		{"127.0.0.1:9092", "10.0.0.1", "10.0.0.1:9092"},
		{"localhost:9093", "10.0.0.1", "10.0.0.1:9093"},
		{"[::1]:9094", "10.0.0.1", "10.0.0.1:9094"},
		{"0.0.0.0:9092", "10.0.0.1", "10.0.0.1:9092"},
		{"10.0.0.2:9092", "10.0.0.1", "10.0.0.2:9092"},
		{"127.0.0.1:9092", "", "127.0.0.1:9092"},
		{"127.0.0.1:9092", "2001:db8::1", "[2001:db8::1]:9092"},
	}
	for _, tc := range cases {
		if got := rewriteLoopbackAddr(tc.addr, tc.host); got != tc.want {
			t.Errorf("rewriteLoopbackAddr(%q, %q) = %q, want %q", tc.addr, tc.host, got, tc.want)
		}
	}
}

func TestExtraDialTimeout(t *testing.T) {
	def := extraDialTimeout(nil)
	if def != 10*time.Second {
		t.Fatalf("default timeout = %v, want 10s", def)
	}
	items := []ExtraPropItem{
		{Key: "socket.timeout.ms", Value: "1000", Enabled: true},
		{Key: "socket.connection.setup.timeout.ms", Value: "2500", Enabled: true},
		{Key: "socket.timeout.ms", Value: "9999", Enabled: false},
	}
	if got := extraDialTimeout(items); got != 2500*time.Millisecond {
		t.Errorf("timeout = %v, want 2.5s", got)
	}
}

func TestLoopbackRewritingDialerPlaintext(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan struct{})
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		close(accepted)
		_, _ = c.Write([]byte("ok"))
		_ = c.Close()
	}()

	// "localhost" resolves back to 127.0.0.1, so the connection only works
	// when the dialer rewrites the loopback advertised address to the host
	// and keeps the broker's advertised port.
	dial := loopbackRewritingDialer("localhost", nil, 2*time.Second)
	conn, err := dial(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	select {
	case <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("listener did not accept the rewritten connection")
	}
	buf := make([]byte, 2)
	if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "ok" {
		t.Fatalf("read = %q, %v", buf, err)
	}
}

func TestLoopbackRewritingDialerTLS(t *testing.T) {
	srvTLS := selfSignedTLS(t)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", srvTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		if tc, ok := c.(*tls.Conn); ok {
			_ = tc.Handshake()
		}
		_, _ = c.Write([]byte("ok"))
		_ = c.Close()
	}()

	clientTLS := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true} //nolint:gosec // test-only
	dial := loopbackRewritingDialer("localhost", clientTLS, 2*time.Second)
	conn, err := dial(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial tls: %v", err)
	}
	defer conn.Close()
	buf := make([]byte, 2)
	if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "ok" {
		t.Fatalf("read = %q, %v", buf, err)
	}
}

func TestClientOptsAcceptsLoopbackRewriteWithTLS(t *testing.T) {
	for _, tlsOn := range []bool{false, true} {
		p := NewProfile()
		p.BootstrapServers = "10.0.0.1:9092"
		if tlsOn {
			p.SecurityProtocol = SecuritySASLSSL
			p.SASLUsername = "user"
			p.SASLPassword = "pass"
		}
		p.Normalize()
		target := &ResolvedTarget{Bootstrap: []string{"10.0.0.1:9092"}, Effective: p.Effective("")}
		opts, err := clientOpts(p, target)
		if err != nil {
			t.Fatalf("clientOpts(tls=%v): %v", tlsOn, err)
		}
		cl, err := kgo.NewClient(opts...)
		if err != nil {
			t.Fatalf("kgo.NewClient(tls=%v): %v", tlsOn, err)
		}
		cl.Close()
	}
}
