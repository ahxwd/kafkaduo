// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestResolveFromZKUnreachable(t *testing.T) {
	p := validProfile()
	p.DiscoveryMode = DiscoveryZooKeeper
	p.ZKHosts = "127.0.0.1:1"
	p.ZKChroot = "kafka/"
	p.ZKTimeoutMs = 600

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	disc, err := ResolveFromZK(ctx, p)
	if err == nil {
		t.Fatalf("expected an error for an unreachable ZooKeeper, got discovery %+v", disc)
	}
	if !strings.Contains(err.Error(), "ZooKeeper") {
		t.Errorf("error should mention ZooKeeper: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Errorf("unreachable ZK took too long: %v", elapsed)
	}
}

func TestTestConnectionZKStepFailure(t *testing.T) {
	p := validProfile()
	p.Name = "zk-cluster"
	p.DiscoveryMode = DiscoveryZooKeeper
	p.ZKHosts = "127.0.0.1:1"
	p.ZKChroot = "/prod/kafka/"
	p.ZKTimeoutMs = 500
	p.SecurityProtocol = SecuritySASLSSL
	p.SASLUsername = "u"
	p.SASLPassword = "p"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res := TestConnection(ctx, p)
	if res.OK {
		t.Fatal("connection test unexpectedly succeeded")
	}
	if len(res.Steps) != 2 {
		t.Fatalf("steps = %+v", res.Steps)
	}
	if res.Steps[0].Name != "配置校验" || res.Steps[0].Status != "ok" {
		t.Errorf("step 0 = %+v", res.Steps[0])
	}
	if res.Steps[1].Name != "ZooKeeper 连通与 chroot 节点发现" || res.Steps[1].Status != "error" {
		t.Errorf("step 1 = %+v", res.Steps[1])
	}
	if res.Error == "" {
		t.Error("expected an error summary")
	}
}

func TestTestConnectionInvalidProfileDoesNotDial(t *testing.T) {
	p := ClusterProfile{} // everything missing
	start := time.Now()
	res := TestConnection(context.Background(), p)
	if res.OK {
		t.Fatal("empty profile unexpectedly connected")
	}
	if len(res.Steps) != 1 || res.Steps[0].Name != "配置校验" || res.Steps[0].Status != "error" {
		t.Errorf("steps = %+v", res.Steps)
	}
	if time.Since(start) > time.Second {
		t.Error("validation should fail immediately without network I/O")
	}
}
