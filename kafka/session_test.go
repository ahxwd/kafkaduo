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

	"github.com/twmb/franz-go/pkg/kfake"
)

func TestEstablishSessionReusesClientAndRefreshesMetadata(t *testing.T) {
	cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := NewProfile()
	p.Name = "session-test"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-session-test"

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	setup, err := EstablishSession(ctx, p)
	if err != nil {
		t.Fatalf("EstablishSession: %v", err)
	}
	if setup.Client == nil {
		t.Fatal("EstablishSession returned no warmed client")
	}
	defer setup.Client.Close()
	if !setup.Test.OK || len(setup.Brokers) != 1 || len(setup.Topics) != 1 || setup.Target == nil {
		t.Fatalf("unexpected setup: test=%+v brokers=%d topics=%d target=%v",
			setup.Test, len(setup.Brokers), len(setup.Topics), setup.Target)
	}

	// Create a topic through a separate client, then list on the warmed
	// session client immediately: the fresh metadata path must see it even
	// though the session client already cached metadata on connect.
	if err := CreateTopic(ctx, p, "fresh-topic", 1, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	topics, err := ListTopicsWithClient(ctx, setup.Client)
	if err != nil {
		t.Fatalf("ListTopicsWithClient after create: %v", err)
	}
	if len(topics) != 2 {
		t.Fatalf("topics after create = %d, want 2: %+v", len(topics), topics)
	}
	if err := DeleteTopic(ctx, p, "fresh-topic"); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}
	topics, err = ListTopicsWithClient(ctx, setup.Client)
	if err != nil {
		t.Fatalf("ListTopicsWithClient after delete: %v", err)
	}
	if len(topics) != 1 || topics[0].Name != "orders" {
		t.Fatalf("topics after delete = %+v, want only orders", topics)
	}
}
