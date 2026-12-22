// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"io"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func newIdleTestClient(t *testing.T) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers("127.0.0.1:1"),
		kgo.WithLogger(kgo.BasicLogger(io.Discard, kgo.LogLevelNone, nil)),
	)
	if err != nil {
		t.Fatal(err)
	}
	return cl
}

func TestSessionClientPoolReuseAndGeneration(t *testing.T) {
	var pool sessionClientPool
	first := newIdleTestClient(t)
	pool.seedSession(first)

	cl, gen := pool.take()
	if cl != first {
		t.Fatalf("take = %p, want seeded client %p", cl, first)
	}
	// A second take while the first is borrowed yields nothing (exclusive use).
	if other, _ := pool.take(); other != nil {
		t.Fatalf("pool handed out two clients concurrently: %p", other)
	}
	pool.put(cl, gen)
	if again, gen2 := pool.take(); again != first || gen2 != gen {
		t.Fatalf("returned client not reused: %p gen=%d", again, gen2)
	} else {
		pool.put(again, gen2)
	}

	// Ending the session invalidates the generation; releasing the old client
	// must close it rather than leaking it into the next session.
	oldGen := pool.generation()
	oldCl := first
	pool.endSession()
	pool.put(oldCl, oldGen)
	if cl, _ := pool.take(); cl != nil {
		t.Fatalf("closed pool returned a client: %p", cl)
	}

	// A new session replaces the generation and works again.
	second := newIdleTestClient(t)
	pool.seedSession(second)
	cl, gen = pool.take()
	if cl != second {
		t.Fatalf("new session take = %p, want %p", cl, second)
	}
	pool.put(cl, gen)
	pool.endSession()
}
