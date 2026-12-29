// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"io"
	"testing"
	"time"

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

func TestSessionClientPoolClosesIdleClientWithoutBackgroundTraffic(t *testing.T) {
	var pool sessionClientPool
	pool.idleTimeout = 40 * time.Millisecond
	first := newIdleTestClient(t)
	pool.seedSession(first)

	// A live borrower keeps the warmed client open past the idle timeout.
	fetchCl, fetchGen := pool.take()
	if fetchCl != first {
		t.Fatalf("take = %p, want %p", fetchCl, first)
	}
	time.Sleep(90 * time.Millisecond)
	if sharedCl, release, ok := pool.borrowShared(); !ok || sharedCl != first {
		t.Fatalf("active borrower lost its client to idle close: cl=%p ok=%v", sharedCl, ok)
	} else {
		release()
	}

	// Once every operation has finished, the idle timer retires and closes the
	// client so franz-go cannot issue unsolicited background requests.
	pool.put(fetchCl, fetchGen)
	time.Sleep(150 * time.Millisecond)
	if cl, release, ok := pool.borrowShared(); ok {
		release()
		t.Fatalf("idle session client was not closed: still handing out %p", cl)
	}
	if cl, gen := pool.take(); cl != nil {
		pool.put(cl, gen)
		t.Fatalf("closed idle pool still handed out %p", cl)
	}

	// A subsequent connect can seed a fresh generation on the same pool.
	second := newIdleTestClient(t)
	pool.seedSession(second)
	got, gen := pool.take()
	if got != second {
		t.Fatalf("reseeded take = %p, want %p", got, second)
	}
	pool.put(got, gen)
	pool.endSession()
}

func TestSessionClientPoolSharedBorrowDuringFetchAndRetire(t *testing.T) {
	var pool sessionClientPool
	first := newIdleTestClient(t)
	pool.seedSession(first)

	// An exclusive fetch borrow still lets metadata/admin calls borrow the
	// same client concurrently.
	fetchCl, fetchGen := pool.take()
	if fetchCl != first {
		t.Fatalf("take = %p, want %p", fetchCl, first)
	}
	sharedCl, release, ok := pool.borrowShared()
	if !ok || sharedCl != first {
		t.Fatalf("borrowShared = %p ok=%v, want shared access to %p", sharedCl, ok, first)
	}
	// A second fetch scan stays blocked while the first holds the client.
	if other, _ := pool.take(); other != nil {
		t.Fatalf("second exclusive fetch got %p, want nil", other)
	}

	// Ending the session retires the lease; it must not be handed out again,
	// and the in-flight borrowers can still release cleanly (the client is
	// closed when the last borrow is returned).
	pool.endSession()
	if _, release2, ok2 := pool.borrowShared(); ok2 {
		release2()
		t.Fatalf("closed pool handed out a shared client")
	}
	release()
	release() // idempotent
	pool.put(fetchCl, fetchGen)

	second := newIdleTestClient(t)
	pool.seedSession(second)
	got, gen := pool.take()
	if got != second {
		t.Fatalf("new session take = %p, want %p", got, second)
	}
	pool.put(got, gen)
	pool.endSession()
}
