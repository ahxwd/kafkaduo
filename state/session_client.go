// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// sessionClientIdleTimeout closes a warmed franz-go client shortly after its
// last borrower finishes. franz-go refreshes cached metadata on its own timer
// (every MetadataMaxAge, 5 minutes by default), so keeping a connected client
// around while the user is idle would produce unsolicited Kafka traffic. Every
// operation lazily falls back to a short-lived client when no warmed client is
// available, so closing the idle client never breaks the logical connection.
const sessionClientIdleTimeout = 5 * time.Second

// sessionClientLease is one generation of a profile's warmed franz-go client.
// refs counts active borrowers (exclusive fetch scans and shared metadata /
// admin operations); retired leases are closed when their last borrower
// releases them so a closed or replaced session never leaks a client.
type sessionClientLease struct {
	cl        *kgo.Client
	gen       uint64
	refs      int
	retired   bool
	fetchHeld bool
}

// sessionClientPool keeps one warmed franz-go client per connected profile so
// previews, scans and metadata/admin operations reuse the TCP/TLS/SASL
// session established on connect instead of paying a full handshake on every
// request. Clusters never share a pool: each ProfileRuntime owns its own
// instance.
//
// Fetch scans are exclusive (direct partition assignment is client-global)
// while metadata/admin calls borrow the same client concurrently; franz-go
// multiplexes concurrent requests safely, and only concurrent direct-partition
// consumption is forbidden. Borrowing is generation-tagged, so a client from
// a closed or replaced session is closed on release instead of leaking into
// the next session.
type sessionClientPool struct {
	mu          sync.Mutex
	leases      map[uint64]*sessionClientLease
	current     *sessionClientLease
	gen         uint64
	closed      bool
	idleTimer   *time.Timer
	idleTimeout time.Duration
}

func (p *sessionClientPool) ensureLocked() {
	if p.leases == nil {
		p.leases = map[uint64]*sessionClientLease{}
	}
}

func (p *sessionClientPool) stopIdleCloseLocked() {
	if p.idleTimer != nil {
		p.idleTimer.Stop()
		p.idleTimer = nil
	}
}

// armIdleCloseLocked starts the idle-close timer once the current lease has
// no active borrowers. The callback re-checks state under the mutex so a
// borrow racing with the timer is never closed underneath its operation.
func (p *sessionClientPool) armIdleCloseLocked() {
	p.stopIdleCloseLocked()
	if p.closed || p.current == nil || p.current.retired {
		return
	}
	if p.current.refs > 0 || p.current.fetchHeld {
		return
	}
	timeout := p.idleTimeout
	if timeout <= 0 {
		timeout = sessionClientIdleTimeout
	}
	p.idleTimer = time.AfterFunc(timeout, p.closeIdleClient)
}

func (p *sessionClientPool) closeIdleClient() {
	p.mu.Lock()
	p.idleTimer = nil
	if p.closed || p.current == nil || p.current.retired || p.current.refs > 0 || p.current.fetchHeld {
		p.mu.Unlock()
		return
	}
	old := p.retireLocked(p.current)
	p.current = nil
	p.mu.Unlock()
	if old != nil {
		old.Close()
	}
}

// retireLocked marks lease retired and returns its client when it can be
// closed immediately.
func (p *sessionClientPool) retireLocked(lease *sessionClientLease) *kgo.Client {
	if lease == nil {
		return nil
	}
	lease.retired = true
	if lease.refs == 0 {
		delete(p.leases, lease.gen)
		return lease.cl
	}
	return nil
}

// seedSession starts a new generation and installs cl as its current client,
// retiring (and eventually closing) any previous client.
func (p *sessionClientPool) seedSession(cl *kgo.Client) {
	p.mu.Lock()
	p.ensureLocked()
	p.stopIdleCloseLocked()
	p.gen++
	p.closed = false
	old := p.retireLocked(p.current)
	p.current = nil
	if cl != nil {
		lease := &sessionClientLease{cl: cl, gen: p.gen}
		p.leases[p.gen] = lease
		p.current = lease
		p.armIdleCloseLocked()
	}
	p.mu.Unlock()
	if old != nil {
		old.Close()
	}
}

// endSession invalidates the current generation, marks the pool closed and
// retires its current client. Clients currently borrowed from this or an
// older generation are closed when released.
func (p *sessionClientPool) endSession() {
	p.mu.Lock()
	p.stopIdleCloseLocked()
	p.gen++
	p.closed = true
	old := p.retireLocked(p.current)
	p.current = nil
	p.mu.Unlock()
	if old != nil {
		old.Close()
	}
}

// take removes the current client for an exclusive fetch scan and returns it
// with its generation token, or nil when the session is closed or another
// fetch scan already owns the client.
func (p *sessionClientPool) take() (*kgo.Client, uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.current == nil || p.current.retired || p.current.fetchHeld {
		return nil, p.gen
	}
	p.stopIdleCloseLocked()
	lease := p.current
	lease.fetchHeld = true
	lease.refs++
	return lease.cl, lease.gen
}

// generation returns the current generation token for a freshly built client.
func (p *sessionClientPool) generation() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.gen
}

// put returns an exclusively borrowed client to the pool. A client from an
// older generation or a closed pool is closed instead.
func (p *sessionClientPool) put(cl *kgo.Client, gen uint64) {
	if cl == nil {
		return
	}
	p.mu.Lock()
	lease := p.leases[gen]
	if lease == nil || lease.cl != cl {
		// Already retired and closed by a previous release/endSession.
		p.mu.Unlock()
		return
	}
	lease.fetchHeld = false
	toClose := p.releaseLocked(lease)
	if toClose == nil && p.current == lease && !lease.retired {
		p.armIdleCloseLocked()
	}
	p.mu.Unlock()
	if toClose != nil {
		toClose.Close()
	}
}

// releaseLocked decrements lease refs and returns a client to close when the
// lease is retired and no borrower remains.
func (p *sessionClientPool) releaseLocked(lease *sessionClientLease) *kgo.Client {
	if lease.refs > 0 {
		lease.refs--
	}
	if lease.refs == 0 && lease.retired {
		delete(p.leases, lease.gen)
		return lease.cl
	}
	return nil
}

// borrowShared lends the current session client for concurrent metadata /
// admin requests. The returned release function must be called exactly once
// (it is idempotent). It returns ok=false when no live session client exists.
func (p *sessionClientPool) borrowShared() (cl *kgo.Client, release func(), ok bool) {
	p.mu.Lock()
	if p.closed || p.current == nil || p.current.retired {
		p.mu.Unlock()
		return nil, nil, false
	}
	p.stopIdleCloseLocked()
	lease := p.current
	lease.refs++
	cl = lease.cl
	p.mu.Unlock()
	var once sync.Once
	release = func() {
		once.Do(func() {
			p.mu.Lock()
			toClose := p.releaseLocked(lease)
			if toClose == nil && p.current == lease && !lease.retired {
				p.armIdleCloseLocked()
			}
			p.mu.Unlock()
			if toClose != nil {
				toClose.Close()
			}
		})
	}
	return cl, release, true
}
