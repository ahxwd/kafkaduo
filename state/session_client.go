// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

// sessionClientPool keeps one warmed franz-go client per connected profile so
// previews and scans reuse the TCP/TLS/SASL session established on connect
// instead of paying a full handshake on every fetch. Borrowing is exclusive
// (direct partition assignment is client-global) and generation-tagged, so a
// client from a closed or replaced session is closed on release instead of
// leaking into the next session.
type sessionClientPool struct {
	mu     sync.Mutex
	idle   *kgo.Client
	gen    uint64
	closed bool
}

// seedSession starts a new generation and installs cl as its idle client,
// closing any previous idle client.
func (p *sessionClientPool) seedSession(cl *kgo.Client) {
	p.mu.Lock()
	p.gen++
	p.closed = false
	old := p.idle
	p.idle = cl
	p.mu.Unlock()
	if old != nil && old != cl {
		old.Close()
	}
}

// endSession invalidates the current generation, marks the pool closed and
// closes its idle client. Clients currently borrowed from this generation
// are closed when released.
func (p *sessionClientPool) endSession() {
	p.mu.Lock()
	p.gen++
	p.closed = true
	old := p.idle
	p.idle = nil
	p.mu.Unlock()
	if old != nil {
		old.Close()
	}
}

// take removes and returns the idle client and its generation, or nil.
func (p *sessionClientPool) take() (*kgo.Client, uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, p.gen
	}
	cl := p.idle
	p.idle = nil
	return cl, p.gen
}

// generation returns the current generation token for a freshly built client.
func (p *sessionClientPool) generation() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.gen
}

// put returns a borrowed client to the pool. A client from an older
// generation, a closed pool, or a second concurrent client is closed.
func (p *sessionClientPool) put(cl *kgo.Client, gen uint64) {
	if cl == nil {
		return
	}
	p.mu.Lock()
	if p.closed || p.gen != gen || p.idle != nil {
		p.mu.Unlock()
		cl.Close()
		return
	}
	p.idle = cl
	p.mu.Unlock()
}
