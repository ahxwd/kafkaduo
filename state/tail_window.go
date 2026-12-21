// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import "mygo-kafkatool/kafka"

// messageWindow is a bounded, append-only window of live records. It keeps the
// newest records that fit both the count limit (the left "条数" input) and a
// retained-byte budget. Appends reuse spare capacity and trimming advances a
// start index after zeroing dropped slots, so each flush is O(batch) instead
// of copying the whole window, and dropped payloads stay collectable.
//
// The window only mutates on the UI thread. snapshots returned earlier share
// the backing array; callers must read the latest snapshot from the signal
// rather than retaining old slices across updates.
type messageWindow struct {
	buf      []kafka.MessageRecord
	start    int
	bytes    int
	limit    int
	maxBytes int
}

func newMessageWindow(limit, maxBytes int) *messageWindow {
	if limit < 1 {
		limit = 1
	}
	initialCap := limit
	if initialCap > 256 {
		initialCap = 256
	}
	return &messageWindow{
		buf:      make([]kafka.MessageRecord, 0, initialCap),
		limit:    limit,
		maxBytes: maxBytes,
	}
}

// snapshot returns the current retained records (oldest first).
func (w *messageWindow) snapshot() []kafka.MessageRecord {
	return w.buf[w.start:]
}

// reset drops every retained record and releases payload references.
func (w *messageWindow) reset() {
	for i := range w.buf {
		w.buf[i] = kafka.MessageRecord{}
	}
	w.buf = w.buf[:0]
	w.start = 0
	w.bytes = 0
}

// add appends batch and trims the oldest records until both the count limit
// and the byte budget hold. At least the newest record is always retained so
// an oversized single record is still shown.
func (w *messageWindow) add(batch []kafka.MessageRecord) {
	if len(batch) == 0 {
		return
	}
	for i := range batch {
		w.bytes += kafka.MessageRetainedBytes(batch[i])
	}
	valid := len(w.buf) - w.start
	if valid+len(batch) > cap(w.buf) {
		want := valid + len(batch)
		newCap := cap(w.buf) * 2
		if newCap < want {
			newCap = want
		}
		if newCap < 64 {
			newCap = 64
		}
		nb := make([]kafka.MessageRecord, valid, newCap)
		copy(nb, w.buf[w.start:])
		w.buf = nb
		w.start = 0
	} else if w.start > 0 && w.start >= cap(w.buf)/2 {
		// Compact the dead prefix in place. Zero the duplicated tail slots
		// so those records are not referenced twice.
		copy(w.buf, w.buf[w.start:])
		for i := valid; i < len(w.buf); i++ {
			w.buf[i] = kafka.MessageRecord{}
		}
		w.buf = w.buf[:valid]
		w.start = 0
	}
	w.buf = append(w.buf, batch...)

	keepFrom := w.start
	total := len(w.buf)
	for keepFrom < total-1 {
		if total-keepFrom <= w.limit && (w.maxBytes <= 0 || w.bytes <= w.maxBytes) {
			break
		}
		w.bytes -= kafka.MessageRetainedBytes(w.buf[keepFrom])
		w.buf[keepFrom] = kafka.MessageRecord{}
		keepFrom++
	}
	w.start = keepFrom

	// Shrink capacity after a large burst or oversized batch so memory does
	// not stay reserved for a window that is now small.
	if validAfter := len(w.buf) - w.start; validAfter*4 < cap(w.buf) && cap(w.buf) > 1024 {
		target := validAfter * 2
		if target < 64 {
			target = 64
		}
		nb := make([]kafka.MessageRecord, validAfter, target)
		copy(nb, w.buf[w.start:])
		w.buf = nb
		w.start = 0
	}
}
