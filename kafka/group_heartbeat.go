// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"sync"
	"time"
)

// Heartbeat trend values describing what a consumer group is doing right now.
const (
	HeartbeatUnknown    = "unknown"
	HeartbeatCatchingUp = "catching_up" // lag shrinking: consumers are catching up
	HeartbeatSlowing    = "slowing"     // lag growing: consumers are slower than producers
	HeartbeatStalled    = "stalled"     // lag stuck and no committed progress
	HeartbeatStable     = "stable"      // caught up or matching the produce rate
)

// MaxHeartbeatWindow is the longest history kept in local memory.
const MaxHeartbeatWindow = 30 * time.Minute

// LagSample is one consumer-group observation: total lag and, when known, the
// sum of committed offsets. TPS is derived from the committed-offset delta.
type LagSample struct {
	At           int64 `json:"at"` // Unix milliseconds
	TotalLag     int64 `json:"total_lag"`
	Committed    int64 `json:"committed"`
	HasCommitted bool  `json:"has_committed,omitempty"`
}

// GroupHeartbeat is the computed trend of one consumer group within a window.
type GroupHeartbeat struct {
	Group     string      `json:"group"`
	Samples   []LagSample `json:"samples"`
	TPS       float64     `json:"tps"` // records/second; -1 when unknown
	LagDelta  int64       `json:"lag_delta"`
	Trend     string      `json:"trend"`
	LatestLag int64       `json:"latest_lag"`
	WindowMs  int64       `json:"window_ms"`
}

// HeartbeatHistory is a bounded in-memory ring of consumer-group samples.
// It is safe for concurrent use and never touches the Kafka cluster: samples
// come from the regular group list / group detail refreshes.
type HeartbeatHistory struct {
	mu      sync.Mutex
	groups  map[string][]LagSample
	maxAge  time.Duration
	maxKeep int
}

// NewHeartbeatHistory creates an empty history keeping up to MaxHeartbeatWindow.
func NewHeartbeatHistory() *HeartbeatHistory {
	return &HeartbeatHistory{
		groups:  map[string][]LagSample{},
		maxAge:  MaxHeartbeatWindow,
		maxKeep: 2000,
	}
}

// Record appends one observation of group at time at and trims samples that
// fell out of the retained window.
func (h *HeartbeatHistory) Record(group string, at time.Time, totalLag, committed int64, hasCommitted bool) {
	if h == nil || group == "" {
		return
	}
	sample := LagSample{At: at.UnixMilli(), TotalLag: totalLag, Committed: committed, HasCommitted: hasCommitted}
	cutoff := at.Add(-h.maxAge).UnixMilli()
	h.mu.Lock()
	defer h.mu.Unlock()
	list := append(h.groups[group], sample)
	// Drop samples outside the retention window (keep the newest one even if
	// the clock jumped backwards).
	cut := 0
	for cut < len(list)-1 && list[cut].At < cutoff {
		cut++
	}
	if cut > 0 {
		list = append([]LagSample(nil), list[cut:]...)
	}
	if len(list) > h.maxKeep {
		list = append([]LagSample(nil), list[len(list)-h.maxKeep:]...)
	}
	h.groups[group] = list
}

// Reset clears every recorded sample (used when a connection is closed).
func (h *HeartbeatHistory) Reset() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.groups = map[string][]LagSample{}
	h.mu.Unlock()
}

// Remove drops one group's history.
func (h *HeartbeatHistory) Remove(group string) {
	if h == nil {
		return
	}
	h.mu.Lock()
	delete(h.groups, group)
	h.mu.Unlock()
}

// Samples returns a copy of group's samples within the given window.
func (h *HeartbeatHistory) Samples(group string, window time.Duration) []LagSample {
	if h == nil {
		return nil
	}
	if window <= 0 || window > MaxHeartbeatWindow {
		window = 5 * time.Minute
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	list := h.groups[group]
	if len(list) == 0 {
		return nil
	}
	// Use the newest sample as the window anchor so a paused monitor does
	// not immediately drop its history while the UI still shows it.
	anchor := list[len(list)-1].At
	cutoff := anchor - window.Milliseconds()
	start := 0
	for start < len(list) && list[start].At < cutoff {
		start++
	}
	out := make([]LagSample, len(list)-start)
	copy(out, list[start:])
	return out
}

// Snapshot computes the heartbeat of one group over window.
func (h *HeartbeatHistory) Snapshot(group string, window time.Duration) GroupHeartbeat {
	if window <= 0 || window > MaxHeartbeatWindow {
		window = 5 * time.Minute
	}
	samples := h.Samples(group, window)
	hb := GroupHeartbeat{Group: group, Samples: samples, TPS: -1, Trend: HeartbeatUnknown, WindowMs: window.Milliseconds()}
	if len(samples) == 0 {
		return hb
	}
	hb.LatestLag = samples[len(samples)-1].TotalLag
	if len(samples) < 2 {
		return hb
	}
	first, last := samples[0], samples[len(samples)-1]
	dtSec := float64(last.At-first.At) / 1000
	if dtSec <= 0 {
		return hb
	}
	hb.LagDelta = last.TotalLag - first.TotalLag
	// TPS from committed offsets when both endpoints carry them.
	if first.HasCommitted && last.HasCommitted {
		delta := float64(last.Committed - first.Committed)
		if delta < 0 {
			delta = 0 // offsets were reset
		}
		hb.TPS = delta / dtSec
	}
	committedMoved := first.HasCommitted && last.HasCommitted && last.Committed > first.Committed
	switch {
	case hb.LagDelta < 0:
		hb.Trend = HeartbeatCatchingUp
	case hb.LagDelta > 0:
		hb.Trend = HeartbeatSlowing
	case last.TotalLag == 0:
		hb.Trend = HeartbeatStable
	case committedMoved || hb.TPS > 0.5:
		hb.Trend = HeartbeatStable
	default:
		hb.Trend = HeartbeatStalled
	}
	return hb
}

// SnapshotAll returns heartbeats for every group that has samples.
func (h *HeartbeatHistory) SnapshotAll(window time.Duration) map[string]GroupHeartbeat {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	names := make([]string, 0, len(h.groups))
	for g := range h.groups {
		names = append(names, g)
	}
	h.mu.Unlock()
	out := make(map[string]GroupHeartbeat, len(names))
	for _, g := range names {
		out[g] = h.Snapshot(g, window)
	}
	return out
}
