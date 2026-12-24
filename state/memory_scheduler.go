// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"sort"
	"strings"
	"sync"
	"time"
)

// MemoryTier is the residency level of one connection in the multi-connection
// memory scheduler. Connections start Active, degrade to Warm, Cold and
// finally Evicted when idle or when the process exceeds its soft budget, and
// return to Active as soon as the user switches back to them (rehydrating
// caches on demand).
type MemoryTier int

const (
	MemoryActive MemoryTier = iota
	MemoryWarm
	MemoryCold
	MemoryEvicted
)

// String returns the stable lowercase tier name used in logs and tests.
func (t MemoryTier) String() string {
	switch t {
	case MemoryActive:
		return "active"
	case MemoryWarm:
		return "warm"
	case MemoryCold:
		return "cold"
	default:
		return "evicted"
	}
}

// Pin reasons. A pinned connection is never downgraded or evicted by the
// WSClock hand: the currently selected connection, connections with a live
// tail/consumer stream, and connections running an export or write operation
// stay resident.
const (
	MemoryPinSelected = "selected"
	// MemoryPinTailPrefix is followed by the tab ID so several live tails of
	// one connection are reference-counted independently.
	MemoryPinTailPrefix = "tail:"
	// MemoryPinWorkPrefix is followed by the operation name (export, write).
	MemoryPinWorkPrefix = "work:"
)

// Release kinds emitted by the scheduler when a slot steps down one tier.
const (
	// MemoryReleaseRings frees the visualization sample rings (active -> warm).
	MemoryReleaseRings = "rings"
	// MemoryReleaseMessages frees retained message windows (warm -> cold).
	MemoryReleaseMessages = "messages"
	// MemoryReleaseIdle frees diagnostic caches and idle connection caches
	// (cold -> evicted).
	MemoryReleaseIdle = "idle"
)

// Default timing and budget values. The thresholds are measured from the
// connection's last touch (selection, tab switch, fetch, write, export).
const (
	DefaultMemoryWarmAfter       = 30 * time.Second
	DefaultMemoryColdAfter       = 90 * time.Second
	DefaultMemoryEvictAfter      = 180 * time.Second
	DefaultMemorySoftBudgetBytes = 192 << 20
)

// MemoryEviction describes one WSClock downgrade applied to a connection.
type MemoryEviction struct {
	ProfileID string
	From      MemoryTier
	To        MemoryTier
	Release   string
	Bytes     int64
	At        time.Time
}

// MemorySchedulerOptions tunes a MemoryScheduler. Zero values fall back to
// the defaults.
type MemorySchedulerOptions struct {
	SoftBudgetBytes int64
	WarmAfter       time.Duration
	ColdAfter       time.Duration
	EvictAfter      time.Duration
	// Now overrides the clock in tests.
	Now func() time.Time
}

type memorySlot struct {
	id         string
	tier       MemoryTier
	ref        bool
	pins       map[string]int
	lastAccess time.Time
	lastEvict  time.Time
	footprint  int64
	evictions  int
}

func (sl *memorySlot) pinned() bool {
	for _, n := range sl.pins {
		if n > 0 {
			return true
		}
	}
	return false
}

// MemorySlotSnapshot is a read-only view of one connection's scheduler state.
type MemorySlotSnapshot struct {
	ProfileID      string
	Tier           MemoryTier
	Referenced     bool
	Pinned         bool
	Pins           []string
	LastAccess     time.Time
	LastEvicted    time.Time
	FootprintBytes int64
	EvictionCount  int
	LastRelease    string
}

// MemoryScheduler is a WSClock-style multi-connection memory scheduler. Each
// tracked connection is a slot with a reference bit; the hand sweeps slots in
// insertion order, gives referenced slots a second chance, skips pinned
// connections, and downgrades unreferenced slots one tier per sweep. Downgrades
// happen when a slot exceeds its idle threshold (warm/cold/evict) or when the
// total estimated footprint exceeds the soft budget.
type MemoryScheduler struct {
	mu          sync.Mutex
	slots       map[string]*memorySlot
	order       []string
	hand        int
	budgetBytes int64
	warmAfter   time.Duration
	coldAfter   time.Duration
	evictAfter  time.Duration
	nowFn       func() time.Time
	ticks       int
}

// NewMemoryScheduler builds a scheduler with the given options.
func NewMemoryScheduler(opts MemorySchedulerOptions) *MemoryScheduler {
	s := &MemoryScheduler{
		slots:       map[string]*memorySlot{},
		budgetBytes: opts.SoftBudgetBytes,
		warmAfter:   opts.WarmAfter,
		coldAfter:   opts.ColdAfter,
		evictAfter:  opts.EvictAfter,
		nowFn:       opts.Now,
	}
	if s.budgetBytes <= 0 {
		s.budgetBytes = DefaultMemorySoftBudgetBytes
	}
	if s.warmAfter <= 0 {
		s.warmAfter = DefaultMemoryWarmAfter
	}
	if s.coldAfter <= s.warmAfter {
		s.coldAfter = DefaultMemoryColdAfter
	}
	if s.evictAfter <= s.coldAfter {
		s.evictAfter = DefaultMemoryEvictAfter
	}
	if s.nowFn == nil {
		s.nowFn = time.Now
	}
	return s
}

// SetSoftBudget changes the soft footprint budget in bytes. A non-positive
// value restores the default.
func (s *MemoryScheduler) SetSoftBudget(bytes int64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if bytes <= 0 {
		bytes = DefaultMemorySoftBudgetBytes
	}
	s.budgetBytes = bytes
}

// SoftBudget returns the current soft budget in bytes.
func (s *MemoryScheduler) SoftBudget() int64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.budgetBytes
}

func (s *MemoryScheduler) nowLocked() time.Time { return s.nowFn() }

func (s *MemoryScheduler) ensureLocked(id string) *memorySlot {
	if sl, ok := s.slots[id]; ok {
		return sl
	}
	sl := &memorySlot{id: id, tier: MemoryActive, ref: true, pins: map[string]int{}, lastAccess: s.nowLocked()}
	s.slots[id] = sl
	s.order = append(s.order, id)
	return sl
}

// Ensure registers a connection as Active without changing its existing tier
// or invalidating the reference bit. It is used to seed slots for every
// connection known to the app.
func (s *MemoryScheduler) Ensure(id string) {
	if s == nil || id == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensureLocked(id)
}

// Touch marks a connection as just used and promotes it back to Active. This
// is the "rehydrate on switch back" hook.
func (s *MemoryScheduler) Touch(id string) (wasTier MemoryTier) {
	if s == nil || id == "" {
		return MemoryActive
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.ensureLocked(id)
	wasTier = sl.tier
	sl.tier = MemoryActive
	sl.ref = true
	sl.lastAccess = s.nowLocked()
	return wasTier
}

// Pin keeps a connection resident under the given reason. Multiple reasons
// (and repeated pins of the same reason) are reference-counted.
func (s *MemoryScheduler) Pin(id, reason string) {
	if s == nil || id == "" {
		return
	}
	if reason == "" {
		reason = "pin"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.ensureLocked(id)
	sl.pins[reason]++
	sl.ref = true
	sl.lastAccess = s.nowLocked()
}

// Unpin releases one reference of the reason. Unpinning a reason that is not
// held is a no-op.
func (s *MemoryScheduler) Unpin(id, reason string) {
	if s == nil || id == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sl, ok := s.slots[id]
	if !ok {
		return
	}
	if n := sl.pins[reason]; n > 1 {
		sl.pins[reason] = n - 1
	} else {
		delete(sl.pins, reason)
	}
}

// Pinned reports whether a connection is currently pinned.
func (s *MemoryScheduler) Pinned(id string) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sl, ok := s.slots[id]; ok {
		return sl.pinned()
	}
	return false
}

// PinReasons returns the sorted pin reasons currently held by a connection.
func (s *MemoryScheduler) PinReasons(id string) []string {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sl, ok := s.slots[id]
	if !ok {
		return nil
	}
	out := make([]string, 0, len(sl.pins))
	for r, n := range sl.pins {
		if n > 0 {
			out = append(out, r)
		}
	}
	sort.Strings(out)
	return out
}

// Tracked reports whether a connection has a slot in the scheduler.
func (s *MemoryScheduler) Tracked(id string) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.slots[id]
	return ok
}

// ClearPinsPrefix releases every pin whose reason starts with prefix. It is
// used when a connection's task context is reset (cancelled tails/work) and
// callbacks that would normally unpin are discarded.
func (s *MemoryScheduler) ClearPinsPrefix(id, prefix string) {
	if s == nil || id == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sl, ok := s.slots[id]
	if !ok {
		return
	}
	for reason := range sl.pins {
		if strings.HasPrefix(reason, prefix) {
			delete(sl.pins, reason)
		}
	}
}

// Tier returns the current tier of a connection. Unknown connections report
// Evicted.
func (s *MemoryScheduler) Tier(id string) MemoryTier {
	if s == nil {
		return MemoryEvicted
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sl, ok := s.slots[id]; ok {
		return sl.tier
	}
	return MemoryEvicted
}

// SetFootprint updates the estimated memory footprint of one connection.
func (s *MemoryScheduler) SetFootprint(id string, bytes int64) {
	if s == nil || id == "" {
		return
	}
	if bytes < 0 {
		bytes = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sl := s.ensureLocked(id)
	sl.footprint = bytes
}

// Footprint returns the last estimated footprint of one connection.
func (s *MemoryScheduler) Footprint(id string) int64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sl, ok := s.slots[id]; ok {
		return sl.footprint
	}
	return 0
}

// TotalFootprint returns the estimated footprint of every tracked connection.
func (s *MemoryScheduler) TotalFootprint() int64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.totalLocked()
}

func (s *MemoryScheduler) totalLocked() int64 {
	var total int64
	for _, sl := range s.slots {
		total += sl.footprint
	}
	return total
}

// Remove forgets a connection (called when a profile is deleted).
func (s *MemoryScheduler) Remove(id string) {
	if s == nil || id == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.slots[id]; !ok {
		return
	}
	delete(s.slots, id)
	kept := s.order[:0]
	for _, oid := range s.order {
		if oid != id {
			kept = append(kept, oid)
		}
	}
	s.order = kept
	if len(s.order) == 0 {
		s.hand = 0
	} else {
		s.hand %= len(s.order)
	}
}

// Snapshot returns a read-only copy of every slot for diagnostics/tests.
func (s *MemoryScheduler) Snapshot() []MemorySlotSnapshot {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]MemorySlotSnapshot, 0, len(s.order))
	for _, id := range s.order {
		sl := s.slots[id]
		if sl == nil {
			continue
		}
		pins := make([]string, 0, len(sl.pins))
		for r, n := range sl.pins {
			if n > 0 {
				pins = append(pins, r)
			}
		}
		sort.Strings(pins)
		out = append(out, MemorySlotSnapshot{
			ProfileID:      id,
			Tier:           sl.tier,
			Referenced:     sl.ref,
			Pinned:         sl.pinned(),
			Pins:           pins,
			LastAccess:     sl.lastAccess,
			LastEvicted:    sl.lastEvict,
			FootprintBytes: sl.footprint,
			EvictionCount:  sl.evictions,
		})
	}
	return out
}

func (s *MemoryScheduler) expiredLocked(sl *memorySlot, now time.Time) bool {
	if sl.tier >= MemoryEvicted {
		return false
	}
	idle := now.Sub(sl.lastAccess)
	switch sl.tier {
	case MemoryActive:
		return idle >= s.warmAfter
	case MemoryWarm:
		return idle >= s.coldAfter
	case MemoryCold:
		return idle >= s.evictAfter
	}
	return false
}

// Tick advances the WSClock hand for one revolution and returns the evictions
// performed. A slot with its reference bit set gets a second chance: the tick
// only clears the bit. An unpinned, unreferenced slot is downgraded at most
// one tier when it has been idle past its current tier's threshold or when the
// total estimated footprint exceeds the soft budget, so memory is released
// progressively (rings -> message windows -> idle caches) across ticks. Pinned
// connections are always skipped.
func (s *MemoryScheduler) Tick(now time.Time) []MemoryEviction {
	if s == nil {
		return nil
	}
	if now.IsZero() {
		now = s.nowFn()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.order) == 0 {
		return nil
	}
	s.ticks++
	budget := s.budgetBytes
	if budget <= 0 {
		budget = DefaultMemorySoftBudgetBytes
	}
	var out []MemoryEviction
	// Sum once and decrement as slots release their footprint; calling
	// totalLocked inside the loop is O(connections²) at large connection
	// counts.
	total := s.totalLocked()
	for i := 0; i < len(s.order); i++ {
		id := s.order[s.hand%len(s.order)]
		sl := s.slots[id]
		if sl == nil {
			s.hand = (s.hand + 1) % len(s.order)
			continue
		}
		if sl.pinned() || sl.tier >= MemoryEvicted {
			s.hand = (s.hand + 1) % len(s.order)
			continue
		}
		over := total > budget
		expired := s.expiredLocked(sl, now)
		if !over && !expired {
			s.hand = (s.hand + 1) % len(s.order)
			continue
		}
		if sl.ref {
			// Second chance: clear the reference bit and move on. The next
			// sweep (or tick) will downgrade the slot if still pressured.
			sl.ref = false
			s.hand = (s.hand + 1) % len(s.order)
			continue
		}
		from := sl.tier
		to := from + 1
		release := MemoryReleaseRings
		switch from {
		case MemoryActive:
			release = MemoryReleaseRings
		case MemoryWarm:
			release = MemoryReleaseMessages
		default:
			release = MemoryReleaseIdle
		}
		bytes := sl.footprint
		sl.tier = to
		sl.ref = false
		sl.lastEvict = now
		sl.evictions++
		// The app reports the actual post-release footprint via SetFootprint;
		// zero it here so the budget check does not keep firing on already
		// released bytes.
		sl.footprint = 0
		if total >= bytes {
			total -= bytes
		} else {
			total = 0
		}
		out = append(out, MemoryEviction{
			ProfileID: id,
			From:      from,
			To:        to,
			Release:   release,
			Bytes:     bytes,
			At:        now,
		})
		s.hand = (s.hand + 1) % len(s.order)
	}
	return out
}
