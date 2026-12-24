// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"strings"
	"sync"
	"time"

	"mygo-kafkatool/kafka"
)

// VizRingCapacity is the fixed number of visualization samples kept per
// connection scope. The ring never grows beyond this bound, so a long-running
// live tail or a group that is refreshed for hours cannot accumulate memory.
const VizRingCapacity = 90

// TopicVizScope returns the visualization scope key of a topic. Scopes are
// namespaced by profile ID inside VizStore so two connections can watch the
// same topic name without mixing samples.
func TopicVizScope(topic string) string {
	return "topic:" + topic
}

// GroupVizScope returns the visualization scope key of a consumer group.
func GroupVizScope(group string) string {
	return "group:" + group
}

// sampleRing is a fixed-capacity circular buffer of SamplePoint values. The
// oldest sample is overwritten once the ring is full.
type sampleRing struct {
	buf  []kafka.SamplePoint
	head int
	size int
}

func newSampleRing(capacity int) *sampleRing {
	if capacity < 1 {
		capacity = VizRingCapacity
	}
	return &sampleRing{buf: make([]kafka.SamplePoint, capacity)}
}

// add inserts one sample and reports whether the ring grew (as opposed to
// overwriting its oldest slot).
func (r *sampleRing) add(p kafka.SamplePoint) bool {
	if len(r.buf) == 0 {
		return false
	}
	if r.size < len(r.buf) {
		r.buf[(r.head+r.size)%len(r.buf)] = p
		r.size++
		return true
	}
	r.buf[r.head] = p
	r.head = (r.head + 1) % len(r.buf)
	return false
}

// snapshot copies the samples out oldest first, newest last.
func (r *sampleRing) snapshot() []kafka.SamplePoint {
	if r.size == 0 {
		return nil
	}
	out := make([]kafka.SamplePoint, r.size)
	for i := 0; i < r.size; i++ {
		out[i] = r.buf[(r.head+i)%len(r.buf)]
	}
	return out
}

// VizStore keeps the bounded per-connection, per-scope visualization sample
// rings and the small baselines used to derive deltas (previous topic message
// total and previous group committed offset). Every key is namespaced by the
// connection ID, so multiple online connections never share samples.
type VizStore struct {
	mu            sync.Mutex
	capacity      int
	rings         map[string]*sampleRing
	prevTotals    map[string]int64
	prevCommitted map[string]int64
	// clusterBytes caches the estimated retained bytes per connection so the
	// memory scheduler can read one profile's footprint in O(1) instead of
	// scanning every connection's scopes on each tick.
	clusterBytes map[string]int64
}

// NewVizStore builds a store whose rings hold at most capacity samples each.
func NewVizStore(capacity int) *VizStore {
	if capacity < 1 {
		capacity = VizRingCapacity
	}
	return &VizStore{
		capacity:      capacity,
		rings:         map[string]*sampleRing{},
		prevTotals:    map[string]int64{},
		prevCommitted: map[string]int64{},
		clusterBytes:  map[string]int64{},
	}
}

// Capacity returns the fixed number of samples kept per scope.
func (v *VizStore) Capacity() int {
	if v == nil || v.capacity < 1 {
		return VizRingCapacity
	}
	return v.capacity
}

func vizKey(clusterID, scopeKey string) string {
	return clusterID + "\x00" + scopeKey
}

// Append adds one sample to the ring of clusterID + scopeKey and returns the
// bounded snapshot (oldest first). The ring capacity is fixed; older samples
// are overwritten.
func (v *VizStore) Append(clusterID, scopeKey string, p kafka.SamplePoint) []kafka.SamplePoint {
	if v == nil {
		return nil
	}
	key := vizKey(clusterID, scopeKey)
	v.mu.Lock()
	defer v.mu.Unlock()
	ring := v.rings[key]
	if ring == nil {
		ring = newSampleRing(v.capacity)
		v.rings[key] = ring
	}
	if ring.add(p) {
		v.ensureClusterBytesLocked()
		v.clusterBytes[clusterID] += 32
	}
	return ring.snapshot()
}

func (v *VizStore) ensureClusterBytesLocked() {
	if v.clusterBytes == nil {
		v.clusterBytes = map[string]int64{}
	}
}

// Samples returns the current bounded samples of one scope (oldest first).
func (v *VizStore) Samples(clusterID, scopeKey string) []kafka.SamplePoint {
	if v == nil {
		return nil
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if ring := v.rings[vizKey(clusterID, scopeKey)]; ring != nil {
		return ring.snapshot()
	}
	return nil
}

// Len returns the number of samples currently held for one scope.
func (v *VizStore) Len(clusterID, scopeKey string) int {
	if v == nil {
		return 0
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if ring := v.rings[vizKey(clusterID, scopeKey)]; ring != nil {
		return ring.size
	}
	return 0
}

// ClearScope drops the sample ring and baselines of one scope, for example
// when live tail stops or the user switches to another consumer group.
func (v *VizStore) ClearScope(clusterID, scopeKey string) {
	if v == nil {
		return
	}
	key := vizKey(clusterID, scopeKey)
	v.mu.Lock()
	defer v.mu.Unlock()
	if ring := v.rings[key]; ring != nil {
		v.ensureClusterBytesLocked()
		v.clusterBytes[clusterID] -= int64(ring.size) * 32
		delete(v.rings, key)
	}
	if _, ok := v.prevTotals[key]; ok {
		v.ensureClusterBytesLocked()
		v.clusterBytes[clusterID] -= 8
		delete(v.prevTotals, key)
	}
	if _, ok := v.prevCommitted[key]; ok {
		v.ensureClusterBytesLocked()
		v.clusterBytes[clusterID] -= 8
		delete(v.prevCommitted, key)
	}
	if v.clusterBytes[clusterID] <= 0 {
		delete(v.clusterBytes, clusterID)
	}
}

// ClearCluster drops every ring and baseline of one connection. Called when
// the connection disconnects, is deleted or the app locks.
func (v *VizStore) ClearCluster(clusterID string) {
	if v == nil {
		return
	}
	prefix := clusterID + "\x00"
	v.mu.Lock()
	defer v.mu.Unlock()
	for key := range v.rings {
		if strings.HasPrefix(key, prefix) {
			delete(v.rings, key)
		}
	}
	for key := range v.prevTotals {
		if strings.HasPrefix(key, prefix) {
			delete(v.prevTotals, key)
		}
	}
	for key := range v.prevCommitted {
		if strings.HasPrefix(key, prefix) {
			delete(v.prevCommitted, key)
		}
	}
	delete(v.clusterBytes, clusterID)
}

// ClusterBytes estimates the memory retained by one connection's sample
// rings and baselines (used by the memory scheduler budget estimate).
func (v *VizStore) ClusterBytes(clusterID string) int64 {
	if v == nil || clusterID == "" {
		return 0
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.clusterBytes[clusterID]
}

// BytesByCluster returns a copy of every connection's cached retained bytes.
// It lets the scheduler refresh all footprints from one O(connections) pass
// instead of calling ClusterBytes once per profile while scanning all scopes.
func (v *VizStore) BytesByCluster() map[string]int64 {
	if v == nil {
		return nil
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if len(v.clusterBytes) == 0 {
		return nil
	}
	out := make(map[string]int64, len(v.clusterBytes))
	for id, bytes := range v.clusterBytes {
		if bytes > 0 {
			out[id] = bytes
		}
	}
	return out
}

// ClearAll drops every ring and baseline of every connection.
func (v *VizStore) ClearAll() {
	if v == nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.rings = map[string]*sampleRing{}
	v.prevTotals = map[string]int64{}
	v.prevCommitted = map[string]int64{}
	v.clusterBytes = map[string]int64{}
}

// SwapTopicTotal records the total message count of a topic refresh and
// returns the total from the previous refresh. hasPrev is false on the first
// refresh of a scope.
func (v *VizStore) SwapTopicTotal(clusterID, scopeKey string, total int64) (prev int64, hasPrev bool) {
	if v == nil {
		return 0, false
	}
	key := vizKey(clusterID, scopeKey)
	v.mu.Lock()
	defer v.mu.Unlock()
	prev, hasPrev = v.prevTotals[key]
	if !hasPrev {
		v.ensureClusterBytesLocked()
		v.clusterBytes[clusterID] += 8
	}
	v.prevTotals[key] = total
	return prev, hasPrev
}

// SwapCommitted records the committed offset total of a group detail refresh
// and returns the previous value so the caller can derive messages per second.
func (v *VizStore) SwapCommitted(clusterID, scopeKey string, total int64) (prev int64, hasPrev bool) {
	if v == nil {
		return 0, false
	}
	key := vizKey(clusterID, scopeKey)
	v.mu.Lock()
	defer v.mu.Unlock()
	prev, hasPrev = v.prevCommitted[key]
	if !hasPrev {
		v.ensureClusterBytesLocked()
		v.clusterBytes[clusterID] += 8
	}
	v.prevCommitted[key] = total
	return prev, hasPrev
}

// VizStore returns the bounded visualization sample store. The store is
// created on first use so a zero-value AppState stays safe in tests.
func (s *AppState) VizStore() *VizStore {
	if s == nil {
		return nil
	}
	if s.viz == nil {
		s.viz = NewVizStore(VizRingCapacity)
	}
	return s.viz
}

// topicPartitionsTotal sums the message count of partition watermarks,
// falling back to End-Start when Count is not populated.
func topicPartitionsTotal(partitions []kafka.PartitionWatermark) int64 {
	var total int64
	for _, p := range partitions {
		count := p.Count
		if count <= 0 && p.End > p.Start {
			count = p.End - p.Start
		}
		if count > 0 {
			total += count
		}
	}
	return total
}

// recordTopicVizRefresh updates the previous-total baseline of a topic tab
// after a refresh so the visualization KPI can show the delta.
func (s *AppState) recordTopicVizRefresh(tabID, profileID, topic string, total int64) {
	if s == nil || profileID == "" {
		return
	}
	prev, hasPrev := s.VizStore().SwapTopicTotal(profileID, TopicVizScope(topic), total)
	d, ok := s.topicData[tabID]
	if !ok || d.VizPrevTotal == nil {
		return
	}
	if hasPrev {
		d.VizPrevTotal.Set(prev)
	} else {
		d.VizPrevTotal.Set(-1)
	}
}

// appendTopicVizSample appends one throughput sample for a topic tab. Sampling
// is paused while the tab is not the active workspace tab so a background tab
// never keeps growing its ring.
func (s *AppState) appendTopicVizSample(tabID, profileID, topic string, p kafka.SamplePoint) {
	if s == nil || profileID == "" {
		return
	}
	if s.ActiveTabID.Peek() != tabID {
		return
	}
	d, ok := s.topicData[tabID]
	if !ok || d.VizSamples == nil {
		return
	}
	pts := s.VizStore().Append(profileID, TopicVizScope(topic), p)
	d.VizSamples.Set(pts)
}

// pauseTopicViz stops sampling and clears the throughput ring of a topic tab.
// Called when the user switches away from the tab, stops live tail or closes
// the tab.
func (s *AppState) pauseTopicViz(tabID, profileID, topic string) {
	if s == nil || profileID == "" {
		return
	}
	s.VizStore().ClearScope(profileID, TopicVizScope(topic))
	if d, ok := s.topicData[tabID]; ok && d.VizSamples != nil {
		d.VizSamples.Set(nil)
	}
}

// recordGroupVizSample appends one lag / consume-rate sample for a consumer
// group detail refresh. The sample ring is bounded and keyed by the profile
// and group, so switching groups or connections keeps them isolated.
func (s *AppState) recordGroupVizSample(profileID, group string, detail *kafka.GroupDetail, committed int64, hasCommitted bool) {
	if s == nil || detail == nil || group == "" || profileID == "" {
		return
	}
	scope := GroupVizScope(group)
	store := s.VizStore()
	now := time.Now().UnixMilli()
	prevSamples := store.Samples(profileID, scope)
	var rate float64
	if hasCommitted {
		prevCommitted, hasPrev := store.SwapCommitted(profileID, scope, committed)
		if hasPrev && len(prevSamples) > 0 {
			last := prevSamples[len(prevSamples)-1]
			dt := float64(now-last.AtMs) / 1000.0
			if dt > 0 && committed >= prevCommitted {
				rate = float64(committed-prevCommitted) / dt
			}
		}
	}
	store.Append(profileID, scope, kafka.SamplePoint{
		AtMs:      now,
		Lag:       detail.TotalLag,
		MsgPerSec: rate,
	})
}

// clearGroupViz drops the bounded sample ring of one consumer group, used when
// switching to another group.
func (s *AppState) clearGroupViz(profileID, group string) {
	if s == nil || profileID == "" || group == "" {
		return
	}
	s.VizStore().ClearScope(profileID, GroupVizScope(group))
}

// ConsumerVizSnapshot builds the consumer visualization snapshot of a group
// from its detail and latest saved lag baseline. A missing snapshot yields a
// result with HasBaseline=false ("no baseline").
func (s *AppState) ConsumerVizSnapshot(gd *GroupsData, group string, detail *kafka.GroupDetail, warnThreshold int64) kafka.ConsumerVizSnapshot {
	var baseline *kafka.GroupLagSnapshot
	if gd != nil && gd.LagSnapshots != nil {
		if snaps := gd.LagSnapshots.Peek(); snaps != nil {
			baseline = snaps[group]
		}
	}
	return kafka.BuildConsumerVizSnapshot(detail, baseline, warnThreshold)
}
