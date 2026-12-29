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

	"github.com/egoist/mygo/ui"
)

// MemoryScheduler returns the multi-connection memory scheduler, creating it
// with default thresholds on first use so a zero-value AppState stays safe.
func (s *AppState) MemoryScheduler() *MemoryScheduler {
	if s == nil {
		return nil
	}
	if s.memorySched == nil {
		s.memorySched = NewMemoryScheduler(MemorySchedulerOptions{})
	}
	return s.memorySched
}

// BeginMemoryWork pins a connection for the duration of an export or write
// operation so the WSClock scheduler never releases its data mid-operation.
// The returned function releases the pin and is safe to call more than once;
// callers must call it on every completion path (success, error, cancel). A
// profile reset also clears work pins in case a callback is discarded.
func (s *AppState) BeginMemoryWork(profileID, op string) func() {
	if s == nil || profileID == "" {
		return func() {}
	}
	op = strings.TrimSpace(op)
	if op == "" {
		op = "work"
	}
	reason := MemoryPinWorkPrefix + op
	s.MemoryScheduler().Pin(profileID, reason)
	var once sync.Once
	return func() { once.Do(func() { s.MemoryScheduler().Unpin(profileID, reason) }) }
}

// TouchProfileMemory marks a connection as recently used and promotes it to
// Active. It is exported for UI handlers that focus a connection without
// switching tabs.
func (s *AppState) TouchProfileMemory(id string) {
	if s == nil || id == "" {
		return
	}
	s.MemoryScheduler().Touch(id)
}

// profileMemoryFootprint estimates the retained memory of one connection:
// message windows, diagnostic caches, visualization rings, and the cached
// runtime lists. It is deliberately cheap and runs only on scheduler ticks.
func (s *AppState) profileMemoryFootprint(id string) int64 {
	if s == nil || id == "" {
		return 0
	}
	return s.allProfileFootprints()[id]
}

// allProfileFootprints estimates retained bytes for every connection in one
// pass over tabs, runtimes and cached visualization bytes. The scheduler and
// the one-click memory release both need all connections at once; scanning
// every tab/scope once per profile would be O(connections × tabs/scopes).
func (s *AppState) allProfileFootprints() map[string]int64 {
	out := map[string]int64{}
	if s == nil {
		return out
	}
	for id, bytes := range s.VizStore().BytesByCluster() {
		out[id] += bytes
	}
	for _, t := range s.Tabs.Peek() {
		if t.Kind != TabTopic || t.ProfileID == "" {
			continue
		}
		d, ok := s.topicData[t.ID]
		if !ok || d == nil {
			continue
		}
		var total int64
		total += topicRetainedBytes(d)
		if d.ScanSummary != nil && d.ScanSummary.Peek() != nil {
			total += 512
		}
		if d.SkewReport != nil && d.SkewReport.Peek() != nil {
			total += 4096
		}
		if d.Configs != nil {
			total += int64(len(d.Configs.Peek())) * 256
		}
		out[t.ProfileID] += total
	}
	for id, rt := range s.runtimes {
		if rt == nil {
			continue
		}
		var total int64
		total += int64(len(rt.Topics.Peek())) * 256
		total += int64(len(rt.Brokers.Peek())) * 64
		if rt.Groups != nil {
			total += int64(len(rt.Groups.Groups.Peek())) * 256
			if rt.Groups.Detail.Peek() != nil {
				total += 4096
			}
		}
		if rt.Health.Peek() != nil {
			total += 4096
		}
		if rt.LogDirs != nil {
			if snap := rt.LogDirs.Snapshot.Peek(); snap != nil {
				total += int64(len(snap.Dirs))*256 + 1024
			}
		}
		if rt.Reassign != nil {
			if plan := rt.Reassign.Plan.Peek(); plan != nil {
				total += int64(len(plan.Partitions))*64 + 1024
			}
			if pv := rt.Reassign.Preview.Peek(); pv != nil {
				total += int64(len(pv.Changes)) * 128
			}
		}
		out[id] += total
	}
	return out
}

// rehydrateProfileMemory promotes a connection back to Active and rebuilds
// the caches that were released while it was in a lower tier. It is called
// when the user switches back to a connection and is a no-op for connections
// that are already Active.
func (s *AppState) rehydrateProfileMemory(c *ui.Context, id string) {
	if s == nil || id == "" {
		return
	}
	sched := s.MemoryScheduler()
	was := sched.Touch(id)
	if was == MemoryActive {
		return
	}
	if c == nil {
		return
	}
	if _, ok := s.connectedProfile(id); !ok {
		return
	}
	rt := s.Runtime(id)
	if !rt.TopicsLoaded.Peek() || len(rt.Topics.Peek()) == 0 {
		s.RefreshTopicsFor(c, id)
	}
	// Only reload data that was actually released while the connection was
	// idle; a tier change alone is not an operation request and must never
	// produce unsolicited Kafka traffic when the user just switches back.
	if rt.Groups != nil && (!rt.Groups.Loaded.Peek() || rt.Groups.GroupsProfile.Peek() != id) {
		s.LoadGroupsFor(c, id)
	}
	if rt.Health.Peek() == nil && !rt.HealthLoading.Peek() {
		s.refreshHealthFor(c, id)
	}
	for _, t := range s.Tabs.Peek() {
		if t.ProfileID != id {
			continue
		}
		switch t.Kind {
		case TabTopic:
			if t.ID == s.ActiveTabID.Peek() {
				s.hydrateTopicTabMemory(t.ID)
			}
		case TabLogDirs:
			if rt.LogDirs != nil && rt.LogDirs.Snapshot.Peek() == nil && !rt.LogDirs.Loading.Peek() {
				s.LoadLogDirsFor(c, id)
			}
		case TabReassign:
			if rt.Reassign != nil && !rt.Reassign.Loading.Peek() && rt.Reassign.Plan.Peek() == nil {
				if topic := rt.Reassign.Topic.Peek(); topic != "" {
					s.loadReassignPlanFor(c, id, topic, false, true)
				}
			}
		}
	}
	s.Debugf("memory", tr("连接 %s 重新水合（%s → active）"), id, was.String())
}

// rehydrateTabMessages restores the message window of a topic tab that was
// moved to its private disk cache while its connection was Cold or Evicted
// and the user switched back to it. If no cache exists it falls back to a
// fresh preview fetch as before.
func (s *AppState) rehydrateTabMessages(c *ui.Context, tabID string) {
	if s == nil || c == nil {
		return
	}
	tab, ok := s.TabByID(tabID)
	if !ok || tab.Kind != TabTopic {
		return
	}
	d, ok := s.topicData[tabID]
	if !ok || d == nil {
		return
	}
	if len(d.Messages.Peek()) > 0 || d.Loading.Peek() || d.ScanRunning.Peek() || d.TailRunning.Peek() {
		return
	}
	if s.hydrateTopicMessagesFromDisk(tabID) {
		return
	}
	if !d.Fetched.Peek() {
		return
	}
	if s.ConnStateOf(tab.ProfileID).Status != StatusConnected {
		return
	}
	s.FetchMessages(c, tabID)
}

// TickMemoryScheduler refreshes the footprint estimates and advances the
// background memory scheduler. Evictions are applied to the model signals on
// the calling (UI) thread. Tests call it directly with a controlled clock; the
// app calls it from a low-frequency UI timer.
func (s *AppState) TickMemoryScheduler(now time.Time) []MemoryEviction {
	if s == nil {
		return nil
	}
	sched := s.MemoryScheduler()
	footprints := s.allProfileFootprints()
	for _, p := range s.Profiles.Peek() {
		sched.Ensure(p.ID)
		sched.SetFootprint(p.ID, footprints[p.ID])
	}
	evictions := sched.Tick(now)
	var released int64
	for _, ev := range evictions {
		released += s.applyMemoryEviction(ev)
		s.Debugf("memory", tr("内存调度：连接 %s %s → %s（释放 %s，约 %d 字节）"),
			ev.ProfileID, ev.From.String(), ev.To.String(), ev.Release, ev.Bytes)
	}
	if len(evictions) > 0 {
		footprints = s.allProfileFootprints()
		for _, ev := range evictions {
			sched.SetFootprint(ev.ProfileID, footprints[ev.ProfileID])
		}
	}
	if released > 0 {
		MaybeScheduleMemoryTrim(released)
	}
	return evictions
}

func (s *AppState) applyMemoryEviction(ev MemoryEviction) int64 {
	switch ev.Release {
	case MemoryReleaseRings:
		before := s.VizStore().ClusterBytes(ev.ProfileID)
		s.VizStore().ClearCluster(ev.ProfileID)
		for _, t := range s.Tabs.Peek() {
			if t.Kind != TabTopic || t.ProfileID != ev.ProfileID {
				continue
			}
			if d, ok := s.topicData[t.ID]; ok && d != nil && d.VizSamples != nil {
				d.VizSamples.Set(nil)
			}
		}
		return before
	case MemoryReleaseMessages:
		var released int64
		for _, t := range s.Tabs.Peek() {
			if t.Kind != TabTopic || t.ProfileID != ev.ProfileID || t.ID == s.ActiveTabID.Peek() {
				continue
			}
			d, ok := s.topicData[t.ID]
			if !ok || d == nil || d.TailRunning.Peek() || d.tailCancel != nil {
				continue
			}
			msgs := d.Messages.Peek()
			if len(msgs) == 0 {
				continue
			}
			if spilled := s.spillTopicMessagesToDisk(t.ID, d); spilled > 0 {
				released += spilled
			} else {
				continue
			}
			d.SelectedKey.Set("")
		}
		return released
	default:
		return s.releaseIdleProfileCaches(ev.ProfileID)
	}
}

func (s *AppState) releaseIdleProfileCaches(id string) int64 {
	var released int64
	for _, t := range s.Tabs.Peek() {
		if t.ProfileID != id || t.Kind != TabTopic {
			continue
		}
		d, ok := s.topicData[t.ID]
		if !ok || d == nil {
			continue
		}
		if t.ID != s.ActiveTabID.Peek() {
			if msgs := d.Messages.Peek(); len(msgs) > 0 {
				released += s.spillTopicMessagesToDisk(t.ID, d)
			}
		}
		if d.ScanSummary != nil && d.ScanSummary.Peek() != nil {
			released += 512
			d.ScanSummary.Set(nil)
		}
		if d.SkewReport != nil && d.SkewReport.Peek() != nil {
			released += 4096
			d.SkewReport.Set(nil)
		}
		if d.Configs != nil {
			if n := len(d.Configs.Peek()); n > 0 {
				released += int64(n) * 256
			}
			d.Configs.Set(nil)
		}
		if d.ConfigInputs != nil {
			d.ConfigInputs = map[string]*ui.Signal[string]{}
		}
		if d.ConfigLoaded != nil {
			d.ConfigLoaded.Set(false)
		}
		if d.VizSamples != nil && d.VizSamples.Peek() != nil {
			d.VizSamples.Set(nil)
		}
	}
	s.VizStore().ClearCluster(id)
	rt, ok := s.runtimes[id]
	if !ok || rt == nil {
		return released
	}
	if rt.Groups != nil {
		if rt.Groups.Detail.Peek() != nil {
			released += 4096
		}
		rt.Groups.Detail.Set(nil)
		rt.Groups.DetailErr.Set("")
		rt.Groups.DetailLoading.Set(false)
		rt.Groups.TargetInputs = map[string]*ui.Signal[string]{}
		rt.Groups.LagSelected.Set("")
	}
	if id != s.ActiveProfileID.Peek() {
		if rt.LogDirs != nil {
			if snap := rt.LogDirs.Snapshot.Peek(); snap != nil {
				released += int64(len(snap.Dirs))*256 + 1024
			}
			s.clearLogDirsData(id)
		}
		if rt.Reassign != nil {
			if plan := rt.Reassign.Plan.Peek(); plan != nil {
				released += int64(len(plan.Partitions))*64 + 1024
			}
			if pv := rt.Reassign.Preview.Peek(); pv != nil {
				released += int64(len(pv.Changes)) * 128
			}
			s.clearReassignCaches(id)
		}
		if n := len(rt.Topics.Peek()); n > 0 {
			released += int64(n) * 256
			rt.Topics.Set(nil)
			rt.TopicsLoaded.Set(false)
			rt.TopicsError.Set("")
		}
		rt.Brokers.Set(nil)
		if rt.Health.Peek() != nil {
			released += 4096
			rt.Health.Set(nil)
			rt.HealthError.Set("")
		}
		if rt.TopicHealthFilter != nil {
			rt.TopicHealthFilter.Set("")
		}
		if rt.Groups != nil {
			rt.Groups.Loaded.Set(false)
			rt.Groups.Groups.Set(nil)
		}
	}
	return released
}
