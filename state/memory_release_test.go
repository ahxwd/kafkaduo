// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"bytes"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// TestClearInactiveCachesKeepsPinnedData verifies the one-click release only
// drops caches that no pinned connection / active tab is using. The selected
// connection and its active topic tab must survive so the screen never blanks.
func TestClearInactiveCachesKeepsPinnedData(t *testing.T) {
	a := v016Profile("mem-pin", "当前连接")
	b := v016Profile("mem-idle", "空闲连接")
	st, _ := newV016State(t, a, b)
	st.SetActiveProfile(nil, a.ID)

	activeTab := WorkspaceTab{ID: "topic:" + a.ID + ":payments", Kind: TabTopic, Title: "Topic · payments", Topic: "payments", ProfileID: a.ID}
	idleTab := WorkspaceTab{ID: "topic:" + b.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: b.ID}
	st.Tabs.Set([]WorkspaceTab{activeTab, idleTab})
	st.ActiveTabID.Set(activeTab.ID)

	active := st.TopicDataFor(activeTab.ID, "payments")
	active.Messages.Set([]kafka.MessageRecord{{Partition: 0, Offset: 1, Value: make([]byte, 64<<10)}})
	active.Configs.Set([]kafka.TopicConfig{{Name: "retention.ms", Value: "86400000"}})

	idle := st.TopicDataFor(idleTab.ID, "orders")
	idle.Messages.Set([]kafka.MessageRecord{{Partition: 0, Offset: 7, Value: make([]byte, 1<<20)}})
	idle.ScanSummary.Set(&kafka.ScanSummary{})
	idle.SkewReport.Set(&kafka.PartitionSkewReport{})
	idle.Configs.Set([]kafka.TopicConfig{{Name: "cleanup.policy", Value: "delete"}})
	idle.VizSamples.Set([]kafka.SamplePoint{{AtMs: 1, MsgPerSec: 1}})

	released := st.clearInactiveCaches()
	if released <= 0 {
		t.Fatalf("clearInactiveCaches reported %d bytes released, want > 0", released)
	}
	if len(idle.Messages.Peek()) != 0 {
		t.Error("idle message window was not released")
	}
	if idle.ScanSummary.Peek() != nil || idle.SkewReport.Peek() != nil {
		t.Error("idle diagnostics were not released")
	}
	if len(idle.Configs.Peek()) != 0 || idle.VizSamples.Peek() != nil {
		t.Error("idle topic configs / viz samples were not released")
	}
	if len(active.Messages.Peek()) != 1 || len(active.Configs.Peek()) != 1 {
		t.Error("pinned active tab data was cleared by release")
	}
}

// TestInactiveCacheReleaseReturnsHeapMemory proves the release really frees
// retained payloads rather than only zeroing counters: after dropping the
// idle message windows and collecting, the live heap must fall back by most
// of the retained bytes.
func TestInactiveCacheReleaseReturnsHeapMemory(t *testing.T) {
	a := v016Profile("heap-a", "当前连接")
	b := v016Profile("heap-b", "空闲连接")
	st, _ := newV016State(t, a, b)
	st.SetActiveProfile(nil, a.ID)

	const (
		tabs     = 8
		payload  = 2 << 20 // 2 MiB each, 16 MiB retained in total
		retained = tabs * payload
	)
	tabList := make([]WorkspaceTab, 0, tabs)
	for i := 0; i < tabs; i++ {
		name := fmt.Sprintf("orders-%d", i)
		tab := WorkspaceTab{
			ID: "topic:" + b.ID + ":" + name, Kind: TabTopic,
			Title: "Topic · " + name, Topic: name, ProfileID: b.ID,
		}
		tabList = append(tabList, tab)
		// Allocate inside a closure so no test-local variable keeps a payload
		// alive after the cache is cleared.
		func() {
			d := st.TopicDataFor(tab.ID, name)
			d.Messages.Set([]kafka.MessageRecord{{
				Partition: 0, Offset: int64(i + 1), Value: bytes.Repeat([]byte{0xab}, payload),
			}})
		}()
	}
	st.Tabs.Set(tabList)

	runtime.GC()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	released := st.clearInactiveCaches()
	if released < retained {
		t.Fatalf("clearInactiveCaches accounted %d bytes, want >= %d", released, retained)
	}
	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	if after.HeapAlloc >= before.HeapAlloc {
		t.Fatalf("heap did not fall after release: before=%d after=%d", before.HeapAlloc, after.HeapAlloc)
	}
	drop := int64(before.HeapAlloc) - int64(after.HeapAlloc)
	if drop < retained/2 {
		t.Fatalf("heap fell by only %d bytes after releasing %d retained bytes", drop, retained)
	}
}

// TestReleaseMemoryDebouncesAndReports drives the real button path through a
// MyGo tester context with the stop-the-world trim stubbed out. It asserts the
// asynchronous completion, the reported note, and the re-entry cooldown.
func TestReleaseMemoryDebouncesAndReports(t *testing.T) {
	var trims atomic.Int32
	isolateMemoryTrim(t, func() { trims.Add(1) })

	a := v016Profile("rel-a", "当前连接")
	b := v016Profile("rel-b", "空闲连接")
	st, _ := newV016State(t, a, b)
	st.SetActiveProfile(nil, a.ID)

	tab := WorkspaceTab{ID: "topic:" + b.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: b.ID}
	st.Tabs.Set([]WorkspaceTab{tab})
	d := st.TopicDataFor(tab.ID, "orders")
	d.Messages.Set([]kafka.MessageRecord{{Partition: 0, Offset: 1, Value: make([]byte, 2<<20)}})

	tt := ui.NewTester(func() {
		ui.Button("release").OnClick(func() { st.ReleaseMemory(ui.Current()) })
	}, 400, 200)
	t.Cleanup(tt.Close)
	tt.Frame()

	waitForRelease := func(wantTrims int32, donePrefix bool) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			tt.Frame()
			note := st.MemoryReleaseNote.Peek()
			ok := trims.Load() >= wantTrims && !st.MemoryReleaseBusy.Peek()
			if donePrefix {
				ok = ok && strings.HasPrefix(note, tr("已释放"))
			}
			if ok {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("release did not finish: trims=%d busy=%v note=%q", trims.Load(), st.MemoryReleaseBusy.Peek(), st.MemoryReleaseNote.Peek())
	}

	if err := tt.Click("release"); err != nil {
		t.Fatalf("click release: %v", err)
	}
	waitForRelease(1, true)
	if got := trims.Load(); got != 1 {
		t.Fatalf("trim hook ran %d time(s), want 1", got)
	}
	note := st.MemoryReleaseNote.Peek()
	if !strings.Contains(note, tr("已清理非活跃缓存")) {
		t.Errorf("note %q missing cleared-cache summary", note)
	}
	if len(d.Messages.Peek()) != 0 {
		t.Error("inactive message window survived release")
	}

	// A click inside the cooldown window is ignored: no second trim, note
	// stays at the completed report.
	st.memoryReleaseAt = time.Now()
	if err := tt.Click("release"); err != nil {
		t.Fatalf("click release within cooldown: %v", err)
	}
	for i := 0; i < 5; i++ {
		tt.Frame()
		time.Sleep(5 * time.Millisecond)
	}
	if got := trims.Load(); got != 1 {
		t.Fatalf("cooldown click ran a second trim (trims=%d)", got)
	}
	if got := st.MemoryReleaseNote.Peek(); got != note {
		t.Errorf("cooldown click changed note to %q", got)
	}

	// After the cooldown a new release runs and, with no inactive cache left,
	// omits the cleared-cache suffix.
	st.memoryReleaseAt = time.Now().Add(-2 * memoryReleaseCooldown)
	if err := tt.Click("release"); err != nil {
		t.Fatalf("click release after cooldown: %v", err)
	}
	waitForRelease(2, true)
	if got := trims.Load(); got != 2 {
		t.Fatalf("trim hook after cooldown ran %d time(s), want 2", got)
	}
	if got := st.MemoryReleaseNote.Peek(); strings.Contains(got, tr("已清理非活跃缓存")) {
		t.Errorf("second release note %q should not claim caches were cleared", got)
	}
}
