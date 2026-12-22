// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

func TestBatchUpdateProfilesPreviewPersistAndValidation(t *testing.T) {
	dev := governanceProfile("dev-1", "开发集群", "开发")
	prod := governanceProfile("prod-1", "生产集群", "生产")
	prod.Env = kafka.EnvProd
	locked := governanceProfile("prod-2", "生产只读", "生产")
	locked.Env = kafka.EnvProd
	locked.ReadOnly = true
	st, store := newV016State(t, dev, prod, locked)
	for _, p := range []kafka.ClusterProfile{dev, prod, locked} {
		st.setConnState(p.ID, ConnState{Status: StatusIdle})
	}
	ids := []string{dev.ID, prod.ID, locked.ID}

	// Preview filters no-op members and preserves profile order.
	if got := st.BatchPreview(ids, BatchProfileChanges{Env: kafka.EnvStaging}); len(got) != 3 {
		t.Fatalf("env preview = %d, want 3", len(got))
	}
	ro := true
	preview := st.BatchPreview(ids, BatchProfileChanges{ReadOnly: &ro})
	if len(preview) != 2 || preview[0].ID != dev.ID || preview[1].ID != prod.ID {
		t.Fatalf("readonly preview = %+v", preview)
	}
	if got := st.BatchPreview(ids, BatchProfileChanges{}); len(got) != 0 {
		t.Fatalf("empty change preview = %d, want 0", len(got))
	}

	// Invalid inputs are rejected before any mutation.
	if _, err := st.BatchUpdateProfiles(nil, ids, BatchProfileChanges{Env: "moon"}); err == nil {
		t.Fatal("unsupported env must be rejected")
	}
	low, high := MinBatchZKTimeoutMs-1, MaxBatchZKTimeoutMs+1
	if _, err := st.BatchUpdateProfiles(nil, ids, BatchProfileChanges{ZKTimeoutMs: &low}); err == nil {
		t.Fatal("too-small ZK timeout must be rejected")
	}
	if _, err := st.BatchUpdateProfiles(nil, ids, BatchProfileChanges{ZKTimeoutMs: &high}); err == nil {
		t.Fatal("too-large ZK timeout must be rejected")
	}
	if len(st.Profiles.Peek()) != 3 || st.Profiles.Peek()[0].Env != kafka.EnvDev {
		t.Fatal("rejected batch change mutated profiles")
	}

	// One batch writes env + readonly + timeout in a single persisted update.
	timeout := 45000
	changed, err := st.BatchUpdateProfiles(nil, ids, BatchProfileChanges{
		Env: kafka.EnvStaging, ReadOnly: &ro, ZKTimeoutMs: &timeout,
	})
	if err != nil {
		t.Fatalf("BatchUpdateProfiles: %v", err)
	}
	if changed != 3 {
		t.Fatalf("changed = %d, want 3", changed)
	}
	loaded, err := store.Load()
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	if len(loaded.Profiles) != 3 {
		t.Fatalf("persisted %d profiles", len(loaded.Profiles))
	}
	for _, p := range loaded.Profiles {
		if p.Env != kafka.EnvStaging || !p.ReadOnly || p.ZKTimeoutMs != timeout {
			t.Errorf("profile %s not persisted: %+v", p.ID, p)
		}
	}
	// Configuration edits never open connections.
	for _, p := range st.Profiles.Peek() {
		if cs := st.ConnStateOf(p.ID); cs.Status != StatusIdle {
			t.Errorf("batch edit changed connection state of %s: %+v", p.ID, cs)
		}
	}
	// Second identical call is a no-op.
	if n, err := st.BatchUpdateProfiles(nil, ids, BatchProfileChanges{
		Env: kafka.EnvStaging, ReadOnly: &ro, ZKTimeoutMs: &timeout,
	}); err != nil || n != 0 {
		t.Errorf("no-op batch change = %d, %v", n, err)
	}
}

func waitBatchCondition(t *testing.T, tt *ui.Tester, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		tt.Frame()
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s; progress=%+v results=%d", what,
		condProgress(tt), 0)
}

// condProgress is only used for the timeout diagnostic; it returns the last
// observed progress if the closure is unavailable.
func condProgress(*ui.Tester) ConnCheckProgress { return ConnCheckProgress{} }

func TestBatchConnectionCheckConcurrencyAndResults(t *testing.T) {
	oldProbe := batchProbe
	t.Cleanup(func() { batchProbe = oldProbe })

	var active, peak atomic.Int32
	batchProbe = func(ctx context.Context, p kafka.ClusterProfile) *kafka.ConnectionTestResult {
		cur := active.Add(1)
		for {
			prev := peak.Load()
			if cur <= prev || peak.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer active.Add(-1)
		time.Sleep(15 * time.Millisecond)
		if strings.HasPrefix(p.Name, "fail") {
			return &kafka.ConnectionTestResult{OK: false, Error: "模拟握手失败"}
		}
		return &kafka.ConnectionTestResult{OK: true}
	}

	const n = 24
	var profiles []kafka.ClusterProfile
	var ids []string
	for i := 0; i < n; i++ {
		name := "ok"
		if i%6 == 0 {
			name = "fail"
		}
		p := governanceProfile("chk-"+string(rune('a'+i)), name+string(rune('a'+i)), "")
		profiles = append(profiles, p)
		ids = append(ids, p.ID)
	}
	st, _ := newV016State(t, profiles...)
	tt := ui.NewTester(func() {
		ui.Button("start").OnClick(func() { st.StartBatchConnectionCheck(ui.Current(), ids) })
	}, 300, 120)
	t.Cleanup(tt.Close)
	if err := tt.Click("start"); err != nil {
		t.Fatalf("click start: %v", err)
	}
	waitBatchCondition(t, tt, "batch check completion", func() bool {
		p := st.BatchCheck.Progress.Peek()
		return p.Total == n && !p.Running && p.Completed == n
	})
	progress := st.BatchCheck.Progress.Peek()
	if progress.Failed != 4 || progress.OKCount != n-4 || progress.Canceled {
		t.Errorf("progress = %+v", progress)
	}
	if got := peak.Load(); got > BatchCheckConcurrency {
		t.Errorf("peak concurrency = %d, cap = %d", got, BatchCheckConcurrency)
	}
	results := st.BatchCheck.Results.Peek()
	if len(results) != n {
		t.Fatalf("results = %d, want %d", len(results), n)
	}
	// Failures sort first for the failure-details list.
	for i := 0; i < 4; i++ {
		if results[i].OK || results[i].Error == "" {
			t.Errorf("result %d should be a failure with detail: %+v", i, results[i])
		}
	}
	for i := 4; i < n; i++ {
		if !results[i].OK {
			t.Errorf("result %d should be OK: %+v", i, results[i])
		}
	}
	if st.BatchCheckRunning() {
		t.Error("job still marked running after completion")
	}
}

func TestBatchConnectionCheckCancelStopsQueuedProbes(t *testing.T) {
	oldProbe := batchProbe
	t.Cleanup(func() { batchProbe = oldProbe })

	var started, active atomic.Int32
	release := make(chan struct{})
	defer close(release)
	batchProbe = func(ctx context.Context, p kafka.ClusterProfile) *kafka.ConnectionTestResult {
		started.Add(1)
		active.Add(1)
		defer active.Add(-1)
		select {
		case <-ctx.Done():
			return &kafka.ConnectionTestResult{OK: false, Error: "已取消"}
		case <-release:
			return &kafka.ConnectionTestResult{OK: false, Error: "should not finish"}
		}
	}

	var profiles []kafka.ClusterProfile
	var ids []string
	for i := 0; i < 40; i++ {
		p := governanceProfile(fmt.Sprintf("cancel-%d", i), fmt.Sprintf("cancel%d", i), "")
		profiles = append(profiles, p)
		ids = append(ids, p.ID)
	}
	st, _ := newV016State(t, profiles...)
	tt := ui.NewTester(func() {
		ui.Button("start").OnClick(func() { st.StartBatchConnectionCheck(ui.Current(), ids) })
		ui.Button("cancel").OnClick(func() { st.CancelBatchConnectionCheck() })
	}, 320, 140)
	t.Cleanup(tt.Close)
	if err := tt.Click("start"); err != nil {
		t.Fatalf("click start: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for started.Load() == 0 && time.Now().Before(deadline) {
		tt.Frame()
		time.Sleep(5 * time.Millisecond)
	}
	if started.Load() == 0 {
		t.Fatal("no probe started")
	}
	if err := tt.Click("cancel"); err != nil {
		t.Fatalf("click cancel: %v", err)
	}
	waitBatchCondition(t, tt, "canceled batch check", func() bool {
		p := st.BatchCheck.Progress.Peek()
		return !p.Running && p.Canceled
	})
	progress := st.BatchCheck.Progress.Peek()
	if progress.Completed >= 40 {
		t.Errorf("cancel did not stop queued probes: completed=%d", progress.Completed)
	}
	if started.Load() > BatchCheckConcurrency {
		t.Errorf("started %d probes after cancel, cap=%d", started.Load(), BatchCheckConcurrency)
	}
	if active.Load() != 0 {
		t.Errorf("in-flight probes still active after cancel: %d", active.Load())
	}
	results := st.BatchCheck.Results.Peek()
	if len(results) != progress.Completed {
		t.Errorf("results=%d completed=%d", len(results), progress.Completed)
	}
}

func TestBatchConnectionCheckNewJobIsolatesOldResults(t *testing.T) {
	oldProbe := batchProbe
	t.Cleanup(func() { batchProbe = oldProbe })

	var oldStarted atomic.Int32
	release := make(chan struct{})
	defer close(release)
	batchProbe = func(ctx context.Context, p kafka.ClusterProfile) *kafka.ConnectionTestResult {
		if strings.HasPrefix(p.Name, "old-") {
			oldStarted.Add(1)
			select {
			case <-ctx.Done():
				return &kafka.ConnectionTestResult{OK: false, Error: "旧任务已取消"}
			case <-release:
				return &kafka.ConnectionTestResult{OK: false, Error: "旧任务残留"}
			}
		}
		return &kafka.ConnectionTestResult{OK: true}
	}

	var oldProfiles, newProfiles []kafka.ClusterProfile
	var oldIDs, newIDs []string
	for i := 0; i < 6; i++ {
		p := governanceProfile("old-"+string(rune('a'+i)), "old-"+string(rune('a'+i)), "")
		oldProfiles = append(oldProfiles, p)
		oldIDs = append(oldIDs, p.ID)
	}
	for i := 0; i < 4; i++ {
		p := governanceProfile("new-"+string(rune('a'+i)), "new-"+string(rune('a'+i)), "")
		newProfiles = append(newProfiles, p)
		newIDs = append(newIDs, p.ID)
	}
	st, _ := newV016State(t, append(oldProfiles, newProfiles...)...)
	tt := ui.NewTester(func() {
		ui.Button("old").OnClick(func() { st.StartBatchConnectionCheck(ui.Current(), oldIDs) })
		ui.Button("new").OnClick(func() { st.StartBatchConnectionCheck(ui.Current(), newIDs) })
	}, 320, 140)
	t.Cleanup(tt.Close)
	if err := tt.Click("old"); err != nil {
		t.Fatalf("click old: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for oldStarted.Load() == 0 && time.Now().Before(deadline) {
		tt.Frame()
		time.Sleep(5 * time.Millisecond)
	}
	if oldStarted.Load() == 0 {
		t.Fatal("old job never started")
	}
	if err := tt.Click("new"); err != nil {
		t.Fatalf("click new: %v", err)
	}
	waitBatchCondition(t, tt, "new job completion", func() bool {
		p := st.BatchCheck.Progress.Peek()
		return p.Total == len(newIDs) && !p.Running && p.Completed == len(newIDs)
	})
	results := st.BatchCheck.Results.Peek()
	if len(results) != len(newIDs) {
		t.Fatalf("results = %d, want %d", len(results), len(newIDs))
	}
	for _, res := range results {
		if !res.OK || strings.HasPrefix(res.Name, "old-") {
			t.Errorf("new job polluted by old results: %+v", res)
		}
	}
	if progress := st.BatchCheck.Progress.Peek(); progress.Failed != 0 || progress.Canceled {
		t.Errorf("new job progress polluted: %+v", progress)
	}
	// Even after the canceled old job drains, its final post must not overwrite.
	time.Sleep(80 * time.Millisecond)
	tt.Frame()
	time.Sleep(40 * time.Millisecond)
	tt.Frame()
	if results2 := st.BatchCheck.Results.Peek(); len(results2) != len(newIDs) {
		t.Errorf("stale job overwrote results: %d != %d", len(results2), len(newIDs))
	}
	if p := st.BatchCheck.Progress.Peek(); p.Total != len(newIDs) || p.Completed != len(newIDs) || p.Running {
		t.Errorf("stale job overwrote progress: %+v", p)
	}
}

func TestBatchStartEmptyOrUnknownSelection(t *testing.T) {
	st, _ := newV016State(t, governanceProfile("one", "一个", ""))
	if st.StartBatchConnectionCheck(nil, []string{"one"}) {
		t.Error("nil context must not start a check")
	}
	if st.StartBatchConnectionCheck(nil, nil) {
		t.Error("empty selection must not start a check")
	}
	if st.StartBatchConnectionCheck(&ui.Context{}, []string{"missing"}) {
		t.Error("unknown selection must not start a check")
	}
}
