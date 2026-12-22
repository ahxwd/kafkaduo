// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// Batch connection governance: bulk property changes (environment tag,
// read-only lock, ZooKeeper timeout) applied in one persisted write, and a
// controlled-concurrency connectivity check with progress, cancellation and
// per-connection failure details.

// BatchProfileChanges describes the property changes to apply to a set of
// connections. Zero-value / nil fields leave the property untouched, so the
// caller composes a change from only the fields the user actually edited.
type BatchProfileChanges struct {
	// Env replaces the environment tag when a valid env ("dev" / "test" /
	// "staging" / "prod"); empty leaves it unchanged.
	Env string
	// ReadOnly sets the read-only lock when non-nil.
	ReadOnly *bool
	// ZKTimeoutMs sets the ZooKeeper timeout when non-nil.
	ZKTimeoutMs *int
}

// touches reports whether the change modifies at least one property.
func (ch BatchProfileChanges) touches() bool {
	return ch.Env != "" || ch.ReadOnly != nil || ch.ZKTimeoutMs != nil
}

// ZooKeeper timeout bounds accepted by batch edits, mirroring the profile
// editor (1 second to 10 minutes).
const (
	MinBatchZKTimeoutMs = 1000
	MaxBatchZKTimeoutMs = 600000
)

// BatchPreview returns, in sidebar order, the profiles from ids that the
// change would actually modify (skip unknown ids and no-op members).
func (s *AppState) BatchPreview(ids []string, ch BatchProfileChanges) []kafka.ClusterProfile {
	if !ch.touches() {
		return nil
	}
	idSet := make(map[string]bool, len(ids))
	for _, id := range ids {
		idSet[id] = true
	}
	var out []kafka.ClusterProfile
	for _, p := range s.Profiles.Peek() {
		if !idSet[p.ID] {
			continue
		}
		switch {
		case ch.Env != "" && kafka.NormalizeEnv(ch.Env) != p.EffectiveEnv():
			out = append(out, p)
		case ch.ReadOnly != nil && *ch.ReadOnly != p.ReadOnly:
			out = append(out, p)
		case ch.ZKTimeoutMs != nil && *ch.ZKTimeoutMs != p.ZKTimeoutMs:
			out = append(out, p)
		}
	}
	return out
}

// BatchUpdateProfiles applies the change to every matching profile in one
// persisted write. Configuration only: it never opens, closes or restarts a
// connection. The caller must present the confirmation dialog (affected
// count + names, with the prod / unlock emphasis) before calling this.
func (s *AppState) BatchUpdateProfiles(c *ui.Context, ids []string, ch BatchProfileChanges) (int, error) {
	if !ch.touches() {
		return 0, nil
	}
	if ch.Env != "" && !kafka.IsSupportedEnv(ch.Env) {
		return 0, fmt.Errorf("%s：%s", tr("无效的环境标签"), ch.Env)
	}
	if ch.ZKTimeoutMs != nil && (*ch.ZKTimeoutMs < MinBatchZKTimeoutMs || *ch.ZKTimeoutMs > MaxBatchZKTimeoutMs) {
		return 0, fmt.Errorf(tr("ZooKeeper 超时需在 %d–%d 毫秒之间"), MinBatchZKTimeoutMs, MaxBatchZKTimeoutMs)
	}
	idSet := map[string]bool{}
	for _, id := range ids {
		idSet[id] = true
	}
	profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
	changed := 0
	for i := range profiles {
		if !idSet[profiles[i].ID] {
			continue
		}
		p := &profiles[i]
		updated := false
		if ch.Env != "" {
			next := kafka.NormalizeEnv(ch.Env)
			if next != p.EffectiveEnv() {
				p.Env = next
				updated = true
			}
		}
		if ch.ReadOnly != nil && *ch.ReadOnly != p.ReadOnly {
			p.ReadOnly = *ch.ReadOnly
			updated = true
		}
		if ch.ZKTimeoutMs != nil && *ch.ZKTimeoutMs != p.ZKTimeoutMs {
			p.ZKTimeoutMs = *ch.ZKTimeoutMs
			updated = true
		}
		if updated {
			changed++
		}
	}
	if changed == 0 {
		return 0, nil
	}
	// One write, in the standard persistence order (credentials first).
	s.Profiles.Set(profiles)
	s.SaveProfiles(c)
	s.Debugf("batch", tr("批量修改连接属性：%d 个（env=%q 只读=%v ZK超时=%v）"),
		changed, ch.Env, ch.ReadOnly, ch.ZKTimeoutMs)
	return changed, nil
}

// BatchCheckConcurrency is the maximum number of simultaneous connectivity
// probes. It is deliberately below the folder batch-connect cap: probes are
// short-lived metadata handshakes and 2000-connection sweeps should finish
// quickly without saturating the network.
const BatchCheckConcurrency = 6

// batchProbe performs one connectivity handshake. It is a package variable so
// tests can swap in a deterministic fake (slow / failing / blocking probe)
// without touching the network; production uses kafka.TestConnection.
var batchProbe = kafka.TestConnection

// newBatchCheckState creates the reactive state of the batch connectivity
// check for one AppState.
func newBatchCheckState() *BatchCheckState {
	return &BatchCheckState{
		Progress: ui.NewSignal(ConnCheckProgress{}),
		Results:  ui.NewSignalFunc([]ConnCheckResult(nil), sliceConnResultsEqual),
	}
}

// sliceConnResultsEqual compares two result slices by value.
func sliceConnResultsEqual(a, b []ConnCheckResult) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// ConnCheckResult is the outcome of one connectivity probe.
type ConnCheckResult struct {
	ProfileID string `json:"profile_id"`
	Name      string `json:"name"`
	Folder    string `json:"folder,omitempty"`
	OK        bool   `json:"ok"`
	Error     string `json:"error,omitempty"`
	ElapsedMs int64  `json:"elapsed_ms"`
}

// ConnCheckProgress describes a running batch connectivity check.
type ConnCheckProgress struct {
	Total     int
	Completed int
	OKCount   int
	Failed    int
	Running   bool
	Canceled  bool
}

// BatchCheckState holds the reactive state of the batch connectivity check.
// Both signals are written on the UI thread (via c.Post from the job), so
// the dialog can render progress and results without polling.
type BatchCheckState struct {
	Progress *ui.Signal[ConnCheckProgress]
	Results  *ui.Signal[[]ConnCheckResult]

	mu         sync.Mutex
	job        *batchCheckJob
	generation uint64
	next       int
}

type batchCheckJob struct {
	targets []kafka.ClusterProfile
	cancel  context.CancelFunc
	done    chan struct{}
	gen     uint64

	mu       sync.Mutex
	progress ConnCheckProgress
	results  []ConnCheckResult
}

// StartBatchConnectionCheck probes every listed connection through
// kafka.TestConnection with at most BatchCheckConcurrency parallel handshakes.
// A repeated call cancels the previous job first. Results accumulate in
// Results in completion order; progress mirrors into Progress on the UI
// thread. It returns false when the list is empty or a job is already running
// for the exact same selection that just finished.
func (s *AppState) StartBatchConnectionCheck(c *ui.Context, ids []string) bool {
	if c == nil || len(ids) == 0 {
		return false
	}
	s.CancelBatchConnectionCheck()

	var targets []kafka.ClusterProfile
	idSet := map[string]bool{}
	for _, id := range ids {
		idSet[id] = true
	}
	for _, p := range s.Profiles.Peek() {
		if idSet[p.ID] {
			targets = append(targets, p)
		}
	}
	if len(targets) == 0 {
		return false
	}
	// Probe the live configuration of a profile that may have unsaved edits
	// — Profiles is the source of truth here, matching the sidebar.

	ctx, cancel := context.WithCancel(context.Background())
	job := &batchCheckJob{
		targets: targets,
		cancel:  cancel,
		done:    make(chan struct{}),
	}
	job.progress = ConnCheckProgress{Total: len(targets), Running: true}
	// Reset the reactive view (called on the UI thread) so a new sweep does
	// not show the previous run's results.
	s.BatchCheck.mu.Lock()
	s.BatchCheck.next++
	s.BatchCheck.generation++
	job.gen = s.BatchCheck.generation
	s.BatchCheck.job = job
	s.BatchCheck.mu.Unlock()
	s.BatchCheck.Progress.Set(job.progress)
	s.BatchCheck.Results.Set(nil)
	s.Debugf("batch", tr("开始批量连通性检测：%d 个连接（并发 %d）"), len(targets), BatchCheckConcurrency)
	go s.runBatchCheck(ctx, c, job)
	return true
}

// publishBatchCheck mirrors the job counters and results into the reactive
// signals. It must run on the UI thread. A stale job (one superseded by a
// newer sweep) is ignored through the generation counter.
func (s *AppState) publishBatchCheck(gen uint64) {
	st := s.BatchCheck
	st.mu.Lock()
	if st.generation != gen {
		st.mu.Unlock()
		return
	}
	job := st.job
	st.mu.Unlock()
	if job == nil {
		return
	}
	job.mu.Lock()
	snapshot := job.progress
	results := append([]ConnCheckResult(nil), job.results...)
	job.mu.Unlock()
	st.Progress.Set(snapshot)
	st.Results.Set(results)
}

// publishBatchCheckFinal publishes the terminal state of a job, sorted with
// failures first. It must run on the UI thread.
func (s *AppState) publishBatchCheckFinal(gen uint64, summary ConnCheckProgress, results []ConnCheckResult) {
	st := s.BatchCheck
	st.mu.Lock()
	current := st.generation == gen
	st.mu.Unlock()
	if !current {
		return
	}
	sorted := append([]ConnCheckResult(nil), results...)
	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].OK != sorted[j].OK {
			return !sorted[i].OK
		}
		return sorted[i].Name < sorted[j].Name
	})
	// Publish results before progress: observers reacting to Running
	// turning false (the notification center) must see the final list.
	st.Results.Set(sorted)
	st.Progress.Set(summary)
	if summary.Canceled {
		s.Debugf("batch", tr("已取消批量连通性检测（完成 %d，失败 %d）"), summary.Completed, summary.Failed)
	} else {
		s.Debugf("batch", tr("批量连通性检测完成：%d 个，正常 %d，失败 %d"), summary.Total, summary.OKCount, summary.Failed)
	}
}

func (s *AppState) runBatchCheck(ctx context.Context, c *ui.Context, job *batchCheckJob) {
	defer close(job.done)
	sem := make(chan struct{}, BatchCheckConcurrency)
	var wg sync.WaitGroup
launch:
	for _, target := range job.targets {
		select {
		case <-ctx.Done():
			break launch
		case sem <- struct{}{}:
		}
		if ctx.Err() != nil {
			<-sem
			break launch
		}
		wg.Add(1)
		go func(p kafka.ClusterProfile) {
			defer wg.Done()
			defer func() { <-sem }()
			res := ConnCheckResult{ProfileID: p.ID, Name: p.Name, Folder: p.Folder}
			start := time.Now()
			testCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			out := batchProbe(testCtx, p)
			cancel()
			res.ElapsedMs = time.Since(start).Milliseconds()
			res.OK = out != nil && out.OK
			if !res.OK && out != nil && out.Error != "" {
				res.Error = out.Error
			} else if !res.OK && out == nil {
				res.Error = tr("连接检测未返回结果")
			}
			// Attribute the result under a lock, then publish progress on
			// the UI thread.
			job.mu.Lock()
			job.results = append(job.results, res)
			job.progress.Completed++
			if res.OK {
				job.progress.OKCount++
			} else {
				job.progress.Failed++
			}
			job.mu.Unlock()
			if c != nil {
				gen := job.gen
				c.Post(func() { s.publishBatchCheck(gen) })
			}
		}(target)
	}
	wg.Wait()

	job.mu.Lock()
	job.progress.Running = false
	if ctx.Err() != nil {
		job.progress.Canceled = true
	}
	summary := job.progress
	results := append([]ConnCheckResult(nil), job.results...)
	job.mu.Unlock()

	s.BatchCheck.mu.Lock()
	if s.BatchCheck.job == job {
		s.BatchCheck.job = nil
	}
	s.BatchCheck.mu.Unlock()
	if c != nil {
		gen := job.gen
		c.Post(func() { s.publishBatchCheckFinal(gen, summary, results) })
	}
}

// CancelBatchConnectionCheck cancels the running check, if any, and reports
// whether one was active. Queued probes are skipped and in-flight ones are
// aborted through their context.
func (s *AppState) CancelBatchConnectionCheck() bool {
	st := s.BatchCheck
	st.mu.Lock()
	job := st.job
	st.mu.Unlock()
	if job == nil {
		return false
	}
	job.cancel()
	return true
}

// BatchCheckRunning reports whether a connectivity check job is active.
func (s *AppState) BatchCheckRunning() bool {
	s.BatchCheck.mu.Lock()
	defer s.BatchCheck.mu.Unlock()
	return s.BatchCheck.job != nil
}
