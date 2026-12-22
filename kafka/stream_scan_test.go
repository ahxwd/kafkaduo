// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
)

func TestClampFetchLimit(t *testing.T) {
	if MaxFetchLimit != 100000 {
		t.Fatalf("MaxFetchLimit = %d, want 100000", MaxFetchLimit)
	}
	cases := map[int]int{
		0:                 100,
		-5:                100,
		1:                 1,
		20000:             20000,
		MaxFetchLimit:     MaxFetchLimit,
		MaxFetchLimit + 1: MaxFetchLimit,
		10_000_000:        MaxFetchLimit,
	}
	for in, want := range cases {
		if got := clampFetchLimit(in); got != want {
			t.Errorf("clampFetchLimit(%d) = %d, want %d", in, got, want)
		}
	}
	if MaxPreviewBytes != 48<<20 {
		t.Errorf("MaxPreviewBytes = %d, want 48 MiB", MaxPreviewBytes)
	}
}

func TestFetchScanLimitMatchProgress(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(2, "scan-topic"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())

	for part := int32(0); part < 2; part++ {
		prefix := "alpha"
		if part == 1 {
			prefix = "beta"
		}
		for i := 0; i < 50; i++ {
			if _, err := ProduceMessages(ctx, p, ProduceRequest{
				Topic: "scan-topic", Partition: part, Value: fmt.Sprintf("%s-%03d", prefix, i), Count: 1,
			}); err != nil {
				t.Fatalf("produce p%d %d: %v", part, i, err)
			}
		}
	}

	// Scan everything, keep every match.
	var lastProgress ScanProgress
	msgs, sum, err := FetchMessagesDetailed(ctx, p, FetchRequest{
		Topic: "scan-topic", Partition: -1, Start: StartEarliest,
		OnProgress: func(pr ScanProgress) { lastProgress = pr },
	})
	if err != nil {
		t.Fatalf("full scan: %v", err)
	}
	if len(msgs) != 100 || sum.Scanned != 100 || sum.Matched != 100 || sum.Kept != 100 {
		t.Fatalf("full scan msgs=%d sum=%+v", len(msgs), sum)
	}
	if sum.Partitions != 2 || sum.LimitReached || sum.KeepTruncated || sum.Canceled {
		t.Errorf("full scan flags = %+v", sum)
	}
	if !lastProgress.Done || lastProgress.Scanned != 100 || lastProgress.Matched != 100 {
		t.Errorf("final progress = %+v", lastProgress)
	}
	if msgs[0].Partition != 0 || msgs[0].Offset != 0 || msgs[0].Topic != "scan-topic" {
		t.Errorf("first message = %+v", msgs[0])
	}

	// Limit caps the number of examined records and marks LimitReached when
	// more data exists beyond the cap.
	limited, sum, err := FetchMessagesDetailed(ctx, p, FetchRequest{
		Topic: "scan-topic", Partition: -1, Start: StartEarliest, Limit: 20,
	})
	if err != nil {
		t.Fatalf("limited scan: %v", err)
	}
	if sum.Scanned != 20 || !sum.LimitReached || sum.Kept != 20 || len(limited) != 20 {
		t.Errorf("limited scan len=%d sum=%+v", len(limited), sum)
	}

	// Match keeps only beta records and reports hit counts separately.
	matched, sum, err := FetchMessagesDetailed(ctx, p, FetchRequest{
		Topic: "scan-topic", Partition: -1, Start: StartEarliest,
		Match: func(r ScanRecord) bool {
			return strings.HasPrefix(string(r.Value), "beta")
		},
	})
	if err != nil {
		t.Fatalf("matched scan: %v", err)
	}
	if sum.Scanned != 100 || sum.Matched != 50 || sum.Kept != 50 || len(matched) != 50 {
		t.Errorf("matched scan len=%d sum=%+v", len(matched), sum)
	}
	for _, m := range matched {
		if m.Partition != 1 {
			t.Errorf("matched record from wrong partition: %+v", m)
		}
	}

	// Partition filter scans only the requested partition.
	partOnly, sum, err := FetchMessagesDetailed(ctx, p, FetchRequest{
		Topic: "scan-topic", Partition: 1, Start: StartEarliest,
	})
	if err != nil {
		t.Fatalf("partition scan: %v", err)
	}
	if len(partOnly) != 50 || sum.Partitions != 1 {
		t.Errorf("partition scan len=%d sum=%+v", len(partOnly), sum)
	}

	// Latest with Limit examines the newest candidates per partition and
	// returns the globally newest Limit records.
	latest, sum, err := FetchMessagesDetailed(ctx, p, FetchRequest{
		Topic: "scan-topic", Partition: -1, Start: StartLatest, Limit: 10,
	})
	if err != nil {
		t.Fatalf("latest scan: %v", err)
	}
	if len(latest) != 10 || sum.Kept != 10 || !sum.LimitReached || !sum.LatestWindowed {
		t.Errorf("latest scan len=%d sum=%+v", len(latest), sum)
	}
	if sum.Scanned > 20 {
		t.Errorf("latest scan examined %d records, want at most 2*Limit", sum.Scanned)
	}
	for _, m := range latest {
		if m.Offset < 40 {
			t.Errorf("latest scan returned stale record %+v, want newest window", m)
		}
	}

	// Canceled context stops without error and reports the partial summary.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, sum, err = FetchMessagesDetailed(cancelCtx, p, FetchRequest{
		Topic: "scan-topic", Partition: -1, Start: StartEarliest, TimeoutMs: 200,
	})
	if err != nil {
		t.Fatalf("canceled scan returned error: %v", err)
	}
	if !sum.Canceled {
		t.Errorf("canceled scan summary = %+v, want Canceled", sum)
	}
}

// TestFetchScanByteBudget verifies the unified 48 MiB payload budget
// behaviour with a small equivalent budget: the next record that would exceed
// the budget stops retention and marks the summary as truncated.
func TestFetchScanByteBudget(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "budget-scan"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())

	const total = 200
	for produced := 0; produced < total; {
		n := 50
		if total-produced < n {
			n = total - produced
		}
		if _, err := ProduceMessages(ctx, p, ProduceRequest{
			Topic: "budget-scan", Partition: 0, Value: strings.Repeat("p", 512), Count: n,
		}); err != nil {
			t.Fatalf("produce %d: %v", produced, err)
		}
		produced += n
	}

	// Learn the retained size of one converted record.
	all, err := FetchMessages(ctx, p, FetchRequest{Topic: "budget-scan", Partition: 0, Start: StartEarliest, Limit: 10})
	if err != nil || len(all) != 10 {
		t.Fatalf("baseline fetch len=%d err=%v", len(all), err)
	}
	perRecord := MessageRetainedBytes(all[0])
	budget := perRecord*3 + perRecord/2

	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		t.Fatalf("BuildClient: %v", err)
	}
	defer cl.Close()
	msgs, sum, err := fetchMessagesWithBudget(ctx, cl, FetchRequest{
		Topic: "budget-scan", Partition: 0, Start: StartEarliest, Limit: 100,
	}, 10*time.Second, budget)
	if err != nil {
		t.Fatalf("budget scan: %v", err)
	}
	if len(msgs) != 3 || sum.Kept != 3 || !sum.KeepTruncated {
		t.Fatalf("budget scan len=%d sum=%+v, want 3 kept + truncated", len(msgs), sum)
	}
	if sum.Matched != 4 || sum.Scanned != 4 {
		t.Errorf("budget scan scanned=%d matched=%d, want 4 (stop at first overflow)", sum.Scanned, sum.Matched)
	}
	if msgs[0].Offset != 0 || msgs[2].Offset != 2 {
		t.Errorf("budget scan offsets = %d..%d, want 0..2", msgs[0].Offset, msgs[2].Offset)
	}

	// A budget below one record still keeps that single record alone.
	cl2, _, err := BuildClient(ctx, p)
	if err != nil {
		t.Fatalf("BuildClient: %v", err)
	}
	defer cl2.Close()
	one, sum, err := fetchMessagesWithBudget(ctx, cl2, FetchRequest{
		Topic: "budget-scan", Partition: 0, Start: StartEarliest, Limit: 10,
	}, 10*time.Second, 1)
	if err != nil {
		t.Fatalf("tiny budget scan: %v", err)
	}
	if len(one) != 1 || sum.Kept != 1 || !sum.KeepTruncated {
		t.Errorf("tiny budget kept %d sum=%+v, want single record + truncated", len(one), sum)
	}
}

// TestFetchScanCancelStopsCleanly cancels a running scan through OnProgress
// and verifies the partial summary is returned without leaking goroutines or
// keeping the client open.
func TestFetchScanCancelStopsCleanly(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "cancel-scan"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())

	const total = 5000
	for produced := 0; produced < total; {
		n := 500
		if total-produced < n {
			n = total - produced
		}
		if _, err := ProduceMessages(ctx, p, ProduceRequest{
			Topic: "cancel-scan", Partition: 0, Value: strings.Repeat("x", 128), Count: n,
		}); err != nil {
			t.Fatalf("produce %d: %v", produced, err)
		}
		produced += n
	}

	base := runtime.NumGoroutine()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	msgs, sum, err := FetchMessagesDetailed(runCtx, p, FetchRequest{
		Topic: "cancel-scan", Partition: 0, Start: StartEarliest, Limit: 5000,
		Match: func(r ScanRecord) bool {
			if r.Offset >= 100 {
				cancel()
			}
			return true
		},
	})
	if err != nil {
		t.Fatalf("canceled scan returned error: %v", err)
	}
	if !sum.Canceled {
		t.Fatalf("summary = %+v, want Canceled", sum)
	}
	if len(msgs) != sum.Kept || sum.Kept >= total {
		t.Errorf("partial result kept=%d scanned=%d, want partial (< %d)", sum.Kept, sum.Scanned, total)
	}

	// The client is closed by FetchMessages before returning; wait briefly
	// for its goroutines to unwind and check the goroutine count returns to
	// the pre-scan baseline (small slack for kfake background goroutines).
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= base+4 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("goroutines after canceled scan = %d, baseline = %d", runtime.NumGoroutine(), base)
}

func TestFetchMessagesReusesProvidedClient(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "reuse-topic"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())
	for i := 0; i < 5; i++ {
		if _, err := ProduceMessages(ctx, p, ProduceRequest{
			Topic: "reuse-topic", Partition: 0, Value: fmt.Sprintf("m-%d", i), Count: 1,
		}); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}
	shared, _, err := BuildClient(ctx, p)
	if err != nil {
		t.Fatalf("BuildClient: %v", err)
	}
	defer shared.Close()
	for round := 0; round < 2; round++ {
		msgs, sum, err := FetchMessagesDetailedWithClient(ctx, shared, p, FetchRequest{
			Topic: "reuse-topic", Partition: -1, Start: StartLatest, Limit: 5,
		})
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if len(msgs) != 5 || sum.Kept != 5 {
			t.Fatalf("round %d msgs=%d sum=%+v", round, len(msgs), sum)
		}
	}
}
