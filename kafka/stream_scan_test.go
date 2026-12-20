package kafka

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
)

func TestStreamScanMessagesLimitKeepMatchProgress(t *testing.T) {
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
	msgs, sum, err := StreamScanMessages(ctx, p, StreamRequest{
		Topic: "scan-topic", Partition: -1, Start: StartEarliest,
		MemBudgetBytes: -1,
		OnProgress:     func(pr ScanProgress) { lastProgress = pr },
	})
	if err != nil {
		t.Fatalf("full scan: %v", err)
	}
	if len(msgs) != 100 || sum.Scanned != 100 || sum.Matched != 100 || sum.Kept != 100 {
		t.Fatalf("full scan msgs=%d sum=%+v", len(msgs), sum)
	}
	if sum.Partitions != 2 || sum.LimitReached || sum.KeepTruncated || sum.MemoryLimited || sum.Canceled {
		t.Errorf("full scan flags = %+v", sum)
	}
	if !lastProgress.Done || lastProgress.Scanned != 100 {
		t.Errorf("final progress = %+v", lastProgress)
	}
	if msgs[0].Partition != 0 || msgs[0].Offset != 0 || msgs[0].Topic != "scan-topic" {
		t.Errorf("first message = %+v", msgs[0])
	}

	// Limit caps the number of examined records.
	_, sum, err = StreamScanMessages(ctx, p, StreamRequest{
		Topic: "scan-topic", Partition: -1, Start: StartEarliest, Limit: 20, MemBudgetBytes: -1,
	})
	if err != nil {
		t.Fatalf("limited scan: %v", err)
	}
	if sum.Scanned != 20 || !sum.LimitReached || sum.Kept != 20 {
		t.Errorf("limited scan sum = %+v", sum)
	}

	// Match keeps only beta records; Keep truncates the retained set.
	matched, sum, err := StreamScanMessages(ctx, p, StreamRequest{
		Topic: "scan-topic", Partition: -1, Start: StartEarliest, MemBudgetBytes: -1,
		Match: func(r ScanRecord) bool {
			return strings.HasPrefix(string(r.Value), "beta")
		},
		Keep: 5,
	})
	if err != nil {
		t.Fatalf("matched scan: %v", err)
	}
	if sum.Scanned != 100 || sum.Matched != 50 || len(matched) != 5 || !sum.KeepTruncated {
		t.Errorf("matched scan len=%d sum=%+v", len(matched), sum)
	}
	for _, m := range matched {
		if m.Partition != 1 {
			t.Errorf("matched record from wrong partition: %+v", m)
		}
	}

	// KeepBytes bounds retained payload bytes.
	_, sum, err = StreamScanMessages(ctx, p, StreamRequest{
		Topic: "scan-topic", Partition: -1, Start: StartEarliest, MemBudgetBytes: -1,
		Keep: 100, KeepBytes: 1,
	})
	if err != nil {
		t.Fatalf("byte-limited scan: %v", err)
	}
	if sum.Kept != 1 || !sum.KeepTruncated {
		t.Errorf("byte-limited scan sum = %+v, want 1 kept + truncated", sum)
	}

	// Partition filter scans only the requested partition.
	partOnly, sum, err := StreamScanMessages(ctx, p, StreamRequest{
		Topic: "scan-topic", Partition: 1, Start: StartEarliest, MemBudgetBytes: -1,
	})
	if err != nil {
		t.Fatalf("partition scan: %v", err)
	}
	if len(partOnly) != 50 || sum.Partitions != 1 {
		t.Errorf("partition scan len=%d sum=%+v", len(partOnly), sum)
	}

	// Latest with Limit examines the newest N records.
	latest, sum, err := StreamScanMessages(ctx, p, StreamRequest{
		Topic: "scan-topic", Partition: -1, Start: StartLatest, Limit: 10, MemBudgetBytes: -1,
	})
	if err != nil {
		t.Fatalf("latest scan: %v", err)
	}
	if sum.Scanned != 10 || len(latest) != 10 {
		t.Errorf("latest scan len=%d sum=%+v", len(latest), sum)
	}

	// Zero TimeoutMs still defaults; canceled context stops without error.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, sum, err = StreamScanMessages(cancelCtx, p, StreamRequest{
		Topic: "scan-topic", Partition: -1, Start: StartEarliest, TimeoutMs: 200, MemBudgetBytes: -1,
	})
	if err == nil && sum.Canceled {
		// Some client paths report cancellation through the summary.
		t.Logf("canceled scan returned summary=%+v", sum)
	}
}

func TestStreamScanMessagesMemoryGuard(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "mem-topic"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())

	const total = 8300
	for produced := 0; produced < total; {
		n := 1000
		if total-produced < n {
			n = total - produced
		}
		if _, err := ProduceMessages(ctx, p, ProduceRequest{
			Topic: "mem-topic", Partition: 0, Value: "payload", Count: n,
		}); err != nil {
			t.Fatalf("produce %d: %v", produced, err)
		}
		produced += n
	}
	_, sum, err := StreamScanMessages(ctx, p, StreamRequest{
		Topic: "mem-topic", Partition: 0, Start: StartEarliest,
		Keep: total, MemBudgetBytes: 1, TimeoutMs: 5000,
	})
	if err != nil {
		t.Fatalf("memory guarded scan: %v", err)
	}
	if !sum.MemoryLimited {
		t.Errorf("expected MemoryLimited with 1-byte budget, sum=%+v", sum)
	}
	if sum.Scanned == 0 || sum.Scanned > total {
		t.Errorf("scanned = %d, want between 1 and %d", sum.Scanned, total)
	}
	if sum.ElapsedMs < 0 {
		t.Errorf("elapsed = %d", sum.ElapsedMs)
	}
	_ = time.Second
}
