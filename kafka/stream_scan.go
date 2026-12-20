package kafka

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Streaming scan limits. A streaming scan never materialises every scanned
// record: unmatched records are discarded as soon as they are examined and
// only the first Keep matches are copied into memory, so scanning millions of
// records stays within a bounded memory budget (200 MiB by default).
const (
	// MaxStreamScanLimit is the largest number of records one streaming scan
	// may examine (10 million).
	MaxStreamScanLimit = 10_000_000
	// DefaultScanKeep is how many matching records a streaming scan retains
	// for the message table.
	DefaultScanKeep = 2000
	// DefaultScanKeepBytes bounds the retained payload bytes of the kept
	// matching records.
	DefaultScanKeepBytes = 32 << 20
	// DefaultScanMemBudgetBytes is the heap budget above which a streaming
	// scan stops early instead of growing memory further (200 MiB).
	DefaultScanMemBudgetBytes int64 = 200 << 20
	// scanMemCheckEvery is how often the scan checks the live heap size.
	scanMemCheckEvery = 8192
)

// ScanRecord is a zero-copy view of one record during a streaming scan. Its
// byte slices alias the Kafka client's fetch buffers and are only valid inside
// the Match callback; matching must not retain them.
type ScanRecord struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp int64
	Key       []byte
	Value     []byte
	Headers   []MessageHeader
	KeySize   int
	ValueSize int
	Tombstone bool
}

// StreamRequest describes a low-memory streaming scan over a topic.
type StreamRequest struct {
	Topic       string
	Partition   int32 // -1 means every partition
	Start       StartMode
	Offset      int64
	TimestampMs int64
	// Limit is the maximum number of records to examine (0 scans everything
	// currently in the selected range; capped at MaxStreamScanLimit).
	Limit int
	// TimeoutMs is the per-poll wait timeout (default 10s).
	TimeoutMs int
	// Keep / KeepBytes bound the matching records retained in memory.
	// Zero uses DefaultScanKeep / DefaultScanKeepBytes.
	Keep      int
	KeepBytes int
	// MemBudgetBytes is the heap budget that stops the scan early. Zero uses
	// DefaultScanMemBudgetBytes; a negative value disables the runtime heap
	// check (used by tests and benchmarks).
	MemBudgetBytes int64
	// Match decides whether a scanned record is kept. nil keeps every record.
	Match func(ScanRecord) bool
	// OnProgress is called periodically (and once at the end with Done=true)
	// from the scan goroutine.
	OnProgress func(ScanProgress)
}

// ScanProgress is a throttled progress snapshot of a streaming scan.
type ScanProgress struct {
	Scanned      int64 `json:"scanned"`
	Matched      int64 `json:"matched"`
	ScannedBytes int64 `json:"scanned_bytes"`
	Kept         int   `json:"kept"`
	KeptBytes    int   `json:"kept_bytes"`
	Partitions   int   `json:"partitions"`
	ElapsedMs    int64 `json:"elapsed_ms"`
	Done         bool  `json:"done"`
}

// ScanSummary is the final outcome of a streaming scan.
type ScanSummary struct {
	Topic         string `json:"topic"`
	Scanned       int64  `json:"scanned"`
	Matched       int64  `json:"matched"`
	ScannedBytes  int64  `json:"scanned_bytes"`
	Kept          int    `json:"kept"`
	KeptBytes     int    `json:"kept_bytes"`
	Partitions    int    `json:"partitions"`
	LimitReached  bool   `json:"limit_reached,omitempty"`
	KeepTruncated bool   `json:"keep_truncated,omitempty"`
	MemoryLimited bool   `json:"memory_limited,omitempty"`
	Canceled      bool   `json:"canceled,omitempty"`
	ElapsedMs     int64  `json:"elapsed_ms"`
}

// StreamScanMessages scans a topic with a bounded memory footprint and returns
// the retained matching records together with a scan summary. It uses direct
// partition assignment with no consumer group, so no offset is ever committed.
func StreamScanMessages(ctx context.Context, p ClusterProfile, req StreamRequest) ([]MessageRecord, ScanSummary, error) {
	summary := ScanSummary{Topic: strings.TrimSpace(req.Topic)}
	req.Topic = strings.TrimSpace(req.Topic)
	if req.Topic == "" {
		return nil, summary, errors.New("请选择要扫描的 Topic")
	}
	if req.Limit < 0 {
		req.Limit = 0
	}
	if req.Limit > MaxStreamScanLimit {
		req.Limit = MaxStreamScanLimit
	}
	if req.Keep <= 0 {
		req.Keep = DefaultScanKeep
	}
	if req.KeepBytes <= 0 {
		req.KeepBytes = DefaultScanKeepBytes
	}
	if req.MemBudgetBytes == 0 {
		req.MemBudgetBytes = DefaultScanMemBudgetBytes
	}
	pollTimeout := time.Duration(req.TimeoutMs) * time.Millisecond
	if pollTimeout <= 0 {
		pollTimeout = 10 * time.Second
	}
	p.Normalize()
	if problems := p.Validate(); len(problems) > 0 {
		return nil, summary, errors.New(problems[0])
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		debugf("scan", "StreamScanMessages BuildClient error: %v", err)
		return nil, summary, err
	}
	defer cl.Close()

	started := time.Now()
	records, sum, err := streamScanWithClient(ctx, cl, req, pollTimeout, started)
	if err != nil {
		debugf("scan", "StreamScanMessages topic=%q error: %v", req.Topic, err)
	} else {
		debugf("scan", "StreamScanMessages topic=%q ok scanned=%d matched=%d kept=%d bytes=%d elapsed=%dms",
			req.Topic, sum.Scanned, sum.Matched, sum.Kept, sum.ScannedBytes, sum.ElapsedMs)
	}
	return records, sum, err
}

func streamScanWithClient(ctx context.Context, cl *kgo.Client, req StreamRequest, pollTimeout time.Duration, started time.Time) ([]MessageRecord, ScanSummary, error) {
	summary := ScanSummary{Topic: req.Topic}
	adm := kadm.NewClient(cl)
	details, err := adm.ListTopics(ctx, req.Topic)
	if err != nil {
		return nil, summary, errors.New(FriendlyError(err))
	}
	td, ok := details[req.Topic]
	if !ok {
		return nil, summary, fmt.Errorf("Topic %q 不存在", req.Topic)
	}
	if td.Err != nil {
		return nil, summary, errors.New(FriendlyError(td.Err))
	}
	var partitions []int32
	for _, pd := range td.Partitions.Sorted() {
		if req.Partition >= 0 && pd.Partition != req.Partition {
			continue
		}
		partitions = append(partitions, pd.Partition)
	}
	if len(partitions) == 0 {
		if req.Partition >= 0 {
			return nil, summary, fmt.Errorf("Topic %q 不存在分区 %d", req.Topic, req.Partition)
		}
		return nil, summary, nil
	}
	summary.Partitions = len(partitions)

	starts, err := listOffsetsCompat(ctx, cl, -2, req.Topic)
	if err != nil {
		return nil, summary, errors.New(FriendlyError(err))
	}
	ends, err := listOffsetsCompat(ctx, cl, -1, req.Topic)
	if err != nil {
		return nil, summary, errors.New(FriendlyError(err))
	}
	partStart := map[int32]int64{}
	partEnd := map[int32]int64{}
	begin := map[int32]int64{}
	offsetErrs := map[int32]error{}
	resolve := func(part int32) {
		start, end, offErr := offsetRangeChecked(starts, ends, req.Topic, part)
		partStart[part], partEnd[part] = start, end
		if offErr != nil {
			offsetErrs[part] = offErr
		}
	}
	switch req.Start {
	case StartTimestamp:
		tsList, terr := listOffsetsCompat(ctx, cl, req.TimestampMs, req.Topic)
		if terr != nil {
			return nil, summary, errors.New(FriendlyError(terr))
		}
		for _, part := range partitions {
			resolve(part)
			lo, ok := tsList.Lookup(req.Topic, part)
			start, end := partStart[part], partEnd[part]
			switch {
			case !ok:
				offsetErrs[part] = fmt.Errorf("分区 %d 未返回时间戳 Offset", part)
				begin[part] = end
			case lo.Err != nil:
				offsetErrs[part] = fmt.Errorf("分区 %d 按时间戳查询 Offset 失败：%w", part, lo.Err)
				begin[part] = end
			case lo.Offset >= 0:
				begin[part] = clampOffset(lo.Offset, start, end)
			default:
				begin[part] = end
			}
		}
	case StartOffset:
		for _, part := range partitions {
			resolve(part)
			begin[part] = clampOffset(req.Offset, partStart[part], partEnd[part])
		}
	case StartEarliest:
		for _, part := range partitions {
			resolve(part)
			begin[part] = partStart[part]
		}
	default: // StartLatest
		for _, part := range partitions {
			resolve(part)
			b := partStart[part]
			if req.Limit > 0 {
				b = partEnd[part] - int64(req.Limit)
				if b < partStart[part] {
					b = partStart[part]
				}
			}
			begin[part] = b
		}
	}

	consume := map[string]map[int32]kgo.Offset{req.Topic: {}}
	var failedParts []int32
	empty := true
	for _, part := range partitions {
		if offErr := offsetErrs[part]; offErr != nil {
			failedParts = append(failedParts, part)
		} else if begin[part] < partEnd[part] {
			empty = false
		}
		consume[req.Topic][part] = kgo.NewOffset().At(begin[part])
	}
	if empty && len(failedParts) > 0 {
		return nil, summary, fmt.Errorf("读取 Topic %q 的 %d/%d 个分区 Offset 失败：%s",
			req.Topic, len(failedParts), len(partitions), FriendlyError(offsetErrs[failedParts[0]]))
	}
	if empty {
		summary.ElapsedMs = time.Since(started).Milliseconds()
		if req.OnProgress != nil {
			req.OnProgress(ScanProgress{Partitions: len(partitions), ElapsedMs: summary.ElapsedMs, Done: true})
		}
		return nil, summary, nil
	}
	cl.AddConsumePartitions(consume)

	// finished tracks the highest offset+1 observed per partition; a partition
	// is complete once it reaches its end offset. Records beyond the requested
	// Limit are ignored and stop the scan.
	seen := map[int32]int64{}
	done := func() bool {
		for _, part := range partitions {
			if _, bad := offsetErrs[part]; bad {
				continue
			}
			if begin[part] >= partEnd[part] {
				continue
			}
			if seen[part] < partEnd[part] {
				return false
			}
		}
		return true
	}

	var kept []MessageRecord
	var keptBytes int
	keepTruncated := false
	limitReached := false
	memoryLimited := false
	canceled := false
	timedOut := false
	var firstErr error
	lastReport := time.Now()
	lastMemCheck := int64(0)

	report := func(force bool) {
		if req.OnProgress == nil {
			return
		}
		if !force && time.Since(lastReport) < 120*time.Millisecond {
			return
		}
		lastReport = time.Now()
		req.OnProgress(ScanProgress{
			Scanned: summary.Scanned, Matched: summary.Matched, ScannedBytes: summary.ScannedBytes,
			Kept: len(kept), KeptBytes: keptBytes, Partitions: len(partitions),
			ElapsedMs: time.Since(started).Milliseconds(),
		})
	}

	pollStart := time.Now()
	for !done() {
		if req.Limit > 0 && summary.Scanned >= int64(req.Limit) {
			limitReached = true
			break
		}
		if ctx.Err() != nil {
			canceled = true
			break
		}
		pollCtx, cancel := context.WithTimeout(ctx, pollTimeout)
		fetches := cl.PollFetches(pollCtx)
		pollErr := pollCtx.Err()
		cancel()
		if ctx.Err() != nil {
			canceled = true
			break
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				if fe.Err == context.Canceled || fe.Err == context.DeadlineExceeded {
					continue
				}
				if firstErr == nil {
					firstErr = fe.Err
				}
			}
		}
		got := 0
		stop := false
		fetches.EachRecord(func(r *kgo.Record) {
			if stop {
				return
			}
			if req.Limit > 0 && summary.Scanned >= int64(req.Limit) {
				limitReached = true
				stop = true
				return
			}
			got++
			summary.Scanned++
			summary.ScannedBytes += int64(len(r.Key) + len(r.Value))
			if end := r.Offset + 1; end > seen[r.Partition] {
				seen[r.Partition] = end
			}
			matched := true
			if req.Match != nil {
				var headers []MessageHeader
				if len(r.Headers) > 0 {
					headers = make([]MessageHeader, len(r.Headers))
					for i, h := range r.Headers {
						headers[i] = MessageHeader{Key: h.Key, Value: h.Value}
					}
				}
				matched = req.Match(ScanRecord{
					Topic: r.Topic, Partition: r.Partition, Offset: r.Offset,
					Timestamp: r.Timestamp.UnixMilli(),
					Key:       r.Key, Value: r.Value, Headers: headers,
					KeySize: len(r.Key), ValueSize: len(r.Value), Tombstone: len(r.Value) == 0,
				})
			}
			if !matched {
				return
			}
			summary.Matched++
			if len(kept) >= req.Keep {
				keepTruncated = true
				return
			}
			m := recordToMessage(r, partStart[r.Partition], partEnd[r.Partition])
			size := MessageRetainedBytes(m)
			if keptBytes+size > req.KeepBytes && len(kept) > 0 {
				keepTruncated = true
				return
			}
			kept = append(kept, m)
			keptBytes += size
		})
		// Memory guard: stop early when the live heap exceeds the budget
		// instead of risking unbounded growth on huge payloads.
		if req.MemBudgetBytes > 0 && summary.Scanned-lastMemCheck >= scanMemCheckEvery {
			lastMemCheck = summary.Scanned
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			if int64(ms.HeapAlloc) > req.MemBudgetBytes {
				memoryLimited = true
				stop = true
			}
		}
		report(false)
		if stop || limitReached || memoryLimited {
			break
		}
		if got == 0 && firstErr != nil {
			break
		}
		if got == 0 && pollErr != nil {
			timedOut = true
			break
		}
	}

	summary.Kept = len(kept)
	summary.KeptBytes = keptBytes
	summary.LimitReached = limitReached
	summary.KeepTruncated = keepTruncated
	summary.MemoryLimited = memoryLimited
	summary.Canceled = canceled
	summary.ElapsedMs = time.Since(started).Milliseconds()

	if len(kept) == 0 && firstErr != nil {
		return nil, summary, errors.New(FriendlyError(firstErr))
	}
	if len(kept) == 0 && timedOut && summary.Scanned == 0 {
		debugf("scan", "StreamScanMessages topic=%q poll timeout after %s (partitions=%d)", req.Topic, time.Since(pollStart).Round(time.Millisecond), len(partitions))
		return nil, summary, fmt.Errorf("等待 %s 未收到 Topic %q 的任何消息：分区存在可读区间，但 Broker 未返回数据（可能网络/Leader 异常、请求超时过短或数据已被清理）",
			pollTimeout, req.Topic)
	}
	sort.SliceStable(kept, func(i, j int) bool {
		if kept[i].Partition != kept[j].Partition {
			return kept[i].Partition < kept[j].Partition
		}
		return kept[i].Offset < kept[j].Offset
	})
	if req.OnProgress != nil {
		req.OnProgress(ScanProgress{
			Scanned: summary.Scanned, Matched: summary.Matched, ScannedBytes: summary.ScannedBytes,
			Kept: len(kept), KeptBytes: keptBytes, Partitions: len(partitions),
			ElapsedMs: summary.ElapsedMs, Done: true,
		})
	}
	return kept, summary, nil
}
