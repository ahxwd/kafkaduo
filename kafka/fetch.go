// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// StartMode selects where a read-only message preview starts.
type StartMode string

const (
	// StartLatest shows the most recent Limit messages ending at the log end
	// offset (start = max(startOffset, endOffset - Limit) per partition).
	StartLatest StartMode = "latest"
	// StartEarliest starts at the log start offset and reads forward.
	StartEarliest StartMode = "earliest"
	// StartOffset starts at an explicit offset.
	StartOffset StartMode = "offset"
	// StartTimestamp resolves the first offset at or after a timestamp.
	StartTimestamp StartMode = "timestamp"
)

// MaxFetchLimit is the hard cap on how many records one fetch / scan may
// examine and return. The UI validates against it, the state layer clamps
// stored values to it and the protocol layer enforces it defensively.
const MaxFetchLimit = 100000

// MaxPreviewBytes bounds the raw payload bytes a single read-only preview or
// scan retains in memory (48 MiB). The 100000-record count cap alone would
// allow hundreds of MiB for large payloads; this byte budget bounds the
// retained window as well. Latest keeps the newest matching records within the
// budget; the other start modes keep the oldest and stop once the next record
// would exceed it. A single oversized record is still returned alone.
const MaxPreviewBytes = 48 << 20

// FetchRequest describes a read-only peek or scan over a topic.
type FetchRequest struct {
	Topic       string    `json:"topic"`
	Partition   int32     `json:"partition"` // -1 means every partition
	Start       StartMode `json:"start"`
	Offset      int64     `json:"offset,omitempty"`
	TimestampMs int64     `json:"timestamp_ms,omitempty"`
	Limit       int       `json:"limit"`
	TimeoutMs   int       `json:"timeout_ms,omitempty"`
	// Match decides whether a record is retained and counted as a match. nil
	// keeps every record. It receives a zero-copy view whose byte slices alias
	// the client's fetch buffers and are only valid inside the callback.
	Match func(ScanRecord) bool `json:"-"`
	// OnProgress receives throttled progress snapshots while the fetch runs
	// and one final snapshot with Done=true. It is called from the fetch
	// goroutine and must marshal to the UI thread itself.
	OnProgress func(ScanProgress) `json:"-"`
}

// ScanRecord is a zero-copy view of one record during a fetch scan. Its byte
// slices alias the Kafka client's fetch buffers and are only valid inside the
// Match callback; matching must not retain them.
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

// ScanProgress is a throttled progress snapshot of a fetch scan.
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

// ScanSummary is the final outcome of a fetch / scan. It is also kept for
// plain previews so the UI can show scanned / matched / retained statistics
// and truncation hints without maintaining a second result model.
type ScanSummary struct {
	Topic        string `json:"topic"`
	Scanned      int64  `json:"scanned"`
	Matched      int64  `json:"matched"`
	ScannedBytes int64  `json:"scanned_bytes"`
	Kept         int    `json:"kept"`
	KeptBytes    int    `json:"kept_bytes"`
	Partitions   int    `json:"partitions"`
	LimitReached bool   `json:"limit_reached,omitempty"`
	// LatestWindowed distinguishes the normal Latest mode window (newest N
	// records ending at the log end) from a scan that stopped at the limit.
	LatestWindowed bool  `json:"latest_windowed,omitempty"`
	KeepTruncated  bool  `json:"keep_truncated,omitempty"`
	Canceled       bool  `json:"canceled,omitempty"`
	ElapsedMs      int64 `json:"elapsed_ms"`
}

// MessageHeader is one Kafka record header.
type MessageHeader struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

// MessageRecord is one fetched record with raw bytes preserved for decoding.
// Only lightweight preview strings live in the list model; full decoding
// (JSON / XML / Auto multi-layer decoding) is produced on demand by the
// detail inspector instead of being stored per record.
type MessageRecord struct {
	Topic      string          `json:"topic"`
	Partition  int32           `json:"partition"`
	Offset     int64           `json:"offset"`
	Timestamp  int64           `json:"timestamp_ms"`
	Key        []byte          `json:"key"`
	Value      []byte          `json:"value"`
	Headers    []MessageHeader `json:"headers,omitempty"`
	KeySize    int             `json:"key_size"`
	ValueSize  int             `json:"value_size"`
	Tombstone  bool            `json:"tombstone"`
	KeyPreview string          `json:"key_preview"`
	ValPreview string          `json:"value_preview"`
	// PartitionStart / PartitionEnd are the partition watermarks observed
	// when the fetch started, handy for context in the detail panel.
	PartitionStart int64 `json:"partition_start"`
	PartitionEnd   int64 `json:"partition_end"`
}

// MessageRetainedBytes estimates the heap bytes retained by one converted
// record, including raw payload copies, preview strings and per-record
// overhead. It is used to bound in-memory preview and live-tail windows.
func MessageRetainedBytes(m MessageRecord) int {
	const fixedOverhead = 200 // struct fields, slice headers and allocation padding
	n := fixedOverhead + len(m.Key) + len(m.Value) + len(m.KeyPreview) + len(m.ValPreview)
	for i := range m.Headers {
		n += len(m.Headers[i].Key) + len(m.Headers[i].Value) + 48
	}
	return n
}

// FetchMessages performs a read-only preview / scan. It uses direct partition
// assignment with no consumer group, so no group offset is ever committed or
// modified. It returns the retained records sorted by partition then offset.
func FetchMessages(ctx context.Context, p ClusterProfile, req FetchRequest) ([]MessageRecord, error) {
	msgs, _, err := FetchMessagesDetailed(ctx, p, req)
	return msgs, err
}

// prepareFetchRequest normalizes and validates a fetch request, returning
// the clamped request, an initialized summary and the poll timeout.
func prepareFetchRequest(p ClusterProfile, req FetchRequest) (FetchRequest, ScanSummary, time.Duration, error) {
	summary := ScanSummary{Topic: strings.TrimSpace(req.Topic)}
	req.Topic = strings.TrimSpace(req.Topic)
	if req.Topic == "" {
		return req, summary, 0, errors.New("请选择要浏览的 Topic")
	}
	req.Limit = clampFetchLimit(req.Limit)
	timeout := time.Duration(req.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	p.Normalize()
	if problems := p.Validate(); len(problems) > 0 {
		return req, summary, timeout, errors.New(problems[0])
	}
	return req, summary, timeout, nil
}

// FetchMessagesDetailed is FetchMessages plus the scan summary (examined,
// matched and retained counts, truncation and cancellation flags).
func FetchMessagesDetailed(ctx context.Context, p ClusterProfile, req FetchRequest) ([]MessageRecord, ScanSummary, error) {
	prepared, summary, timeout, verr := prepareFetchRequest(p, req)
	if verr != nil {
		return nil, summary, verr
	}
	req = prepared

	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		debugf("fetch", "FetchMessages BuildClient error: %v", err)
		return nil, summary, err
	}
	defer cl.Close()
	return fetchMessagesWithPreparedClient(ctx, cl, req, summary, timeout)
}

// FetchMessagesDetailedWithClient runs a preview / scan on an already
// connected client (for example a ProfileRuntime session client) so repeated
// fetches skip the TCP/TLS/SASL handshake. The client is borrowed for the
// duration of the call and is NOT closed here; callers must keep it alive and
// must not run another direct-partition consumption on the same client at the
// same time.
func FetchMessagesDetailedWithClient(ctx context.Context, cl *kgo.Client, p ClusterProfile, req FetchRequest) ([]MessageRecord, ScanSummary, error) {
	prepared, summary, timeout, verr := prepareFetchRequest(p, req)
	if verr != nil {
		return nil, summary, verr
	}
	if cl == nil {
		return FetchMessagesDetailed(ctx, p, prepared)
	}
	return fetchMessagesWithPreparedClient(ctx, cl, prepared, summary, timeout)
}

func fetchMessagesWithPreparedClient(ctx context.Context, cl *kgo.Client, req FetchRequest, summary ScanSummary, timeout time.Duration) ([]MessageRecord, ScanSummary, error) {
	started := time.Now()
	msgs, sum, err := fetchWithClient(ctx, cl, req, timeout, MaxPreviewBytes, started)
	if err != nil && ctx.Err() != nil {
		// A canceled context is a normal stop, not a failure: return the
		// partial summary marked Canceled so callers can keep partial results.
		sum.Canceled = true
		sum.ElapsedMs = time.Since(started).Milliseconds()
		if req.OnProgress != nil {
			req.OnProgress(ScanProgress{
				Scanned: sum.Scanned, Matched: sum.Matched, ScannedBytes: sum.ScannedBytes,
				Kept: sum.Kept, KeptBytes: sum.KeptBytes, Partitions: sum.Partitions,
				ElapsedMs: sum.ElapsedMs, Done: true,
			})
		}
		debugf("fetch", "FetchMessages topic=%q canceled: scanned=%d kept=%d", req.Topic, sum.Scanned, sum.Kept)
		return nil, sum, nil
	}
	if err != nil {
		debugf("fetch", "FetchMessages topic=%q error: %v", req.Topic, err)
	} else {
		debugf("fetch", "FetchMessages topic=%q ok scanned=%d matched=%d kept=%d bytes=%d elapsed=%dms",
			req.Topic, sum.Scanned, sum.Matched, sum.Kept, sum.ScannedBytes, sum.ElapsedMs)
	}
	return msgs, sum, err
}

// fetchMessagesWithBudget is the single fetch implementation with an explicit
// retained-byte budget, so tests can exercise small budgets.
func fetchMessagesWithBudget(ctx context.Context, cl *kgo.Client, req FetchRequest, pollTimeout time.Duration, budget int) ([]MessageRecord, ScanSummary, error) {
	req.Limit = clampFetchLimit(req.Limit)
	return fetchWithClient(ctx, cl, req, pollTimeout, budget, time.Now())
}

// clampFetchLimit applies the default and the hard 100000-record cap.
func clampFetchLimit(limit int) int {
	if limit <= 0 {
		return 100
	}
	if limit > MaxFetchLimit {
		return MaxFetchLimit
	}
	return limit
}

func fetchWithClient(ctx context.Context, cl *kgo.Client, req FetchRequest, pollTimeout time.Duration, budget int, started time.Time) ([]MessageRecord, ScanSummary, error) {
	summary := ScanSummary{Topic: req.Topic}
	adm := kadm.NewClient(cl)

	// Discover partitions.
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

	// Resolve per-partition start offsets. Per-partition ListOffsets errors
	// (authorization, leader/epoch issues, etc.) must not be mistaken for an
	// empty partition: they are recorded and surfaced below.
	begin := map[int32]int64{}
	partStart := map[int32]int64{}
	partEnd := map[int32]int64{}
	offsetErrs := map[int32]error{}
	resolveRange := func(part int32) {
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
			resolveRange(part)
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
				begin[part] = end // nothing at or after that timestamp
			}
		}
	case StartOffset:
		for _, part := range partitions {
			resolveRange(part)
			begin[part] = clampOffset(req.Offset, partStart[part], partEnd[part])
		}
	case StartEarliest:
		for _, part := range partitions {
			resolveRange(part)
			begin[part] = partStart[part]
		}
	default: // StartLatest
		for _, part := range partitions {
			resolveRange(part)
			b := partEnd[part] - int64(req.Limit)
			if b < partStart[part] {
				b = partStart[part]
			}
			begin[part] = b
		}
	}

	consume := map[string]map[int32]kgo.Offset{req.Topic: {}}
	empty := true
	latestWindowed := false
	var failedParts []int32
	for _, part := range partitions {
		line := fmt.Sprintf("FetchMessages range topic=%q partition=%d start=%d end=%d begin=%d",
			req.Topic, part, partStart[part], partEnd[part], begin[part])
		if offErr := offsetErrs[part]; offErr != nil {
			failedParts = append(failedParts, part)
			line += fmt.Sprintf(" offsetErr=%v", offErr)
		} else if begin[part] < partEnd[part] {
			empty = false
		}
		if req.Start == StartLatest && begin[part] > partStart[part] {
			latestWindowed = true
		}
		debugf("fetch", "%s", line)
		consume[req.Topic][part] = kgo.NewOffset().At(begin[part])
	}
	if empty && len(failedParts) > 0 {
		// Do not report "no messages" when the offsets could not actually be
		// read: surface the underlying ListOffsets error instead.
		return nil, summary, fmt.Errorf("读取 Topic %q 的 %d/%d 个分区 Offset 失败：%s",
			req.Topic, len(failedParts), len(partitions), FriendlyError(offsetErrs[failedParts[0]]))
	}
	if empty {
		summary.ElapsedMs = time.Since(started).Milliseconds()
		debugf("fetch", "FetchMessages topic=%q empty: all %d partitions have begin>=end", req.Topic, len(partitions))
		if req.OnProgress != nil {
			req.OnProgress(ScanProgress{Partitions: len(partitions), ElapsedMs: summary.ElapsedMs, Done: true})
		}
		return nil, summary, nil
	}
	// A reused session client may still carry assignments from a previous
	// preview/scan. Purge those first so this scan starts from fresh requested
	// offsets and never sees stale buffered records from another topic.
	if stale := cl.GetConsumeTopics(); len(stale) > 0 {
		cl.PurgeTopicsFromConsuming(stale...)
	}
	cl.AddConsumePartitions(consume)

	// Latest keeps the newest Limit records across all partitions: candidates
	// are held per partition (in offset order) and the globally oldest front is
	// evicted whenever the byte budget is exceeded, then the global newest
	// Limit records are returned. The other start modes scan forward in poll
	// order, stop after examining Limit records and keep the oldest records
	// until the byte budget would be exceeded.
	keepNewest := req.Start == StartLatest
	seen := map[int32]int64{}
	perPart := map[int32]int{}
	partDone := func(part int32) bool {
		if _, bad := offsetErrs[part]; bad {
			return true
		}
		if begin[part] >= partEnd[part] {
			return true
		}
		if keepNewest && perPart[part] >= req.Limit {
			return true
		}
		return seen[part] >= partEnd[part]
	}
	done := func() bool {
		for _, part := range partitions {
			if !partDone(part) {
				return false
			}
		}
		return true
	}

	var records []MessageRecord
	var latestByPart map[int32][]MessageRecord
	latestBytes, latestCount := 0, 0
	usedBytes := 0
	keepTruncated := false
	limitReached := false
	canceled := false
	timedOut := false
	trimmedByLimit := false
	var firstErr error
	lastReport := time.Now()

	evictOldest := func() {
		oldestPart := int32(-1)
		var oldest MessageRecord
		for part, list := range latestByPart {
			if len(list) == 0 {
				continue
			}
			m := list[0]
			if oldestPart < 0 || m.Timestamp < oldest.Timestamp ||
				(m.Timestamp == oldest.Timestamp && (m.Partition < oldest.Partition ||
					(m.Partition == oldest.Partition && m.Offset < oldest.Offset))) {
				oldestPart, oldest = part, m
			}
		}
		if oldestPart < 0 {
			return
		}
		list := latestByPart[oldestPart]
		latestBytes -= MessageRetainedBytes(list[0])
		latestCount--
		list[0] = MessageRecord{} // release payload before dropping the slot
		latestByPart[oldestPart] = list[1:]
	}

	report := func(force bool) {
		if req.OnProgress == nil {
			return
		}
		if !force && time.Since(lastReport) < 120*time.Millisecond {
			return
		}
		lastReport = time.Now()
		kept, keptBytes := len(records), usedBytes
		if keepNewest {
			kept, keptBytes = latestCount, latestBytes
		}
		req.OnProgress(ScanProgress{
			Scanned: summary.Scanned, Matched: summary.Matched, ScannedBytes: summary.ScannedBytes,
			Kept: kept, KeptBytes: keptBytes, Partitions: len(partitions),
			ElapsedMs: time.Since(started).Milliseconds(),
		})
	}

	pollStart := time.Now()
	for !done() {
		if !keepNewest && req.Limit > 0 && summary.Scanned >= int64(req.Limit) {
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
		// Reused header view for Match: the callback must not retain it, so
		// matching does not allocate a header slice per scanned record.
		var headerScratch []MessageHeader
		fetches.EachRecord(func(r *kgo.Record) {
			if stop {
				return
			}
			if ctx.Err() != nil {
				canceled = true
				stop = true
				return
			}
			if !keepNewest && req.Limit > 0 && summary.Scanned >= int64(req.Limit) {
				limitReached = true
				stop = true
				return
			}
			if keepNewest && perPart[r.Partition] >= req.Limit {
				return
			}
			perPart[r.Partition]++
			got++
			summary.Scanned++
			summary.ScannedBytes += int64(len(r.Key) + len(r.Value))
			if end := r.Offset + 1; end > seen[r.Partition] {
				seen[r.Partition] = end
			}
			if req.Match != nil {
				var headers []MessageHeader
				if len(r.Headers) > 0 {
					if cap(headerScratch) < len(r.Headers) {
						headerScratch = make([]MessageHeader, len(r.Headers))
					} else {
						headerScratch = headerScratch[:len(r.Headers)]
					}
					for i, h := range r.Headers {
						headerScratch[i] = MessageHeader{Key: h.Key, Value: h.Value}
					}
					headers = headerScratch
				}
				if !req.Match(ScanRecord{
					Topic: r.Topic, Partition: r.Partition, Offset: r.Offset,
					Timestamp: r.Timestamp.UnixMilli(),
					Key:       r.Key, Value: r.Value, Headers: headers,
					KeySize: len(r.Key), ValueSize: len(r.Value), Tombstone: len(r.Value) == 0,
				}) {
					return
				}
			}
			summary.Matched++
			m := recordToMessage(r, partStart[r.Partition], partEnd[r.Partition])
			size := MessageRetainedBytes(m)
			if keepNewest {
				if latestByPart == nil {
					latestByPart = map[int32][]MessageRecord{}
				}
				latestByPart[r.Partition] = append(latestByPart[r.Partition], m)
				latestBytes += size
				latestCount++
				// Keep at least one record so a single oversized record is
				// still visible instead of an empty preview.
				for budget > 0 && latestBytes > budget && latestCount > 1 {
					keepTruncated = true
					evictOldest()
				}
				return
			}
			if budget > 0 && usedBytes > 0 && usedBytes+size > budget {
				keepTruncated = true
				stop = true
				return
			}
			usedBytes += size
			records = append(records, m)
		})
		report(false)
		if stop {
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

	recordsOut := records
	keptBytes := usedBytes
	if keepNewest {
		total := 0
		for _, list := range latestByPart {
			total += len(list)
		}
		recordsOut = make([]MessageRecord, 0, total)
		for _, part := range partitions {
			recordsOut = append(recordsOut, latestByPart[part]...)
		}
		// Apply the global Limit: keep the newest records across partitions.
		if req.Limit > 0 && len(recordsOut) > req.Limit {
			sort.SliceStable(recordsOut, func(i, j int) bool {
				if recordsOut[i].Timestamp != recordsOut[j].Timestamp {
					return recordsOut[i].Timestamp < recordsOut[j].Timestamp
				}
				if recordsOut[i].Partition != recordsOut[j].Partition {
					return recordsOut[i].Partition < recordsOut[j].Partition
				}
				return recordsOut[i].Offset < recordsOut[j].Offset
			})
			recordsOut = recordsOut[len(recordsOut)-req.Limit:]
			trimmedByLimit = true
		}
		if latestWindowed || trimmedByLimit {
			limitReached = true
			summary.LatestWindowed = true
		}
		keptBytes = 0
		for i := range recordsOut {
			keptBytes += MessageRetainedBytes(recordsOut[i])
		}
	}

	summary.Kept = len(recordsOut)
	summary.KeptBytes = keptBytes
	summary.LimitReached = limitReached
	summary.KeepTruncated = keepTruncated
	summary.Canceled = canceled
	summary.ElapsedMs = time.Since(started).Milliseconds()

	if len(recordsOut) == 0 && firstErr != nil && !canceled {
		return nil, summary, errors.New(FriendlyError(firstErr))
	}
	if len(recordsOut) == 0 && timedOut && summary.Scanned == 0 && !canceled {
		debugf("fetch", "FetchMessages topic=%q poll timeout after %s (partitions=%d, collected=0)", req.Topic, time.Since(pollStart).Round(time.Millisecond), len(partitions))
		return nil, summary, fmt.Errorf("等待 %s 未收到 Topic %q 的任何消息：分区存在可读区间，但 Broker 未返回数据（可能网络/Leader 异常、请求超时过短或数据已被清理）",
			pollTimeout, req.Topic)
	}
	if keepTruncated {
		debugf("fetch", "FetchMessages topic=%q limited by preview byte budget %d (kept=%d)", req.Topic, budget, len(recordsOut))
	}
	sort.SliceStable(recordsOut, func(i, j int) bool {
		if recordsOut[i].Partition != recordsOut[j].Partition {
			return recordsOut[i].Partition < recordsOut[j].Partition
		}
		return recordsOut[i].Offset < recordsOut[j].Offset
	})
	if req.OnProgress != nil {
		req.OnProgress(ScanProgress{
			Scanned: summary.Scanned, Matched: summary.Matched, ScannedBytes: summary.ScannedBytes,
			Kept: summary.Kept, KeptBytes: summary.KeptBytes, Partitions: len(partitions),
			ElapsedMs: summary.ElapsedMs, Done: true,
		})
	}
	return recordsOut, summary, nil
}

// recordToMessage converts one franz-go record into the UI-facing record,
// copying all byte slices so the client is free to reuse its buffers.
func recordToMessage(r *kgo.Record, partStart, partEnd int64) MessageRecord {
	rec := MessageRecord{
		Topic:          r.Topic,
		Partition:      r.Partition,
		Offset:         r.Offset,
		Timestamp:      r.Timestamp.UnixMilli(),
		Key:            append([]byte(nil), r.Key...),
		Value:          append([]byte(nil), r.Value...),
		KeySize:        len(r.Key),
		ValueSize:      len(r.Value),
		Tombstone:      len(r.Value) == 0,
		PartitionStart: partStart,
		PartitionEnd:   partEnd,
	}
	for _, h := range r.Headers {
		rec.Headers = append(rec.Headers, MessageHeader{Key: h.Key, Value: append([]byte(nil), h.Value...)})
	}
	rec.KeyPreview = PreviewBytes(rec.Key, 64)
	rec.ValPreview = PreviewBytes(rec.Value, 120)
	return rec
}
