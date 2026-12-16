package kafka

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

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

// FetchRequest describes a read-only peek over a topic.
type FetchRequest struct {
	Topic       string    `json:"topic"`
	Partition   int32     `json:"partition"` // -1 means every partition
	Start       StartMode `json:"start"`
	Offset      int64     `json:"offset,omitempty"`
	TimestampMs int64     `json:"timestamp_ms,omitempty"`
	Limit       int       `json:"limit"`
	TimeoutMs   int       `json:"timeout_ms,omitempty"`
}

// MessageHeader is one Kafka record header.
type MessageHeader struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

// MessageRecord is one fetched record with raw bytes preserved for decoding.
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

// FetchMessages performs a read-only preview. It uses direct partition
// assignment with no consumer group, so no group offset is ever committed or
// modified. It returns the records sorted by partition then offset.
func FetchMessages(ctx context.Context, p ClusterProfile, req FetchRequest) ([]MessageRecord, error) {
	req.Topic = strings.TrimSpace(req.Topic)
	if req.Topic == "" {
		return nil, errors.New("请选择要浏览的 Topic")
	}
	if req.Limit <= 0 {
		req.Limit = 100
	}
	if req.Limit > 2000 {
		req.Limit = 2000
	}
	timeout := time.Duration(req.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	p.Normalize()
	if problems := p.Validate(); len(problems) > 0 {
		return nil, errors.New(problems[0])
	}

	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return nil, err
	}
	defer cl.Close()

	cctx, cancel := withTimeout(ctx, timeout+15*time.Second)
	defer cancel()
	return fetchMessagesWithClient(cctx, cl, req, timeout)
}

func fetchMessagesWithClient(ctx context.Context, cl *kgo.Client, req FetchRequest, pollTimeout time.Duration) ([]MessageRecord, error) {
	adm := kadm.NewClient(cl)

	// Discover partitions.
	details, err := adm.ListTopics(ctx, req.Topic)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	td, ok := details[req.Topic]
	if !ok {
		return nil, fmt.Errorf("Topic %q 不存在", req.Topic)
	}
	if td.Err != nil {
		return nil, errors.New(FriendlyError(td.Err))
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
			return nil, fmt.Errorf("Topic %q 不存在分区 %d", req.Topic, req.Partition)
		}
		return nil, nil
	}

	starts, err := adm.ListStartOffsets(ctx, req.Topic)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	ends, err := adm.ListEndOffsets(ctx, req.Topic)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}

	// Resolve per-partition start offsets.
	begin := map[int32]int64{}
	partStart := map[int32]int64{}
	partEnd := map[int32]int64{}
	switch req.Start {
	case StartTimestamp:
		tsList, err := adm.ListOffsetsAfterMilli(ctx, req.TimestampMs, req.Topic)
		if err != nil {
			return nil, errors.New(FriendlyError(err))
		}
		for _, part := range partitions {
			lo, ok := tsList.Lookup(req.Topic, part)
			start, end := int64(0), int64(0)
			if s, ok2 := starts.Lookup(req.Topic, part); ok2 && s.Err == nil {
				start = s.Offset
			}
			if e, ok2 := ends.Lookup(req.Topic, part); ok2 && e.Err == nil {
				end = e.Offset
			}
			partStart[part], partEnd[part] = start, end
			if ok && lo.Err == nil && lo.Offset >= 0 {
				begin[part] = clampOffset(lo.Offset, start, end)
			} else {
				begin[part] = end // nothing at or after that timestamp
			}
		}
	case StartOffset:
		for _, part := range partitions {
			start, end := offsetRange(starts, ends, req.Topic, part)
			partStart[part], partEnd[part] = start, end
			begin[part] = clampOffset(req.Offset, start, end)
		}
	case StartEarliest:
		for _, part := range partitions {
			start, end := offsetRange(starts, ends, req.Topic, part)
			partStart[part], partEnd[part] = start, end
			begin[part] = start
		}
	default: // StartLatest
		for _, part := range partitions {
			start, end := offsetRange(starts, ends, req.Topic, part)
			partStart[part], partEnd[part] = start, end
			b := end - int64(req.Limit)
			if b < start {
				b = start
			}
			begin[part] = b
		}
	}

	consume := map[string]map[int32]kgo.Offset{req.Topic: {}}
	empty := true
	for _, part := range partitions {
		if begin[part] < partEnd[part] {
			empty = false
		}
		consume[req.Topic][part] = kgo.NewOffset().At(begin[part])
	}
	if empty {
		return nil, nil
	}
	cl.AddConsumePartitions(consume)

	pollCtx, cancel := context.WithTimeout(ctx, pollTimeout)
	defer cancel()

	// Collect up to Limit candidate records per partition, stopping once every
	// partition has either delivered Limit records or reached its end offset.
	// The global Limit is applied afterwards so "Latest N" really means the N
	// most recent records across the selected partitions.
	perPart := map[int32]int{}
	collected := 0
	maxTotal := req.Limit * len(partitions)
	done := func() bool {
		for _, part := range partitions {
			need := partEnd[part] - begin[part]
			if need > 0 && perPart[part] < req.Limit && int64(perPart[part]) < need {
				return false
			}
		}
		return true
	}

	var records []MessageRecord
	var firstErr error
	for !done() && collected < maxTotal {
		fetches := cl.PollFetches(pollCtx)
		if pollCtx.Err() != nil {
			// Our own poll window elapsed; that is not an error.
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
		fetches.EachRecord(func(r *kgo.Record) {
			if perPart[r.Partition] >= req.Limit {
				return
			}
			perPart[r.Partition]++
			collected++
			got++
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
				PartitionStart: partStart[r.Partition],
				PartitionEnd:   partEnd[r.Partition],
			}
			for _, h := range r.Headers {
				rec.Headers = append(rec.Headers, MessageHeader{Key: h.Key, Value: append([]byte(nil), h.Value...)})
			}
			rec.KeyPreview = PreviewBytes(rec.Key, 64)
			rec.ValPreview = PreviewBytes(rec.Value, 120)
			records = append(records, rec)
		})
		if got == 0 && firstErr != nil {
			break
		}
		if got == 0 && pollCtx.Err() != nil {
			break
		}
	}
	if len(records) == 0 && firstErr != nil {
		return nil, errors.New(FriendlyError(firstErr))
	}
	// Apply the global limit: for Latest keep the newest records, for the
	// other start modes keep the oldest ones (ordered by timestamp, then
	// partition and offset for determinism).
	if len(records) > req.Limit {
		sort.SliceStable(records, func(i, j int) bool {
			if records[i].Timestamp != records[j].Timestamp {
				return records[i].Timestamp < records[j].Timestamp
			}
			if records[i].Partition != records[j].Partition {
				return records[i].Partition < records[j].Partition
			}
			return records[i].Offset < records[j].Offset
		})
		if req.Start == StartLatest {
			records = records[len(records)-req.Limit:]
		} else {
			records = records[:req.Limit]
		}
	}
	sort.SliceStable(records, func(i, j int) bool {
		if records[i].Partition != records[j].Partition {
			return records[i].Partition < records[j].Partition
		}
		return records[i].Offset < records[j].Offset
	})
	return records, nil
}

func offsetRange(starts, ends kadm.ListedOffsets, topic string, part int32) (start, end int64) {
	if lo, ok := starts.Lookup(topic, part); ok && lo.Err == nil && lo.Offset >= 0 {
		start = lo.Offset
	}
	if lo, ok := ends.Lookup(topic, part); ok && lo.Err == nil && lo.Offset >= 0 {
		end = lo.Offset
	}
	if end < start {
		end = start
	}
	return start, end
}

func clampOffset(off, start, end int64) int64 {
	if off < start {
		return start
	}
	if off > end {
		return end
	}
	return off
}

// DecodeMode selects how a message value is rendered in the detail inspector.
type DecodeMode string

const (
	DecodeText   DecodeMode = "text"
	DecodeJSON   DecodeMode = "json"
	DecodeHex    DecodeMode = "hex"
	DecodeBase64 DecodeMode = "base64"
)

// DecodeBytes renders b according to mode. Non UTF-8 data never produces
// invalid text: Text and JSON fall back to a hex dump with a notice.
func DecodeBytes(b []byte, mode DecodeMode) string {
	switch mode {
	case DecodeHex:
		return HexDump(b, 4096)
	case DecodeBase64:
		if len(b) == 0 {
			return ""
		}
		return base64.StdEncoding.EncodeToString(b)
	case DecodeJSON:
		if len(b) == 0 {
			return ""
		}
		if !utf8.Valid(b) {
			return nonUTF8Notice(b)
		}
		var v any
		if err := json.Unmarshal(b, &v); err == nil {
			if out, err := json.MarshalIndent(v, "", "  "); err == nil {
				return string(out)
			}
		}
		return string(b)
	default: // DecodeText
		if len(b) == 0 {
			return ""
		}
		if !utf8.Valid(b) {
			return nonUTF8Notice(b)
		}
		return string(b)
	}
}

func nonUTF8Notice(b []byte) string {
	return fmt.Sprintf("（非 UTF-8 二进制数据，共 %d 字节，以下为十六进制预览）\n%s", len(b), HexDump(b, 512))
}

// HexDump renders b as an offset/hex/ascii table, capped at maxBytes.
func HexDump(b []byte, maxBytes int) string {
	if len(b) == 0 {
		return ""
	}
	if maxBytes <= 0 || maxBytes > len(b) {
		maxBytes = len(b)
	}
	var sb strings.Builder
	for off := 0; off < maxBytes; off += 16 {
		end := off + 16
		if end > maxBytes {
			end = maxBytes
		}
		line := b[off:end]
		fmt.Fprintf(&sb, "%08x  ", off)
		for i := 0; i < 16; i++ {
			if i < len(line) {
				fmt.Fprintf(&sb, "%02x ", line[i])
			} else {
				sb.WriteString("   ")
			}
			if i == 7 {
				sb.WriteString(" ")
			}
		}
		sb.WriteString(" |")
		for _, c := range line {
			if c >= 32 && c < 127 {
				sb.WriteByte(c)
			} else {
				sb.WriteByte('.')
			}
		}
		sb.WriteString("|\n")
	}
	if maxBytes < len(b) {
		fmt.Fprintf(&sb, "… 其余 %d 字节已省略\n", len(b)-maxBytes)
	}
	return sb.String()
}

// PreviewBytes renders a short single-line summary of raw bytes for tables.
func PreviewBytes(b []byte, max int) string {
	if len(b) == 0 {
		return ""
	}
	if max <= 0 {
		max = 80
	}
	if !utf8.Valid(b) {
		n := len(b)
		if n > 12 {
			n = 12
		}
		return fmt.Sprintf("0x%s… (%d B)", hex.EncodeToString(b[:n]), len(b))
	}
	s := strings.Join(strings.Fields(string(b)), " ")
	r := []rune(s)
	if len(r) > max {
		return string(r[:max]) + "…"
	}
	return s
}
