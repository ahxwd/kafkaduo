package kafka

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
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
	// Keep a defensive upper bound inside the protocol layer as well; the
	// state layer already clamps to MaxFetchLimit.
	if req.Limit > 100000 {
		req.Limit = 100000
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
		debugf("fetch", "FetchMessages BuildClient error: %v", err)
		return nil, err
	}
	defer cl.Close()

	cctx, cancel := withTimeout(ctx, timeout+15*time.Second)
	defer cancel()
	debugf("fetch", "FetchMessages start topic=%q partition=%d start=%q limit=%d", req.Topic, req.Partition, req.Start, req.Limit)
	msgs, err := fetchMessagesWithClient(cctx, cl, req, timeout)
	if err != nil {
		debugf("fetch", "FetchMessages topic=%q partition=%d error: %v", req.Topic, req.Partition, err)
	} else {
		debugf("fetch", "FetchMessages topic=%q partition=%d ok rows=%d", req.Topic, req.Partition, len(msgs))
	}
	return msgs, err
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

	starts, err := listOffsetsCompat(ctx, cl, -2, req.Topic)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	ends, err := listOffsetsCompat(ctx, cl, -1, req.Topic)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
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
		tsList, err := listOffsetsCompat(ctx, cl, req.TimestampMs, req.Topic)
		if err != nil {
			return nil, errors.New(FriendlyError(err))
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
		debugf("fetch", "%s", line)
		consume[req.Topic][part] = kgo.NewOffset().At(begin[part])
	}
	if empty && len(failedParts) > 0 {
		// Do not report "no messages" when the offsets could not actually be
		// read: surface the underlying ListOffsets error instead.
		return nil, fmt.Errorf("读取 Topic %q 的 %d/%d 个分区 Offset 失败：%s",
			req.Topic, len(failedParts), len(partitions), FriendlyError(offsetErrs[failedParts[0]]))
	}
	if empty {
		debugf("fetch", "FetchMessages topic=%q empty: all %d partitions have begin>=end", req.Topic, len(partitions))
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
	pollStart := time.Now()
	timedOut := false
	for !done() && collected < maxTotal {
		fetches := cl.PollFetches(pollCtx)
		if pollCtx.Err() != nil {
			// Our own poll window elapsed; that is not an error unless we
			// have partitions with data to read and got nothing at all.
			timedOut = true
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
			records = append(records, recordToMessage(r, partStart[r.Partition], partEnd[r.Partition]))
		})
		if got == 0 && firstErr != nil {
			break
		}
		if got == 0 && pollCtx.Err() != nil {
			timedOut = true
			break
		}
	}
	if len(records) == 0 && firstErr != nil {
		return nil, errors.New(FriendlyError(firstErr))
	}
	if len(records) == 0 && timedOut {
		debugf("fetch", "FetchMessages topic=%q poll timeout after %s (partitions=%d, collected=0)", req.Topic, time.Since(pollStart).Round(time.Millisecond), len(partitions))
		return nil, fmt.Errorf("等待 %s 未收到 Topic %q 的任何消息：分区存在可读区间，但 Broker 未返回数据（可能网络/Leader 异常、请求超时过短或数据已被清理）",
			pollTimeout, req.Topic)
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

// TailStart selects where a live tail begins.
type TailStart string

const (
	// TailEnd starts at the current log end and only shows records produced
	// after tailing begins (true "live" follow).
	TailEnd TailStart = "end"
	// TailLatest is an alias kept for callers that think in terms of "latest".
	TailLatest TailStart = "latest"
)

// TailRequest describes a live follow over a topic. Partition -1 means every
// partition. Start selects the initial per-partition position.
type TailRequest struct {
	Topic     string    `json:"topic"`
	Partition int32     `json:"partition"`
	Start     TailStart `json:"start"`
}

// TailStream follows a topic live, starting at the current offsets, and
// delivers newly arriving batches to onRecords. It blocks until ctx is
// cancelled (normal stop) or a fatal error occurs. No consumer group is
// joined and no offset is ever committed. onRecords may be called from the
// polling loop; callers that touch UI signals must marshal to the UI thread.
type TailStream struct {
	cl        *kgo.Client
	req       TailRequest
	partEnd   map[int32]int64
	partStart map[int32]int64
}

// StartTailStream builds a live tail client positioned at the current offsets
// of the requested partitions. The caller owns the returned stream and must
// Close it. Records are delivered through TailStream.Poll.
func StartTailStream(ctx context.Context, p ClusterProfile, req TailRequest) (*TailStream, error) {
	req.Topic = strings.TrimSpace(req.Topic)
	if req.Topic == "" {
		return nil, errors.New("请选择要实时消费的 Topic")
	}
	p.Normalize()
	if problems := p.Validate(); len(problems) > 0 {
		return nil, errors.New(problems[0])
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		debugf("tail", "StartTailStream BuildClient error: %v", err)
		return nil, err
	}

	adm := kadm.NewClient(cl)
	debugf("tail", "StartTailStream start topic=%q partition=%d", req.Topic, req.Partition)
	details, err := adm.ListTopics(ctx, req.Topic)
	if err != nil {
		cl.Close()
		debugf("tail", "StartTailStream ListTopics topic=%q error: %v", req.Topic, err)
		return nil, errors.New(FriendlyError(err))
	}
	td, ok := details[req.Topic]
	if !ok {
		cl.Close()
		return nil, fmt.Errorf("Topic %q 不存在", req.Topic)
	}
	if td.Err != nil {
		cl.Close()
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
		cl.Close()
		if req.Partition >= 0 {
			return nil, fmt.Errorf("Topic %q 不存在分区 %d", req.Topic, req.Partition)
		}
		return nil, errors.New("Topic 没有可消费的分区")
	}

	starts, err := listOffsetsCompat(ctx, cl, -2, req.Topic)
	if err != nil {
		cl.Close()
		return nil, errors.New(FriendlyError(err))
	}
	ends, err := listOffsetsCompat(ctx, cl, -1, req.Topic)
	if err != nil {
		cl.Close()
		return nil, errors.New(FriendlyError(err))
	}

	stream := &TailStream{
		cl:        cl,
		req:       req,
		partEnd:   map[int32]int64{},
		partStart: map[int32]int64{},
	}
	consume := map[string]map[int32]kgo.Offset{req.Topic: {}}
	for _, part := range partitions {
		start, end, offErr := offsetRangeChecked(starts, ends, req.Topic, part)
		if offErr != nil {
			debugf("tail", "StartTailStream offset error topic=%q partition=%d: %v", req.Topic, part, offErr)
		}
		stream.partStart[part], stream.partEnd[part] = start, end
		// Live tail always begins at the current log end. We intentionally do
		// not look back: the user asked to follow data produced from now on.
		consume[req.Topic][part] = kgo.NewOffset().At(end)
	}
	cl.AddConsumePartitions(consume)
	return stream, nil
}

// Poll blocks until at least one record arrives or ctx is done, returning the
// freshly arrived records. It returns a nil slice (and no error) when ctx was
// cancelled, which callers treat as a normal stop.
func (t *TailStream) Poll(ctx context.Context) ([]MessageRecord, error) {
	fetches := t.cl.PollFetches(ctx)
	if ctx.Err() != nil {
		return nil, nil
	}
	var batch []MessageRecord
	fetches.EachRecord(func(r *kgo.Record) {
		batch = append(batch, recordToMessage(r, t.partStart[r.Partition], t.partEnd[r.Partition]))
	})
	for part := range t.partEnd {
		t.partEnd[part] = t.partEnd[part] + int64(countRecordsFor(batch, part))
	}
	if errs := fetches.Errors(); len(errs) > 0 {
		for _, fe := range errs {
			if fe.Err == context.Canceled || fe.Err == context.DeadlineExceeded {
				continue
			}
			if len(batch) == 0 {
				return nil, errors.New(FriendlyError(fe.Err))
			}
			break
		}
	}
	return batch, nil
}

func countRecordsFor(batch []MessageRecord, part int32) int {
	n := 0
	for _, r := range batch {
		if r.Partition == part {
			n++
		}
	}
	return n
}

// Close releases the underlying Kafka client.
func (t *TailStream) Close() {
	if t != nil && t.cl != nil {
		t.cl.Close()
	}
}

func offsetRangeChecked(starts, ends kadm.ListedOffsets, topic string, part int32) (start, end int64, err error) {
	slo, ok := starts.Lookup(topic, part)
	switch {
	case !ok:
		err = fmt.Errorf("分区 %d 未返回起始 Offset", part)
	case slo.Err != nil:
		err = fmt.Errorf("分区 %d 读取起始 Offset 失败：%w", part, slo.Err)
	case slo.Offset >= 0:
		start = slo.Offset
	}
	elo, ok := ends.Lookup(topic, part)
	switch {
	case !ok:
		if err == nil {
			err = fmt.Errorf("分区 %d 未返回结束 Offset", part)
		}
	case elo.Err != nil:
		if err == nil {
			err = fmt.Errorf("分区 %d 读取结束 Offset 失败：%w", part, elo.Err)
		}
	case elo.Offset >= 0:
		end = elo.Offset
	}
	if err != nil {
		// A range obtained from partial/failed lookups is not trustworthy:
		// return a zero-width range so callers never treat it as data.
		return 0, 0, err
	}
	if end < start {
		end = start
	}
	return start, end, nil
}

// offsetRange is the lenient variant kept for callers that only need a
// best-effort range. It never reports ListOffsets errors.
func offsetRange(starts, ends kadm.ListedOffsets, topic string, part int32) (start, end int64) {
	start, end, _ = offsetRangeChecked(starts, ends, topic, part)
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
	DecodeXML    DecodeMode = "xml"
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
	case DecodeXML:
		if len(b) == 0 {
			return ""
		}
		if !utf8.Valid(b) {
			return nonUTF8Notice(b)
		}
		if out := prettyXML(b); out != "" {
			return out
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

// prettyXML formats XML with indentation. If the payload is not well-formed
// XML it returns "" so DecodeBytes can fall back to the raw text.
func prettyXML(b []byte) string {
	dec := xml.NewDecoder(bytes.NewReader(b))
	var out bytes.Buffer
	enc := xml.NewEncoder(&out)
	enc.Indent("", "  ")
	tokens := 0
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return ""
		}
		if err := enc.EncodeToken(tok); err != nil {
			return ""
		}
		tokens++
	}
	if err := enc.Flush(); err != nil || tokens == 0 {
		return ""
	}
	return out.String()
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
