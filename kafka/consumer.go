// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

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
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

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
	// DecodeAuto detects the payload format automatically (JSON, XML,
	// Protobuf wire format, MessagePack, Avro container, Gzip/Zlib/Bzip2 and
	// Base64 wrappers) and formats it without any schema configuration.
	DecodeAuto   DecodeMode = "auto"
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
	case DecodeAuto:
		return SmartDecodeBytes(b).Text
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
	// Collapse runs of Unicode whitespace into single spaces while decoding
	// runes directly from b: no full-string copy and no []rune conversion, so
	// building previews for 100000 fetched records stays cheap.
	var sb strings.Builder
	if len(b) < max*4 {
		sb.Grow(len(b) + 3)
	} else {
		sb.Grow(max*4 + 4)
	}
	written := 0
	needSpace := false
	truncated := false
	for i := 0; i < len(b); {
		r, size := utf8.DecodeRune(b[i:])
		i += size
		if unicode.IsSpace(r) {
			if written > 0 {
				needSpace = true
			}
			continue
		}
		if needSpace {
			if written >= max {
				truncated = true
				break
			}
			sb.WriteByte(' ')
			written++
			needSpace = false
		}
		if written >= max {
			truncated = true
			break
		}
		sb.WriteRune(r)
		written++
	}
	if truncated {
		sb.WriteString("…")
	}
	return sb.String()
}
