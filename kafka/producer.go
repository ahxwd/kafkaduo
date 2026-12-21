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
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// InputEncoding selects how the composer's text is turned into bytes.
type InputEncoding string

const (
	EncodingText   InputEncoding = "text"
	EncodingHex    InputEncoding = "hex"
	EncodingBase64 InputEncoding = "base64"
	EncodingJSON   InputEncoding = "json"
)

// EncodeInput converts composer text into bytes using the chosen encoding.
// Placeholders like {i} are expanded by the caller before encoding.
func EncodeInput(s string, enc InputEncoding) ([]byte, error) {
	switch enc {
	case EncodingHex:
		clean := strings.TrimSpace(s)
		clean = strings.TrimPrefix(clean, "0x")
		clean = strings.TrimPrefix(clean, "0X")
		clean = strings.Map(func(r rune) rune {
			if r == ' ' || r == '\n' || r == '\t' || r == '\r' || r == '_' || r == '-' {
				return -1
			}
			return r
		}, clean)
		if clean == "" {
			return nil, nil
		}
		b, err := hex.DecodeString(clean)
		if err != nil {
			return nil, fmt.Errorf("Hex 解码失败：%w", err)
		}
		return b, nil
	case EncodingBase64:
		clean := strings.Map(func(r rune) rune {
			if r == ' ' || r == '\n' || r == '\t' || r == '\r' {
				return -1
			}
			return r
		}, s)
		if clean == "" {
			return nil, nil
		}
		b, err := base64.StdEncoding.DecodeString(clean)
		if err != nil {
			return nil, fmt.Errorf("Base64 解码失败：%w", err)
		}
		return b, nil
	case EncodingJSON:
		trimmed := strings.TrimSpace(s)
		if trimmed == "" {
			return nil, nil
		}
		if _, err := FormatJSONInput(trimmed); err != nil {
			return nil, fmt.Errorf("JSON 格式无效：%w", err)
		}
		return []byte(trimmed), nil
	default:
		return []byte(s), nil
	}
}

// FormatJSONInput validates a JSON document and pretty-prints it with two
// spaces of indentation, preserving object key order and number literals.
func FormatJSONInput(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("JSON 内容为空")
	}
	var out bytes.Buffer
	if err := json.Indent(&out, []byte(trimmed), "", "  "); err != nil {
		return "", err
	}
	return out.String(), nil
}

// ProduceRequest describes one send action. Count > 1 sends N copies as a
// batch, expanding the "{i}" placeholder (1-based) in key, value and header
// values.
type ProduceRequest struct {
	Topic     string          `json:"topic"`
	Partition int32           `json:"partition"` // -1 lets the partitioner choose
	Key       string          `json:"key"`
	KeyEnc    InputEncoding   `json:"key_encoding,omitempty"`
	Value     string          `json:"value"`
	ValueEnc  InputEncoding   `json:"value_encoding,omitempty"`
	Headers   []MessageHeader `json:"headers,omitempty"`
	Count     int             `json:"count"`
}

// ProduceResult reports where a record landed.
type ProduceResult struct {
	Partition int32 `json:"partition"`
	Offset    int64 `json:"offset"`
	Timestamp int64 `json:"timestamp_ms"`
}

// ProduceMessages sends one record or a batch of Count records to the topic,
// optionally pinning the partition. It returns one result per record.
func ProduceMessages(ctx context.Context, p ClusterProfile, req ProduceRequest) ([]ProduceResult, error) {
	req.Topic = strings.TrimSpace(req.Topic)
	if req.Topic == "" {
		return nil, errors.New("请选择目标 Topic")
	}
	if err := p.GuardWrite(WriteSendMessage); err != nil {
		return nil, err
	}
	if req.Count <= 0 {
		req.Count = 1
	}
	if req.Count > 1000 {
		return nil, errors.New("单次批量发送最多 1000 条")
	}
	p.Normalize()
	if problems := p.Validate(); len(problems) > 0 {
		return nil, errors.New(problems[0])
	}

	var extra []kgo.Opt
	if req.Partition >= 0 {
		extra = append(extra, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	}
	cl, _, err := BuildClient(ctx, p, extra...)
	if err != nil {
		return nil, err
	}
	defer cl.Close()

	records := make([]*kgo.Record, 0, req.Count)
	for i := 1; i <= req.Count; i++ {
		expand := func(s string) string {
			if req.Count == 1 && !strings.Contains(s, "{i}") {
				return s
			}
			return strings.ReplaceAll(s, "{i}", fmt.Sprintf("%d", i))
		}
		key, err := EncodeInput(expand(req.Key), req.KeyEnc)
		if err != nil {
			return nil, fmt.Errorf("Key：%w", err)
		}
		val, err := EncodeInput(expand(req.Value), req.ValueEnc)
		if err != nil {
			return nil, fmt.Errorf("Value：%w", err)
		}
		rec := &kgo.Record{
			Topic:     req.Topic,
			Partition: req.Partition,
			Key:       key,
			Value:     val,
			Timestamp: time.Now(),
		}
		headerEnc := req.ValueEnc
		if headerEnc == EncodingJSON {
			// JSON validates and sends only the record value; header values
			// remain plain UTF-8 text as written in the composer.
			headerEnc = EncodingText
		}
		for _, h := range req.Headers {
			if strings.TrimSpace(h.Key) == "" {
				continue
			}
			hv, err := EncodeInput(expand(string(h.Value)), headerEnc)
			if err != nil {
				return nil, fmt.Errorf("Header %q：%w", h.Key, err)
			}
			rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: strings.TrimSpace(h.Key), Value: hv})
		}
		records = append(records, rec)
	}

	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()
	results := cl.ProduceSync(cctx, records...)
	out := make([]ProduceResult, 0, len(records))
	for _, r := range results {
		if r.Err != nil {
			return out, errors.New(FriendlyError(r.Err))
		}
		out = append(out, ProduceResult{
			Partition: r.Record.Partition,
			Offset:    r.Record.Offset,
			Timestamp: r.Record.Timestamp.UnixMilli(),
		})
	}
	return out, nil
}
