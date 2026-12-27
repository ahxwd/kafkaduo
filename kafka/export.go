// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"
)

// ExportedMessage is the JSON shape of one exported record.
type ExportedMessage struct {
	Topic       string           `json:"topic"`
	Partition   int32            `json:"partition"`
	Offset      int64            `json:"offset"`
	Timestamp   int64            `json:"timestamp_ms"`
	Time        string           `json:"time"`
	Key         string           `json:"key"`
	Value       string           `json:"value"`
	KeyBase64   string           `json:"key_base64,omitempty"`
	ValueBase64 string           `json:"value_base64,omitempty"`
	KeySize     int              `json:"key_size"`
	ValueSize   int              `json:"value_size"`
	Headers     []ExportedHeader `json:"headers,omitempty"`
}

// ExportedHeader is one header in an export.
type ExportedHeader struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// ExportMessages renders fetched records as JSON, CSV or readable text into
// memory. Values are decoded with the given mode; JSON and CSV exports always
// include the raw Base64 so binary payloads survive a round trip. For large
// exports prefer ExportMessagesTo, which streams chunks straight to a writer.
func ExportMessages(records []MessageRecord, format string, mode DecodeMode) ([]byte, error) {
	var buf bytes.Buffer
	if err := ExportMessagesTo(&buf, records, format, mode); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// ExportMessagesTo streams fetched records as JSON or CSV to w without
// building the whole document in memory. Each record is decoded and encoded
// one at a time, so peak memory stays bounded by the largest single record
// instead of the full export size. The output is equivalent to
// ExportMessages.
func ExportMessagesTo(w io.Writer, records []MessageRecord, format string, mode DecodeMode) error {
	if mode == "" {
		mode = DecodeText
	}
	switch format {
	case "", "json":
		return exportMessagesJSON(w, records, mode)
	case "csv":
		return exportMessagesCSV(w, records, mode)
	case "text", "txt":
		return exportMessagesText(w, records, mode)
	default:
		return fmt.Errorf("不支持的导出格式 %q（可选 json / csv / txt）", format)
	}
}

func exportedMessage(r MessageRecord, mode DecodeMode) ExportedMessage {
	em := ExportedMessage{
		Topic:       r.Topic,
		Partition:   r.Partition,
		Offset:      r.Offset,
		Timestamp:   r.Timestamp,
		Time:        time.UnixMilli(r.Timestamp).Format(time.RFC3339Nano),
		Key:         DecodeBytes(r.Key, mode),
		Value:       DecodeBytes(r.Value, mode),
		KeyBase64:   base64.StdEncoding.EncodeToString(r.Key),
		ValueBase64: base64.StdEncoding.EncodeToString(r.Value),
		KeySize:     r.KeySize,
		ValueSize:   r.ValueSize,
	}
	if len(r.Key) == 0 {
		em.KeyBase64 = ""
	}
	if len(r.Value) == 0 {
		em.ValueBase64 = ""
	}
	for _, h := range r.Headers {
		em.Headers = append(em.Headers, ExportedHeader{Key: h.Key, Value: DecodeBytes(h.Value, mode)})
	}
	return em
}

func exportMessagesJSON(w io.Writer, records []MessageRecord, mode DecodeMode) error {
	bw, ok := w.(*bufio.Writer)
	if !ok {
		bw = bufio.NewWriterSize(w, 64*1024)
	}
	at, err := json.Marshal(time.Now().Format(time.RFC3339))
	if err != nil {
		return err
	}
	dm, err := json.Marshal(string(mode))
	if err != nil {
		return err
	}
	if _, err := bw.WriteString("{\n  \"exported_at\": "); err != nil {
		return err
	}
	if _, err := bw.Write(at); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(bw, ",\n  \"count\": %d,\n  \"decode_mode\": ", len(records)); err != nil {
		return err
	}
	if _, err := bw.Write(dm); err != nil {
		return err
	}
	if _, err := bw.WriteString(",\n  \"messages\": ["); err != nil {
		return err
	}
	for i := range records {
		raw, err := json.MarshalIndent(exportedMessage(records[i], mode), "    ", "  ")
		if err != nil {
			return err
		}
		if i == 0 {
			if _, err := bw.WriteString("\n"); err != nil {
				return err
			}
		} else if _, err := bw.WriteString(",\n"); err != nil {
			return err
		}
		if _, err := bw.Write(raw); err != nil {
			return err
		}
	}
	if len(records) > 0 {
		if _, err := bw.WriteString("\n  "); err != nil {
			return err
		}
	}
	if _, err := bw.WriteString("]\n}\n"); err != nil {
		return err
	}
	return bw.Flush()
}

// exportMessagesText writes a human-readable block per record. JSON remains
// the lossless export; text is intended for quick inspection or sharing.
func exportMessagesText(w io.Writer, records []MessageRecord, mode DecodeMode) error {
	bw, ok := w.(*bufio.Writer)
	if !ok {
		bw = bufio.NewWriterSize(w, 64*1024)
	}
	for i, r := range records {
		if i > 0 {
			if _, err := bw.WriteString("\n"); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintf(bw, "Topic: %s\nPartition: %d\nOffset: %d\nTimestamp: %s (%d)\nKey:\n%s\n",
			r.Topic, r.Partition, r.Offset, time.UnixMilli(r.Timestamp).Format(time.RFC3339Nano), r.Timestamp,
			DecodeBytes(r.Key, mode)); err != nil {
			return err
		}
		if len(r.Headers) > 0 {
			if _, err := bw.WriteString("Headers:\n"); err != nil {
				return err
			}
			for _, h := range r.Headers {
				if _, err := fmt.Fprintf(bw, "  %s: %s\n", h.Key, DecodeBytes(h.Value, mode)); err != nil {
					return err
				}
			}
		}
		if _, err := fmt.Fprintf(bw, "Value:\n%s\n", DecodeBytes(r.Value, mode)); err != nil {
			return err
		}
	}
	return bw.Flush()
}

func exportMessagesCSV(w io.Writer, records []MessageRecord, mode DecodeMode) error {
	bw, ok := w.(*bufio.Writer)
	if !ok {
		bw = bufio.NewWriterSize(w, 64*1024)
	}
	cw := csv.NewWriter(bw)
	if err := cw.Write([]string{"topic", "partition", "offset", "timestamp_ms", "time", "key", "value", "key_base64", "value_base64", "headers"}); err != nil {
		return err
	}
	for _, r := range records {
		hs := make([]ExportedHeader, 0, len(r.Headers))
		for _, h := range r.Headers {
			hs = append(hs, ExportedHeader{Key: h.Key, Value: DecodeBytes(h.Value, mode)})
		}
		hj, _ := json.Marshal(hs)
		if err := cw.Write([]string{
			r.Topic,
			strconv.Itoa(int(r.Partition)),
			strconv.FormatInt(r.Offset, 10),
			strconv.FormatInt(r.Timestamp, 10),
			time.UnixMilli(r.Timestamp).Format(time.RFC3339Nano),
			DecodeBytes(r.Key, mode),
			DecodeBytes(r.Value, mode),
			base64.StdEncoding.EncodeToString(r.Key),
			base64.StdEncoding.EncodeToString(r.Value),
			string(hj),
		}); err != nil {
			return err
		}
	}
	cw.Flush()
	if err := cw.Error(); err != nil {
		return err
	}
	return bw.Flush()
}

// ExportedGroupPartition is one partition row in a consumer-group lag export.
type ExportedGroupPartition struct {
	Topic          string `json:"topic"`
	Partition      int32  `json:"partition"`
	CurrentOffset  int64  `json:"current_offset"` // -1 when no offset is committed
	LogStartOffset int64  `json:"log_start_offset"`
	LogEndOffset   int64  `json:"log_end_offset"`
	Lag            int64  `json:"lag"`
	MemberID       string `json:"member_id,omitempty"`
	ClientID       string `json:"client_id,omitempty"`
	ClientHost     string `json:"client_host,omitempty"`
	Error          string `json:"error,omitempty"`
}

// ExportGroupLag renders a consumer group's partition lag as JSON or CSV. The
// payload includes lag, log end offsets and the export timestamp so external
// scripts can estimate when consumption will catch up.
func ExportGroupLag(detail *GroupDetail, format string) ([]byte, error) {
	if detail == nil {
		return nil, errors.New("没有可导出的消费组详情")
	}
	exportedAt := time.Now()
	rows := make([]ExportedGroupPartition, 0, len(detail.Partitions))
	for _, pl := range detail.Partitions {
		rows = append(rows, ExportedGroupPartition{
			Topic:          pl.Topic,
			Partition:      pl.Partition,
			CurrentOffset:  pl.Current,
			LogStartOffset: pl.LogStart,
			LogEndOffset:   pl.LogEnd,
			Lag:            pl.Lag,
			MemberID:       pl.MemberID,
			ClientID:       pl.ClientID,
			ClientHost:     pl.ClientHost,
			Error:          pl.Error,
		})
	}
	switch format {
	case "", "json":
		payload := struct {
			Group        string                   `json:"group"`
			State        string                   `json:"state"`
			ExportedAt   string                   `json:"exported_at"`
			ExportedAtMs int64                    `json:"exported_at_ms"`
			TotalLag     int64                    `json:"total_lag"`
			TotalCurrent int64                    `json:"total_current"`
			TotalEnd     int64                    `json:"total_end"`
			Partitions   []ExportedGroupPartition `json:"partitions"`
		}{
			Group:        detail.Group,
			State:        detail.State,
			ExportedAt:   exportedAt.Format(time.RFC3339),
			ExportedAtMs: exportedAt.UnixMilli(),
			TotalLag:     detail.TotalLag,
			TotalCurrent: detail.TotalCurrent,
			TotalEnd:     detail.TotalEnd,
			Partitions:   rows,
		}
		return json.MarshalIndent(payload, "", "  ")
	case "csv":
		var buf bytes.Buffer
		w := csv.NewWriter(&buf)
		_ = w.Write([]string{
			"group", "topic", "partition", "current_offset", "log_start_offset", "log_end_offset",
			"lag", "member_id", "client_id", "client_host", "error", "exported_at", "exported_at_ms",
		})
		for _, r := range rows {
			_ = w.Write([]string{
				detail.Group,
				r.Topic,
				strconv.Itoa(int(r.Partition)),
				strconv.FormatInt(r.CurrentOffset, 10),
				strconv.FormatInt(r.LogStartOffset, 10),
				strconv.FormatInt(r.LogEndOffset, 10),
				strconv.FormatInt(r.Lag, 10),
				r.MemberID,
				r.ClientID,
				r.ClientHost,
				r.Error,
				exportedAt.Format(time.RFC3339),
				strconv.FormatInt(exportedAt.UnixMilli(), 10),
			})
		}
		w.Flush()
		if err := w.Error(); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	default:
		return nil, fmt.Errorf("不支持的导出格式 %q（可选 json / csv）", format)
	}
}
