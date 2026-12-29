// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"
)

// ExportMessages renders fetched records as their message values into
// memory, one per line, just like redirecting kafka-console-consumer output to
// a file. Formats are accepted for replay compatibility and all produce the
// same value-only text. Large exports should use ExportMessagesTo, which
// streams straight to a writer.
func ExportMessages(records []MessageRecord, format string, mode DecodeMode) ([]byte, error) {
	var buf bytes.Buffer
	if err := ExportMessagesTo(&buf, records, format, mode); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// ExportMessagesTo streams the raw value of every fetched record to w, one
// value per line, exactly like redirecting kafka-console-consumer output to a
// file. No topic / offset / key / header / Base64 envelope is added and no
// app-constructed JSON report is created. Each record is written on its own,
// so peak memory stays bounded by the largest single record instead of the
// full export size. format and mode are accepted for compatibility; all
// supported formats produce the same value-only output.
func ExportMessagesTo(w io.Writer, records []MessageRecord, format string, _ DecodeMode) error {
	switch format {
	case "", "json", "csv", "text", "txt":
	default:
		return fmt.Errorf("不支持的导出格式 %q（可选 json / csv / txt）", format)
	}
	bw, ok := w.(*bufio.Writer)
	if !ok {
		bw = bufio.NewWriterSize(w, 64*1024)
	}
	for i := range records {
		if _, err := bw.Write(records[i].Value); err != nil {
			return err
		}
		if err := bw.WriteByte('\n'); err != nil {
			return err
		}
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
