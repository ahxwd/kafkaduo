// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"archive/zip"
	"bytes"
	"encoding/xml"
	"io"
	"strings"
	"testing"

	"mygo-kafkatool/kafka"
)

func TestBuildTopicExportRowsDerivesConfigFields(t *testing.T) {
	topics := []kafka.TopicSummary{
		{Name: "orders", PartitionCount: 3, ReplicationFactor: 2},
		{Name: "payments", PartitionCount: 1, ReplicationFactor: 1},
	}
	configs := map[string][]kafka.TopicConfig{
		"orders": {
			{Name: "retention.ms", Value: "604800000", HasValue: true},
			{Name: "min.insync.replicas", Value: "2", HasValue: true},
			{Name: "flush.messages", Value: "1", HasValue: true},
			{Name: "message.timestamp.type", Value: "LogAppendTime", HasValue: true},
			{Name: "max.message.bytes", Value: "1048576", HasValue: true},
		},
		"payments": {
			{Name: "retention.ms", Value: "-1", HasValue: true},
			{Name: "min.insync.replicas", Value: "1", HasValue: true},
			{Name: "flush.messages", Value: "9223372036854775807", HasValue: true},
			{Name: "message.timestamp.type", Value: "CreateTime", HasValue: true},
			{Name: "max.message.bytes", Value: "1048588", HasValue: true},
		},
	}
	descs := map[string]string{"orders": "订单事件"}
	rows := BuildTopicExportRows(topics, configs, descs)
	if len(rows) != 2 {
		t.Fatalf("rows = %d", len(rows))
	}
	o := rows[0]
	if o.Name != "orders" || o.PartitionCount != 3 || o.ReplicationFactor != 2 {
		t.Errorf("orders metadata = %+v", o)
	}
	for _, want := range []string{"7", "604800000"} {
		if !strings.Contains(o.Retention, want) {
			t.Errorf("retention = %q, want %q", o.Retention, want)
		}
	}
	if !strings.Contains(o.SyncMode, "同步复制：是") || !strings.Contains(o.SyncMode, "同步落盘：是") {
		t.Errorf("orders sync mode = %q", o.SyncMode)
	}
	if o.TimestampType != "LogAppendTime" || o.MaxMessageBytes != "1048576" || o.Description != "订单事件" {
		t.Errorf("orders row = %+v", o)
	}
	p := rows[1]
	if !strings.Contains(p.Retention, "永久") {
		t.Errorf("payments retention = %q", p.Retention)
	}
	if !strings.Contains(p.SyncMode, "同步复制：否") || !strings.Contains(p.SyncMode, "同步落盘：否") {
		t.Errorf("payments sync mode = %q", p.SyncMode)
	}
	if p.TimestampType != "CreateTime" || p.MaxMessageBytes != "1048588" || p.Description != "" {
		t.Errorf("payments row = %+v", p)
	}
}

func TestTopicListXLSXIsValidWorkbookWithEscapedCells(t *testing.T) {
	rows := []TopicExportRow{{
		Name:              "orders<&>",
		PartitionCount:    3,
		ReplicationFactor: 2,
		Retention:         "7 天（604800000 ms）",
		SyncMode:          "同步复制：是；同步落盘：否",
		TimestampType:     "LogAppendTime",
		MaxMessageBytes:   "1048576",
		Description:       "订单 <events> 🚀\x00",
	}}
	data, err := TopicListXLSX(rows)
	if err != nil {
		t.Fatal(err)
	}
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("open xlsx zip: %v", err)
	}
	files := map[string]string{}
	for _, f := range zr.File {
		rc, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		files[f.Name] = string(b)
	}
	for _, want := range []string{
		"[Content_Types].xml", "_rels/.rels", "xl/workbook.xml",
		"xl/_rels/workbook.xml.rels", "xl/styles.xml", "xl/worksheets/sheet1.xml",
	} {
		if _, ok := files[want]; !ok {
			t.Errorf("xlsx missing %s", want)
		}
	}
	sheet := files["xl/worksheets/sheet1.xml"]
	dec := xml.NewDecoder(strings.NewReader(sheet))
	for {
		if _, err := dec.Token(); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("sheet XML invalid: %v", err)
		}
	}
	for _, want := range []string{
		"Topic 名称", "分区数", "副本数", "老化时间", "是否同步复制或同步落盘",
		"消息时间戳类型", "批处理消息最大值", "描述信息",
		"orders&lt;&amp;&gt;", "7 天（604800000 ms）", "LogAppendTime",
		"1048576", "订单 &lt;events&gt; 🚀",
	} {
		if !strings.Contains(sheet, want) {
			t.Errorf("sheet missing %q:\n%s", want, sheet)
		}
	}
	if strings.ContainsRune(sheet, '\x00') {
		t.Error("sheet retained a NUL control character")
	}
}
