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

func TestBuildGroupExportRowsAndGroupListXLSX(t *testing.T) {
	groups := []kafka.GroupSummary{
		{
			Group: "orders-group", State: "Stable", Members: 2, Topics: 3, TotalLag: 42,
			ProtocolType: "consumer", Protocol: "range", GroupType: "classic",
			CoordinatorID: 2, CoordinatorHost: "broker-2:9092",
		},
		{
			Group: "empty<group>", State: "Empty", Members: 0, Topics: 0, TotalLag: 0,
			ProtocolType: "consumer", Error: "coordinator unavailable",
		},
	}
	rows := BuildGroupExportRows(groups)
	if len(rows) != 2 {
		t.Fatalf("rows = %d", len(rows))
	}
	if rows[0].Group != "orders-group" || rows[0].Members != 2 || rows[0].Topics != 3 ||
		rows[0].TotalLag != 42 || rows[0].Coordinator != "broker-2:9092 (#2)" {
		t.Errorf("first row = %+v", rows[0])
	}
	if rows[1].Group != "empty<group>" || rows[1].Coordinator != "" || rows[1].Error != "coordinator unavailable" {
		t.Errorf("second row = %+v", rows[1])
	}
	data, err := GroupListXLSX(rows)
	if err != nil {
		t.Fatal(err)
	}
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("open xlsx zip: %v", err)
	}
	var sheet string
	for _, f := range zr.File {
		if f.Name != "xl/worksheets/sheet1.xml" {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		sheet = string(b)
	}
	if sheet == "" {
		t.Fatal("sheet1.xml missing")
	}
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
		"消费组 ID", "状态", "成员数", "Topic 数", "总积压 (Lag)",
		"协议类型", "协议", "组类型", "Coordinator", "错误信息",
		"orders-group", "Stable", "broker-2:9092 (#2)", "empty&lt;group&gt;",
	} {
		if !strings.Contains(sheet, want) {
			t.Errorf("sheet missing %q:\n%s", want, sheet)
		}
	}
}
