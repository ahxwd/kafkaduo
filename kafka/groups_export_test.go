// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestExportGroupLagErrorsAndUncommitted(t *testing.T) {
	if _, err := ExportGroupLag(nil, "json"); err == nil {
		t.Error("expected error for nil detail")
	}
	d := &GroupDetail{
		Group: "g1", State: "Empty", TotalLag: 5, TotalCurrent: 0, TotalEnd: 5,
		Partitions: []GroupPartitionLag{{
			Topic: "orders", Partition: 0, Current: -1, LogStart: 0, LogEnd: 5, Lag: 5,
		}},
	}
	if _, err := ExportGroupLag(d, "xml"); err == nil {
		t.Error("expected error for unsupported format")
	}
	js, err := ExportGroupLag(d, "json")
	if err != nil {
		t.Fatalf("json: %v", err)
	}
	var payload struct {
		Group        string                   `json:"group"`
		ExportedAt   string                   `json:"exported_at"`
		ExportedAtMs int64                    `json:"exported_at_ms"`
		Partitions   []ExportedGroupPartition `json:"partitions"`
	}
	if err := json.Unmarshal(js, &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if payload.Group != "g1" || payload.ExportedAt == "" || payload.ExportedAtMs <= 0 {
		t.Errorf("payload header = %+v", payload)
	}
	if len(payload.Partitions) != 1 || payload.Partitions[0].CurrentOffset != -1 || payload.Partitions[0].Lag != 5 {
		t.Errorf("payload partitions = %+v", payload.Partitions)
	}
	csvOut, err := ExportGroupLag(d, "csv")
	if err != nil {
		t.Fatalf("csv: %v", err)
	}
	if !strings.Contains(string(csvOut), "g1,orders,0,-1,0,5,5") {
		t.Errorf("csv = %s", csvOut)
	}
}
