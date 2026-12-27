// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"fmt"
	"strconv"
	"strings"

	"mygo-kafkatool/kafka"
)

// GroupExportRow is one row of the consumer-group list XLSX export.
type GroupExportRow struct {
	Group        string
	State        string
	Members      int
	Topics       int
	TotalLag     int64
	ProtocolType string
	Protocol     string
	GroupType    string
	Coordinator  string
	Error        string
}

func groupExportHeaders() []string {
	return []string{
		tr("消费组 ID"),
		tr("状态"),
		tr("成员数"),
		tr("Topic 数"),
		tr("总积压 (Lag)"),
		tr("协议类型"),
		tr("协议"),
		tr("组类型"),
		tr("Coordinator"),
		tr("错误信息"),
	}
}

// BuildGroupExportRows converts consumer-group summaries into export rows.
func BuildGroupExportRows(groups []kafka.GroupSummary) []GroupExportRow {
	rows := make([]GroupExportRow, 0, len(groups))
	for _, g := range groups {
		coordinator := strings.TrimSpace(g.CoordinatorHost)
		if g.CoordinatorID != 0 || coordinator != "" {
			if coordinator == "" {
				coordinator = "broker #" + strconv.FormatInt(int64(g.CoordinatorID), 10)
			} else if g.CoordinatorID != 0 {
				coordinator = fmt.Sprintf("%s (#%d)", coordinator, g.CoordinatorID)
			}
		}
		rows = append(rows, GroupExportRow{
			Group:        g.Group,
			State:        g.State,
			Members:      g.Members,
			Topics:       g.Topics,
			TotalLag:     g.TotalLag,
			ProtocolType: g.ProtocolType,
			Protocol:     g.Protocol,
			GroupType:    g.GroupType,
			Coordinator:  coordinator,
			Error:        g.Error,
		})
	}
	return rows
}

// GroupListXLSX renders the consumer-group list workbook into memory.
func GroupListXLSX(rows []GroupExportRow) ([]byte, error) {
	dataRows := make([][]string, 0, len(rows))
	for _, r := range rows {
		dataRows = append(dataRows, []string{
			r.Group,
			r.State,
			strconv.Itoa(r.Members),
			strconv.Itoa(r.Topics),
			strconv.FormatInt(r.TotalLag, 10),
			r.ProtocolType,
			r.Protocol,
			r.GroupType,
			r.Coordinator,
			r.Error,
		})
	}
	return buildXLSXWorkbook(tr("消费组列表"), groupExportHeaders(), dataRows, []int{36, 14, 10, 10, 14, 16, 16, 14, 26, 40})
}
