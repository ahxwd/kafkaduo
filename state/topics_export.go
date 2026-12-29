// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"mygo-kafkatool/kafka"
)

// TopicExportRow is one row of the Topic list XLSX export. It combines live
// topic metadata with effective topic-level configuration values.
type TopicExportRow struct {
	Name              string
	PartitionCount    int
	ReplicationFactor int
	Retention         string
	CleanupPolicy     string
	Lifecycle         string
	SyncMode          string
	TimestampType     string
	MaxMessageBytes   string
	Description       string
}

func topicExportHeaders() []string {
	return []string{
		tr("Topic 名称"),
		tr("分区数"),
		tr("副本数"),
		tr("老化时间"),
		tr("是否同步复制或同步落盘"),
		tr("消息时间戳类型"),
		tr("批处理消息最大值"),
		tr("描述信息"),
		tr("清理策略"),
		tr("生命周期诊断"),
	}
}

func topicExportConfig(configs []kafka.TopicConfig, name string) (string, bool) {
	return findTopicConfig(configs, name)
}

func formatTopicRetention(raw string, ok bool) string {
	if !ok || strings.TrimSpace(raw) == "" {
		return "-"
	}
	raw = strings.TrimSpace(raw)
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return raw
	}
	if ms < 0 {
		return tr("永久") + "（" + raw + " ms）"
	}
	switch {
	case ms > 0 && ms%(24*60*60*1000) == 0:
		return fmt.Sprintf("%s %s（%s ms）", strconv.FormatInt(ms/(24*60*60*1000), 10), tr("天"), raw)
	case ms > 0 && ms%(60*60*1000) == 0:
		return fmt.Sprintf("%s %s（%s ms）", strconv.FormatInt(ms/(60*60*1000), 10), tr("小时"), raw)
	case ms > 0 && ms%(60*1000) == 0:
		return fmt.Sprintf("%s %s（%s ms）", strconv.FormatInt(ms/(60*1000), 10), tr("分钟"), raw)
	default:
		return raw + " ms"
	}
}

func formatTopicSyncMode(configs []kafka.TopicConfig) string {
	minISR, haveMinISR := topicExportConfig(configs, "min.insync.replicas")
	flushMessages, haveFlush := topicExportConfig(configs, "flush.messages")
	if !haveMinISR && !haveFlush {
		return "-"
	}
	syncReplication := tr("未知")
	if haveMinISR {
		v := strings.TrimSpace(minISR)
		if n, err := strconv.Atoi(v); err == nil {
			if n > 1 {
				syncReplication = fmt.Sprintf("%s（min.insync.replicas=%d）", tr("是"), n)
			} else {
				syncReplication = fmt.Sprintf("%s（min.insync.replicas=%d）", tr("否"), n)
			}
		} else if v != "" {
			syncReplication = v
		}
	}
	syncFlush := tr("未知")
	if haveFlush {
		v := strings.TrimSpace(flushMessages)
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			if n == 1 {
				syncFlush = fmt.Sprintf("%s（flush.messages=1）", tr("是"))
			} else {
				syncFlush = fmt.Sprintf("%s（flush.messages=%s）", tr("否"), v)
			}
		} else if v != "" {
			syncFlush = v
		}
	}
	return fmt.Sprintf("%s：%s；%s：%s", tr("同步复制"), syncReplication, tr("同步落盘"), syncFlush)
}

// BuildTopicExportRows converts topic metadata and configs into export rows.
// It is pure so ordering and derived fields can be tested without a broker.
func BuildTopicExportRows(topics []kafka.TopicSummary, configs map[string][]kafka.TopicConfig, descriptions map[string]string) []TopicExportRow {
	rows := make([]TopicExportRow, 0, len(topics))
	for _, topic := range topics {
		cfgs := configs[topic.Name]
		retention, haveRetention := topicExportConfig(cfgs, "retention.ms")
		cleanupPolicy, haveCleanup := topicExportConfig(cfgs, "cleanup.policy")
		timestampType, haveTimestamp := topicExportConfig(cfgs, "message.timestamp.type")
		maxBytes, haveMaxBytes := topicExportConfig(cfgs, "max.message.bytes")
		description := strings.TrimSpace(descriptions[topic.Name])
		if description == "" {
			description, _ = topicExportConfig(cfgs, "description")
			description = strings.TrimSpace(description)
		}
		row := TopicExportRow{
			Name:              topic.Name,
			PartitionCount:    topic.PartitionCount,
			ReplicationFactor: topic.ReplicationFactor,
			Retention:         formatTopicRetention(retention, haveRetention),
			CleanupPolicy:     "-",
			Lifecycle:         "-",
			SyncMode:          formatTopicSyncMode(cfgs),
			TimestampType:     "-",
			MaxMessageBytes:   "-",
			Description:       description,
		}
		if haveTimestamp && strings.TrimSpace(timestampType) != "" {
			row.TimestampType = strings.TrimSpace(timestampType)
		}
		if haveMaxBytes && strings.TrimSpace(maxBytes) != "" {
			row.MaxMessageBytes = strings.TrimSpace(maxBytes)
		}
		if haveCleanup && strings.TrimSpace(cleanupPolicy) != "" {
			row.CleanupPolicy = strings.TrimSpace(cleanupPolicy)
		}
		rows = append(rows, row)
	}
	return rows
}

// BuildTopicExportRows fetches the effective configs of the given topics for
// one profile and assembles the XLSX rows. It uses the warmed session client
// when available and falls back to a short-lived read-only client. Optional
// ksqlDB topic descriptions fill the description column when reachable.
func (s *AppState) BuildTopicExportRows(ctx context.Context, profileID string, topics []kafka.TopicSummary) ([]TopicExportRow, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p, ok := s.Profile(profileID)
	if !ok {
		return nil, fmt.Errorf("%s", tr("连接配置不存在"))
	}
	if len(topics) == 0 {
		return []TopicExportRow{}, nil
	}
	names := make([]string, 0, len(topics))
	for _, topic := range topics {
		if name := strings.TrimSpace(topic.Name); name != "" {
			names = append(names, name)
		}
	}
	var configs map[string][]kafka.TopicConfig
	if cl, release, ok := s.Runtime(profileID).clientPool.borrowShared(); ok {
		configs, _ = kafka.DescribeTopicsConfigsWithClient(ctx, cl, names)
		release()
	} else {
		var err error
		configs, _, err = kafka.DescribeTopicsConfigs(ctx, p, names)
		if err != nil {
			return nil, err
		}
	}
	descriptions := map[string]string{}
	if rt := s.Runtime(profileID); rt != nil && rt.KSQL != nil {
		for _, t := range rt.KSQL.Topics.Peek() {
			if name := strings.TrimSpace(t.Name); name != "" && strings.TrimSpace(t.Description) != "" {
				descriptions[name] = strings.TrimSpace(t.Description)
			}
		}
	}
	if p.HasKSQLDB() {
		if client, err := kafka.NewKSQLDBClient(p.KSQLDBConfig()); err == nil {
			kctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			list, lerr := client.ListTopics(kctx)
			cancel()
			if lerr == nil {
				for _, t := range list {
					if name := strings.TrimSpace(t.Name); name != "" && strings.TrimSpace(t.Description) != "" {
						descriptions[name] = strings.TrimSpace(t.Description)
					}
				}
			}
		}
	}
	rows := BuildTopicExportRows(topics, configs, descriptions)
	if rt := s.Runtime(profileID); rt != nil && rt.TopicLifecycle != nil {
		lifecycles := rt.TopicLifecycle.Peek()
		for i := range rows {
			if lc, ok := lifecycles[rows[i].Name]; ok {
				rows[i].Lifecycle = TopicLifecycleSummary(lc)
			}
		}
	}
	return rows, nil
}

// TopicLifecycleSummary renders one topic's lifecycle diagnostics for the
// XLSX export and UI tooltips.
func TopicLifecycleSummary(lc kafka.TopicLifecycle) string {
	parts := make([]string, 0, 4)
	if lc.Empty {
		parts = append(parts, tr("空 Topic（0 条消息）"))
	}
	if lc.Cold {
		parts = append(parts, fmt.Sprintf(tr("冷 Topic（%d 天无写入）"), kafka.DefaultColdTopicDays))
	}
	if lc.ReplicationDeviation {
		parts = append(parts, fmt.Sprintf(tr("副本数偏离（%d，集群默认 %d）"), lc.ReplicationFactor, lc.ClusterDefaultRF))
	}
	if lc.PolicyIssue != "" {
		parts = append(parts, TopicPolicyIssueLabel(lc))
	}
	if len(parts) == 0 {
		return tr("正常")
	}
	return strings.Join(parts, "；")
}

// TopicPolicyIssueLabel describes the cleanup-policy / retention conflict.
func TopicPolicyIssueLabel(lc kafka.TopicLifecycle) string {
	switch lc.PolicyIssue {
	case kafka.TopicPolicyCompactedFiniteRetention:
		return fmt.Sprintf(tr("清理策略 compact 但 retention.ms=%s 有限，压缩数据会被过期清理"), lc.RetentionMs)
	case kafka.TopicPolicyDeleteInfiniteRetention:
		return tr("清理策略 delete 且 retention.ms=-1，消息永久保留")
	default:
		return ""
	}
}

// WriteTopicListXLSX writes one worksheet with the standard Topic list
// columns. It uses only the standard library so no new runtime dependency is
// needed and the file opens in Excel, LibreOffice and Numbers.
func WriteTopicListXLSX(w io.Writer, rows []TopicExportRow) error {
	if w == nil {
		return fmt.Errorf("%snil writer", tr("写入文件失败："))
	}
	buf, err := buildTopicListXLSX(rows)
	if err != nil {
		return err
	}
	_, err = w.Write(buf)
	return err
}

// TopicListXLSX renders the Topic list workbook into memory.
func TopicListXLSX(rows []TopicExportRow) ([]byte, error) {
	return buildTopicListXLSX(rows)
}

func xmlEscape(s string) string {
	s = sanitizeXMLText(s)
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

// validXMLRune reports whether r is legal in XML 1.0 character data:
// #x9 | #xA | #xD | [#x20-#xD7FF] | [#xE000-#xFFFD] | [#x10000-#x10FFFF].
// Supplementary characters such as emoji must be preserved, while control
// characters and surrogates are dropped before escaping.
func validXMLRune(r rune) bool {
	return r == '\t' || r == '\n' || r == '\r' ||
		(r >= 0x20 && r <= 0xD7FF) ||
		(r >= 0xE000 && r <= 0xFFFD) ||
		(r >= 0x10000 && r <= 0x10FFFF)
}

func sanitizeXMLText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	count := 0
	for _, r := range s {
		if validXMLRune(r) {
			if count >= 32000 {
				break
			}
			b.WriteRune(r)
			count++
		}
	}
	return b.String()
}

func xlsxColumnName(index int) string {
	name := ""
	for index >= 0 {
		name = string(rune('A'+index%26)) + name
		index = index/26 - 1
	}
	return name
}

func xlsxInlineCell(ref, value string, style int) string {
	styleAttr := ""
	if style > 0 {
		styleAttr = fmt.Sprintf(` s="%d"`, style)
	}
	return fmt.Sprintf(`<c r="%s"%s t="inlineStr"><is><t xml:space="preserve">%s</t></is></c>`,
		ref, styleAttr, xmlEscape(value))
}

func buildTopicListXLSX(rows []TopicExportRow) ([]byte, error) {
	rawRows := make([][]string, 0, len(rows))
	for _, r := range rows {
		rawRows = append(rawRows, []string{
			r.Name,
			strconv.Itoa(r.PartitionCount),
			strconv.Itoa(r.ReplicationFactor),
			r.Retention,
			r.SyncMode,
			r.TimestampType,
			r.MaxMessageBytes,
			r.Description,
		})
	}
	return buildXLSXWorkbook(tr("Topic 列表"), topicExportHeaders(), rawRows, []int{30, 10, 10, 22, 46, 20, 20, 40})
}

func buildXLSXWorkbook(sheetName string, headers []string, dataRows [][]string, widths []int) ([]byte, error) {
	rawRows := make([][]string, 0, len(dataRows)+1)
	rawRows = append(rawRows, headers)
	rawRows = append(rawRows, dataRows...)
	lastCol := xlsxColumnName(len(headers) - 1)
	lastRow := len(rawRows)
	var sheet strings.Builder
	sheet.WriteString(`<?xml version="1.0" encoding="UTF-8" standalone="yes"?>` + "\n")
	sheet.WriteString(`<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">`)
	sheet.WriteString(fmt.Sprintf(`<dimension ref="A1:%s%d"/>`, lastCol, lastRow))
	sheet.WriteString(`<sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/></sheetView></sheetViews>`)
	sheet.WriteString(`<sheetFormatPr defaultRowHeight="18"/>`)
	sheet.WriteString(`<cols>`)
	for i, width := range widths {
		col := i + 1
		sheet.WriteString(fmt.Sprintf(`<col min="%d" max="%d" width="%d" customWidth="1"/>`, col, col, width))
	}
	sheet.WriteString(`</cols><sheetData>`)
	for ri, row := range rawRows {
		rowNum := ri + 1
		style := 0
		if ri == 0 {
			style = 1
		}
		sheet.WriteString(fmt.Sprintf(`<row r="%d">`, rowNum))
		for ci, value := range row {
			sheet.WriteString(xlsxInlineCell(fmt.Sprintf("%s%d", xlsxColumnName(ci), rowNum), value, style))
		}
		sheet.WriteString(`</row>`)
	}
	sheet.WriteString(`</sheetData>`)
	if len(rawRows) > 0 {
		sheet.WriteString(fmt.Sprintf(`<autoFilter ref="A1:%s%d"/>`, lastCol, lastRow))
	}
	sheet.WriteString(`</worksheet>`)

	contentTypes := `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>` + "\n" +
		`<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">` +
		`<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>` +
		`<Default Extension="xml" ContentType="application/xml"/>` +
		`<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>` +
		`<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>` +
		`<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>` +
		`</Types>`
	rels := `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>` + "\n" +
		`<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">` +
		`<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>` +
		`</Relationships>`
	workbook := `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>` + "\n" +
		`<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">` +
		`<sheets><sheet name="` + xmlEscape(sheetName) + `" sheetId="1" r:id="rId1"/></sheets>` +
		`</workbook>`
	workbookRels := `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>` + "\n" +
		`<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">` +
		`<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>` +
		`<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>` +
		`</Relationships>`
	styles := `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>` + "\n" +
		`<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">` +
		`<fonts count="2"><font><sz val="11"/><name val="Calibri"/></font><font><b/><sz val="11"/><name val="Calibri"/></font></fonts>` +
		`<fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills>` +
		`<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>` +
		`<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>` +
		`<cellXfs count="2"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/><xf numFmtId="0" fontId="1" fillId="0" borderId="0" xfId="0" applyFont="1"/></cellXfs>` +
		`</styleSheet>`

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	entries := []struct {
		name    string
		content string
	}{
		{"[Content_Types].xml", contentTypes},
		{"_rels/.rels", rels},
		{"xl/workbook.xml", workbook},
		{"xl/_rels/workbook.xml.rels", workbookRels},
		{"xl/styles.xml", styles},
		{"xl/worksheets/sheet1.xml", sheet.String()},
	}
	for _, entry := range entries {
		fw, err := zw.Create(entry.name)
		if err != nil {
			return nil, err
		}
		if _, err := io.WriteString(fw, entry.content); err != nil {
			return nil, err
		}
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
