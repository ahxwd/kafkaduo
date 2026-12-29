// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"bytes"
	"encoding/json"
	"sort"
	"strings"
	"unicode/utf8"
)

// MessageColumn sources for columns pinned in the message table.
const (
	MessageColumnHeader = "header"
	MessageColumnJSON   = "json"
)

// MessageColumn identifies one value extracted from a message's headers or a
// top-level JSON field of its value and shown as an extra table column.
type MessageColumn struct {
	Source string `json:"source"`
	Key    string `json:"key"`
}

// ID returns a stable identifier for the column.
func (c MessageColumn) ID() string { return c.Source + ":" + c.Key }

// Title returns the column heading shown in the table.
func (c MessageColumn) Title() string { return c.Key }

// Valid reports whether c addresses a header or a JSON field.
func (c MessageColumn) Valid() bool {
	if strings.TrimSpace(c.Key) == "" {
		return false
	}
	return c.Source == MessageColumnHeader || c.Source == MessageColumnJSON
}

const (
	defaultColumnDiscoveryScan = 200
	maxExtractedColumnRunes    = 512
)

// DiscoverMessageColumns inspects up to maxScan messages and returns the
// unique header keys and top-level JSON field names available for pinning.
// Headers come first, each group sorted alphabetically so the menu stays
// stable as more messages arrive.
func DiscoverMessageColumns(msgs []MessageRecord, maxScan int) []MessageColumn {
	if maxScan <= 0 {
		maxScan = defaultColumnDiscoveryScan
	}
	headers := map[string]bool{}
	jsonFields := map[string]bool{}
	limit := len(msgs)
	if limit > maxScan {
		limit = maxScan
	}
	for i := 0; i < limit; i++ {
		for _, h := range msgs[i].Headers {
			if key := strings.TrimSpace(h.Key); key != "" {
				headers[key] = true
			}
		}
		val := bytes.TrimSpace(msgs[i].Value)
		if len(val) == 0 || val[0] != '{' || !utf8.Valid(val) {
			continue
		}
		var obj map[string]json.RawMessage
		if json.Unmarshal(val, &obj) != nil {
			continue
		}
		for key := range obj {
			if key != "" {
				jsonFields[key] = true
			}
		}
	}
	out := make([]MessageColumn, 0, len(headers)+len(jsonFields))
	appendSorted := func(source string, set map[string]bool) {
		keys := make([]string, 0, len(set))
		for key := range set {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			out = append(out, MessageColumn{Source: source, Key: key})
		}
	}
	appendSorted(MessageColumnHeader, headers)
	appendSorted(MessageColumnJSON, jsonFields)
	return out
}

// ExtractMessageColumn returns a compact single-line preview of col's value
// from m, or "" when the header/field is missing. Raw message bytes are never
// modified.
func ExtractMessageColumn(m MessageRecord, col MessageColumn) string {
	switch col.Source {
	case MessageColumnHeader:
		for _, h := range m.Headers {
			if h.Key == col.Key {
				return previewColumnText(string(h.Value))
			}
		}
		return ""
	case MessageColumnJSON:
		val := bytes.TrimSpace(m.Value)
		if len(val) == 0 || val[0] != '{' || !utf8.Valid(val) {
			return ""
		}
		var obj map[string]json.RawMessage
		if json.Unmarshal(val, &obj) != nil {
			return ""
		}
		raw, ok := obj[col.Key]
		if !ok {
			return ""
		}
		var str string
		if json.Unmarshal(raw, &str) == nil {
			return previewColumnText(str)
		}
		var compact bytes.Buffer
		if json.Compact(&compact, raw) == nil {
			return previewColumnText(compact.String())
		}
		return previewColumnText(string(raw))
	default:
		return ""
	}
}

// previewColumnText collapses whitespace and caps the result so huge fields
// cannot bloat table cells or tooltips.
func previewColumnText(raw string) string {
	text := strings.Join(strings.Fields(raw), " ")
	if text == "" {
		return ""
	}
	runes := []rune(text)
	if len(runes) > maxExtractedColumnRunes {
		return string(runes[:maxExtractedColumnRunes]) + "…"
	}
	return text
}
