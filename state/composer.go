// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strconv"
	"unicode/utf8"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// ComposerClone is the payload copied from a message detail into the
// composer: target partition, key, value, encodings and headers.
type ComposerClone struct {
	Partition string
	Key       string
	KeyEnc    kafka.InputEncoding
	Value     string
	ValueEnc  kafka.InputEncoding
	Headers   []kafka.MessageHeader
}

// BuildComposerClone derives composer inputs from a message record and the
// detail inspector's decode mode.
//
//   - Text / XML: UTF-8 payloads are cloned verbatim; binary payloads fall
//     back to hex so the bytes survive the round-trip.
//   - JSON: valid JSON is pretty-printed and sent as JSON; non-JSON payloads
//     fall back to text/hex.
//   - Hex / Base64: raw bytes are re-encoded with the matching input encoding.
//
// pinPartition selects the original partition; otherwise the composer keeps
// automatic partitioning.
func BuildComposerClone(m kafka.MessageRecord, mode kafka.DecodeMode, pinPartition bool) ComposerClone {
	c := ComposerClone{
		KeyEnc:   kafka.EncodingText,
		ValueEnc: kafka.EncodingText,
	}
	if pinPartition {
		c.Partition = strconv.Itoa(int(m.Partition))
	}
	textOrHex := func(b []byte) (string, kafka.InputEncoding) {
		if len(b) == 0 {
			return "", kafka.EncodingText
		}
		if utf8.Valid(b) {
			return string(b), kafka.EncodingText
		}
		return hex.EncodeToString(b), kafka.EncodingHex
	}

	switch mode {
	case kafka.DecodeHex:
		c.KeyEnc = kafka.EncodingHex
		c.ValueEnc = kafka.EncodingHex
		c.Key = hex.EncodeToString(m.Key)
		c.Value = hex.EncodeToString(m.Value)
	case kafka.DecodeBase64:
		c.KeyEnc = kafka.EncodingBase64
		c.ValueEnc = kafka.EncodingBase64
		if len(m.Key) > 0 {
			c.Key = base64.StdEncoding.EncodeToString(m.Key)
		}
		if len(m.Value) > 0 {
			c.Value = base64.StdEncoding.EncodeToString(m.Value)
		}
	case kafka.DecodeJSON:
		c.Key, c.KeyEnc = textOrHex(m.Key)
		if len(m.Value) > 0 && utf8.Valid(m.Value) {
			raw := string(m.Value)
			if pretty, err := kafka.FormatJSONInput(raw); err == nil {
				c.Value = pretty
				c.ValueEnc = kafka.EncodingJSON
				break
			}
		}
		c.Value, c.ValueEnc = textOrHex(m.Value)
	default: // text, xml and anything else
		c.Key, c.KeyEnc = textOrHex(m.Key)
		c.Value, c.ValueEnc = textOrHex(m.Value)
	}

	for _, h := range m.Headers {
		val, _ := textOrHex(h.Value)
		c.Headers = append(c.Headers, kafka.MessageHeader{Key: h.Key, Value: []byte(val)})
	}
	return c
}

// CloneMessageToComposer copies the selected message into the composer form
// and switches the tab to the send sub-tab. Cloning itself never touches the
// cluster, so it stays available in read-only mode; sending is still guarded.
func (s *AppState) CloneMessageToComposer(c *ui.Context, tabID string, m kafka.MessageRecord, pinPartition bool) {
	tab, ok := s.TabByID(tabID)
	if !ok || tab.Kind != TabTopic {
		return
	}
	d := s.TopicDataFor(tabID, tab.Topic)
	mode := kafka.DecodeMode(DecodeModeKey(d.DecodeMode.Peek()))
	clone := BuildComposerClone(m, mode, pinPartition)

	d.SendPartition.Set(clone.Partition)
	d.SendKey.Set(clone.Key)
	d.SendKeyEnc.Set(string(clone.KeyEnc))
	d.SendValue.Set(clone.Value)
	d.SendValueEnc.Set(string(clone.ValueEnc))
	d.SendCount.Set("1")
	rows := make([]HeaderRow, 0, len(clone.Headers))
	for _, h := range clone.Headers {
		rows = append(rows, d.NewHeaderRow(h.Key, string(h.Value)))
	}
	d.SendHeaders.Set(rows)
	d.SendResult.Set("")
	d.SubTab.Set(SubTabSend)

	if c == nil {
		return
	}
	target := tr("自动分区")
	if clone.Partition != "" {
		target = tr("分区 ") + clone.Partition
	}
	title := tr("已克隆到发送区")
	if pinPartition {
		title = tr("已重发到原分区")
	}
	s.Debugf("send", tr("克隆消息到发送区 %s：partition=%s pin=%v"), tab.Topic, clone.Partition, pinPartition)
	c.AddToast(ui.Toast{
		Title:       title,
		Description: fmt.Sprintf(tr("已带入 Key / Headers / Value，目标：%s"), target),
	})
}
