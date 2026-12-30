// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestLargeRegexFilterRunsOffThread verifies the asynchronous filter path for
// large windows lands its result and updates the matched count.
func TestLargeRegexFilterRunsOffThread(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	msgs := make([]kafka.MessageRecord, 5000)
	for i := range msgs {
		val := fmt.Sprintf(`{"orderId":"order-%06d","status":"PAID"}`, i)
		msgs[i] = kafka.MessageRecord{
			Topic: "orders", Partition: 0, Offset: int64(i),
			Key: []byte(fmt.Sprintf("k-%d", i)), Value: []byte(val),
			KeyPreview: fmt.Sprintf("k-%d", i), ValPreview: val,
		}
	}
	d.Messages.Set(msgs)
	d.Fetched.Set(true)
	d.SubTab.Set(state.SubTabMessages)
	d.FilterMode.Set(state.FilterRegex)
	d.MessageFilter.Set(`"order-00001\d"`)

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	waitFor(t, tt, "large regex filter result", func() bool {
		return tt.HasText("匹配 10 / 5000 条")
	})
}
