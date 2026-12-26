// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestLiveTailSummaryOmitsDiskCacheHint verifies the active tail summary keeps
// only the received / retained counts and does not append a disk-cache hint.
func TestLiveTailSummaryOmitsDiskCacheHint(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, tab.Topic)
	d.SubTab.Set(state.SubTabMessages)
	d.Fetched.Set(true)
	d.TailRunning.Set(true)
	d.TailReceived.Set(25)
	d.Messages.Set([]kafka.MessageRecord{{Topic: "orders", Partition: 0, Offset: 24, KeyPreview: "k", ValPreview: "v"}})

	tt := ui.NewTester(func() { TopicView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	for _, want := range []string{"实时消费中", "已接收 25 条", "保留最近 1 条"} {
		if !tt.HasText(want) {
			t.Errorf("live tail summary missing %q; texts=%q", want, tt.Texts())
		}
	}
	for _, unwanted := range []string{"已缓存到磁盘", "较早 ", "缓存"} {
		if tt.HasText(unwanted) {
			t.Errorf("live tail summary should not contain %q; texts=%q", unwanted, tt.Texts())
		}
	}
	checkClean(t, tt)
}
