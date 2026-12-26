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

// TestLiveTailSummaryShowsDiskCacheHint verifies the active tail summary tells
// the user that older retained records live in the per-tab disk cache while
// only the newest hot slice remains in memory.
func TestLiveTailSummaryShowsDiskCacheHint(t *testing.T) {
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
	d.DiskCacheCount.Set(4)
	d.DiskCacheBytes.Set(2 << 20)

	tt := ui.NewTester(func() { TopicView(st, tab) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	for _, want := range []string{"实时消费中", "已接收 25 条", "较早 4 条", "已缓存到磁盘"} {
		if !tt.HasText(want) {
			t.Errorf("live tail summary missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}
