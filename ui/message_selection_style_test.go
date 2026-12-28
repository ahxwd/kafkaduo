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

// TestSelectedMessageRowTextIsReadable guards against muted cell colors
// overriding the selected row's text color: the timestamp and size cells in a
// selected message row must inherit the row's high-contrast text color.
func TestSelectedMessageRowTextIsReadable(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{
		Name: "orders", PartitionCount: 1, ReplicationFactor: 1, MessageCount: 1,
		Partitions: []kafka.PartitionWatermark{{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, Start: 0, End: 1, Count: 1}},
	}})
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.Partitions.Set(st.Topics.Peek()[0].Partitions)
	msgs := []kafka.MessageRecord{{
		Topic: "orders", Partition: 0, Offset: 0, Timestamp: 1700000000000,
		Key: []byte("k1"), Value: []byte("selected-message"),
		KeySize: 2, ValueSize: 16, KeyPreview: "k1", ValPreview: "selected-message",
		PartitionStart: 0, PartitionEnd: 1,
	}}
	d.Messages.Set(msgs)
	d.Fetched.Set(true)
	d.SelectedKey.Set(state.MessageKey(msgs[0]))

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("click messages tab: %v", err)
	}
	tt.Frame()
	if err := tt.Click("隐藏详情"); err != nil {
		t.Fatalf("hide detail: %v", err)
	}
	tt.Frame()
	ts := formatTime(msgs[0].Timestamp)
	r, ok := tt.Find(ts)
	if !ok {
		t.Fatalf("timestamp cell %q not found; texts=%q", ts, tt.Texts())
	}
	img := tt.Image()
	maxLum := 0.0
	for y := int(r.Y); y < int(r.Y+r.H); y++ {
		for x := int(r.X); x < int(r.X+r.W); x++ {
			if x < 0 || y < 0 || x >= img.Bounds().Dx() || y >= img.Bounds().Dy() {
				continue
			}
			c := img.RGBAAt(x, y)
			lum := 0.2126*float64(c.R) + 0.7152*float64(c.G) + 0.0722*float64(c.B)
			if lum > maxLum {
				maxLum = lum
			}
		}
	}
	if maxLum < 160 {
		t.Fatalf("selected row timestamp text has no readable bright pixels (max luminance %.0f); muted color is overriding the selected row text", maxLum)
	}
}
