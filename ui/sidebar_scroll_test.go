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
)

// Sidebar navigation for long lists: the tree's scrollbar widens while the
// pointer hovers or drags, and letter anchor strips plus filtered-count
// labels make thousand-entry topic / group lists navigable without dragging.

func letterTestTopics() []kafka.TopicSummary {
	out := make([]kafka.TopicSummary, 0, 30)
	for i := 1; i <= 15; i++ {
		out = append(out, kafka.TopicSummary{Name: fmt.Sprintf("alpha-%02d", i)})
	}
	for i := 1; i <= 15; i++ {
		out = append(out, kafka.TopicSummary{Name: fmt.Sprintf("bravo-%02d", i)})
	}
	return out
}

func letterTestGroups() []kafka.GroupSummary {
	out := make([]kafka.GroupSummary, 0, 25)
	for i := 1; i <= 15; i++ {
		out = append(out, kafka.GroupSummary{Group: fmt.Sprintf("alpha-group-%02d", i), State: "Empty"})
	}
	for i := 1; i <= 10; i++ {
		out = append(out, kafka.GroupSummary{Group: fmt.Sprintf("bravo-group-%02d", i), State: "Empty"})
	}
	return out
}

// TestSidebarLetterStripJumpsAndCounts renders a full sidebar with 30 topics
// and 25 groups, verifies the strips and counts appear, and that tapping the
// anchor letters and typing into the filters keeps everything consistent.
func TestSidebarLetterStripJumpsAndCounts(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.TopicsProfile.Set(p.ID)
	st.Topics.Set(letterTestTopics())
	gd := st.Groups()
	gd.GroupsProfile.Set(p.ID)
	gd.Loaded.Set(true)
	gd.Groups.Set(letterTestGroups())

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	expandTree := func() {
		if err := tt.Click("展开或收起 " + p.Name); err != nil {
			t.Fatalf("toggle tree: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if tt.HasText("刷新 Topic 列表") {
			return
		}
		if err := tt.Click("展开或收起 " + p.Name); err != nil {
			t.Fatalf("expand tree: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
	}
	expandTree()

	// Counts show filtered over total for topics and groups.
	if !tt.HasText("30/30") {
		t.Errorf("topic count missing; texts=%q", tt.Texts())
	}
	if !tt.HasText("25/25") {
		t.Errorf("group count missing; texts=%q", tt.Texts())
	}

	// The anchor letters are tappable for both lists (a and b buckets).
	for _, letter := range []string{"a", "b"} {
		if err := tt.Click(letter); err != nil {
			t.Fatalf("tap anchor letter %q: %v (texts=%q)", letter, err, tt.Texts())
		}
		tt.Frame()
	}
	scrollSidebarToTop(t, tt)

	// Typing in the topic filter narrows the count; the strip letters stay.
	if err := tt.Click("搜索 Topic 主题"); err != nil {
		t.Fatalf("focus topic filter: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("alpha")
	tt.Frame()
	if !tt.HasText("15/30") {
		t.Errorf("filtered topic count missing; texts=%q", tt.Texts())
	}

	// The group filter counts independently.
	if err := tt.Click("搜索消费组"); err != nil {
		t.Fatalf("focus group filter: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("alpha")
	tt.Frame()
	if !tt.HasText("15/25") {
		t.Errorf("filtered group count missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestSidebarLetterStripHiddenForShortLists verifies the strip stays away
// when the list is too short to need it (no stray single-letter buttons).
func TestSidebarLetterStripHiddenForShortLists(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.TopicsProfile.Set(p.ID)
	st.Topics.Set([]kafka.TopicSummary{
		{Name: "orders"}, {Name: "payments"}, {Name: "users"},
	})

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	expandTree := func() {
		if err := tt.Click("展开或收起 " + p.Name); err != nil {
			t.Fatalf("toggle tree: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if tt.HasText("刷新 Topic 列表") {
			return
		}
		if err := tt.Click("展开或收起 " + p.Name); err != nil {
			t.Fatalf("expand tree: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
	}
	expandTree()
	if !tt.HasText("orders") {
		t.Fatalf("topics not listed; texts=%q", tt.Texts())
	}
	// A letter button would match exactly "o"; with three topics there is no
	// strip, so the click must fail.
	if err := tt.Click("o"); err == nil {
		t.Error("letter strip rendered for a three-topic list")
	}
	checkClean(t, tt)
}

// TestSidebarScrollbarStyle pins the sidebar's VS Code-style scrollbar: a
// comfortable grab width instead of the default 6 DIP thumb.
func TestSidebarScrollbarStyle(t *testing.T) {
	bar := sidebarScrollbarStyle()
	if bar.ThumbWidth < 10 {
		t.Fatalf("scrollbar thumb = %.0f DIP, want >= 10", bar.ThumbWidth)
	}
	if bar.TrackWidth < bar.ThumbWidth {
		t.Error("track narrower than its thumb")
	}
	if bar.MinLength < 24 {
		t.Error("thumb can collapse below the readable minimum")
	}

	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.TopicsProfile.Set(p.ID)
	st.Topics.Set(letterTestTopics())

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	expandTree := func() {
		if err := tt.Click("展开或收起 " + p.Name); err != nil {
			t.Fatalf("toggle tree: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
		if tt.HasText("刷新 Topic 列表") {
			return
		}
		if err := tt.Click("展开或收起 " + p.Name); err != nil {
			t.Fatalf("expand tree: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
	}
	expandTree()
	// Hovering rows and leaving again must render cleanly with the styled
	// bar in place.
	if err := tt.Hover("alpha-01"); err != nil {
		t.Fatalf("hover topic row: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Hover("集群概览"); err != nil {
		t.Fatalf("hover header: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	checkClean(t, tt)
}

// TestSidebarScrollbarLeftDrag verifies the wide sidebar scrollbar can be
// grabbed and dragged with the left mouse button: the context-menu strip
// above the tree must not swallow pointer presses meant for the scrollbar.
func TestSidebarScrollbarLeftDrag(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	seedSidebarTopicsAndGroups(t, st, p)

	const winH float32 = 760
	tt := ui.NewTester(func() { Root(st) }, 1380, winH)
	t.Cleanup(tt.Close)
	tt.Frame()
	if err := tt.Click("展开或收起 " + p.Name); err != nil {
		t.Fatalf("toggle tree: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("topic-01") {
		// If the tree toggled closed, open it again.
		if err := tt.Click("展开或收起 " + p.Name); err != nil {
			t.Fatalf("expand tree: %v (texts=%q)", err, tt.Texts())
		}
		tt.Frame()
	}
	first, ok := tt.Find("topic-01")
	if !ok {
		t.Fatalf("topic-01 missing at scroll top; texts=%q", tt.Texts())
	}
	// The thumb starts at the top of the track with the minimum length of
	// 40 DIPs; pressing near the first row's y is inside the thumb.
	head, ok := tt.Find("展开或收起 " + p.Name)
	if !ok {
		t.Fatalf("connection header missing; texts=%q", tt.Texts())
	}
	from := sidebarScrollbarPoint(tt, head.Center().Y)
	tt.Drag(from, ui.Point{X: from.X, Y: from.Y + 260})
	tt.Frame()
	if r, ok := tt.Find("topic-01"); ok && r.Y >= first.Y-1 {
		t.Fatalf("sidebar did not scroll after dragging thumb: topic-01 moved %v -> %v", first.Y, r.Y)
	}
	checkClean(t, tt)
}
