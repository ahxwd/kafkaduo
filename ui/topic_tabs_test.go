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

func seedSidebarTopicsAndGroups(t *testing.T, st *state.AppState, p kafka.ClusterProfile) {
	t.Helper()
	topics := make([]kafka.TopicSummary, 0, 30)
	for i := 1; i <= 30; i++ {
		name := fmt.Sprintf("topic-%02d", i)
		topics = append(topics, kafka.TopicSummary{
			Name: name, PartitionCount: 1, ReplicationFactor: 1, MessageCount: 1,
			Partitions: []kafka.PartitionWatermark{{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, End: 1, Count: 1}},
		})
		d := st.TopicDataFor("topic:"+p.ID+":"+name, name)
		d.Fetched.Set(true)
	}
	st.TopicsProfile.Set(p.ID)
	st.Topics.Set(topics)
	rt := st.Runtime(p.ID)
	rt.Topics.Set(topics)

	groups := make([]kafka.GroupSummary, 0, 30)
	for i := 1; i <= 30; i++ {
		groups = append(groups, kafka.GroupSummary{Group: fmt.Sprintf("group-%02d", i), State: "Stable", TotalLag: int64(i)})
	}
	gd := rt.Groups
	gd.GroupsProfile.Set(p.ID)
	gd.Groups.Set(groups)
	gd.Loaded.Set(true)
	gd.SelectedGroup.Set("group-30")
}

// TestTopicTabsSidebarLocate verifies multiple Topic tabs stay open and
// clicking a tab reveals its sidebar row even when the Topics section is
// collapsed, the target is scrolled out of view, or the sidebar was collapsed.
func TestTopicTabsSidebarLocate(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	seedSidebarTopicsAndGroups(t, st, p)

	st.OpenTopicTab(nil, "topic-01")
	st.OpenTopicTab(nil, "topic-30")
	if len(st.Tabs.Peek()) != 2 {
		t.Fatalf("topic tabs = %+v, want two tabs", st.Tabs.Peek())
	}
	st.SelectTab(nil, "topic:"+p.ID+":topic-01")

	const winH float32 = 760
	tt := ui.NewTester(func() { Root(st) }, 1380, winH)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("Topic · topic-01") || !tt.HasText("Topic · topic-30") {
		t.Fatalf("both Topic tabs should be visible; texts=%q", tt.Texts())
	}

	// Collapse Topics so topic-30 is unmounted, then click its tab: the
	// section expands and the row scrolls into the visible sidebar area.
	if err := tt.Click("收起或展开 Topics"); err != nil {
		t.Fatalf("collapse Topics: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if _, ok := tt.Find("topic-30"); ok {
		t.Fatalf("topic-30 should be hidden while Topics is collapsed; texts=%q", tt.Texts())
	}
	if err := tt.Click("Topic · topic-30"); err != nil {
		t.Fatalf("click topic-30 tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "topic-30 sidebar row visible", func() bool {
		if st.ActiveTabID.Peek() != "topic:"+p.ID+":topic-30" {
			return false
		}
		r, ok := tt.Find("topic-30")
		return ok && r.Y > 38 && r.Y+r.H < winH-28
	})

	// Collapse the whole sidebar and click the other Topic tab: the sidebar
	// expands again and reveals topic-01.
	if err := tt.Click("收起侧边栏"); err != nil {
		t.Fatalf("collapse sidebar: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if _, ok := tt.Find("搜索连接"); ok {
		t.Fatalf("sidebar should be collapsed; texts=%q", tt.Texts())
	}
	if err := tt.Click("Topic · topic-01"); err != nil {
		t.Fatalf("click topic-01 tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "sidebar expanded and topic-01 visible", func() bool {
		if st.ActiveTabID.Peek() != "topic:"+p.ID+":topic-01" {
			return false
		}
		if _, ok := tt.Find("搜索连接"); !ok {
			return false
		}
		r, ok := tt.Find("topic-01")
		return ok && r.Y > 38 && r.Y+r.H < winH-28
	})
	checkClean(t, tt)
}

// TestGroupsTabSidebarLocate verifies clicking the singleton consumer-group
// tab reveals its currently selected consumer group in the sidebar.
func TestGroupsTabSidebarLocate(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	seedSidebarTopicsAndGroups(t, st, p)
	topicTab := state.WorkspaceTab{ID: "topic:" + p.ID + ":topic-01", Kind: state.TabTopic, Title: "Topic · topic-01", Topic: "topic-01", ProfileID: p.ID}
	groupsTab := state.WorkspaceTab{ID: "groups:" + p.ID, Kind: state.TabGroups, Title: "消费组详情", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{topicTab, groupsTab})
	st.ActiveTabID.Set(topicTab.ID)

	const winH float32 = 760
	tt := ui.NewTester(func() { Root(st) }, 1380, winH)
	t.Cleanup(tt.Close)
	tt.Frame()
	// Collapse Topics first so the consumer-group section header moves into
	// the visible part of the sidebar before collapsing it.
	if err := tt.Click("收起或展开 Topics"); err != nil {
		t.Fatalf("collapse Topics: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("收起或展开消费组"); err != nil {
		t.Fatalf("collapse groups: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if _, ok := tt.Find("group-30"); ok {
		t.Fatalf("group-30 should be hidden while consumer groups is collapsed; texts=%q", tt.Texts())
	}
	if err := tt.Click("消费组详情"); err != nil {
		t.Fatalf("click groups tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "group-30 sidebar row visible", func() bool {
		if st.ActiveTabID.Peek() != groupsTab.ID {
			return false
		}
		r, ok := tt.Find("group-30")
		return ok && r.Y > 38 && r.Y+r.H < winH-28
	})
	checkClean(t, tt)
}

// TestSettingsMaxTopicTabs verifies the per-connection Topic tab limit is
// editable in settings, rejects values outside 1–10 and persists valid values.
func TestSettingsMaxTopicTabs(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	focusMaxTabs := func() {
		t.Helper()
		scrollSettingsTo(t, tt, "每个连接最多 Topic 标签")
		panel, ok := tt.Find("设置")
		if !ok {
			t.Fatalf("settings panel missing; texts=%q", tt.Texts())
		}
		tt.Scroll(ui.Point{X: panel.X + panel.W - 40, Y: panel.Y + panel.H*0.5}, 0, 120)
		tt.Frame()
		if err := tt.Click("每个连接最多 Topic 标签"); err != nil {
			t.Fatalf("focus max Topic tabs: %v (texts=%q)", err, tt.Texts())
		}
	}
	focusMaxTabs()
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("11")
	if err := tt.Click("应用"); err != nil {
		t.Fatalf("apply invalid value: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("每个连接最多 Topic 标签数需为 1–10 的整数") {
		t.Fatalf("missing validation message; texts=%q", tt.Texts())
	}
	if st.Prefs.Peek().MaxTopicTabs != 0 {
		t.Fatalf("invalid value should not persist, got %d", st.Prefs.Peek().MaxTopicTabs)
	}

	focusMaxTabs()
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("10")
	if err := tt.Click("应用"); err != nil {
		t.Fatalf("apply valid value: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "max topic tabs saved", func() bool {
		return st.Prefs.Peek().MaxTopicTabs == 10
	})
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded.Preferences.MaxTopicTabs; got != 10 {
		t.Fatalf("persisted max_topic_tabs = %d, want 10", got)
	}
	checkClean(t, tt)
}
