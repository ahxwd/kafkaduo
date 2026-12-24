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

func seedProfileTopics(t *testing.T, st *state.AppState, p kafka.ClusterProfile, prefix string) {
	t.Helper()
	topics := make([]kafka.TopicSummary, 0, 30)
	for i := 1; i <= 30; i++ {
		name := fmt.Sprintf("%s-%02d", prefix, i)
		topics = append(topics, kafka.TopicSummary{
			Name: name, PartitionCount: 1, ReplicationFactor: 1, MessageCount: 1,
			Partitions: []kafka.PartitionWatermark{{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, End: 1, Count: 1}},
		})
		d := st.TopicDataFor("topic:"+p.ID+":"+name, name)
		d.Fetched.Set(true)
	}
	rt := st.Runtime(p.ID)
	rt.Topics.Set(topics)
	if st.ActiveProfileID.Peek() == p.ID || st.ActiveProfileID.Peek() == "" {
		st.TopicsProfile.Set(p.ID)
		st.Topics.Set(topics)
	}
}

// TestSidebarLocateDoesNotReplayAfterRebuild is a regression for the sidebar
// jumping back to an old target after it is collapsed and expanded again.
func TestSidebarLocateDoesNotReplayAfterRebuild(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	seedSidebarTopicsAndGroups(t, st, p)
	st.OpenTopicTab(nil, "topic-01")
	st.OpenTopicTab(nil, "topic-30")
	st.SelectTab(nil, "topic:"+p.ID+":topic-01")

	const winH float32 = 760
	tt := ui.NewTester(func() { Root(st) }, 1380, winH)
	t.Cleanup(tt.Close)
	tt.Frame()

	// Clicking the topic-30 tab locates it in the sidebar.
	if err := tt.Click("Topic · topic-30"); err != nil {
		t.Fatalf("click topic-30 tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "topic-30 located", func() bool {
		return st.ActiveTabID.Peek() == "topic:"+p.ID+":topic-30" && visibleInSidebar(tt, "topic-30", winH)
	})

	// Scroll back up and open topic-01 from the sidebar (no new locate
	// request). The sidebar must stay where the user is, not jump back to
	// the previous tab target.
	tt.Scroll(ui.Point{X: 120, Y: 300}, 0, -10000)
	tt.Frame()
	if !visibleInSidebar(tt, "topic-01", winH) {
		t.Fatalf("scroll to top did not show topic-01")
	}
	if err := tt.Click("topic-01"); err != nil {
		t.Fatalf("click sidebar topic-01: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "topic-01 tab active", func() bool {
		return st.ActiveTabID.Peek() == "topic:"+p.ID+":topic-01"
	})
	if !visibleInSidebar(tt, "topic-01", winH) {
		t.Fatalf("clicking a sidebar topic should not scroll the sidebar away")
	}

	// Rebuilding the sidebar (collapse + expand) must not replay the old
	// topic-30 locate request and scroll away from topic-01.
	if err := tt.Click("收起侧边栏"); err != nil {
		t.Fatalf("collapse sidebar: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("展开侧边栏"); err != nil {
		t.Fatalf("expand sidebar: %v (texts=%q)", err, tt.Texts())
	}
	for i := 0; i < 8; i++ {
		tt.Frame()
	}
	if !visibleInSidebar(tt, "topic-01", winH) {
		t.Fatalf("sidebar replayed stale locate and jumped away from active topic-01; texts=%q", tt.Texts())
	}
	if st.ActiveTabID.Peek() != "topic:"+p.ID+":topic-01" {
		t.Fatalf("active tab changed after sidebar rebuild: %q", st.ActiveTabID.Peek())
	}
	checkClean(t, tt)
}

// TestClusterOverviewTabLocateAndTopicFilterVerify verifies the cluster
// overview tab locates its specific sidebar row even when collapsed, and a
// Topic tab clears a hiding sidebar Topic filter before revealing its row.
func TestClusterOverviewTabLocateAndTopicFilterVerify(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	seedSidebarTopicsAndGroups(t, st, p)
	st.OpenTopicTab(nil, "topic-01")
	st.OpenBrokersTab(nil)

	const winH float32 = 760
	tt := ui.NewTester(func() { Root(st) }, 1380, winH)
	t.Cleanup(tt.Close)
	tt.Frame()

	// Collapse the cluster group; clicking the cluster overview tab must
	// re-expand it and scroll the profile's overview item into view.
	if err := tt.Click("收起或展开集群"); err != nil {
		t.Fatalf("collapse cluster section: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("Topic · topic-01"); err != nil {
		t.Fatalf("focus topic tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "topic-01 located", func() bool {
		return st.ActiveTabID.Peek() == "topic:"+p.ID+":topic-01" && visibleInSidebar(tt, "topic-01", winH)
	})
	tt.Scroll(ui.Point{X: 120, Y: 300}, 0, -10000)
	tt.Frame()
	if err := tt.Click("标签 集群概览"); err != nil {
		t.Fatalf("click cluster overview tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "cluster overview sidebar row located", func() bool {
		return st.ActiveTabID.Peek() == "brokers:"+p.ID &&
			visibleInSidebar(tt, "集群概览 · "+p.Name, winH)
	})

	// Set a Topic search filter that would hide topic-01, then click the
	// topic-01 tab: the filter clears and the row is revealed.
	if err := tt.Click("Topic · topic-01"); err != nil {
		t.Fatalf("focus topic-01 tab again: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "topic-01 active", func() bool {
		return st.ActiveTabID.Peek() == "topic:"+p.ID+":topic-01"
	})
	tt.Scroll(ui.Point{X: 120, Y: 300}, 0, -10000)
	tt.Frame()
	if err := tt.Click("搜索 Topic 主题"); err != nil {
		t.Fatalf("focus topic filter: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("no-such-topic")
	tt.Frame()
	if !tt.HasText("没有匹配的 Topic") {
		t.Fatalf("topic filter should hide all rows; texts=%q", tt.Texts())
	}
	// Scroll away first so the locate request must perform real scrolling.
	tt.Scroll(ui.Point{X: 120, Y: 300}, 0, -10000)
	tt.Frame()
	if err := tt.Click("标签 Topic · topic-01"); err != nil {
		t.Fatalf("click topic-01 tab under filter: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "topic filter cleared and row located", func() bool {
		return visibleInSidebar(tt, "topic-01", winH) && !tt.HasText("没有匹配的 Topic")
	})
	checkClean(t, tt)
}

// TestRepeatedTabLocateRevealsActiveTopic alternates between multiple Topic
// tabs while scrolling the sidebar away each time: every click must land on
// the clicked tab's sidebar row without drifting after it settles.
func TestRepeatedTabLocateRevealsActiveTopic(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	seedSidebarTopicsAndGroups(t, st, p)
	names := []string{"topic-02", "topic-08", "topic-15", "topic-22", "topic-29"}
	for _, name := range names {
		st.OpenTopicTab(nil, name)
	}
	st.SelectTab(nil, "topic:"+p.ID+":topic-29")

	const winH float32 = 760
	tt := ui.NewTester(func() { Root(st) }, 1380, winH)
	t.Cleanup(tt.Close)
	tt.Frame()

	for round := 0; round < 2; round++ {
		for _, name := range names {
			// Scroll away manually so locate has to bring the row back.
			if round%2 == 0 {
				tt.Scroll(ui.Point{X: 120, Y: 300}, 0, -10000)
			} else {
				tt.Scroll(ui.Point{X: 120, Y: 300}, 0, 10000)
			}
			tt.Frame()
			if err := tt.Click("Topic · " + name); err != nil {
				t.Fatalf("round %d click %s tab: %v (texts=%q)", round, name, err, tt.Texts())
			}
			waitFor(t, tt, "reveal "+name, func() bool {
				return st.ActiveTabID.Peek() == "topic:"+p.ID+":"+name && visibleInSidebar(tt, name, winH)
			})
			for i := 0; i < 6; i++ {
				tt.Frame()
			}
			if !visibleInSidebar(tt, name, winH) {
				t.Fatalf("round %d: %s drifted out of sidebar view after settling", round, name)
			}
		}
	}
	// Clicking the already-active tab after scrolling away must locate it
	// again rather than being ignored as unchanged.
	last := names[len(names)-1]
	tt.Scroll(ui.Point{X: 120, Y: 300}, 0, -10000)
	tt.Frame()
	if err := tt.Click("Topic · " + last); err != nil {
		t.Fatalf("re-click active tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "active tab relocated", func() bool {
		return visibleInSidebar(tt, last, winH)
	})
	checkClean(t, tt)
}

// TestTopicTabLocateAcrossConnections verifies switching tabs between two
// connected clusters locates the right sidebar tree, expands a collapsed
// folder and clears a connection search filter when it hides the target.
func TestTopicTabLocateAcrossConnections(t *testing.T) {
	a := sampleProfile()
	a.ID = "conn-a"
	a.Name = "集群 A"
	a.Folder = "prod"
	b := sampleProfile()
	b.ID = "conn-b"
	b.Name = "集群 B"
	b.Folder = "prod"

	st := newTestState(t, a, b)
	prefs := st.Prefs.Peek()
	prefs.ConnectionFolders = []string{"prod"}
	st.Prefs.Set(prefs)
	st.ActiveProfileID.Set(a.ID)
	st.ConnStates.Set(map[string]state.ConnState{
		a.ID: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: 30},
		b.ID: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: 30},
	})
	st.TopicsProfile.Set(a.ID)
	st.Topics.Set([]kafka.TopicSummary{})
	seedProfileTopics(t, st, a, "a")
	seedProfileTopics(t, st, b, "b")
	st.TopicDataFor("topic:"+a.ID+":a-25", "a-25").Fetched.Set(true)
	st.TopicDataFor("topic:"+b.ID+":b-05", "b-05").Fetched.Set(true)

	st.OpenTopicTab(nil, "a-25")
	st.SetActiveProfile(nil, b.ID)
	st.OpenTopicTab(nil, "b-05")
	st.SetActiveProfile(nil, a.ID)
	// Activate the a-25 tab without issuing a locate request yet.
	st.SelectTab(nil, "topic:"+a.ID+":a-25")

	const winH float32 = 760
	tt := ui.NewTester(func() { Root(st) }, 1380, winH)
	t.Cleanup(tt.Close)
	tt.Frame()

	// Clicking tab B while in A switches profile and reveals b-05.
	if err := tt.Click("Topic · b-05"); err != nil {
		t.Fatalf("click b-05 tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "b-05 located in B", func() bool {
		return st.ActiveProfileID.Peek() == b.ID && st.ActiveTabID.Peek() == "topic:"+b.ID+":b-05" &&
			visibleInSidebar(tt, "b-05", winH)
	})

	// Collapse the prod folder: clicking the B tab still expands the folder
	// and reveals b-05.
	tt.Scroll(ui.Point{X: 120, Y: 300}, 0, -10000)
	tt.Frame()
	if err := tt.Click("展开或收起文件夹 prod"); err != nil {
		t.Fatalf("collapse prod folder: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("Topic · b-05"); err != nil {
		t.Fatalf("click b-05 tab again: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "collapsed folder expanded and b-05 located", func() bool {
		return visibleInSidebar(tt, "b-05", winH)
	})

	// Hide B with the connection search filter, then click the B tab: the
	// filter clears and the target location is revealed.
	if err := tt.Click("搜索连接"); err != nil {
		t.Fatalf("focus connection filter: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("集群 A")
	tt.Frame()
	if tt.HasText("展开或收起 集群 B") {
		t.Fatalf("connection filter should hide cluster B from the sidebar; texts=%q", tt.Texts())
	}
	if err := tt.Click("标签 Topic · b-05"); err != nil {
		t.Fatalf("click filtered b-05 tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "filter cleared and b-05 located", func() bool {
		return st.ActiveProfileID.Peek() == b.ID && visibleInSidebar(tt, "b-05", winH)
	})

	// Alternating back to A locates a-25 in A's tree.
	if err := tt.Click("Topic · a-25"); err != nil {
		t.Fatalf("click a-25 tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "a-25 located in A", func() bool {
		return st.ActiveProfileID.Peek() == a.ID && st.ActiveTabID.Peek() == "topic:"+a.ID+":a-25" &&
			visibleInSidebar(tt, "a-25", winH)
	})
	for i := 0; i < 6; i++ {
		tt.Frame()
	}
	if !visibleInSidebar(tt, "a-25", winH) {
		t.Fatalf("a-25 drifted out of view after settling")
	}
	checkClean(t, tt)
}
