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

func anchorTopics(prefix string, n int) []kafka.TopicSummary {
	out := make([]kafka.TopicSummary, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, kafka.TopicSummary{
			Name:           fmt.Sprintf("%s-%03d", prefix, i),
			PartitionCount: 1,
			MessageCount:   10,
		})
	}
	return out
}

func anchorGroups(prefix string, n int) []kafka.GroupSummary {
	out := make([]kafka.GroupSummary, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, kafka.GroupSummary{
			Group:    fmt.Sprintf("%s-group-%03d", prefix, i),
			State:    "Stable",
			TotalLag: int64(i),
		})
	}
	return out
}

// TestAnchorRegistryDropsDisposedRows checks the registry semantics used by
// the sidebar letter strip: a disposed row unregisters only itself and can
// never remove a newer row registered under the same key.
func TestAnchorRegistryDropsDisposedRows(t *testing.T) {
	r := newAnchorRegistry()
	oldEntry := r.register("k", ui.Element{})
	if _, ok := r.element("k"); !ok {
		t.Fatal("registered element not found")
	}
	freshEntry := r.register("k", ui.Element{})
	r.unregister("k", oldEntry)
	if _, ok := r.element("k"); !ok {
		t.Fatal("stale cleanup removed the freshly registered row")
	}
	r.unregister("k", freshEntry)
	if _, ok := r.element("k"); ok {
		t.Fatal("cleaned-up row still resolves")
	}
}

// TestSidebarTopicAndGroupLetterJumps checks letter-strip jumps with two
// connections online at once and after a list refresh rebuilds the rows.
func TestSidebarTopicAndGroupLetterJumps(t *testing.T) {
	p1 := sampleProfile()
	p2 := kafka.NewProfile()
	p2.ID = "conn-second"
	p2.Name = "第二集群"
	p2.BootstrapServers = "127.0.0.1:19092"

	st := newTestState(t, p1, p2)
	st.ActiveProfileID.Set(p1.ID)

	rt1 := st.Runtime(p1.ID)
	rt2 := st.Runtime(p2.ID)
	topics1 := append(append(anchorTopics("alpha", 40), anchorTopics("quebec", 20)...), anchorTopics("zulu", 10)...)
	topics2 := anchorTopics("oscar", 40)
	rt1.Topics.Set(topics1)
	rt2.Topics.Set(topics2)
	rt1.TopicsLoaded.Set(true)
	rt2.TopicsLoaded.Set(true)

	groups1 := append(append(anchorGroups("alpha", 40), anchorGroups("quebec", 20)...), anchorGroups("zulu", 10)...)
	groups2 := anchorGroups("oscar", 40)
	rt1.Groups.Groups.Set(groups1)
	rt1.Groups.GroupsProfile.Set(p1.ID)
	rt1.Groups.Loaded.Set(true)
	rt2.Groups.Groups.Set(groups2)
	rt2.Groups.GroupsProfile.Set(p2.ID)
	rt2.Groups.Loaded.Set(true)

	st.ConnStates.Set(map[string]state.ConnState{
		p1.ID: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: len(topics1)},
	})
	tt := ui.NewTester(func() { Root(st) }, 1440, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	// Bring the second connection online while the first stays expanded.
	st.ConnStates.Set(map[string]state.ConnState{
		p1.ID: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: len(topics1)},
		p2.ID: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: len(topics2)},
	})
	tt.Frame()
	tt.Frame()
	if !tt.HasText("第二集群") {
		t.Fatalf("second connection row missing")
	}

	target := "quebec-000"
	before, ok := tt.Find(target)
	if !ok {
		t.Fatalf("target topic %q not found; texts=%q", target, tt.Texts())
	}
	t.Logf("before click: target=%+v", before)

	// The topic section starts near the top; collapse it so the group list
	// (rendered after topics) is reachable in the same viewport later.
	// First exercise the topic jump with two connections online.
	clickStripLetter(t, tt, "q")
	tt.Frame()
	after, ok := tt.Find(target)
	if !ok {
		t.Fatalf("target topic %q missing after jump", target)
	}
	t.Logf("after click: target=%+v", after)
	if after.Y < 0 || after.Y >= 900 || after.Y == before.Y {
		t.Fatalf("topic letter jump did not scroll target into view: before=%+v after=%+v", before, after)
	}
	if after.Y < 900*0.25 || after.Y > 900*0.75 {
		t.Errorf("topic letter jump should center target, not place it at an edge: after=%+v", after)
	}

	// A refreshed topic summary rebuilds the For rows; the jump must still
	// resolve to the new live row rather than a disposed one.
	changedTopics := append([]kafka.TopicSummary(nil), topics1...)
	for i := range changedTopics {
		changedTopics[i].MessageCount++
	}
	rt1.Topics.Set(changedTopics)
	tt.Frame()
	scrollSidebarToTop(t, tt)
	tt.Frame()
	before2, _ := tt.Find(target)
	if before2.Y == after.Y && before2.Y >= 0 && before2.Y < 900 {
		t.Logf("note: target still visible after refresh scroll: %+v", before2)
	}
	clickStripLetter(t, tt, "q")
	tt.Frame()
	after2, ok := tt.Find(target)
	if !ok {
		t.Fatalf("target topic %q missing after refresh", target)
	}
	if after2.Y < 0 || after2.Y >= 900 {
		t.Fatalf("topic jump failed after row rebuild: %+v (before %+v)", after2, before2)
	}

	// Now jump inside the consumer-group list. Collapse Topics first so the
	// group section fits on screen, then click the group strip's "q".
	scrollSidebarToTop(t, tt)
	if err := tt.Click("收起或展开 Topics"); err != nil {
		t.Fatalf("collapse topics: %v", err)
	}
	tt.Frame()
	scrollSidebarToTop(t, tt)
	tt.Frame()
	gtarget := "quebec-group-000"
	gBefore, ok := tt.Find(gtarget)
	if !ok {
		t.Fatalf("target group %q not found; texts=%q", gtarget, tt.Texts())
	}
	clickStripLetter(t, tt, "q")
	tt.Frame()
	gAfter, ok := tt.Find(gtarget)
	if !ok {
		t.Fatalf("target group %q missing after jump", gtarget)
	}
	if gAfter.Y < 0 || gAfter.Y >= 900 || gAfter.Y == gBefore.Y {
		t.Fatalf("group letter jump did not scroll target into view: before=%+v after=%+v", gBefore, gAfter)
	}
	if gAfter.Y < 900*0.25 || gAfter.Y > 900*0.75 {
		t.Errorf("group letter jump should center target, not place it at an edge: after=%+v", gAfter)
	}

	// Refresh groups (rebuilding rows with new lag numbers) and jump again.
	changed := append([]kafka.GroupSummary(nil), groups1...)
	for i := range changed {
		changed[i].TotalLag += 7
	}
	rt1.Groups.Groups.Set(changed)
	tt.Frame()
	scrollSidebarToTop(t, tt)
	tt.Frame()
	clickStripLetter(t, tt, "q")
	tt.Frame()
	gAfter2, ok := tt.Find(gtarget)
	if !ok {
		t.Fatalf("target group %q missing after refresh", gtarget)
	}
	if gAfter2.Y < 0 || gAfter2.Y >= 900 {
		t.Fatalf("group jump failed after row rebuild: %+v", gAfter2)
	}
	checkClean(t, tt)
}

// clickStripLetter clicks the letter-strip button for letter. The strip
// renders one button per letter; a second connection may render another
// strip with the same letters, so the first reachable one is clicked.
func clickStripLetter(t *testing.T, tt *ui.Tester, letter string) {
	t.Helper()
	if err := tt.Click(letter); err != nil {
		t.Fatalf("click letter strip %q: %v", letter, err)
	}
}

func scrollSidebarToTop(t *testing.T, tt *ui.Tester) {
	t.Helper()
	tt.Scroll(ui.Point{X: 150, Y: 420}, 0, -4000)
	tt.Frame()
}
