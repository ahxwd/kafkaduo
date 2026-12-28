// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"testing"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestBlackboxSidebarListsAndFolderMoveStayBoundToCluster drives the new
// sidebar usability features against two simultaneously connected clusters
// that share some resource names. Each sidebar Topics / consumer-group list and
// each list-row jump must stay bound to its own connection, and a multi-select
// batch drag to a folder must only change local folder assignments without
// clearing sessions or mixing cluster data.
func TestBlackboxSidebarListsAndFolderMoveStayBoundToCluster(t *testing.T) {
	clusterA := kfake.MustCluster(kfake.SeedTopics(1, "orders", "a-only"))
	clusterB := kfake.MustCluster(kfake.SeedTopics(1, "orders", "b-only"))
	t.Cleanup(clusterA.Close)
	t.Cleanup(clusterB.Close)

	seedA, closeSeedA := newSeedClient(t, clusterA)
	defer closeSeedA()
	seedB, closeSeedB := newSeedClient(t, clusterB)
	defer closeSeedB()
	commitGroup(t, seedA, "shared-group", "orders")
	commitGroup(t, seedA, "a-group", "orders")
	commitGroup(t, seedB, "shared-group", "orders")
	commitGroup(t, seedB, "b-group", "orders")

	pA := isolationProfile(t, "side-a", "集群甲", clusterA, kafka.EnvDev)
	pB := isolationProfile(t, "side-b", "集群乙", clusterB, kafka.EnvDev)
	st := newTestState(t, pA, pB)
	if err := st.CreateFolder(nil, "归档"); err != nil {
		t.Fatalf("create folder: %v", err)
	}
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, pA.Name)
	waitFor(t, tt, "A connected with topics/groups", func() bool {
		if st.ConnStateOf(pA.ID).Status != state.StatusConnected {
			return false
		}
		rta := st.Runtime(pA.ID)
		return len(rta.Topics.Peek()) == 2 && rta.Groups.Loaded.Peek() && len(rta.Groups.Groups.Peek()) == 2
	})
	connectProfile(t, tt, pB.Name)
	waitFor(t, tt, "B connected with topics/groups", func() bool {
		if st.ConnStateOf(pB.ID).Status != state.StatusConnected {
			return false
		}
		rtb := st.Runtime(pB.ID)
		return len(rtb.Topics.Peek()) == 2 && rtb.Groups.Loaded.Peek() && len(rtb.Groups.Groups.Peek()) == 2
	})
	if st.ActiveProfileID.Peek() != pB.ID {
		t.Fatalf("active profile after connecting B = %q, want B", st.ActiveProfileID.Peek())
	}
	if !tt.HasText("打开全部 Topics · "+pA.Name) || !tt.HasText("打开全部 Topics · "+pB.Name) {
		t.Fatalf("both expanded connections should expose their resource headers; texts=%q", tt.Texts())
	}

	// ---- All-Topics list for A while B is active ----------------
	if err := tt.Click("打开全部 Topics · " + pA.Name); err != nil {
		t.Fatalf("open A Topics list: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A Topics list active", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopicsList && tab.ProfileID == pA.ID && st.ActiveProfileID.Peek() == pA.ID
	})
	tt.Frame()
	if _, ok := tt.Find("打开 Topic a-only"); !ok {
		t.Fatalf("A Topics list missing a-only row; texts=%q", tt.Texts())
	}
	if _, ok := tt.Find("打开 Topic b-only"); ok {
		t.Fatalf("A Topics list leaked B's topic row; texts=%q", tt.Texts())
	}
	if err := tt.Click("打开 Topic a-only"); err != nil {
		t.Fatalf("jump to A topic a-only: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A topic tab opened from list", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopic && tab.Topic == "a-only" && tab.ProfileID == pA.ID && st.ActiveProfileID.Peek() == pA.ID
	})

	// ---- All-Topics list for B while A is active ----------------
	if err := tt.Click("打开全部 Topics · " + pB.Name); err != nil {
		t.Fatalf("open B Topics list: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "B Topics list active", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopicsList && tab.ProfileID == pB.ID && st.ActiveProfileID.Peek() == pB.ID
	})
	tt.Frame()
	if _, ok := tt.Find("打开 Topic b-only"); !ok {
		t.Fatalf("B Topics list missing b-only row; texts=%q", tt.Texts())
	}
	if _, ok := tt.Find("打开 Topic a-only"); ok {
		t.Fatalf("B Topics list leaked A's topic row; texts=%q", tt.Texts())
	}
	if err := tt.Click("打开 Topic b-only"); err != nil {
		t.Fatalf("jump to B topic b-only: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "B topic tab opened from list", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopic && tab.Topic == "b-only" && tab.ProfileID == pB.ID && st.ActiveProfileID.Peek() == pB.ID
	})

	// ---- All-consumer-groups list for A -------------------------
	if err := tt.Click("打开全部消费组 · " + pA.Name); err != nil {
		t.Fatalf("open A groups list: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A groups list active", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabGroupsList && tab.ProfileID == pA.ID && st.ActiveProfileID.Peek() == pA.ID
	})
	tt.Frame()
	if _, ok := tt.Find("打开消费组 a-group"); !ok {
		t.Fatalf("A groups list missing a-group row; texts=%q", tt.Texts())
	}
	if _, ok := tt.Find("打开消费组 b-group"); ok {
		t.Fatalf("A groups list leaked B's group row; texts=%q", tt.Texts())
	}
	if err := tt.Click("打开消费组 a-group"); err != nil {
		t.Fatalf("jump to A group a-group: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A group detail a-group loaded", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		if !ok || tab.Kind != state.TabGroups || tab.ProfileID != pA.ID || st.ActiveProfileID.Peek() != pA.ID {
			return false
		}
		d := st.Runtime(pA.ID).Groups.Detail.Peek()
		return d != nil && d.Group == "a-group"
	})

	// ---- All-consumer-groups list for B -------------------------
	if err := tt.Click("打开全部消费组 · " + pB.Name); err != nil {
		t.Fatalf("open B groups list: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "B groups list active", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabGroupsList && tab.ProfileID == pB.ID && st.ActiveProfileID.Peek() == pB.ID
	})
	tt.Frame()
	if _, ok := tt.Find("打开消费组 b-group"); !ok {
		t.Fatalf("B groups list missing b-group row; texts=%q", tt.Texts())
	}
	if _, ok := tt.Find("打开消费组 a-group"); ok {
		t.Fatalf("B groups list leaked A's group row; texts=%q", tt.Texts())
	}
	if err := tt.Click("打开消费组 b-group"); err != nil {
		t.Fatalf("jump to B group b-group: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "B group detail b-group loaded", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		if !ok || tab.Kind != state.TabGroups || tab.ProfileID != pB.ID || st.ActiveProfileID.Peek() != pB.ID {
			return false
		}
		d := st.Runtime(pB.ID).Groups.Detail.Peek()
		return d != nil && d.Group == "b-group"
	})
	// A's group detail must still be a-group, never overwritten by B.
	if d := st.Runtime(pA.ID).Groups.Detail.Peek(); d == nil || d.Group != "a-group" {
		t.Fatalf("A group detail after B operations = %+v, want a-group", d)
	}

	// ---- Multi-select both connected rows and drag into a folder --
	tt.HoldModifiers(ui.Cmd)
	if err := tt.Click("展开或收起 " + pA.Name); err != nil {
		tt.HoldModifiers(0)
		t.Fatalf("primary-modifier select A: %v (texts=%q)", err, tt.Texts())
	}
	tt.HoldModifiers(0)
	tt.Frame()
	tt.HoldModifiers(ui.Shift)
	if err := tt.Click("展开或收起 " + pB.Name); err != nil {
		tt.HoldModifiers(0)
		t.Fatalf("shift-select B: %v (texts=%q)", err, tt.Texts())
	}
	tt.HoldModifiers(0)
	tt.Frame()
	if !tt.HasText("已选 2 个连接") {
		t.Fatalf("both connected rows should be selected: texts=%q", tt.Texts())
	}
	folder, ok := tt.Find("展开或收起文件夹 归档")
	if !ok {
		t.Fatalf("folder row missing; texts=%q", tt.Texts())
	}
	rowB, ok := tt.Find("展开或收起 " + pB.Name)
	if !ok {
		t.Fatalf("B row missing; texts=%q", tt.Texts())
	}
	tt.Drag(rowB.Center(), folder.Center())
	tt.Frame()
	for _, p := range []kafka.ClusterProfile{pA, pB} {
		got, _ := st.Profile(p.ID)
		if got.Folder != "归档" {
			t.Errorf("profile %s folder after batch drag = %q, want 归档", p.ID, got.Folder)
		}
		if st.ConnStateOf(p.ID).Status != state.StatusConnected {
			t.Errorf("profile %s session disturbed by batch drag: %+v", p.ID, st.ConnStateOf(p.ID))
		}
	}
	if !tt.HasText("(2)") {
		t.Fatalf("folder count after drag missing (2); texts=%q", tt.Texts())
	}

	// Both clusters keep their own runtime data and open profile-bound tabs.
	rta := st.Runtime(pA.ID)
	rtb := st.Runtime(pB.ID)
	if names := topicNames(rta.Topics.Peek()); len(names) != 2 || names["a-only"] == false || names["orders"] == false {
		t.Errorf("A runtime topics after batch drag = %v", names)
	}
	if names := topicNames(rtb.Topics.Peek()); len(names) != 2 || names["b-only"] == false || names["orders"] == false {
		t.Errorf("B runtime topics after batch drag = %v", names)
	}
	if groups := rta.Groups.Groups.Peek(); len(groups) != 2 {
		t.Errorf("A runtime groups after batch drag = %+v", groups)
	}
	if groups := rtb.Groups.Groups.Peek(); len(groups) != 2 {
		t.Errorf("B runtime groups after batch drag = %+v", groups)
	}
	if d := rta.Groups.Detail.Peek(); d == nil || d.Group != "a-group" {
		t.Errorf("A group detail changed: %+v", d)
	}
	if d := rtb.Groups.Detail.Peek(); d == nil || d.Group != "b-group" {
		t.Errorf("B group detail changed: %+v", d)
	}
	if !brokerTopics(t, clusterA)["a-only"] || !brokerTopics(t, clusterB)["b-only"] {
		t.Error("broker topics changed unexpectedly")
	}
	if !brokerHasGroup(t, clusterA, "a-group") || !brokerHasGroup(t, clusterB, "b-group") {
		t.Error("broker consumer groups changed unexpectedly")
	}
	for _, tab := range st.Tabs.Peek() {
		if tab.ProfileID != pA.ID && tab.ProfileID != pB.ID {
			t.Errorf("unexpected tab profile: %+v", tab)
		}
	}
	// Both list tabs remain bound to their own profiles after the local move.
	if tabIDOfKindUI(st, state.TabTopicsList, pA.ID) == "" || tabIDOfKindUI(st, state.TabTopicsList, pB.ID) == "" {
		t.Errorf("profile-bound Topics list tabs were lost: %+v", st.Tabs.Peek())
	}
	checkClean(t, tt)
}

func topicNames(list []kafka.TopicSummary) map[string]bool {
	out := make(map[string]bool, len(list))
	for _, t := range list {
		out[t.Name] = true
	}
	return out
}

func tabIDOfKindUI(st *state.AppState, kind, profileID string) string {
	for _, t := range st.Tabs.Peek() {
		if t.Kind == kind && t.ProfileID == profileID {
			return t.ID
		}
	}
	return ""
}
