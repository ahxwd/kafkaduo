// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"strings"
	"testing"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// These black-box tests pin the destructive-dialog isolation guarantee: a
// confirmation dialog opened for connection A keeps targeting A even if
// another connection becomes active while the dialog is still open. Both
// clusters deliberately share the same topic / group names.

func newIsolationClusterPair(t *testing.T, topics ...string) (*kfake.Cluster, *kfake.Cluster) {
	t.Helper()
	clusterA := kfake.MustCluster(kfake.SeedTopics(1, topics...))
	clusterB := kfake.MustCluster(kfake.SeedTopics(1, topics...))
	t.Cleanup(clusterA.Close)
	t.Cleanup(clusterB.Close)
	return clusterA, clusterB
}

func isolationProfile(t *testing.T, id, name string, cluster *kfake.Cluster, env string) kafka.ClusterProfile {
	t.Helper()
	p := kafka.NewProfile()
	p.ID = id
	p.Name = name
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-" + id
	p.Env = env
	return p
}

func TestBlackboxTopicDeleteDialogStaysBoundToOriginCluster(t *testing.T) {
	clusterA, clusterB := newIsolationClusterPair(t, "orders")
	seedA, closeA := newSeedClient(t, clusterA)
	defer closeA()
	seedB, closeB := newSeedClient(t, clusterB)
	defer closeB()
	seedMessages(t, seedA, "orders", 3)
	seedMessages(t, seedB, "orders", 5)

	pA := isolationProfile(t, "dlg-topic-a", "集群甲", clusterA, kafka.EnvProd)
	pB := isolationProfile(t, "dlg-topic-b", "集群乙", clusterB, kafka.EnvProd)
	st := newTestState(t, pA, pB)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	// Connect A and open its Topic tab.
	connectProfile(t, tt, pA.Name)
	waitFor(t, tt, "A connected", func() bool {
		return st.ConnStateOf(pA.ID).Status == state.StatusConnected && len(st.Runtime(pA.ID).Topics.Peek()) == 1
	})
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("open A orders: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A orders tab fetched", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		if !ok || tab.Kind != state.TabTopic || tab.Topic != "orders" || tab.ProfileID != pA.ID {
			return false
		}
		d := st.TopicDataFor(tab.ID, tab.Topic)
		return d.Fetched.Peek() && !d.Loading.Peek()
	})

	// Connect B (becomes active), then return to A's Topic tab.
	connectProfile(t, tt, pB.Name)
	waitFor(t, tt, "B connected", func() bool {
		return st.ConnStateOf(pB.ID).Status == state.StatusConnected && len(st.Runtime(pB.ID).Topics.Peek()) == 1
	})
	if err := tt.Click("Topic · orders"); err != nil {
		t.Fatalf("focus A topic tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "active back to A", func() bool { return st.ActiveProfileID.Peek() == pA.ID })

	// Open A's delete dialog, then switch the active connection to B while
	// the dialog is still open.
	if err := tt.Click("删除 Topic"); err != nil {
		t.Fatalf("open delete dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("生产环境高危操作：请输入 Topic “orders” 以确认。") {
		t.Fatalf("prod delete dialog missing; texts=%q", tt.Texts())
	}
	st.SetActiveProfile(nil, pB.ID)
	tt.Frame()
	if st.ActiveProfileID.Peek() != pB.ID {
		t.Fatalf("active profile = %q, want B", st.ActiveProfileID.Peek())
	}

	if err := tt.Click("输入资源名确认"); err != nil {
		t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("orders")
	tt.Frame()
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("confirm delete: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A removes orders in app", func() bool {
		return len(st.Runtime(pA.ID).Topics.Peek()) == 0
	})

	gotA := brokerTopics(t, clusterA)
	if gotA["orders"] {
		t.Error("cluster A orders still exists after confirmed delete")
	}
	gotB := brokerTopics(t, clusterB)
	if !gotB["orders"] {
		t.Fatal("cluster B orders was deleted by A's dialog — cross-cluster leak")
	}
	if offs := brokerEndOffsets(t, clusterB, "orders"); offs[0] != 5 {
		t.Errorf("cluster B orders end offset = %d, want 5", offs[0])
	}
	checkClean(t, tt)
}

func TestBlackboxGroupDeleteDialogStaysBoundToOriginCluster(t *testing.T) {
	clusterA, clusterB := newIsolationClusterPair(t, "orders")
	seedA, closeA := newSeedClient(t, clusterA)
	defer closeA()
	seedB, closeB := newSeedClient(t, clusterB)
	defer closeB()
	commitGroup(t, seedA, "shared-group", "orders")
	commitGroup(t, seedB, "shared-group", "orders")

	pA := isolationProfile(t, "dlg-group-a", "集群甲", clusterA, kafka.EnvProd)
	pB := isolationProfile(t, "dlg-group-b", "集群乙", clusterB, kafka.EnvProd)
	st := newTestState(t, pA, pB)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	// Connect A and open its groups tab with shared-group selected.
	connectProfile(t, tt, pA.Name)
	waitFor(t, tt, "A connected", func() bool {
		return st.ConnStateOf(pA.ID).Status == state.StatusConnected
	})
	if err := tt.Click("消费组"); err != nil {
		t.Fatalf("open A groups: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A groups loaded", func() bool {
		return st.Groups().Loaded.Peek() && len(st.Groups().Groups.Peek()) == 1
	})
	if err := tt.Click("shared-group"); err != nil {
		t.Fatalf("select group: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A group detail loaded", func() bool {
		d := st.Groups().Detail.Peek()
		return d != nil && d.Group == "shared-group"
	})

	// Connect B (active), then return to A's groups tab.
	connectProfile(t, tt, pB.Name)
	waitFor(t, tt, "B connected", func() bool {
		return st.ConnStateOf(pB.ID).Status == state.StatusConnected
	})
	if err := tt.Click("消费组详情"); err != nil {
		t.Fatalf("focus A groups tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "active back to A", func() bool { return st.ActiveProfileID.Peek() == pA.ID })
	waitFor(t, tt, "A group detail restored", func() bool {
		d := st.Groups().Detail.Peek()
		return d != nil && d.Group == "shared-group"
	})

	// Open A's delete-group dialog, then switch the active connection to B.
	if err := tt.Click("删除消费组"); err != nil {
		t.Fatalf("open delete group dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("生产环境高危操作：请输入 消费组 “shared-group” 以确认。") {
		t.Fatalf("prod delete-group dialog missing; texts=%q", tt.Texts())
	}
	st.SetActiveProfile(nil, pB.ID)
	tt.Frame()

	if err := tt.Click("输入资源名确认"); err != nil {
		t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("shared-group")
	tt.Frame()
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("confirm delete group: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A drops the group in app", func() bool {
		return st.Runtime(pA.ID).Groups.Detail.Peek() == nil && len(st.Runtime(pA.ID).Groups.Groups.Peek()) == 0
	})

	if brokerHasGroup(t, clusterA, "shared-group") {
		t.Error("cluster A still reports shared-group after delete")
	}
	if !brokerHasGroup(t, clusterB, "shared-group") {
		t.Fatal("cluster B lost shared-group — cross-cluster leak")
	}
	if at, ok := brokerGroupOffset(t, clusterB, "shared-group", "orders", 0); !ok || at != 2 {
		t.Errorf("cluster B shared-group offset = %d ok=%v, want 2", at, ok)
	}
	checkClean(t, tt)
}

func TestBlackboxGroupResetDialogStaysBoundToOriginCluster(t *testing.T) {
	clusterA, clusterB := newIsolationClusterPair(t, "orders")
	seedA, closeA := newSeedClient(t, clusterA)
	defer closeA()
	seedB, closeB := newSeedClient(t, clusterB)
	defer closeB()
	seedMessages(t, seedA, "orders", 2)
	seedMessages(t, seedB, "orders", 2)
	commitGroup(t, seedA, "shared-group", "orders")
	commitGroup(t, seedB, "shared-group", "orders")

	pA := isolationProfile(t, "rst-group-a", "集群甲", clusterA, kafka.EnvProd)
	pB := isolationProfile(t, "rst-group-b", "集群乙", clusterB, kafka.EnvProd)
	st := newTestState(t, pA, pB)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, pA.Name)
	waitFor(t, tt, "A connected", func() bool {
		return st.ConnStateOf(pA.ID).Status == state.StatusConnected
	})
	if err := tt.Click("消费组"); err != nil {
		t.Fatalf("open A groups: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A groups loaded", func() bool {
		return st.Groups().Loaded.Peek() && len(st.Groups().Groups.Peek()) == 1
	})
	if err := tt.Click("shared-group"); err != nil {
		t.Fatalf("select group: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A group detail loaded", func() bool {
		d := st.Groups().Detail.Peek()
		return d != nil && d.Group == "shared-group" && st.Groups().ResetTopic.Peek() == "orders"
	})

	connectProfile(t, tt, pB.Name)
	waitFor(t, tt, "B connected", func() bool {
		return st.ConnStateOf(pB.ID).Status == state.StatusConnected
	})
	if err := tt.Click("消费组详情"); err != nil {
		t.Fatalf("focus A groups tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "active back to A", func() bool { return st.ActiveProfileID.Peek() == pA.ID })
	waitFor(t, tt, "A group detail restored", func() bool {
		d := st.Groups().Detail.Peek()
		return d != nil && d.Group == "shared-group"
	})

	// Open A's reset-offset confirmation (default Earliest), then switch the
	// active connection to B while the dialog stays open.
	if err := tt.Click("修改消费组 Offset"); err != nil {
		t.Fatalf("open reset panel: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("修改 Offset…"); err != nil {
		t.Fatalf("open reset confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("确认修改消费组 Offset") || !tt.HasText("生产环境高危操作：请输入 消费组 “shared-group” 以确认。") {
		t.Fatalf("prod reset dialog missing; texts=%q", tt.Texts())
	}
	st.SetActiveProfile(nil, pB.ID)
	tt.Frame()

	if err := tt.Click("输入资源名确认"); err != nil {
		t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("shared-group")
	tt.Frame()
	if err := tt.Click("确认修改"); err != nil {
		t.Fatalf("confirm reset: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A reset finishes", func() bool {
		gd := st.Runtime(pA.ID).Groups
		return !gd.Resetting.Peek() && len(gd.ResetResult.Peek()) > 0
	})
	if at, ok := brokerGroupOffset(t, clusterA, "shared-group", "orders", 0); !ok || at != 0 {
		t.Errorf("cluster A shared-group offset = %d ok=%v, want 0 after earliest reset", at, ok)
	}
	if at, ok := brokerGroupOffset(t, clusterB, "shared-group", "orders", 0); !ok || at != 2 {
		t.Errorf("cluster B shared-group offset = %d ok=%v, want 2 (cross-cluster reset)", at, ok)
	}
	checkClean(t, tt)
}
