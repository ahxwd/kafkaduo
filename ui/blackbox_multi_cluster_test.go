// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// These tests pin down the multi-connection story: two clusters stay online
// at once and both happen to use the same topic / consumer-group names. The
// assertions check the clusters through independent Kafka clients created
// fresh for every check — never through the app under test, and never
// through a long-lived client whose metadata cache could go stale after a
// topic is deleted.

func brokerCtx(t *testing.T) (context.Context, func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	return ctx, cancel
}

// newSeedClient returns a throwaway Kafka client used to prepare the cluster
// (seeding messages / committing offsets) before the app connects.
func newSeedClient(t *testing.T, cluster *kfake.Cluster) (*kgo.Client, func()) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatalf("seed client: %v", err)
	}
	return cl, func() { cl.Close() }
}

// brokerTopics reports the topic names the cluster actually serves, seen
// through a client created just for this check.
func brokerTopics(t *testing.T, cluster *kfake.Cluster) map[string]bool {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatalf("independent client: %v", err)
	}
	defer cl.Close()
	ctx, cancel := brokerCtx(t)
	defer cancel()
	md, err := kadm.NewClient(cl).ListTopics(ctx)
	if err != nil {
		t.Fatalf("list topics on broker: %v", err)
	}
	out := map[string]bool{}
	md.TopicsList().Each(func(topic string, _ int32) { out[topic] = true })
	return out
}

// brokerEndOffsets returns the high watermarks of a topic as the broker sees
// them, so message survival can be checked without reading records back.
func brokerEndOffsets(t *testing.T, cluster *kfake.Cluster, topic string) map[int32]int64 {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatalf("independent client: %v", err)
	}
	defer cl.Close()
	ctx, cancel := brokerCtx(t)
	defer cancel()
	offs, err := kadm.NewClient(cl).ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatalf("list end offsets for %s: %v", topic, err)
	}
	out := map[int32]int64{}
	for part, o := range offs[topic] {
		if o.Err != nil {
			t.Fatalf("end offset %s/%d: %v", topic, part, o.Err)
		}
		out[part] = o.Offset
	}
	if len(out) == 0 {
		t.Fatalf("broker reports no partitions for %s", topic)
	}
	return out
}

// brokerHasGroup reports whether the cluster still serves the consumer group.
func brokerHasGroup(t *testing.T, cluster *kfake.Cluster, group string) bool {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatalf("independent client: %v", err)
	}
	defer cl.Close()
	ctx, cancel := brokerCtx(t)
	defer cancel()
	groups, err := kadm.NewClient(cl).ListGroups(ctx)
	if err != nil {
		t.Fatalf("list groups on broker: %v", err)
	}
	_, ok := groups[group]
	return ok
}

// brokerGroupOffset returns the committed offset of group/topic/partition as
// the broker sees it.
func brokerGroupOffset(t *testing.T, cluster *kfake.Cluster, group, topic string, part int32) (int64, bool) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatalf("independent client: %v", err)
	}
	defer cl.Close()
	ctx, cancel := brokerCtx(t)
	defer cancel()
	offs, err := kadm.NewClient(cl).FetchOffsets(ctx, group)
	if err != nil {
		t.Fatalf("fetch offsets for %s: %v", group, err)
	}
	o, ok := offs.Lookup(topic, part)
	if !ok {
		return 0, false
	}
	return o.At, true
}

func seedMessages(t *testing.T, seedCl *kgo.Client, topic string, n int) {
	t.Helper()
	ctx, cancel := brokerCtx(t)
	defer cancel()
	recs := make([]*kgo.Record, 0, n)
	for i := 0; i < n; i++ {
		rec := kgo.StringRecord("m")
		rec.Topic = topic
		recs = append(recs, rec)
	}
	if err := seedCl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatalf("seed %s: %v", topic, err)
	}
}

// commitGroup creates an empty consumer group by committing offsets, the same
// shape of group the delete dialog allows deleting.
func commitGroup(t *testing.T, cl *kgo.Client, group, topic string) {
	t.Helper()
	ctx, cancel := brokerCtx(t)
	defer cancel()
	var os kadm.Offsets
	os.Add(kadm.Offset{Topic: topic, Partition: 0, At: 2, LeaderEpoch: -1})
	if _, err := kadm.NewClient(cl).CommitOffsets(ctx, group, os); err != nil {
		t.Fatalf("commit offsets for %s: %v", group, err)
	}
}

// TestBlackboxSameNameTopicsAcrossClustersStayIsolated connects two clusters
// that both have a topic named orders and deletes the one on cluster A. The
// independent clients must show A's orders gone while B's orders keeps its
// exact watermarks — the delete must never reach the other cluster.
func TestBlackboxSameNameTopicsAcrossClustersStayIsolated(t *testing.T) {
	clusterA := kfake.MustCluster(kfake.SeedTopics(1, "orders", "a-only"))
	defer clusterA.Close()
	clusterB := kfake.MustCluster(kfake.SeedTopics(1, "orders", "b-only"))
	defer clusterB.Close()

	seedA, closeSeedA := newSeedClient(t, clusterA)
	defer closeSeedA()
	seedB, closeSeedB := newSeedClient(t, clusterB)
	defer closeSeedB()
	seedMessages(t, seedA, "orders", 3)
	seedMessages(t, seedB, "orders", 5)

	pA := kafka.NewProfile()
	pA.ID = "mc-a"
	pA.Name = "集群甲"
	pA.BootstrapServers = strings.Join(clusterA.ListenAddrs(), ",")
	pA.Env = kafka.EnvProd
	pB := kafka.NewProfile()
	pB.ID = "mc-b"
	pB.Name = "集群乙"
	pB.BootstrapServers = strings.Join(clusterB.ListenAddrs(), ",")
	pB.Env = kafka.EnvProd

	st := newTestState(t, pA, pB)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	// Connect A, open its orders tab.
	connectProfile(t, tt, pA.Name)
	waitFor(t, tt, "cluster A connected", func() bool {
		return st.ConnStateOf(pA.ID).Status == state.StatusConnected && len(st.Runtime(pA.ID).Topics.Peek()) == 2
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

	// Connect B: it becomes the active cluster while A's tab stays open.
	connectProfile(t, tt, pB.Name)
	waitFor(t, tt, "cluster B connected", func() bool {
		return st.ConnStateOf(pB.ID).Status == state.StatusConnected && len(st.Runtime(pB.ID).Topics.Peek()) == 2
	})
	if st.ActiveProfileID.Peek() != pB.ID {
		t.Fatalf("active profile = %q, want %q after connecting B", st.ActiveProfileID.Peek(), pB.ID)
	}

	// Focus A's tab again; the workspace must switch the active profile back
	// to A so the delete acts on A.
	if err := tt.Click("Topic · orders"); err != nil {
		t.Fatalf("focus A orders tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "active profile back to A", func() bool {
		return st.ActiveProfileID.Peek() == pA.ID
	})

	// Delete A's orders with the full confirmation.
	if err := tt.Click("删除 Topic"); err != nil {
		t.Fatalf("open delete dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("输入资源名确认"); err != nil {
		t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("orders")
	tt.Frame()
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("confirm delete: %v (texts=%q)", err, tt.Texts())
	}

	waitFor(t, tt, "A loses orders in app", func() bool {
		return len(st.Runtime(pA.ID).Topics.Peek()) == 1
	})
	waitFor(t, tt, "broker A drops orders", func() bool {
		return !brokerTopics(t, clusterA)["orders"]
	})

	// Broker A: only a-only remains. Broker B: orders untouched with all
	// five messages, b-only untouched.
	if got := brokerTopics(t, clusterA); got["orders"] || !got["a-only"] {
		t.Errorf("cluster A after delete = %v, want only a-only", got)
	}
	gotB := brokerTopics(t, clusterB)
	if !gotB["orders"] || !gotB["b-only"] {
		t.Fatalf("cluster B topics changed: %v", gotB)
	}
	if offs := brokerEndOffsets(t, clusterB, "orders"); offs[0] != 5 {
		t.Errorf("cluster B orders end offset = %d, want 5", offs[0])
	}
	checkClean(t, tt)
}

// TestBlackboxSameNameGroupsAcrossClustersStayIsolated connects two clusters
// that both carry a consumer group named shared-group and deletes the one on
// cluster A. Cluster B's group must keep its committed offsets.
func TestBlackboxSameNameGroupsAcrossClustersStayIsolated(t *testing.T) {
	clusterA := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer clusterA.Close()
	clusterB := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer clusterB.Close()

	seedA, closeSeedA := newSeedClient(t, clusterA)
	defer closeSeedA()
	seedB, closeSeedB := newSeedClient(t, clusterB)
	defer closeSeedB()
	commitGroup(t, seedA, "shared-group", "orders")
	commitGroup(t, seedB, "shared-group", "orders")

	pA := kafka.NewProfile()
	pA.ID = "mg-a"
	pA.Name = "集群甲"
	pA.BootstrapServers = strings.Join(clusterA.ListenAddrs(), ",")
	pA.Env = kafka.EnvProd
	pB := kafka.NewProfile()
	pB.ID = "mg-b"
	pB.Name = "集群乙"
	pB.BootstrapServers = strings.Join(clusterB.ListenAddrs(), ",")
	pB.Env = kafka.EnvProd

	st := newTestState(t, pA, pB)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	// Connect A and open its groups tab with the group's detail loaded.
	connectProfile(t, tt, pA.Name)
	waitFor(t, tt, "cluster A connected", func() bool {
		return st.ConnStateOf(pA.ID).Status == state.StatusConnected
	})
	if err := tt.Click("消费组"); err != nil {
		t.Fatalf("open groups section: %v (texts=%q)", err, tt.Texts())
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

	// Connect B; it becomes active while A's groups tab stays open.
	connectProfile(t, tt, pB.Name)
	waitFor(t, tt, "cluster B connected", func() bool {
		return st.ConnStateOf(pB.ID).Status == state.StatusConnected
	})

	// Focus A's groups tab again; the workspace must make A active again.
	if err := tt.Click("消费组详情"); err != nil {
		t.Fatalf("focus A groups tab: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "active profile back to A", func() bool {
		return st.ActiveProfileID.Peek() == pA.ID
	})
	waitFor(t, tt, "A group detail still loaded", func() bool {
		d := st.Groups().Detail.Peek()
		return d != nil && d.Group == "shared-group"
	})

	// Delete A's shared-group with the typed confirmation.
	if err := tt.Click("删除消费组"); err != nil {
		t.Fatalf("open delete dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("输入资源名确认"); err != nil {
		t.Fatalf("focus typed confirm: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("shared-group")
	tt.Frame()
	if err := tt.Click("确认删除"); err != nil {
		t.Fatalf("confirm delete: %v (texts=%q)", err, tt.Texts())
	}

	waitFor(t, tt, "A loses the group in app", func() bool {
		return st.Groups().Detail.Peek() == nil && len(st.Groups().Groups.Peek()) == 0
	})
	waitFor(t, tt, "broker A drops the group", func() bool {
		return !brokerHasGroup(t, clusterA, "shared-group")
	})

	if brokerHasGroup(t, clusterA, "shared-group") {
		t.Error("cluster A still reports shared-group after delete")
	}
	if !brokerHasGroup(t, clusterB, "shared-group") {
		t.Error("cluster B lost shared-group — cross-cluster leak")
	}
	// B's committed offsets must survive untouched.
	if at, ok := brokerGroupOffset(t, clusterB, "shared-group", "orders", 0); !ok || at != 2 {
		t.Errorf("cluster B shared-group offset = %d (ok=%v), want orders/0 at 2", at, ok)
	}
	checkClean(t, tt)
}
