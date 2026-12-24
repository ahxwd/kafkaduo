// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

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
)

// Mutation-isolation tests: two clusters deliberately have the same topic and
// consumer-group names. Every check reads the broker through an independent
// client so the assertions verify actual cluster state, not app signals.

func isoProfile(t *testing.T, id, name string, cluster *kfake.Cluster, env string, readOnly bool) kafka.ClusterProfile {
	t.Helper()
	p := kafka.NewProfile()
	p.ID = id
	p.Name = name
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-" + id
	p.Env = env
	p.ReadOnly = readOnly
	return p
}

func isoClient(t *testing.T, cluster *kfake.Cluster) (*kgo.Client, context.Context, context.CancelFunc) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatalf("independent client: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	return cl, ctx, cancel
}

func isoSeed(t *testing.T, cluster *kfake.Cluster, topic string, n int) {
	t.Helper()
	cl, ctx, cancel := isoClient(t, cluster)
	defer cancel()
	defer cl.Close()
	recs := make([]*kgo.Record, 0, n)
	for i := 0; i < n; i++ {
		r := kgo.StringRecord("m")
		r.Topic = topic
		recs = append(recs, r)
	}
	if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatalf("seed %s: %v", topic, err)
	}
}

func isoCommit(t *testing.T, cluster *kfake.Cluster, group, topic string, at int64) {
	t.Helper()
	cl, ctx, cancel := isoClient(t, cluster)
	defer cancel()
	defer cl.Close()
	var os kadm.Offsets
	os.Add(kadm.Offset{Topic: topic, Partition: 0, At: at, LeaderEpoch: -1})
	if _, err := kadm.NewClient(cl).CommitOffsets(ctx, group, os); err != nil {
		t.Fatalf("commit %s: %v", group, err)
	}
}

func isoTopics(t *testing.T, cluster *kfake.Cluster) map[string]kadm.TopicDetail {
	t.Helper()
	cl, ctx, cancel := isoClient(t, cluster)
	defer cancel()
	defer cl.Close()
	md, err := kadm.NewClient(cl).ListTopics(ctx)
	if err != nil {
		t.Fatalf("list topics: %v", err)
	}
	return md
}

func isoPartitionCount(t *testing.T, cluster *kfake.Cluster, topic string) int {
	t.Helper()
	td, ok := isoTopics(t, cluster)[topic]
	if !ok {
		return 0
	}
	return len(td.Partitions)
}

func isoStartOffset(t *testing.T, cluster *kfake.Cluster, topic string, part int32) int64 {
	t.Helper()
	cl, ctx, cancel := isoClient(t, cluster)
	defer cancel()
	defer cl.Close()
	offs, err := kadm.NewClient(cl).ListStartOffsets(ctx, topic)
	if err != nil {
		t.Fatalf("list start offsets: %v", err)
	}
	o, ok := offs.Lookup(topic, part)
	if !ok || o.Err != nil {
		t.Fatalf("start offset %s/%d: %+v ok=%v", topic, part, o, ok)
	}
	return o.Offset
}

func isoHasGroup(t *testing.T, cluster *kfake.Cluster, group string) bool {
	t.Helper()
	cl, ctx, cancel := isoClient(t, cluster)
	defer cancel()
	defer cl.Close()
	groups, err := kadm.NewClient(cl).ListGroups(ctx)
	if err != nil {
		t.Fatalf("list groups: %v", err)
	}
	_, ok := groups[group]
	return ok
}

func isoGroupOffset(t *testing.T, cluster *kfake.Cluster, group, topic string, part int32) (int64, bool) {
	t.Helper()
	cl, ctx, cancel := isoClient(t, cluster)
	defer cancel()
	defer cl.Close()
	offs, err := kadm.NewClient(cl).FetchOffsets(ctx, group)
	if err != nil {
		t.Fatalf("fetch offsets %s: %v", group, err)
	}
	o, ok := offs.Lookup(topic, part)
	if !ok {
		return 0, false
	}
	return o.At, true
}

// runIsolationMutation invokes fn from a real UI context (so RunProfileAsync
// can post its completion) and drains frames until check passes.
func runIsolationMutation(t *testing.T, fn func(c *ui.Context), what string, check func() bool) {
	t.Helper()
	tt := ui.NewTester(func() {
		ui.Button("run").OnClick(func() { fn(ui.Current()) })
	}, 320, 120)
	defer tt.Close()
	if err := tt.Click("run"); err != nil {
		t.Fatalf("click mutation: %v", err)
	}
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		tt.Frame()
		if check() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestExplicitProfileMutationsNeverTouchOtherCluster(t *testing.T) {
	clusterA := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer clusterA.Close()
	clusterB := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer clusterB.Close()

	isoSeed(t, clusterA, "orders", 3)
	isoSeed(t, clusterB, "orders", 5)
	isoCommit(t, clusterA, "shared-group", "orders", 2)
	isoCommit(t, clusterB, "shared-group", "orders", 2)

	pA := isoProfile(t, "iso-a", "集群甲", clusterA, kafka.EnvProd, false)
	pB := isoProfile(t, "iso-b", "集群乙", clusterB, kafka.EnvProd, false)
	st, _ := newV016State(t, pA, pB)
	st.setConnState(pA.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	st.setConnState(pB.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	// B is the active connection for every operation; all mutations explicitly
	// target A and must leave B's same-named topic/group untouched.
	st.SetActiveProfile(nil, pB.ID)

	tabA := WorkspaceTab{ID: "topic:" + pA.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: pA.ID}
	st.Tabs.Set([]WorkspaceTab{tabA})
	st.ActiveTabID.Set(tabA.ID)
	st.TopicDataFor(tabA.ID, "orders")

	// Tab-bound modification: add partitions to A's orders only.
	runIsolationMutation(t, func(c *ui.Context) {
		st.AddPartitions(c, tabA.ID, 2)
	}, "A orders gains a partition", func() bool {
		return isoPartitionCount(t, clusterA, "orders") == 2
	})
	if got := isoPartitionCount(t, clusterB, "orders"); got != 1 {
		t.Fatalf("cluster B orders partition count = %d, want 1 (cross-cluster mutation)", got)
	}

	// Tab-bound deletion of records on A only.
	runIsolationMutation(t, func(c *ui.Context) {
		st.DeleteRecords(c, tabA.ID, 0, 2)
	}, "A orders start offset advances", func() bool {
		return isoStartOffset(t, clusterA, "orders", 0) == 2
	})
	if got := isoStartOffset(t, clusterB, "orders", 0); got != 0 {
		t.Fatalf("cluster B orders start offset = %d, want 0 (cross-cluster delete-records)", got)
	}

	// Offset reset on A only: Latest should jump A to 3 (its log end) while
	// B keeps its committed offset 2 (B's log end is 5).
	runIsolationMutation(t, func(c *ui.Context) {
		st.ResetGroupOffsetsFor(c, pA.ID, kafka.ResetRequest{Group: "shared-group", Topic: "orders", Mode: kafka.ResetLatest})
	}, "A shared-group reset to latest", func() bool {
		at, ok := isoGroupOffset(t, clusterA, "shared-group", "orders", 0)
		return ok && at == 3
	})
	if at, ok := isoGroupOffset(t, clusterB, "shared-group", "orders", 0); !ok || at != 2 {
		t.Fatalf("cluster B shared-group offset = %d ok=%v, want 2 (cross-cluster reset)", at, ok)
	}

	// Delete the group on A only.
	runIsolationMutation(t, func(c *ui.Context) {
		st.DeleteGroupFor(c, pA.ID, "shared-group")
	}, "A shared-group deleted", func() bool {
		return !isoHasGroup(t, clusterA, "shared-group")
	})
	if !isoHasGroup(t, clusterB, "shared-group") {
		t.Fatal("cluster B lost shared-group after deleting A's group")
	}
	if at, ok := isoGroupOffset(t, clusterB, "shared-group", "orders", 0); !ok || at != 2 {
		t.Fatalf("cluster B group offset after A delete = %d ok=%v, want 2", at, ok)
	}

	// Create a topic on A only while B is active.
	runIsolationMutation(t, func(c *ui.Context) {
		st.CreateTopicWithConfigFor(c, pA.ID, "only-on-a", 1, 1, nil)
	}, "A gains only-on-a", func() bool {
		_, ok := isoTopics(t, clusterA)["only-on-a"]
		return ok
	})
	if _, ok := isoTopics(t, clusterB)["only-on-a"]; ok {
		t.Fatal("only-on-a leaked to cluster B")
	}

	// Delete topic orders on A only; B's orders and messages survive.
	runIsolationMutation(t, func(c *ui.Context) {
		st.DeleteTopicFor(c, pA.ID, "orders")
	}, "A orders deleted", func() bool {
		_, ok := isoTopics(t, clusterA)["orders"]
		return !ok
	})
	gotB := isoTopics(t, clusterB)
	if _, ok := gotB["orders"]; !ok {
		t.Fatal("cluster B lost orders after deleting A's same-named topic")
	}
	if len(gotB["orders"].Partitions) != 1 {
		t.Fatalf("cluster B orders partitions changed: %+v", gotB["orders"].Partitions)
	}
}

func TestReadOnlyProfileMutationsBlockedEvenWhenWritableProfileActive(t *testing.T) {
	clusterA := kfake.MustCluster(kfake.SeedTopics(1, "orders", "payments"))
	defer clusterA.Close()
	clusterB := kfake.MustCluster(kfake.SeedTopics(1, "orders", "payments"))
	defer clusterB.Close()
	isoSeed(t, clusterA, "orders", 3)
	isoSeed(t, clusterB, "orders", 5)
	isoCommit(t, clusterA, "shared-group", "orders", 2)
	isoCommit(t, clusterB, "shared-group", "orders", 2)

	// A is read-only production; B is writable production and active. If any
	// mutation resolved the active profile instead of the explicit target, it
	// would hit B.
	pA := isoProfile(t, "ro-a", "只读甲", clusterA, kafka.EnvProd, true)
	pB := isoProfile(t, "rw-b", "可写乙", clusterB, kafka.EnvProd, false)
	st, _ := newV016State(t, pA, pB)
	st.setConnState(pA.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	st.setConnState(pB.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	st.SetActiveProfile(nil, pB.ID)

	tabA := WorkspaceTab{ID: "topic:" + pA.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: pA.ID}
	st.Tabs.Set([]WorkspaceTab{tabA})
	st.ActiveTabID.Set(tabA.ID)
	dA := st.TopicDataFor(tabA.ID, "orders")

	// All of these are rejected synchronously by the read-only guard before
	// any background client is created, so nil Context is safe here.
	st.DeleteTopicFor(nil, pA.ID, "orders")
	st.CreateTopicFor(nil, pA.ID, "blocked-topic", 1, 1)
	st.CreateTopicWithConfigFor(nil, pA.ID, "blocked-topic", 1, 1, map[string]string{"retention.ms": "1000"})
	st.AddPartitions(nil, tabA.ID, 2)
	st.DeleteRecords(nil, tabA.ID, 0, 1)
	st.SaveTopicConfigs(nil, tabA.ID, []kafka.TopicConfigChange{{Name: "retention.ms", NewValue: "1000"}})
	st.SendMessage(nil, tabA.ID)
	st.ResetGroupOffsetsFor(nil, pA.ID, kafka.ResetRequest{Group: "shared-group", Topic: "orders", Mode: kafka.ResetLatest})
	st.DeleteGroupFor(nil, pA.ID, "shared-group")
	st.GrantACLReadWriteFor(nil, pA.ID, "alice", "*", kafka.ACLResourceTopic, "orders", kafka.ACLPatternLiteral)
	st.RevokeACLReadWriteFor(nil, pA.ID, "alice", "*", kafka.ACLResourceTopic, "orders", kafka.ACLPatternLiteral)

	if dA.Loading.Peek() || dA.Sending.Peek() || dA.ConfigSaving.Peek() {
		t.Fatalf("blocked mutations left async flags set: loading=%v sending=%v configSaving=%v",
			dA.Loading.Peek(), dA.Sending.Peek(), dA.ConfigSaving.Peek())
	}
	if got := dA.SendResult.Peek(); !strings.Contains(got, "只读模式") {
		t.Errorf("SendResult = %q, want read-only refusal", got)
	}
	if got := dA.ConfigResult.Peek(); !strings.Contains(got, "只读模式") {
		t.Errorf("ConfigResult = %q, want read-only refusal", got)
	}

	// Both clusters must be byte-for-byte unchanged at the broker level.
	for name, cluster := range map[string]*kfake.Cluster{"A": clusterA, "B": clusterB} {
		topics := isoTopics(t, cluster)
		if _, ok := topics["blocked-topic"]; ok {
			t.Errorf("cluster %s gained blocked-topic", name)
		}
		if _, ok := topics["orders"]; !ok {
			t.Errorf("cluster %s lost orders", name)
		}
		if got := isoPartitionCount(t, cluster, "orders"); got != 1 {
			t.Errorf("cluster %s orders partitions = %d, want 1", name, got)
		}
		if got := isoStartOffset(t, cluster, "orders", 0); got != 0 {
			t.Errorf("cluster %s orders start offset = %d, want 0", name, got)
		}
		if !isoHasGroup(t, cluster, "shared-group") {
			t.Errorf("cluster %s lost shared-group", name)
		}
		wantOffset := int64(2)
		if at, ok := isoGroupOffset(t, cluster, "shared-group", "orders", 0); !ok || at != wantOffset {
			t.Errorf("cluster %s shared-group offset = %d ok=%v, want %d", name, at, ok, wantOffset)
		}
	}
}

func TestACLGrantForTargetProfileNeverTouchesOtherCluster(t *testing.T) {
	newACLCluster := func() *kfake.Cluster {
		return kfake.MustCluster(
			kfake.EnableACLs(),
			kfake.Superuser("PLAIN", "admin", "pass"),
			kfake.SeedTopics(1, "orders"),
		)
	}
	clusterA := newACLCluster()
	defer clusterA.Close()
	clusterB := newACLCluster()
	defer clusterB.Close()

	aclProfile := func(id, name string, cluster *kfake.Cluster) kafka.ClusterProfile {
		p := isoProfile(t, id, name, cluster, kafka.EnvProd, false)
		p.SecurityProtocol = kafka.SecuritySASLPlaintext
		p.SASLMechanism = kafka.SASLPlain
		p.SASLUsername = "admin"
		p.SASLPassword = "pass"
		return p
	}
	pA := aclProfile("acl-a", "ACL甲", clusterA)
	pB := aclProfile("acl-b", "ACL乙", clusterB)
	st, _ := newV016State(t, pA, pB)
	st.setConnState(pA.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	st.setConnState(pB.ID, ConnState{Status: StatusConnected, Message: "已连接"})
	st.SetActiveProfile(nil, pB.ID)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// Grant ACLs to A while B is active.
	done := make(chan struct{})
	tt := ui.NewTester(func() {
		ui.Button("grant").OnClick(func() {
			st.GrantACLReadWriteFor(ui.Current(), pA.ID, "alice", "*", kafka.ACLResourceTopic, "orders", kafka.ACLPatternLiteral)
		})
	}, 320, 120)
	defer tt.Close()
	if err := tt.Click("grant"); err != nil {
		t.Fatalf("click grant: %v", err)
	}
	deadline := time.Now().Add(8 * time.Second)
	for {
		tt.Frame()
		bindings, err := kafka.ListACLs(ctx, pA, kafka.ACLFilter{Principal: "alice"})
		if err == nil && len(bindings) >= 3 {
			close(done)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for ACL grant on A (last err=%v)", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	<-done
	bindingsA, err := kafka.ListACLs(ctx, pA, kafka.ACLFilter{Principal: "alice"})
	if err != nil || len(bindingsA) < 3 {
		t.Fatalf("cluster A ACL bindings = %d err=%v, want >=3", len(bindingsA), err)
	}
	bindingsB, err := kafka.ListACLs(ctx, pB, kafka.ACLFilter{Principal: "alice"})
	if err != nil {
		t.Fatalf("list B ACLs: %v", err)
	}
	if len(bindingsB) != 0 {
		t.Fatalf("cluster B gained %d ACL bindings from A's grant: %+v", len(bindingsB), bindingsB)
	}
}
