// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"mygo-kafkatool/kafka"
)

// runMutationSequence drives a series of state mutations through one real UI
// context (so RunProfileAsync can post completions) and drains frames until
// each wait condition holds.
func runMutationSequence(t *testing.T, actions []func(c *ui.Context), waits []func() bool) {
	t.Helper()
	if len(actions) != len(waits) {
		t.Fatalf("actions=%d waits=%d", len(actions), len(waits))
	}
	var current func(c *ui.Context)
	tt := ui.NewTester(func() {
		ui.Button("run").OnClick(func() { current(ui.Current()) })
	}, 320, 120)
	defer tt.Close()
	for i, act := range actions {
		current = act
		if err := tt.Click("run"); err != nil {
			t.Fatalf("click action %d: %v", i, err)
		}
		deadline := time.Now().Add(15 * time.Second)
		for {
			tt.Frame()
			if waits[i]() {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for mutation %d", i)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func scaleUniqueTopic(i int) string {
	return fmt.Sprintf("only-%03d", i)
}

func buildScaleClusters(t *testing.T, n int) ([]*kfake.Cluster, []kafka.ClusterProfile) {
	t.Helper()
	clusters := make([]*kfake.Cluster, n)
	profiles := make([]kafka.ClusterProfile, n)
	for i := 0; i < n; i++ {
		cluster := kfake.MustCluster(
			kfake.NumBrokers(1),
			kfake.SeedTopics(1, "orders", "keep", scaleUniqueTopic(i)),
		)
		clusters[i] = cluster
		t.Cleanup(cluster.Close)
		profiles[i] = isoProfile(t, fmt.Sprintf("scale-%03d", i), fmt.Sprintf("集群%03d", i), cluster, kafka.EnvProd, false)
	}
	return clusters, profiles
}

// connectScaleClusters opens a real warmed Kafka session for every profile and
// keeps all of them live at the same time. It also asserts that each profile
// runtime owns a distinct client whose initial topic list contains only that
// cluster's unique topic (besides the shared "orders"/"keep" names).
func connectScaleClusters(t *testing.T, st *AppState, profiles []kafka.ClusterProfile) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	seenClients := make(map[*kgo.Client]string, len(profiles))
	for i := range profiles {
		p := profiles[i]
		setup, err := kafka.EstablishSession(ctx, p)
		if err != nil {
			t.Fatalf("establish simultaneous session %d (%s): %v", i, p.ID, err)
		}
		if setup == nil || setup.Client == nil {
			t.Fatalf("cluster %d (%s) returned no warmed session client", i, p.ID)
		}
		if previous, dup := seenClients[setup.Client]; dup {
			t.Fatalf("clusters %s and %s share the same warmed client %p", previous, p.ID, setup.Client)
		}
		seenClients[setup.Client] = p.ID

		rt := st.Runtime(p.ID)
		rt.sessionTarget = setup.Target
		// Keep all 200 warmed sessions alive for the whole isolation matrix;
		// production pools close idle clients after a few seconds to avoid
		// background metadata traffic.
		rt.clientPool.idleTimeout = time.Hour
		rt.clientPool.seedSession(setup.Client)
		rt.Brokers.Set(setup.Brokers)
		rt.Topics.Set(setup.Topics)
		rt.TopicsLoaded.Set(true)
		st.setConnState(p.ID, ConnState{
			Status: StatusConnected, Message: "已连接",
			Brokers: len(setup.Brokers), Topics: len(setup.Topics),
		})
		profileID := p.ID
		t.Cleanup(func() { st.Runtime(profileID).clientPool.endSession() })

		// The live client must be borrowable through the profile's own pool.
		cl, release, ok := rt.clientPool.borrowShared()
		if !ok || cl != setup.Client {
			t.Fatalf("cluster %d session client not borrowable from its own pool", i)
		}
		release()

		own := scaleUniqueTopic(i)
		foundOwn := false
		for _, topic := range setup.Topics {
			if topic.Name == own {
				foundOwn = true
				continue
			}
			for j := 0; j < len(profiles); j++ {
				if j != i && topic.Name == scaleUniqueTopic(j) {
					t.Fatalf("cluster %d session topics include foreign cluster %d topic %q", i, j, topic.Name)
				}
			}
		}
		if !foundOwn {
			t.Fatalf("cluster %d session topics missing unique topic %q: %+v", i, own, setup.Topics)
		}
	}
}

func runScaleIsolationMatrix(t *testing.T, n int) {
	t.Helper()
	clusters, profiles := buildScaleClusters(t, n)
	for i := 0; i < n; i++ {
		isoSeed(t, clusters[i], "orders", 2)
		isoCommit(t, clusters[i], "shared-group", "orders", 1)
	}
	st, _ := newV016State(t, profiles...)
	// All N clusters are connected with live sessions at the same time.
	connectScaleClusters(t, st, profiles)
	if got := st.AllocatedRuntimeCount(); got != n {
		t.Fatalf("allocated runtimes = %d, want %d", got, n)
	}
	for i := range profiles {
		if status := st.ConnStateOf(profiles[i].ID).Status; status != StatusConnected {
			t.Fatalf("cluster %d status = %q, want connected", i, status)
		}
	}
	// Activate the last cluster; every operation below explicitly targets a
	// different cluster and must never follow the active one.
	st.SetActiveProfile(nil, profiles[n-1].ID)

	// Reset offsets on every cluster one by one. Each cluster's log end is 2,
	// so all must become 2; a cross-cluster or active-profile write would leave
	// its own target at the original offset 1 and fail its wait condition.
	var actions []func(c *ui.Context)
	var waits []func() bool
	for i := 0; i < n; i++ {
		targetID := profiles[i].ID
		idx := i
		actions = append(actions, func(c *ui.Context) {
			st.ResetGroupOffsetsFor(c, targetID, kafka.ResetRequest{Group: "shared-group", Topic: "orders", Mode: kafka.ResetLatest})
		})
		waits = append(waits, func() bool {
			at, ok := isoGroupOffset(t, clusters[idx], "shared-group", "orders", 0)
			return ok && at == 2
		})
	}
	runMutationSequence(t, actions, waits)
	for i := 0; i < n; i++ {
		if at, ok := isoGroupOffset(t, clusters[i], "shared-group", "orders", 0); !ok || at != 2 {
			t.Errorf("cluster %d offset = %d ok=%v, want 2 after per-cluster reset", i, at, ok)
		}
	}

	// Delete the same-named group on every cluster one by one.
	actions, waits = nil, nil
	for i := 0; i < n; i++ {
		targetID := profiles[i].ID
		idx := i
		actions = append(actions, func(c *ui.Context) {
			st.DeleteGroupFor(c, targetID, "shared-group")
		})
		waits = append(waits, func() bool { return !isoHasGroup(t, clusters[idx], "shared-group") })
	}
	runMutationSequence(t, actions, waits)
	for i := 0; i < n; i++ {
		if isoHasGroup(t, clusters[i], "shared-group") {
			t.Errorf("cluster %d still has shared-group after its turn", i)
		}
	}

	// Delete the same-named topic on every cluster one by one. Every cluster's
	// non-target "keep" and unique topic must survive everywhere.
	actions, waits = nil, nil
	for i := 0; i < n; i++ {
		targetID := profiles[i].ID
		idx := i
		actions = append(actions, func(c *ui.Context) {
			st.DeleteTopicFor(c, targetID, "orders")
		})
		waits = append(waits, func() bool {
			_, ok := isoTopics(t, clusters[idx])["orders"]
			return !ok
		})
	}
	runMutationSequence(t, actions, waits)
	for i := 0; i < n; i++ {
		topics := isoTopics(t, clusters[i])
		if _, ok := topics["orders"]; ok {
			t.Errorf("cluster %d still has orders (wrong target was deleted?)", i)
		}
		if _, ok := topics["keep"]; !ok {
			t.Errorf("cluster %d lost unrelated topic keep", i)
		}
		if _, ok := topics[scaleUniqueTopic(i)]; !ok {
			t.Errorf("cluster %d lost unique topic %s", i, scaleUniqueTopic(i))
		}
	}
	// Every independent warmed session must still be live after mutations on
	// the other clusters.
	for i := range profiles {
		cl, release, ok := st.Runtime(profiles[i].ID).clientPool.borrowShared()
		if !ok || cl == nil {
			t.Errorf("cluster %d warmed session closed by another cluster's mutation", i)
			continue
		}
		release()
	}
}

func TestMultiClusterSameNameTopicAndGroupIsolation2And20(t *testing.T) {
	for _, n := range []int{2, 20} {
		t.Run(fmt.Sprintf("clusters=%d", n), func(t *testing.T) {
			runScaleIsolationMatrix(t, n)
		})
	}
}

func TestTwoHundredClustersSameNameTopicAndGroupDeleteIsolation(t *testing.T) {
	runScaleIsolationMatrix(t, 200)
}
