// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"testing"

	"mygo-kafkatool/kafka"
)

// TestDuplicateProfileRegeneratesClientID verifies that copying a connection
// gives the copy its own random client.id instead of sharing the source's.
func TestDuplicateProfileRegeneratesClientID(t *testing.T) {
	st := newStateWithStore(t)
	a := kafka.NewProfile()
	a.ID = "conn-dup-src"
	a.Name = "源连接"
	a.BootstrapServers = "127.0.0.1:9092"
	a.ClientID = "kafkaduo-source"
	st.Profiles.Set([]kafka.ClusterProfile{a})
	st.DuplicateProfile(nil, a.ID)
	profiles := st.Profiles.Peek()
	if len(profiles) != 2 {
		t.Fatalf("profiles = %+v", profiles)
	}
	cp := profiles[1]
	if cp.ID == a.ID {
		t.Fatalf("duplicate kept the source id %q", cp.ID)
	}
	if cp.ClientID == a.ClientID || cp.ClientID == "" {
		t.Fatalf("duplicate client.id = %q, want a fresh value distinct from %q", cp.ClientID, a.ClientID)
	}
}

// TestMultiConnectionRuntimesAreIsolated verifies that two connected profiles
// keep independent brokers/topics/health/groups data, that switching the
// active profile mirrors the right runtime into the workspace view signals,
// and that disconnecting one connection keeps the other one intact.
func TestMultiConnectionRuntimesAreIsolated(t *testing.T) {
	st := newStateWithStore(t)
	a := kafka.NewProfile()
	a.ID = "conn-a"
	a.Name = "集群A"
	a.BootstrapServers = "127.0.0.1:9092"
	a.ClientID = "kafkaduo-a"
	b := kafka.NewProfile()
	b.ID = "conn-b"
	b.Name = "集群B"
	b.BootstrapServers = "127.0.0.1:9093"
	b.ClientID = "kafkaduo-b"
	st.Profiles.Set([]kafka.ClusterProfile{a, b})
	st.ActiveProfileID.Set(a.ID)
	st.setConnState(a.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	st.setConnState(b.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 2, Topics: 2})

	rta := st.Runtime(a.ID)
	rta.Brokers.Set([]kafka.BrokerInfo{{ID: 1}})
	rta.Topics.Set([]kafka.TopicSummary{{Name: "orders-a", PartitionCount: 1}})
	rta.TopicsLoaded.Set(true)
	rta.Health.Set(&kafka.ClusterHealth{ClusterID: "cluster-a"})
	rta.Groups.Groups.Set([]kafka.GroupSummary{{Group: "group-a"}})
	rta.Groups.GroupsProfile.Set(a.ID)
	rta.Groups.Loaded.Set(true)

	rtb := st.Runtime(b.ID)
	rtb.Brokers.Set([]kafka.BrokerInfo{{ID: 2}, {ID: 3}})
	rtb.Topics.Set([]kafka.TopicSummary{{Name: "payments-b", PartitionCount: 2}})
	rtb.TopicsLoaded.Set(true)
	rtb.Health.Set(&kafka.ClusterHealth{ClusterID: "cluster-b"})
	rtb.Groups.Groups.Set([]kafka.GroupSummary{{Group: "group-b"}})
	rtb.Groups.GroupsProfile.Set(b.ID)
	rtb.Groups.Loaded.Set(true)

	// Activating A mirrors A's runtime.
	st.SetActiveProfile(nil, a.ID)
	if got := st.Topics.Peek(); len(got) != 1 || got[0].Name != "orders-a" || st.TopicsProfile.Peek() != a.ID {
		t.Fatalf("active A topics = %+v profile=%q", got, st.TopicsProfile.Peek())
	}
	if got := st.Brokers.Peek(); len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("active A brokers = %+v", got)
	}
	if h := st.Health.Peek(); h == nil || h.ClusterID != "cluster-a" {
		t.Fatalf("active A health = %+v", h)
	}
	if got := st.Groups().Groups.Peek(); len(got) != 1 || got[0].Group != "group-a" {
		t.Fatalf("active A groups = %+v", got)
	}

	// Activating B mirrors B's runtime without touching A's.
	st.SetActiveProfile(nil, b.ID)
	if got := st.Topics.Peek(); len(got) != 1 || got[0].Name != "payments-b" || st.TopicsProfile.Peek() != b.ID {
		t.Fatalf("active B topics = %+v profile=%q", got, st.TopicsProfile.Peek())
	}
	if got := st.Brokers.Peek(); len(got) != 2 {
		t.Fatalf("active B brokers = %+v", got)
	}
	if h := st.Health.Peek(); h == nil || h.ClusterID != "cluster-b" {
		t.Fatalf("active B health = %+v", h)
	}
	if got := st.Groups().Groups.Peek(); len(got) != 1 || got[0].Group != "group-b" {
		t.Fatalf("active B groups = %+v", got)
	}
	if got := st.Runtime(a.ID).Topics.Peek(); len(got) != 1 || got[0].Name != "orders-a" {
		t.Fatalf("A runtime topics changed while B active: %+v", got)
	}

	// Both profiles can keep an overview tab; selecting a tab switches the
	// active profile and its view data.
	st.OpenBrokersTab(nil) // brokers:B (B is active)
	st.SetActiveProfile(nil, a.ID)
	st.OpenBrokersTab(nil) // brokers:A
	if len(st.Tabs.Peek()) != 2 {
		t.Fatalf("tabs = %+v", st.Tabs.Peek())
	}
	st.SelectTab(nil, "brokers:"+b.ID)
	if st.ActiveProfileID.Peek() != b.ID || st.ActiveTabID.Peek() != "brokers:"+b.ID {
		t.Fatalf("select tab did not switch profile: active=%q tab=%q", st.ActiveProfileID.Peek(), st.ActiveTabID.Peek())
	}
	if got := st.Topics.Peek(); len(got) != 1 || got[0].Name != "payments-b" {
		t.Fatalf("topics after selecting B tab = %+v", got)
	}

	// Disconnecting A (while it is active) closes only A's tab and switches
	// the workspace to the still-connected B.
	st.SetActiveProfile(nil, a.ID)
	st.DisconnectCluster(nil, a.ID)
	if got := st.ConnStateOf(a.ID).Status; got != StatusIdle {
		t.Fatalf("A status = %q", got)
	}
	if got := st.Runtime(a.ID).Topics.Peek(); len(got) != 0 {
		t.Errorf("A runtime topics were not cleared on disconnect: %+v", got)
	}
	if got := st.Runtime(a.ID).Groups.GroupsProfile.Peek(); got != "" {
		t.Errorf("A runtime groups were not cleared on disconnect: %q", got)
	}
	if st.ActiveProfileID.Peek() != b.ID {
		t.Fatalf("active after disconnecting A = %q, want B", st.ActiveProfileID.Peek())
	}
	if st.ActiveTabID.Peek() != "brokers:"+b.ID {
		t.Fatalf("active tab after disconnecting A = %q", st.ActiveTabID.Peek())
	}
	if tabs := st.Tabs.Peek(); len(tabs) != 1 || tabs[0].ProfileID != b.ID {
		t.Fatalf("tabs after disconnecting A = %+v", tabs)
	}
	if got := st.Topics.Peek(); len(got) != 1 || got[0].Name != "payments-b" {
		t.Fatalf("topics after disconnecting A = %+v", got)
	}
	if got := st.Runtime(b.ID).Topics.Peek(); len(got) != 1 || got[0].Name != "payments-b" {
		t.Fatalf("B runtime topics after disconnecting A = %+v", got)
	}
	if got := st.Groups().Groups.Peek(); len(got) != 1 || got[0].Group != "group-b" {
		t.Fatalf("B groups after disconnecting A = %+v", got)
	}
}
