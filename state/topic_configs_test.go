// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

func newStateWithStore(t *testing.T) *AppState {
	t.Helper()
	store, err := storage.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return New(store)
}

func TestBuildConfigChanges(t *testing.T) {
	st := newStateWithStore(t)
	d := st.TopicDataFor("topic:test:orders", "orders")
	d.Configs.Set([]kafka.TopicConfig{
		{Name: "retention.ms", Value: "1000", HasValue: true, SourceLabel: "Topic", IsCustom: true},
		{Name: "cleanup.policy", Value: "delete", HasValue: true, SourceLabel: "Default", IsDefault: true,
			Synonyms: []kafka.TopicConfigSynonym{{Name: "log.cleanup.policy", Value: "delete", SourceLabel: "Static Broker"}}},
		{Name: "segment.ms", Value: "60000", HasValue: true, SourceLabel: "Default", IsDefault: true},
	})
	d.ConfigInputs = map[string]*ui.Signal[string]{
		"retention.ms":   ui.NewSignal("2000"),
		"cleanup.policy": ui.NewSignal("delete"),
		"segment.ms":     ui.NewSignal("60000"),
	}
	removed := map[string]bool{"retention.ms": true}
	d.ConfigRemoved.Set(removed)

	changes := BuildConfigChanges(d)
	if len(changes) != 1 {
		t.Fatalf("changes = %+v", changes)
	}
	ch := changes[0]
	if ch.Name != "retention.ms" || !ch.Remove || ch.NewValue != "" || ch.OldValue != "1000" {
		t.Fatalf("remove change = %+v", ch)
	}

	// A pure value edit is reported as a set.
	d.ConfigRemoved.Set(map[string]bool{})
	d.ConfigInputs["segment.ms"].Set("30000")
	changes = BuildConfigChanges(d)
	if len(changes) != 2 {
		t.Fatalf("changes = %+v", changes)
	}
	byName := map[string]kafka.TopicConfigChange{}
	for _, c := range changes {
		byName[c.Name] = c
	}
	if got := byName["segment.ms"]; got.NewValue != "30000" || got.Remove {
		t.Fatalf("set change = %+v", got)
	}
	if got := byName["retention.ms"]; got.NewValue != "2000" || got.Remove {
		t.Fatalf("edited change = %+v", got)
	}
}

func TestDisconnectClusterClearsRuntimeState(t *testing.T) {
	st := newStateWithStore(t)
	p := kafka.NewProfile()
	p.ID = "disc"
	p.Name = "待断开"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-disc"
	st.Profiles.Set([]kafka.ClusterProfile{p})
	st.ActiveProfileID.Set(p.ID)
	st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 3, Topics: 2})
	st.Brokers.Set([]kafka.BrokerInfo{{ID: 1}})
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders"}})
	st.TopicsProfile.Set(p.ID)
	tab := WorkspaceTab{ID: "topic:disc:orders", Kind: TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	_ = st.TopicDataFor(tab.ID, "orders")

	st.DisconnectCluster(nil, p.ID)

	if got := st.ConnStateOf(p.ID).Status; got != StatusIdle {
		t.Fatalf("status = %q", got)
	}
	if len(st.Brokers.Peek()) != 0 || len(st.Topics.Peek()) != 0 || st.TopicsProfile.Peek() != "" {
		t.Fatalf("runtime state not cleared: brokers=%+v topics=%+v profile=%q", st.Brokers.Peek(), st.Topics.Peek(), st.TopicsProfile.Peek())
	}
	if len(st.Tabs.Peek()) != 0 || st.ActiveTabID.Peek() != "" {
		t.Fatalf("tabs not cleared: %+v active=%q", st.Tabs.Peek(), st.ActiveTabID.Peek())
	}
	if _, ok := st.topicData[tab.ID]; ok {
		t.Error("topic data not dropped")
	}
}

func TestDeleteProfileCleansStoredPassword(t *testing.T) {
	st := newStateWithStore(t)
	p := kafka.NewProfile()
	p.ID = "del"
	p.Name = "待删除"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-del"
	p.SASLPassword = "secret"
	st.Profiles.Set([]kafka.ClusterProfile{p})
	st.SaveProfiles(nil)
	st.ActiveProfileID.Set(p.ID)
	// Deletion is only allowed while disconnected.
	st.setConnState(p.ID, ConnState{Status: StatusIdle, Message: "已断开"})
	st.Brokers.Set([]kafka.BrokerInfo{{ID: 1}})
	st.Topics.Set([]kafka.TopicSummary{{Name: "orders"}})

	st.DeleteProfile(nil, p.ID)

	if len(st.Profiles.Peek()) != 0 {
		t.Fatalf("profiles = %+v", st.Profiles.Peek())
	}
	if st.ActiveProfileID.Peek() != "" {
		t.Errorf("active profile = %q", st.ActiveProfileID.Peek())
	}
	if len(st.Brokers.Peek()) != 0 || len(st.Topics.Peek()) != 0 {
		t.Error("stale broker/topic data after delete")
	}
	data, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(data.Profiles) != 0 {
		t.Fatalf("persisted profiles = %+v", data.Profiles)
	}
}
