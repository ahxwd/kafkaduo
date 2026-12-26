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

// TestMoveProfilesToFolderBatchAtomicAndIsolated verifies that moving a batch
// of connections into a folder updates one atomic profiles write, ignores
// unknown folders and duplicates, preserves every non-folder field, and does
// not disturb the isolated runtime data of other connected clusters.
func TestMoveProfilesToFolderBatchAtomicAndIsolated(t *testing.T) {
	mk := func(id, name string) kafka.ClusterProfile {
		p := kafka.NewProfile()
		p.ID = id
		p.Name = name
		p.BootstrapServers = "10.0.0.1:9092"
		p.ClientID = "cid-" + id
		p.Env = kafka.EnvProd
		return p
	}
	a, b, c := mk("batch-a", "连接甲"), mk("batch-b", "连接乙"), mk("batch-c", "连接丙")
	// Use an ordered store so persistence can be checked.
	st, store := newV016State(t, a, b, c)
	if err := st.CreateFolder(nil, "生产"); err != nil {
		t.Fatalf("create folder: %v", err)
	}
	if err := st.CreateFolder(nil, "测试"); err != nil {
		t.Fatalf("create folder: %v", err)
	}
	st.setConnState(a.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 2})
	st.setConnState(b.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	st.setConnState(c.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	rta := st.Runtime(a.ID)
	rta.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 1}})
	rta.TopicsLoaded.Set(true)
	rta.Groups.Groups.Set([]kafka.GroupSummary{{Group: "shared-group"}})
	rta.Groups.GroupsProfile.Set(a.ID)
	rtb := st.Runtime(b.ID)
	rtb.Topics.Set([]kafka.TopicSummary{{Name: "payments", PartitionCount: 2}})
	rtb.TopicsLoaded.Set(true)

	// Unknown folder: atomic no-op, nothing changes or persists.
	before := append([]kafka.ClusterProfile(nil), st.Profiles.Peek()...)
	st.MoveProfilesToFolder(nil, []string{a.ID, b.ID}, "不存在")
	if got := st.Profiles.Peek(); len(got) != len(before) || got[0].Folder != "" || got[1].Folder != "" {
		t.Fatalf("unknown folder changed profiles: %+v", got)
	}

	// Batch includes duplicates, an empty ID and a profile not present:
	// only the matching IDs move, together in one write.
	st.MoveProfilesToFolder(nil, []string{a.ID, b.ID, b.ID, "", "missing"}, "生产")
	if got := st.Profiles.Peek(); got[0].Folder != "生产" || got[1].Folder != "生产" || got[2].Folder != "" {
		t.Fatalf("batch move folders = [%q %q %q], want [生产 生产 \"\"]", got[0].Folder, got[1].Folder, got[2].Folder)
	}
	// Non-folder connection fields stay intact, and no other cluster's
	// runtime data or session state changed.
	got := st.Profiles.Peek()
	if got[0].BootstrapServers != a.BootstrapServers || got[0].ClientID != a.ClientID || got[0].Name != a.Name || got[0].Env != a.Env {
		t.Errorf("batch move changed profile configuration: %+v", got[0])
	}
	if got[0].ID != "batch-a" || got[1].ID != "batch-b" || got[2].ID != "batch-c" {
		t.Errorf("batch move changed profile order/IDs: %+v", got)
	}
	if st.ConnStateOf(a.ID).Status != StatusConnected || st.ConnStateOf(b.ID).Status != StatusConnected || st.ConnStateOf(c.ID).Status != StatusConnected {
		t.Errorf("batch move disturbed connection states: %+v", st.ConnStates.Peek())
	}
	if topics := st.Runtime(a.ID).Topics.Peek(); len(topics) != 1 || topics[0].Name != "orders" {
		t.Errorf("cluster A runtime topics changed: %+v", topics)
	}
	if groups := st.Runtime(a.ID).Groups.Groups.Peek(); len(groups) != 1 || groups[0].Group != "shared-group" {
		t.Errorf("cluster A runtime groups changed: %+v", groups)
	}
	if topics := st.Runtime(b.ID).Topics.Peek(); len(topics) != 1 || topics[0].Name != "payments" {
		t.Errorf("cluster B runtime topics changed: %+v", topics)
	}
	loaded, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if loadedProfileFolder(loaded.Profiles, a.ID) != "生产" || loadedProfileFolder(loaded.Profiles, b.ID) != "生产" || loadedProfileFolder(loaded.Profiles, c.ID) != "" {
		t.Errorf("persisted folders after batch move = %+v", loaded.Profiles)
	}

	// A second batch moves one already-filed profile out and another into a
	// sibling folder without touching the unfiled third profile.
	st.MoveProfilesToFolder(nil, []string{b.ID}, "")
	st.MoveProfilesToFolder(nil, []string{c.ID}, "测试")
	got = st.Profiles.Peek()
	if got[0].Folder != "生产" || got[1].Folder != "" || got[2].Folder != "测试" {
		t.Fatalf("subsequent folders = [%q %q %q]", got[0].Folder, got[1].Folder, got[2].Folder)
	}
	if len(st.FolderProfiles("生产")) != 1 || len(st.FolderProfiles("测试")) != 1 {
		t.Errorf("folder membership changed unexpectedly: 生产=%v 测试=%v", st.FolderProfiles("生产"), st.FolderProfiles("测试"))
	}
}
