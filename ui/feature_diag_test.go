// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

func TestGroupMemberDiagnosticsTable(t *testing.T) {
	p := sampleProfile()
	p.ID = "diag-group-profile"
	p.Name = "诊断消费组测试"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	tab := state.WorkspaceTab{ID: "groups:" + p.ID, Kind: state.TabGroups, Title: "消费组", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.GroupsProfile.Set(p.ID)
	gd.Groups.Set([]kafka.GroupSummary{{Group: "orders-group", State: "Stable", TotalLag: 240}})
	gd.SelectedGroup.Set("orders-group")
	gd.Detail.Set(&kafka.GroupDetail{
		Group: "orders-group", State: "Stable", ProtocolType: "consumer", Protocol: "cooperative-sticky", GenerationID: 42,
		Members: []kafka.GroupMember{
			{MemberID: "m-1", GroupInstanceID: "inst-a", ClientID: "client-a", ClientHost: "10.0.0.1",
				Assignments: []kafka.MemberAssignment{{Topic: "orders", Partitions: []int32{0, 1}}}},
			{MemberID: "m-2", ClientID: "client-b", ClientHost: "10.0.0.2",
				Assignments: []kafka.MemberAssignment{{Topic: "orders", Partitions: []int32{2}}}},
			{MemberID: "m-3", ClientID: "client-c", ClientHost: "10.0.0.3"},
		},
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "orders", Partition: 0, Lag: 100, MemberID: "m-1", ClientID: "client-a", ClientHost: "10.0.0.1"},
			{Topic: "orders", Partition: 1, Lag: 40, MemberID: "m-1", ClientID: "client-a", ClientHost: "10.0.0.1"},
			{Topic: "orders", Partition: 2, Lag: 80, MemberID: "m-2", ClientID: "client-b", ClientHost: "10.0.0.2"},
			{Topic: "orders", Partition: 3, Lag: 20},
		},
		TotalLag: 240,
	})
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if err := tt.Click("展开或收起成员"); err != nil {
		t.Fatalf("expand members: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{
		"Generation ID：42", "分配策略：cooperative-sticky", "静态 1 · 动态 2", "协作式重平衡",
		"混合静态/动态成员", "空闲成员 1", "分区分配差 2", "分区分配：最少 0 · 最多 2 · 合计 4",
		"group.instance.id", "inst-a", "client-a", "client-b", "client-c", "静态", "动态",
		"成员 Lag", "最大分区 Lag",
	} {
		if !tt.HasText(want) {
			t.Errorf("group diagnostics table missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}

func TestTopicLifecycleFiltersAndBadges(t *testing.T) {
	p := sampleProfile()
	p.ID = "lifecycle-profile"
	p.Name = "生命周期测试"
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	rt := st.Runtime(p.ID)
	rt.Topics.Set([]kafka.TopicSummary{
		{Name: "orders", PartitionCount: 2, ReplicationFactor: 2, MessageCount: 100},
		{Name: "empty-topic", PartitionCount: 1, ReplicationFactor: 2, MessageCount: 0},
		{Name: "cold-topic", PartitionCount: 1, ReplicationFactor: 2, MessageCount: 10},
		{Name: "single-rf", PartitionCount: 1, ReplicationFactor: 1, MessageCount: 5},
		{Name: "bad-policy", PartitionCount: 1, ReplicationFactor: 2, MessageCount: 20},
	})
	rt.TopicsLoaded.Set(true)
	rt.TopicLifecycle.Set(map[string]kafka.TopicLifecycle{
		"orders":      {Topic: "orders", MessageCount: 100, ReplicationFactor: 2, ClusterDefaultRF: 2},
		"empty-topic": {Topic: "empty-topic", Empty: true, ReplicationFactor: 2, ClusterDefaultRF: 2},
		"cold-topic":  {Topic: "cold-topic", MessageCount: 10, Cold: true, ReplicationFactor: 2, ClusterDefaultRF: 2},
		"single-rf":   {Topic: "single-rf", MessageCount: 5, ReplicationFactor: 1, ClusterDefaultRF: 2, ReplicationDeviation: true},
		"bad-policy":  {Topic: "bad-policy", MessageCount: 20, ReplicationFactor: 2, ClusterDefaultRF: 2, PolicyIssue: kafka.TopicPolicyCompactedFiniteRetention, CleanupPolicy: "compact", RetentionMs: "604800000"},
	})
	tab := state.WorkspaceTab{ID: "topics-list:" + p.ID, Kind: state.TabTopicsList, Title: "Topics 列表", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	for _, want := range []string{"生命周期巡检", "空 Topic 1", "冷 Topic 1", "副本数偏离 1", "策略/保留异常 1", "共 5 个 Topic", "副本偏离", "策略异常"} {
		if !tt.HasText(want) {
			t.Errorf("lifecycle view missing %q; texts=%q", want, tt.Texts())
		}
	}
	if err := tt.Click("空 Topic 1"); err != nil {
		t.Fatalf("filter empty: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("共 1 个 Topic") || !tt.HasText("empty-topic") {
		t.Errorf("empty filter did not apply; texts=%q", tt.Texts())
	}
	if tt.HasText("cold-topic") || tt.HasText("bad-policy") {
		t.Errorf("empty filter leaked other topics; texts=%q", tt.Texts())
	}
	if err := tt.Click("空 Topic 1"); err != nil {
		t.Fatalf("clear empty filter: %v", err)
	}
	tt.Frame()
	if !tt.HasText("共 5 个 Topic") {
		t.Errorf("filter toggle did not clear; texts=%q", tt.Texts())
	}
	if err := tt.Click("策略/保留异常 1"); err != nil {
		t.Fatalf("filter policy: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("共 1 个 Topic") || !tt.HasText("bad-policy") {
		t.Errorf("policy filter did not apply; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestAuditLedgerDialogReadOnly(t *testing.T) {
	st := newTestState(t)
	st.Audit.Append(state.AuditEntry{
		Time: time.Now(), Connection: "Orders Prod", Environment: kafka.EnvProd,
		Operation: string(kafka.WriteDeleteTopic), ResourceType: "topic", Resource: "orders",
		Result: state.AuditResultFailed, Detail: "delete-topic", Error: "authorization failed",
	})
	open := ui.NewSignal(true)
	tt := ui.NewTester(func() { auditDialog(st, open) }, 1180, 760)
	t.Cleanup(tt.Close)
	tt.Frame()
	for _, want := range []string{
		"变更审计账本", "本地只读 JSONL 账本", "Orders Prod", "删除 Topic", "topic", "orders", "失败", "authorization failed", "audit.jsonl",
	} {
		if !tt.HasText(want) {
			t.Errorf("audit dialog missing %q; texts=%q", want, tt.Texts())
		}
	}
	for _, forbidden := range []string{"清空审计", "删除审计", "编辑审计"} {
		if tt.HasText(forbidden) {
			t.Errorf("audit dialog should be read-only, found %q", forbidden)
		}
	}
	checkClean(t, tt)
}
