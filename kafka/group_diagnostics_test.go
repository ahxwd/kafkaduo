// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"strings"
	"testing"
)

func TestBuildGroupDiagnosticsMixedMembershipAndLag(t *testing.T) {
	detail := &GroupDetail{
		Group: "orders-group", State: "Stable", ProtocolType: "consumer",
		Protocol: "cooperative-sticky", GenerationID: 42,
		Members: []GroupMember{
			{MemberID: "m-1", GroupInstanceID: "inst-a", ClientID: "client-a", ClientHost: "10.0.0.1",
				Assignments: []MemberAssignment{{Topic: "orders", Partitions: []int32{0, 1}}}},
			{MemberID: "m-2", ClientID: "client-b", ClientHost: "10.0.0.2",
				Assignments: []MemberAssignment{{Topic: "orders", Partitions: []int32{2}}}},
			{MemberID: "m-3", ClientID: "client-c", ClientHost: "10.0.0.3"},
		},
		Partitions: []GroupPartitionLag{
			{Topic: "orders", Partition: 0, Lag: 100, MemberID: "m-1", ClientID: "client-a", ClientHost: "10.0.0.1"},
			{Topic: "orders", Partition: 1, Lag: 40, MemberID: "m-1", ClientID: "client-a", ClientHost: "10.0.0.1"},
			{Topic: "orders", Partition: 2, Lag: 80, MemberID: "m-2", ClientID: "client-b", ClientHost: "10.0.0.2"},
			{Topic: "orders", Partition: 3, Lag: 20},
		},
	}
	diag := BuildGroupDiagnostics(detail)
	if diag.GenerationID != 42 || diag.Assignor != "cooperative-sticky" || !diag.Cooperative {
		t.Fatalf("generational/assignor fields = %+v", diag)
	}
	if diag.StaticMembers != 1 || diag.DynamicMembers != 2 || !diag.MixedMembership {
		t.Errorf("membership = static %d dynamic %d mixed %v", diag.StaticMembers, diag.DynamicMembers, diag.MixedMembership)
	}
	if diag.IdleMembers != 1 || diag.MinAssigned != 0 || diag.MaxAssigned != 2 || diag.AssignmentSkew != 2 {
		t.Errorf("assignment = %+v", diag)
	}
	wantWarnings := map[string]bool{GroupWarnMixedMembership: true, GroupWarnIdleMembers: true, GroupWarnAssignmentSkew: true}
	for _, w := range diag.Warnings {
		delete(wantWarnings, w)
	}
	if len(wantWarnings) != 0 {
		t.Errorf("missing warnings %v; got %v", wantWarnings, diag.Warnings)
	}
	if len(diag.MemberDiagnostics) != 3 {
		t.Fatalf("member diagnostics = %+v", diag.MemberDiagnostics)
	}
	var first GroupMemberDiagnostic
	for _, m := range diag.MemberDiagnostics {
		if m.MemberID == "m-1" {
			first = m
		}
	}
	if first.GroupInstanceID != "inst-a" || !first.Static || first.AssignedPartitions != 2 || first.TotalLag != 140 ||
		first.MaxPartitionLag != 100 || first.MaxLagTopic != "orders" || first.MaxLagPartition != 0 {
		t.Errorf("m-1 diagnostic = %+v", first)
	}
	if !strings.Contains(diag.String(), "gen=42") || !strings.Contains(diag.String(), "static=1") {
		t.Errorf("summary = %q", diag.String())
	}
}

func TestBuildGroupDiagnosticsNilAndSingleMember(t *testing.T) {
	if got := BuildGroupDiagnostics(nil); got.Members != 0 || len(got.Warnings) != 0 {
		t.Errorf("nil diagnostics = %+v", got)
	}
	one := BuildGroupDiagnostics(&GroupDetail{Group: "g", Protocol: "range", Members: []GroupMember{
		{MemberID: "m", ClientID: "c", Assignments: []MemberAssignment{{Topic: "t", Partitions: []int32{0}}}},
	}})
	if one.StaticMembers != 0 || one.DynamicMembers != 1 || one.AssignmentSkew != 0 || len(one.Warnings) != 0 {
		t.Errorf("single member diagnostics = %+v", one)
	}
}
