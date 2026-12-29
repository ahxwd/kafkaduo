// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"fmt"
	"sort"
	"strings"
)

// Consumer-group rebalance diagnostic warning codes.
const (
	GroupWarnMixedMembership = "mixed_membership"
	GroupWarnIdleMembers     = "idle_members"
	GroupWarnAssignmentSkew  = "assignment_skew"
)

// GroupMemberDiagnostic is one row of the read-only member diagnostics table.
type GroupMemberDiagnostic struct {
	MemberID           string   `json:"member_id"`
	GroupInstanceID    string   `json:"group_instance_id,omitempty"`
	ClientID           string   `json:"client_id"`
	ClientHost         string   `json:"client_host"`
	Static             bool     `json:"static"`
	Idle               bool     `json:"idle,omitempty"`
	AssignedTopics     int      `json:"assigned_topics"`
	AssignedPartitions int      `json:"assigned_partitions"`
	TotalLag           int64    `json:"total_lag"`
	MaxPartitionLag    int64    `json:"max_partition_lag"`
	MaxLagTopic        string   `json:"max_lag_topic,omitempty"`
	MaxLagPartition    int32    `json:"max_lag_partition,omitempty"`
	SubscribedTopics   []string `json:"subscribed_topics,omitempty"`
}

// GroupDiagnostics summarizes rebalance-relevant metadata and per-member lag
// distribution for one consumer group. It is derived only from the already
// loaded GroupDetail (no extra broker requests).
type GroupDiagnostics struct {
	Group             string                  `json:"group"`
	State             string                  `json:"state"`
	ProtocolType      string                  `json:"protocol_type"`
	Assignor          string                  `json:"assignor"`
	Cooperative       bool                    `json:"cooperative"`
	GenerationID      int32                   `json:"generation_id"`
	Members           int                     `json:"members"`
	StaticMembers     int                     `json:"static_members"`
	DynamicMembers    int                     `json:"dynamic_members"`
	IdleMembers       int                     `json:"idle_members"`
	TotalPartitions   int                     `json:"total_partitions"`
	MinAssigned       int                     `json:"min_assigned"`
	MaxAssigned       int                     `json:"max_assigned"`
	AssignmentSkew    int                     `json:"assignment_skew"`
	MixedMembership   bool                    `json:"mixed_membership"`
	Warnings          []string                `json:"warnings,omitempty"`
	MemberDiagnostics []GroupMemberDiagnostic `json:"member_diagnostics"`
}

// BuildGroupDiagnostics derives the rebalance and member health view from a
// group detail. It never mutates detail and is safe for nil input.
func BuildGroupDiagnostics(d *GroupDetail) GroupDiagnostics {
	out := GroupDiagnostics{MemberDiagnostics: []GroupMemberDiagnostic{}}
	if d == nil {
		return out
	}
	out.Group = d.Group
	out.State = d.State
	out.ProtocolType = d.ProtocolType
	out.Assignor = strings.TrimSpace(d.Protocol)
	lowProto := strings.ToLower(out.Assignor)
	out.Cooperative = strings.Contains(lowProto, "cooperative")
	out.GenerationID = d.GenerationID
	out.TotalPartitions = len(d.Partitions)

	lagByMember := map[string]GroupPartitionLag{}
	lagByClient := map[string]GroupPartitionLag{}
	for _, pl := range d.Partitions {
		if pl.Lag <= 0 {
			continue
		}
		if pl.MemberID != "" {
			if cur, ok := lagByMember[pl.MemberID]; !ok || pl.Lag > cur.Lag {
				lagByMember[pl.MemberID] = pl
			}
		}
		clientKey := strings.ToLower(strings.TrimSpace(pl.ClientID)) + "|" + strings.ToLower(strings.TrimSpace(pl.ClientHost))
		if pl.ClientID != "" {
			if cur, ok := lagByClient[clientKey]; !ok || pl.Lag > cur.Lag {
				lagByClient[clientKey] = pl
			}
		}
	}

	out.Members = len(d.Members)
	out.MemberDiagnostics = make([]GroupMemberDiagnostic, 0, len(d.Members))
	memberLagTotals := make(map[string]int64, len(d.Members))
	// Total lag per member is summed across all partitions assigned to it,
	// not only the largest one.
	for _, pl := range d.Partitions {
		if pl.Lag <= 0 {
			continue
		}
		if pl.MemberID != "" {
			memberLagTotals[pl.MemberID] += pl.Lag
		}
	}

	minAssigned := -1
	maxAssigned := 0
	for _, m := range d.Members {
		diag := GroupMemberDiagnostic{
			MemberID:         m.MemberID,
			GroupInstanceID:  strings.TrimSpace(m.GroupInstanceID),
			ClientID:         m.ClientID,
			ClientHost:       m.ClientHost,
			SubscribedTopics: append([]string(nil), m.SubscribedTopics...),
		}
		diag.Static = diag.GroupInstanceID != ""
		if diag.Static {
			out.StaticMembers++
		} else {
			out.DynamicMembers++
		}
		seenTopics := map[string]bool{}
		for _, a := range m.Assignments {
			if a.Topic != "" {
				seenTopics[a.Topic] = true
			}
			diag.AssignedPartitions += len(a.Partitions)
		}
		diag.AssignedTopics = len(seenTopics)
		diag.Idle = diag.AssignedPartitions == 0
		if diag.Idle {
			out.IdleMembers++
		}
		if minAssigned < 0 || diag.AssignedPartitions < minAssigned {
			minAssigned = diag.AssignedPartitions
		}
		if diag.AssignedPartitions > maxAssigned {
			maxAssigned = diag.AssignedPartitions
		}
		if m.MemberID != "" {
			diag.TotalLag = memberLagTotals[m.MemberID]
			if pl, ok := lagByMember[m.MemberID]; ok {
				diag.MaxPartitionLag = pl.Lag
				diag.MaxLagTopic = pl.Topic
				diag.MaxLagPartition = pl.Partition
			}
		}
		if diag.MaxPartitionLag == 0 && m.ClientID != "" {
			key := strings.ToLower(strings.TrimSpace(m.ClientID)) + "|" + strings.ToLower(strings.TrimSpace(m.ClientHost))
			if pl, ok := lagByClient[key]; ok {
				diag.MaxPartitionLag = pl.Lag
				diag.MaxLagTopic = pl.Topic
				diag.MaxLagPartition = pl.Partition
			}
		}
		out.MemberDiagnostics = append(out.MemberDiagnostics, diag)
	}
	if minAssigned < 0 {
		minAssigned = 0
	}
	out.MinAssigned = minAssigned
	out.MaxAssigned = maxAssigned
	out.AssignmentSkew = maxAssigned - minAssigned
	out.MixedMembership = out.StaticMembers > 0 && out.DynamicMembers > 0
	if out.MixedMembership {
		out.Warnings = append(out.Warnings, GroupWarnMixedMembership)
	}
	if out.IdleMembers > 0 {
		out.Warnings = append(out.Warnings, GroupWarnIdleMembers)
	}
	if len(d.Members) > 1 && out.AssignmentSkew > 1 {
		out.Warnings = append(out.Warnings, GroupWarnAssignmentSkew)
	}
	sort.SliceStable(out.MemberDiagnostics, func(i, j int) bool {
		a, b := out.MemberDiagnostics[i], out.MemberDiagnostics[j]
		if a.AssignedPartitions != b.AssignedPartitions {
			return a.AssignedPartitions > b.AssignedPartitions
		}
		if a.ClientID != b.ClientID {
			return a.ClientID < b.ClientID
		}
		return a.MemberID < b.MemberID
	})
	return out
}

// String renders a compact one-line summary for logs/CLI.
func (g GroupDiagnostics) String() string {
	return fmt.Sprintf("group=%s state=%s assignor=%s gen=%d members=%d static=%d dynamic=%d idle=%d skew=%d",
		g.Group, g.State, g.Assignor, g.GenerationID, g.Members, g.StaticMembers, g.DynamicMembers, g.IdleMembers, g.AssignmentSkew)
}
