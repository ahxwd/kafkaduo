// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"fmt"
	"math"
	"slices"
	"sort"
)

// SkewLevel classifies how evenly messages are spread across the partitions
// of a topic. It is computed from the same watermarks the partition table
// shows, without touching the cluster.
type SkewLevel string

const (
	SkewLevelBalanced SkewLevel = "balanced"
	SkewLevelMild     SkewLevel = "mild"
	SkewLevelSevere   SkewLevel = "severe"
)

// Broker × partition matrix roles.
const (
	VizRoleLeader   = "leader"
	VizRoleISR      = "isr"
	VizRoleFollower = "follower"
	VizRoleMissing  = "missing"
)

// Visualization thresholds. A partition is flagged as skewed when its message
// count reaches VizMildRatio times the fair share, or (for topics with at
// least three partitions) when it holds at least VizMildShare of all
// messages. The severe thresholds escalate the diagnosis and the KPI colour.
const (
	VizMildRatio   = 2.0
	VizSevereRatio = 3.0
	VizMildShare   = 0.5
	VizSevereShare = 0.7
)

// VizDiagnosisCode identifies the one-line plain-language diagnosis of a
// visualization snapshot. The UI maps it to a localized template.
type VizDiagnosisCode string

// Topic diagnosis codes.
const (
	VizDiagNoPartitions    VizDiagnosisCode = "no_partitions"
	VizDiagNoLeader        VizDiagnosisCode = "no_leader"
	VizDiagOffline         VizDiagnosisCode = "offline"
	VizDiagUnderReplicated VizDiagnosisCode = "under_replicated"
	VizDiagSevereSkew      VizDiagnosisCode = "severe_skew"
	VizDiagMildSkew        VizDiagnosisCode = "mild_skew"
	VizDiagTinyVolume      VizDiagnosisCode = "tiny_volume"
	VizDiagNoMessages      VizDiagnosisCode = "no_messages"
	VizDiagBalanced        VizDiagnosisCode = "balanced"
)

// Consumer group diagnosis codes.
const (
	VizDiagEmptyGroup  VizDiagnosisCode = "empty_group"
	VizDiagRebalancing VizDiagnosisCode = "rebalancing"
	VizDiagNoMembers   VizDiagnosisCode = "no_members"
	VizDiagNoLag       VizDiagnosisCode = "no_lag"
	VizDiagLagHigh     VizDiagnosisCode = "lag_high"
	VizDiagIdleMembers VizDiagnosisCode = "idle_members"
	VizDiagLagNormal   VizDiagnosisCode = "lag_normal"
)

// ConsumerStateLabel is the coarse state shown in the consumer overview pill.
type StateLabel string

const (
	ConsumerStateStable      StateLabel = "stable"
	ConsumerStateRebalancing StateLabel = "rebalancing"
	ConsumerStateEmpty       StateLabel = "empty"
)

// BrokerPartitionCell is one cell of the Broker × Partition matrix: whether
// the broker leads, replicates in sync, lags behind or does not host the
// partition.
type BrokerPartitionCell struct {
	BrokerID    int32  `json:"broker_id"`
	PartitionID int32  `json:"partition_id"`
	Role        string `json:"role"`
}

// PartitionBarItem is one horizontal bar in the per-partition message volume
// chart.
type PartitionBarItem struct {
	PartitionID int32   `json:"partition_id"`
	Start       int64   `json:"start"`
	End         int64   `json:"end"`
	Count       int64   `json:"count"`
	SharePct    float64 `json:"share_pct"`
	LeaderID    int32   `json:"leader_id"`
	Healthy     bool    `json:"healthy"`
	// Skewed marks a partition whose share is clearly above the average line.
	Skewed bool `json:"skewed"`
}

// TopicVizSnapshot is the read-only Topic visualization derived from partition
// watermarks.
type TopicVizSnapshot struct {
	Topic             string                `json:"topic"`
	PartitionCount    int                   `json:"partition_count"`
	TotalMessages     int64                 `json:"total_messages"`
	DeltaMessages     int64                 `json:"delta_messages"`
	HasDelta          bool                  `json:"has_delta"`
	SkewScore         int                   `json:"skew_score"` // 0..100, higher is more balanced
	SkewLevel         SkewLevel             `json:"skew_level"`
	UnderReplicated   int                   `json:"under_replicated"`
	OfflinePartitions int                   `json:"offline_partitions"`
	HealthyPartitions int                   `json:"healthy_partitions"`
	WatermarkSpan     int64                 `json:"watermark_span"`
	BrokerIDs         []int32               `json:"broker_ids,omitempty"`
	BrokerMatrix      []BrokerPartitionCell `json:"broker_matrix,omitempty"`
	PartitionBars     []PartitionBarItem    `json:"partition_bars,omitempty"`
	DiagnosisCode     VizDiagnosisCode      `json:"diagnosis_code"`
	Diagnosis         string                `json:"diagnosis"`
	// DiagnosisPartition and DiagnosisSharePct carry the partition referenced
	// by a skew diagnosis (the hottest partition); DiagnosisPartition is -1
	// when not applicable.
	DiagnosisPartition int32   `json:"diagnosis_partition"`
	DiagnosisSharePct  float64 `json:"diagnosis_share_pct"`
	// DiagnosisCount carries the count behind count-based diagnoses (offline
	// partitions, under-replicated partitions, tiny volume).
	DiagnosisCount int `json:"diagnosis_count,omitempty"`
}

// SamplePoint is one bounded time-series sample kept in the per-connection
// visualization ring buffer.
type SamplePoint struct {
	AtMs       int64   `json:"at_ms"`
	Lag        int64   `json:"lag"`
	MsgPerSec  float64 `json:"msg_per_sec"`
	BytePerSec float64 `json:"byte_per_sec"`
}

// PartitionLagBar is one entry of the consumer group partition lag ranking,
// sorted by Lag descending.
type PartitionLagBar struct {
	Topic            string  `json:"topic"`
	Partition        int32   `json:"partition"`
	Lag              int64   `json:"lag"`
	SharePct         float64 `json:"share_pct"`
	MemberID         string  `json:"member_id,omitempty"`
	ClientID         string  `json:"client_id,omitempty"`
	ExceedsThreshold bool    `json:"exceeds_threshold"`
}

// MemberAssignmentRow is one consumer member lane listing the partitions it
// owns. Empty lanes identify idle members.
type MemberAssignmentRow struct {
	MemberID   string  `json:"member_id"`
	ClientID   string  `json:"client_id"`
	Host       string  `json:"host"`
	Partitions []int32 `json:"partitions"`
	Idle       bool    `json:"idle"`
}

// ConsumerVizSnapshot is the read-only consumer group visualization derived
// from a GroupDetail and the latest saved lag baseline.
type ConsumerVizSnapshot struct {
	Group             string                `json:"group"`
	State             string                `json:"state"`
	StateLabel        StateLabel            `json:"state_label"`
	TotalLag          int64                 `json:"total_lag"`
	DeltaLag          int64                 `json:"delta_lag"`
	HasBaseline       bool                  `json:"has_baseline"`
	CommittedTotal    int64                 `json:"committed_total"`
	LogEndTotal       int64                 `json:"log_end_total"`
	ProgressPct       float64               `json:"progress_pct"`
	CoveredPartitions int                   `json:"covered_partitions"`
	TotalPartitions   int                   `json:"total_partitions"`
	MemberCoverage    string                `json:"member_coverage"`
	Members           int                   `json:"members"`
	IdleMembers       int                   `json:"idle_members"`
	LagWarnThreshold  int64                 `json:"lag_warn_threshold"`
	DiagnosisCode     VizDiagnosisCode      `json:"diagnosis_code"`
	Diagnosis         string                `json:"diagnosis"`
	LagBars           []PartitionLagBar     `json:"lag_bars,omitempty"`
	AssignmentRows    []MemberAssignmentRow `json:"assignment_rows,omitempty"`
}

// BuildTopicVizSnapshot derives the Topic visualization snapshot from the
// partition watermarks. prevTotal and hasPrev carry the total message count
// recorded at the previous refresh so DeltaMessages can be reported; when
// hasPrev is false the delta is unavailable.
func BuildTopicVizSnapshot(topic string, partitions []PartitionWatermark, prevTotal int64, hasPrev bool) TopicVizSnapshot {
	snap := TopicVizSnapshot{
		Topic:              topic,
		SkewLevel:          SkewLevelBalanced,
		SkewScore:          100,
		DiagnosisCode:      VizDiagNoPartitions,
		DiagnosisPartition: -1,
	}
	sorted := append([]PartitionWatermark(nil), partitions...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Partition < sorted[j].Partition })
	n := len(sorted)
	if n == 0 {
		snap.Diagnosis = formatTopicDiagnosis(snap.DiagnosisCode, -1, 0, 0)
		return snap
	}

	snap.PartitionCount = n
	bars := make([]PartitionBarItem, 0, n)
	brokerSet := map[int32]struct{}{}
	var total int64
	minStart := int64(math.MaxInt64)
	var maxEnd int64
	noLeader := int32(-1)
	offlineCount := 0
	underReplicated := 0
	healthy := 0

	for _, p := range sorted {
		count := p.Count
		if count <= 0 && p.End > p.Start {
			count = p.End - p.Start
		}
		if count < 0 {
			count = 0
		}
		total += count
		health := EvaluatePartitionHealth(p)
		if health.Healthy {
			healthy++
		}
		if len(p.Replicas) > 0 && len(p.ISR) < len(p.Replicas) {
			underReplicated++
		}
		if p.Leader < 0 || len(p.OfflineReplicas) > 0 {
			offlineCount++
			if p.Leader < 0 && noLeader < 0 {
				noLeader = p.Partition
			}
		}
		if p.Start < minStart {
			minStart = p.Start
		}
		if p.End > maxEnd {
			maxEnd = p.End
		}
		if p.Leader >= 0 {
			brokerSet[p.Leader] = struct{}{}
		}
		for _, b := range p.Replicas {
			brokerSet[b] = struct{}{}
		}
		for _, b := range p.ISR {
			brokerSet[b] = struct{}{}
		}
		for _, b := range p.OfflineReplicas {
			brokerSet[b] = struct{}{}
		}
		bars = append(bars, PartitionBarItem{
			PartitionID: p.Partition,
			Start:       p.Start,
			End:         p.End,
			Count:       count,
			LeaderID:    p.Leader,
			Healthy:     health.Healthy,
		})
	}

	snap.TotalMessages = total
	snap.HasDelta = hasPrev
	if hasPrev {
		snap.DeltaMessages = total - prevTotal
	}
	snap.UnderReplicated = underReplicated
	snap.OfflinePartitions = offlineCount
	snap.HealthyPartitions = healthy
	if minStart != math.MaxInt64 && maxEnd > minStart {
		snap.WatermarkSpan = maxEnd - minStart
	}

	expected := float64(total) / float64(n)
	meaningful := total >= int64(n)*4
	for i := range bars {
		if total > 0 {
			bars[i].SharePct = float64(bars[i].Count) / float64(total) * 100
		}
	}
	maxIdx := 0
	for i := 1; i < n; i++ {
		if bars[i].Count > bars[maxIdx].Count {
			maxIdx = i
		}
	}
	maxCount := bars[maxIdx].Count
	var ratio, share float64
	if expected > 0 {
		ratio = float64(maxCount) / expected
	}
	if total > 0 {
		share = float64(maxCount) / float64(total)
	}

	level := SkewLevelBalanced
	switch {
	case meaningful && maxCount > 0 && (ratio >= VizSevereRatio || (n >= 3 && share >= VizSevereShare)):
		level = SkewLevelSevere
	case meaningful && maxCount > 0 && (ratio >= VizMildRatio || (n >= 3 && share >= VizMildShare)):
		level = SkewLevelMild
	}
	snap.SkewLevel = level
	if meaningful {
		snap.SkewScore = topicSkewScore(bars, total)
	} else {
		snap.SkewScore = 100
	}
	for i := range bars {
		if !meaningful || bars[i].Count == 0 || expected <= 0 {
			continue
		}
		r := float64(bars[i].Count) / expected
		partShare := 0.0
		if total > 0 {
			partShare = float64(bars[i].Count) / float64(total)
		}
		if r >= VizMildRatio || (n >= 3 && partShare >= VizMildShare) {
			bars[i].Skewed = true
		}
	}
	snap.DiagnosisPartition = bars[maxIdx].PartitionID
	snap.DiagnosisSharePct = share * 100

	switch {
	case noLeader >= 0:
		snap.DiagnosisCode = VizDiagNoLeader
		snap.DiagnosisPartition = noLeader
		snap.DiagnosisCount = offlineCount
	case offlineCount > 0:
		snap.DiagnosisCode = VizDiagOffline
		snap.DiagnosisPartition = -1
		snap.DiagnosisCount = offlineCount
	case underReplicated > 0:
		snap.DiagnosisCode = VizDiagUnderReplicated
		snap.DiagnosisPartition = -1
		snap.DiagnosisCount = underReplicated
	case total == 0:
		snap.DiagnosisCode = VizDiagNoMessages
		snap.DiagnosisPartition = -1
	case !meaningful:
		snap.DiagnosisCode = VizDiagTinyVolume
		snap.DiagnosisPartition = -1
		snap.DiagnosisCount = int(total)
	case level == SkewLevelSevere:
		snap.DiagnosisCode = VizDiagSevereSkew
	case level == SkewLevelMild:
		snap.DiagnosisCode = VizDiagMildSkew
	default:
		snap.DiagnosisCode = VizDiagBalanced
		snap.DiagnosisPartition = -1
	}
	snap.Diagnosis = formatTopicDiagnosis(snap.DiagnosisCode, snap.DiagnosisPartition, snap.DiagnosisSharePct, snap.DiagnosisCount)

	brokerIDs := make([]int32, 0, len(brokerSet))
	for id := range brokerSet {
		brokerIDs = append(brokerIDs, id)
	}
	sort.Slice(brokerIDs, func(i, j int) bool { return brokerIDs[i] < brokerIDs[j] })
	snap.BrokerIDs = brokerIDs
	matrix := make([]BrokerPartitionCell, 0, len(brokerIDs)*n)
	for _, broker := range brokerIDs {
		for _, p := range sorted {
			matrix = append(matrix, BrokerPartitionCell{
				BrokerID:    broker,
				PartitionID: p.Partition,
				Role:        partitionBrokerRole(p, broker),
			})
		}
	}
	snap.BrokerMatrix = matrix
	snap.PartitionBars = bars
	return snap
}

// topicSkewScore turns the total variation distance from a uniform
// distribution into a 0..100 score where 100 is perfectly balanced.
func topicSkewScore(bars []PartitionBarItem, total int64) int {
	if len(bars) == 0 || total <= 0 {
		return 100
	}
	expected := float64(total) / float64(len(bars))
	var deviation float64
	for _, b := range bars {
		deviation += math.Abs(float64(b.Count) - expected)
	}
	deviation = deviation / (2 * float64(total))
	score := int(math.Round(100 * (1 - deviation)))
	if score < 0 {
		return 0
	}
	if score > 100 {
		return 100
	}
	return score
}

// partitionBrokerRole classifies one broker's role for a partition.
func partitionBrokerRole(p PartitionWatermark, broker int32) string {
	if slices.Contains(p.OfflineReplicas, broker) {
		return VizRoleMissing
	}
	if p.Leader >= 0 && p.Leader == broker {
		return VizRoleLeader
	}
	if slices.Contains(p.ISR, broker) {
		return VizRoleISR
	}
	if slices.Contains(p.Replicas, broker) {
		return VizRoleFollower
	}
	return VizRoleMissing
}

// formatTopicDiagnosis renders the Chinese source sentence of a topic
// diagnosis. The UI localizes it from the diagnosis code.
func formatTopicDiagnosis(code VizDiagnosisCode, part int32, sharePct float64, count int) string {
	switch code {
	case VizDiagNoPartitions:
		return "暂无分区信息"
	case VizDiagNoLeader:
		return fmt.Sprintf("分区 %d 无 Leader，请检查 Broker 状态", part)
	case VizDiagOffline:
		return fmt.Sprintf("有 %d 个分区存在离线副本，请检查 Broker 状态", count)
	case VizDiagUnderReplicated:
		return fmt.Sprintf("有 %d 个分区 ISR 不足（副本未同步）", count)
	case VizDiagSevereSkew:
		return fmt.Sprintf("分区 %d 消息占比 %.1f%%，存在明显倾斜", part, sharePct)
	case VizDiagMildSkew:
		return fmt.Sprintf("分区 %d 消息占比 %.1f%%，略有倾斜", part, sharePct)
	case VizDiagTinyVolume:
		return fmt.Sprintf("消息量较少（%d 条），暂不评估分布倾斜", count)
	case VizDiagNoMessages:
		return "Topic 暂无消息"
	case VizDiagBalanced:
		return "各分区消息分布均衡"
	default:
		return ""
	}
}

// ConsumerStateLabel maps the raw Kafka group state and member count to the
// coarse visualization label.
func ConsumerStateLabel(state string, members int) StateLabel {
	switch normalizeGroupState(state) {
	case "empty", "dead":
		return ConsumerStateEmpty
	case "preparingrebalance", "completingrebalance", "assigning", "reconciling":
		return ConsumerStateRebalancing
	case "stable":
		if members == 0 {
			return ConsumerStateEmpty
		}
		return ConsumerStateStable
	default:
		if members == 0 {
			return ConsumerStateEmpty
		}
		return ConsumerStateRebalancing
	}
}

func normalizeGroupState(state string) string {
	out := make([]byte, 0, len(state))
	for i := 0; i < len(state); i++ {
		c := state[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '_' || c == '-' {
			continue
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		out = append(out, c)
	}
	return string(out)
}

// BuildConsumerVizSnapshot derives the consumer group visualization from a
// group detail. baseline is the latest saved lag snapshot; when nil the
// snapshot reports HasBaseline=false ("no baseline"). warnThreshold is the
// configured per-partition lag warning threshold (0 disables highlighting).
func BuildConsumerVizSnapshot(detail *GroupDetail, baseline *GroupLagSnapshot, warnThreshold int64) ConsumerVizSnapshot {
	out := ConsumerVizSnapshot{
		StateLabel:       ConsumerStateEmpty,
		LagWarnThreshold: warnThreshold,
		DiagnosisCode:    VizDiagEmptyGroup,
	}
	if detail == nil {
		out.MemberCoverage = formatMemberCoverage(0, 0)
		out.Diagnosis = formatConsumerDiagnosis(out)
		return out
	}
	out.Group = detail.Group
	out.State = detail.State
	out.Members = len(detail.Members)
	out.StateLabel = ConsumerStateLabel(detail.State, len(detail.Members))

	totalLag := detail.TotalLag
	committed, logEnd := detail.TotalCurrent, detail.TotalEnd
	if len(detail.Partitions) > 0 && totalLag <= 0 {
		var sum int64
		for _, pl := range detail.Partitions {
			if pl.Lag > 0 {
				sum += pl.Lag
			}
		}
		totalLag = sum
	}
	if len(detail.Partitions) > 0 && committed == 0 && logEnd == 0 {
		for _, pl := range detail.Partitions {
			if pl.Current >= 0 {
				committed += pl.Current
			}
			logEnd += pl.LogEnd
		}
	}
	out.TotalLag = totalLag
	out.CommittedTotal = committed
	out.LogEndTotal = logEnd
	out.TotalPartitions = len(detail.Partitions)
	switch {
	case logEnd > 0:
		pct := float64(committed) / float64(logEnd) * 100
		if pct < 0 {
			pct = 0
		} else if pct > 100 {
			pct = 100
		}
		out.ProgressPct = pct
	case out.TotalPartitions > 0:
		out.ProgressPct = 100
	}
	if baseline != nil {
		out.HasBaseline = true
		out.DeltaLag = totalLag - baseline.TotalLag
	}

	bars := make([]PartitionLagBar, 0, len(detail.Partitions))
	covered := 0
	for _, pl := range detail.Partitions {
		if pl.MemberID != "" {
			covered++
		}
		bar := PartitionLagBar{
			Topic:            pl.Topic,
			Partition:        pl.Partition,
			Lag:              pl.Lag,
			MemberID:         pl.MemberID,
			ClientID:         pl.ClientID,
			ExceedsThreshold: warnThreshold > 0 && pl.Lag > 0 && pl.Lag >= warnThreshold,
		}
		if totalLag > 0 && pl.Lag > 0 {
			bar.SharePct = float64(pl.Lag) / float64(totalLag) * 100
		}
		bars = append(bars, bar)
	}
	sort.SliceStable(bars, func(i, j int) bool {
		if bars[i].Lag != bars[j].Lag {
			return bars[i].Lag > bars[j].Lag
		}
		if bars[i].Topic != bars[j].Topic {
			return bars[i].Topic < bars[j].Topic
		}
		return bars[i].Partition < bars[j].Partition
	})
	out.LagBars = bars
	out.CoveredPartitions = covered
	out.MemberCoverage = formatMemberCoverage(covered, out.TotalPartitions)

	rows := make([]MemberAssignmentRow, 0, len(detail.Members))
	idle := 0
	for _, m := range detail.Members {
		var parts []int32
		for _, a := range m.Assignments {
			parts = append(parts, a.Partitions...)
		}
		sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })
		row := MemberAssignmentRow{
			MemberID:   m.MemberID,
			ClientID:   m.ClientID,
			Host:       m.ClientHost,
			Partitions: parts,
		}
		if len(parts) == 0 {
			row.Idle = true
			idle++
		}
		rows = append(rows, row)
	}
	out.AssignmentRows = rows
	out.IdleMembers = idle

	switch {
	case len(detail.Members) == 0 && len(detail.Partitions) == 0:
		out.DiagnosisCode = VizDiagEmptyGroup
	case out.StateLabel == ConsumerStateRebalancing:
		out.DiagnosisCode = VizDiagRebalancing
	case len(detail.Members) == 0:
		out.DiagnosisCode = VizDiagNoMembers
	case totalLag == 0:
		out.DiagnosisCode = VizDiagNoLag
	case warnThreshold > 0 && totalLag >= warnThreshold:
		out.DiagnosisCode = VizDiagLagHigh
	case idle > 0:
		out.DiagnosisCode = VizDiagIdleMembers
	default:
		out.DiagnosisCode = VizDiagLagNormal
	}
	out.Diagnosis = formatConsumerDiagnosis(out)
	return out
}

func formatMemberCoverage(covered, total int) string {
	return fmt.Sprintf("%d / %d 分区已覆盖", covered, total)
}

// formatConsumerDiagnosis renders the Chinese source sentence of a consumer
// group diagnosis. The UI localizes it from the diagnosis code.
func formatConsumerDiagnosis(s ConsumerVizSnapshot) string {
	switch s.DiagnosisCode {
	case VizDiagEmptyGroup:
		return "消费组暂无已提交位点，也没有活跃成员"
	case VizDiagRebalancing:
		return "消费组正在重平衡，Lag 可能短暂波动"
	case VizDiagNoMembers:
		return "没有活跃成员，积压不会被消费"
	case VizDiagNoLag:
		return "没有积压，消费进度已追平"
	case VizDiagLagHigh:
		return "总积压超过告警阈值，消费速度可能跟不上生产"
	case VizDiagIdleMembers:
		return fmt.Sprintf("%d 个成员未分配到分区，存在空转", s.IdleMembers)
	case VizDiagLagNormal:
		return "消费进度正常，积压低于告警阈值"
	default:
		return ""
	}
}
