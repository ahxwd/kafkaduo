package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// GroupSummary is one consumer group in the list view.
type GroupSummary struct {
	Group           string `json:"group"`
	State           string `json:"state"`
	ProtocolType    string `json:"protocol_type"`
	Protocol        string `json:"protocol"`
	GroupType       string `json:"group_type,omitempty"`
	CoordinatorID   int32  `json:"coordinator_id"`
	CoordinatorHost string `json:"coordinator_host"`
	Members         int    `json:"members"`
	TotalLag        int64  `json:"total_lag"`
	Topics          int    `json:"topics"`
	Error           string `json:"error,omitempty"`
}

// GroupMember is one member of a consumer group with its assignment.
type GroupMember struct {
	MemberID    string             `json:"member_id"`
	ClientID    string             `json:"client_id"`
	ClientHost  string             `json:"client_host"`
	Assignments []MemberAssignment `json:"assignments,omitempty"`
}

// MemberAssignment lists the partitions of one topic assigned to a member.
type MemberAssignment struct {
	Topic      string  `json:"topic"`
	Partitions []int32 `json:"partitions"`
}

// GroupPartitionLag is one partition's offset and lag in a group.
type GroupPartitionLag struct {
	Topic      string `json:"topic"`
	Partition  int32  `json:"partition"`
	Current    int64  `json:"current_offset"` // committed offset, -1 when none
	LogStart   int64  `json:"log_start_offset"`
	LogEnd     int64  `json:"log_end_offset"`
	Lag        int64  `json:"lag"`
	MemberID   string `json:"member_id,omitempty"`
	ClientID   string `json:"client_id,omitempty"`
	ClientHost string `json:"client_host,omitempty"`
	Error      string `json:"error,omitempty"`
}

// GroupDetail is the full detail view of a consumer group.
type GroupDetail struct {
	Group           string              `json:"group"`
	State           string              `json:"state"`
	ProtocolType    string              `json:"protocol_type"`
	Protocol        string              `json:"protocol"`
	CoordinatorID   int32               `json:"coordinator_id"`
	CoordinatorHost string              `json:"coordinator_host"`
	Members         []GroupMember       `json:"members"`
	Partitions      []GroupPartitionLag `json:"partitions"`
	TotalLag        int64               `json:"total_lag"`
	TotalCurrent    int64               `json:"total_current"`
	TotalEnd        int64               `json:"total_end"`
}

// ListGroups returns consumer groups with state, protocol, coordinator and
// total lag. Lag calculation failures are reported per group rather than
// failing the whole list.
func ListGroups(ctx context.Context, p ClusterProfile) ([]GroupSummary, error) {
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		debugf("groups", "ListGroups BuildClient error: %v", err)
		return nil, err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()

	adm := kadm.NewClient(cl)
	lags, lagErr := adm.Lag(cctx)
	if lagErr != nil {
		debugf("groups", "ListGroups Lag error (lags=%d): %v", len(lags), lagErr)
	}
	if lags != nil {
		repairGroupLagOffsets(cctx, cl, lags)
	}
	if lagErr != nil && lags == nil {
		// Fall back to plain describe so the list still works on clusters
		// where lag calculation is not permitted.
		groups, err := adm.DescribeGroups(cctx)
		if err != nil {
			debugf("groups", "ListGroups DescribeGroups error: %v", err)
			return nil, errors.New(FriendlyError(err))
		}
		debugf("groups", "ListGroups fallback DescribeGroups ok: %d groups", len(groups))
		out := make([]GroupSummary, 0, len(groups))
		for _, g := range groups.Sorted() {
			out = append(out, summaryFromDescribed(g))
		}
		return out, nil
	}
	out := make([]GroupSummary, 0, len(lags))
	for _, l := range lags.Sorted() {
		gs := GroupSummary{
			Group:           l.Group,
			State:           l.State,
			ProtocolType:    l.ProtocolType,
			Protocol:        l.Protocol,
			CoordinatorID:   l.Coordinator.NodeID,
			CoordinatorHost: fmt.Sprintf("%s:%d", l.Coordinator.Host, l.Coordinator.Port),
			Members:         len(l.Members),
			TotalLag:        l.Lag.Total(),
			Topics:          len(l.Lag),
		}
		if gs.TotalLag < 0 {
			gs.TotalLag = 0
		}
		if err := l.Error(); err != nil {
			gs.Error = FriendlyError(err)
		}
		out = append(out, gs)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if (out[i].Error == "") != (out[j].Error == "") {
			return out[i].Error == ""
		}
		return out[i].Group < out[j].Group
	})
	return out, nil
}

func summaryFromDescribed(g kadm.DescribedGroup) GroupSummary {
	gs := GroupSummary{
		Group:           g.Group,
		State:           g.State,
		ProtocolType:    g.ProtocolType,
		Protocol:        g.Protocol,
		CoordinatorID:   g.Coordinator.NodeID,
		CoordinatorHost: fmt.Sprintf("%s:%d", g.Coordinator.Host, g.Coordinator.Port),
		Members:         len(g.Members),
	}
	if g.Err != nil {
		gs.Error = FriendlyError(g.Err)
	}
	return gs
}

// GetGroupDetail returns members, assignments and per-partition lag for one
// consumer group.
func GetGroupDetail(ctx context.Context, p ClusterProfile, group string) (*GroupDetail, error) {
	group = strings.TrimSpace(group)
	if group == "" {
		return nil, errors.New("消费组 ID 不能为空")
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()

	adm := kadm.NewClient(cl)
	lags, err := adm.Lag(cctx, group)
	if err != nil {
		debugf("groups", "GetGroupDetail Lag group=%q error: %v", group, err)
		return nil, errors.New(FriendlyError(err))
	}
	l, ok := lags[group]
	if !ok {
		return nil, fmt.Errorf("消费组 %q 不存在", group)
	}
	if err := l.Error(); err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	repairGroupLagOffsets(cctx, cl, lags)
	return detailFromLag(l), nil
}

func detailFromLag(l kadm.DescribedGroupLag) *GroupDetail {
	d := &GroupDetail{
		Group:           l.Group,
		State:           l.State,
		ProtocolType:    l.ProtocolType,
		Protocol:        l.Protocol,
		CoordinatorID:   l.Coordinator.NodeID,
		CoordinatorHost: fmt.Sprintf("%s:%d", l.Coordinator.Host, l.Coordinator.Port),
	}
	for _, m := range l.Members {
		gm := GroupMember{
			MemberID:   m.MemberID,
			ClientID:   m.ClientID,
			ClientHost: m.ClientHost,
		}
		if ca, ok := m.Assigned.AsConsumer(); ok {
			for _, t := range ca.Topics {
				parts := append([]int32(nil), t.Partitions...)
				sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })
				gm.Assignments = append(gm.Assignments, MemberAssignment{Topic: t.Topic, Partitions: parts})
			}
			sort.SliceStable(gm.Assignments, func(i, j int) bool {
				return gm.Assignments[i].Topic < gm.Assignments[j].Topic
			})
		}
		d.Members = append(d.Members, gm)
	}
	sort.SliceStable(d.Members, func(i, j int) bool {
		if d.Members[i].ClientID != d.Members[j].ClientID {
			return d.Members[i].ClientID < d.Members[j].ClientID
		}
		return d.Members[i].MemberID < d.Members[j].MemberID
	})

	for _, ml := range l.Lag.Sorted() {
		pl := GroupPartitionLag{
			Topic:     ml.Topic,
			Partition: ml.Partition,
			Current:   ml.Commit.At,
			LogStart:  ml.Start.Offset,
			LogEnd:    ml.End.Offset,
			Lag:       ml.Lag,
		}
		if ml.Member != nil {
			pl.MemberID = ml.Member.MemberID
			pl.ClientID = ml.Member.ClientID
			pl.ClientHost = ml.Member.ClientHost
		}
		if ml.Err != nil {
			pl.Error = FriendlyError(ml.Err)
		}
		if pl.Lag < 0 && pl.Error == "" {
			pl.Lag = 0
		}
		if pl.LogStart < 0 {
			pl.LogStart = 0
		}
		if pl.LogEnd < 0 {
			pl.LogEnd = 0
		}
		if pl.Current >= 0 {
			d.TotalCurrent += pl.Current
		}
		d.TotalEnd += pl.LogEnd
		if pl.Lag > 0 {
			d.TotalLag += pl.Lag
		}
		d.Partitions = append(d.Partitions, pl)
	}
	sort.SliceStable(d.Partitions, func(i, j int) bool {
		if d.Partitions[i].Topic != d.Partitions[j].Topic {
			return d.Partitions[i].Topic < d.Partitions[j].Topic
		}
		return d.Partitions[i].Partition < d.Partitions[j].Partition
	})
	return d
}

// ResetMode selects the target offset for a consumer group reset.
type ResetMode string

const (
	ResetEarliest  ResetMode = "earliest"
	ResetLatest    ResetMode = "latest"
	ResetOffset    ResetMode = "offset"
	ResetTimestamp ResetMode = "timestamp"
	// ResetPerPartition sets an explicit target offset for each listed
	// partition, allowing different offsets per partition in one commit.
	ResetPerPartition ResetMode = "per_partition"
)

// ResetRequest describes an offset modification for one group and topic.
type ResetRequest struct {
	Group       string    `json:"group"`
	Topic       string    `json:"topic"`
	Partitions  []int32   `json:"partitions,omitempty"` // empty = every partition of the topic in the group
	Mode        ResetMode `json:"mode"`
	Offset      int64     `json:"offset,omitempty"`
	TimestampMs int64     `json:"timestamp_ms,omitempty"`
	// Targets holds per-partition target offsets when Mode is
	// ResetPerPartition. Keys are partition numbers of Topic.
	Targets map[int32]int64 `json:"targets,omitempty"`
}

// ResetPartitionResult reports the before/after offset for one partition.
type ResetPartitionResult struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	OldOffset int64  `json:"old_offset"`
	NewOffset int64  `json:"new_offset"`
	Error     string `json:"error,omitempty"`
}

// ResetGroupOffsets rewrites a consumer group's committed offsets for a
// topic. The caller must warn the user to stop consumers first; an active
// group may reject the commit or re-commit its own offsets.
func ResetGroupOffsets(ctx context.Context, p ClusterProfile, req ResetRequest) ([]ResetPartitionResult, error) {
	req.Group = strings.TrimSpace(req.Group)
	req.Topic = strings.TrimSpace(req.Topic)
	if req.Group == "" || req.Topic == "" {
		return nil, errors.New("消费组与 Topic 不能为空")
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()

	adm := kadm.NewClient(cl)

	// Current committed offsets (best effort; a group may have none yet).
	oldOffsets := map[int32]int64{}
	if cur, err := adm.FetchOffsets(cctx, req.Group); err == nil {
		if perPart, ok := cur[req.Topic]; ok {
			for part, or := range perPart {
				if or.Err == nil {
					oldOffsets[part] = or.At
				}
			}
		}
	}

	// Which partitions to modify and their target offsets.
	var parts []int32
	targets := map[int32]int64{}
	if req.Mode == ResetPerPartition {
		if len(req.Targets) == 0 {
			return nil, errors.New("逐分区修改需要至少指定一个分区的目标 Offset")
		}
		for part, at := range req.Targets {
			if part < 0 {
				return nil, fmt.Errorf("分区号不能为负数：%d", part)
			}
			if at < 0 {
				return nil, fmt.Errorf("分区 %d 的目标 Offset 不能为负数", part)
			}
			parts = append(parts, part)
			targets[part] = at
		}
		sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })
		// Validate the partitions exist on the topic when metadata is
		// available, so a typo cannot commit an offset to a phantom partition.
		if td, lerr := adm.ListTopics(cctx, req.Topic); lerr == nil {
			if detail, ok := td[req.Topic]; ok && detail.Err == nil && len(detail.Partitions) > 0 {
				for _, part := range parts {
					if _, ok := detail.Partitions[part]; !ok {
						return nil, fmt.Errorf("Topic %q 不存在分区 %d", req.Topic, part)
					}
				}
			}
		}
	} else {
		if len(req.Partitions) > 0 {
			parts = append(parts, req.Partitions...)
		} else {
			seen := map[int32]bool{}
			for part := range oldOffsets {
				seen[part] = true
			}
			// Include every partition of the topic from metadata so a group
			// without commits can still be modified.
			if td, err := adm.ListTopics(cctx, req.Topic); err == nil {
				if detail, ok := td[req.Topic]; ok && detail.Err == nil {
					for part := range detail.Partitions {
						seen[part] = true
					}
				}
			}
			for part := range seen {
				parts = append(parts, part)
			}
			sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })
		}
		if len(parts) == 0 {
			return nil, fmt.Errorf("Topic %q 没有可修改的分区", req.Topic)
		}

		// Resolve target offsets.
		switch req.Mode {
		case ResetEarliest, ResetLatest:
			var listed kadm.ListedOffsets
			if req.Mode == ResetEarliest {
				listed, err = listOffsetsCompat(cctx, cl, -2, req.Topic)
			} else {
				listed, err = listOffsetsCompat(cctx, cl, -1, req.Topic)
			}
			if err != nil {
				return nil, errors.New(FriendlyError(err))
			}
			for _, part := range parts {
				if lo, ok := listed.Lookup(req.Topic, part); ok && lo.Err == nil && lo.Offset >= 0 {
					targets[part] = lo.Offset
				}
			}
		case ResetOffset:
			if req.Offset < 0 {
				return nil, errors.New("指定 Offset 不能为负数")
			}
			for _, part := range parts {
				targets[part] = req.Offset
			}
		case ResetTimestamp:
			listed, err := listOffsetsCompat(cctx, cl, req.TimestampMs, req.Topic)
			if err != nil {
				return nil, errors.New(FriendlyError(err))
			}
			ends, _ := listOffsetsCompat(cctx, cl, -1, req.Topic)
			for _, part := range parts {
				if lo, ok := listed.Lookup(req.Topic, part); ok && lo.Err == nil && lo.Offset >= 0 {
					targets[part] = lo.Offset
				} else if e, ok := ends.Lookup(req.Topic, part); ok && e.Err == nil && e.Offset >= 0 {
					targets[part] = e.Offset
				}
			}
		default:
			return nil, fmt.Errorf("未知的修改方式 %q", req.Mode)
		}
	}

	if len(parts) == 0 || len(targets) == 0 {
		return nil, errors.New("没有解析出任何目标 Offset")
	}

	os := make(kadm.Offsets)
	for part, at := range targets {
		os.Add(kadm.Offset{Topic: req.Topic, Partition: part, At: at, LeaderEpoch: -1})
	}
	responses, err := adm.CommitOffsets(cctx, req.Group, os)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	out := make([]ResetPartitionResult, 0, len(parts))
	for _, part := range parts {
		res := ResetPartitionResult{
			Topic:     req.Topic,
			Partition: part,
			OldOffset: -1,
			NewOffset: targets[part],
		}
		if old, ok := oldOffsets[part]; ok {
			res.OldOffset = old
		}
		if rr, ok := responses.Lookup(req.Topic, part); ok {
			if rr.Err != nil {
				res.Error = FriendlyError(rr.Err)
			}
		} else if _, wanted := targets[part]; !wanted {
			res.Error = "未找到目标 Offset"
		}
		out = append(out, res)
	}
	return out, nil
}
