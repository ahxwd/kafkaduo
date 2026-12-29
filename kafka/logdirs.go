// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// LogDirSnapshot is the read-only LogDirs drill-down snapshot: every log
// directory of every broker that answered DescribeLogDirs, plus the brokers
// that failed so partial results stay usable and are clearly flagged.
type LogDirSnapshot struct {
	ClusterID   string      `json:"cluster_id,omitempty"`
	Brokers     []int32     `json:"brokers,omitempty"`
	Dirs        []DiskDir   `json:"dirs"`
	Disk        DiskSummary `json:"disk"`
	Partial     bool        `json:"partial,omitempty"`
	Unsupported bool        `json:"unsupported,omitempty"`
	Failed      []int32     `json:"failed_brokers,omitempty"`
	Err         string      `json:"error,omitempty"`
	CollectedAt time.Time   `json:"collected_at"`
}

// logDirFailedBrokers extracts the node IDs of brokers whose DescribeLogDirs
// shard failed. Non-sharded errors (for example a global authorization or
// network error) return nil. A shard that failed before being mapped to a
// broker (NodeID < 0) is skipped because it cannot be attributed.
func logDirFailedBrokers(err error) []int32 {
	if err == nil {
		return nil
	}
	var se *kadm.ShardErrors
	if !errors.As(err, &se) {
		return nil
	}
	seen := map[int32]bool{}
	var out []int32
	for _, shard := range se.Errs {
		id := shard.Broker.NodeID
		if id < 0 || seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// newDiskDir converts one kadm log directory into the UI-facing DiskDir.
func newDiskDir(d kadm.DescribedLogDir) DiskDir {
	dd := DiskDir{
		Broker: d.Broker, Dir: d.Dir,
		LogBytes: d.Size(), Partitions: countDirPartitions(d.Topics),
		Topics:     diskDirTopics(d.Topics),
		TotalBytes: d.TotalBytes, UsableBytes: d.UsableBytes,
		Usage: -1, IsCordoned: d.IsCordoned,
	}
	if d.Err != nil {
		dd.Err = FriendlyError(d.Err)
	}
	if d.TotalBytes > 0 && d.UsableBytes >= 0 {
		usable := d.UsableBytes
		if usable > d.TotalBytes {
			usable = d.TotalBytes
		}
		dd.UsableBytes = usable
		dd.UsedBytes = d.TotalBytes - usable
		dd.Usage = float64(dd.UsedBytes) / float64(d.TotalBytes)
	}
	return dd
}

// CollectLogDirs collects the log directory breakdown of one cluster for the
// standalone LogDirs analysis tab. Metadata failure is returned as an error;
// DescribeLogDirs failures degrade into the snapshot: a partial failure keeps
// the directories of the brokers that answered and records the failed node
// IDs, an old-broker version failure sets Unsupported.
func CollectLogDirs(ctx context.Context, p ClusterProfile) (*LogDirSnapshot, error) {
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	defer cl.Close()
	return CollectLogDirsWithClient(ctx, cl)
}

// CollectLogDirsWithClient collects log directories over an already connected
// session client. It never closes cl.
func CollectLogDirsWithClient(ctx context.Context, cl *kgo.Client) (*LogDirSnapshot, error) {
	if cl == nil {
		return nil, errors.New("Kafka 客户端未连接")
	}
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()

	adm := kadm.NewClient(cl)
	snap := &LogDirSnapshot{
		Disk:        DiskSummary{Usage: -1},
		CollectedAt: time.Now(),
	}
	// LogDirs only needs cluster ID and broker IDs, not the full topic list.
	if meta, merr := freshMetadata(cctx, cl, true); merr == nil {
		snap.ClusterID = meta.Cluster
		for _, b := range meta.Brokers {
			snap.Brokers = append(snap.Brokers, b.NodeID)
		}
		sort.Slice(snap.Brokers, func(i, j int) bool { return snap.Brokers[i] < snap.Brokers[j] })
	}

	dirs, dirErr := adm.DescribeAllLogDirs(cctx, nil)
	for _, d := range dirs.Sorted() {
		dd := newDiskDir(d)
		snap.Dirs = append(snap.Dirs, dd)
		if d.Err != nil {
			continue
		}
		snap.Disk.LogBytes += dd.LogBytes
		snap.Disk.Dirs++
		if d.IsCordoned {
			snap.Disk.CordonedDirs++
		}
		if dd.TotalBytes > 0 && dd.UsableBytes >= 0 {
			snap.Disk.TotalBytes += dd.TotalBytes
			snap.Disk.UsableBytes += dd.UsableBytes
			snap.Disk.UsedBytes += dd.UsedBytes
			snap.Disk.CapacityKnown = true
		}
	}
	if snap.Disk.TotalBytes > 0 {
		snap.Disk.Usage = float64(snap.Disk.UsedBytes) / float64(snap.Disk.TotalBytes)
	}
	if dirErr != nil {
		if brokerTooOldErr(dirErr) {
			snap.Unsupported = true
			snap.Err = "当前 Kafka 集群版本过旧，不支持 DescribeLogDirs（需要 Kafka 1.0+），已跳过日志目录与卷容量采集"
		} else {
			snap.Failed = logDirFailedBrokers(dirErr)
			snap.Partial = len(snap.Failed) > 0 && len(snap.Dirs) > 0
			snap.Err = FriendlyError(dirErr)
		}
	}
	return snap, nil
}

// diskDirTopics aggregates one directory's partitions by topic and returns
// them sorted by size descending (ties by topic name).
func diskDirTopics(topics kadm.DescribedLogDirTopics) []DiskDirTopic {
	if len(topics) == 0 {
		return nil
	}
	out := make([]DiskDirTopic, 0, len(topics))
	for topic, parts := range topics {
		if strings.TrimSpace(topic) == "" {
			continue
		}
		dt := DiskDirTopic{Topic: topic, Partitions: len(parts)}
		for _, p := range parts {
			dt.Bytes += p.Size
		}
		out = append(out, dt)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Bytes != out[j].Bytes {
			return out[i].Bytes > out[j].Bytes
		}
		return out[i].Topic < out[j].Topic
	})
	return out
}

// LogDir sort keys used by the LogDirs drill-down tab.
const (
	LogDirSortUsage      = "usage"
	LogDirSortLogBytes   = "log_bytes"
	LogDirSortPartitions = "partitions"
	LogDirSortBroker     = "broker"
)

// LogDirSortOptions lists the supported sort keys in display order.
var LogDirSortOptions = []string{LogDirSortUsage, LogDirSortLogBytes, LogDirSortPartitions, LogDirSortBroker}

// FilterAndSortLogDirs filters log directories by broker ("" means all), by a
// case-insensitive path substring and returns a sorted copy. Directories with
// unknown usage (-1) always sort after directories with known usage.
func FilterAndSortLogDirs(dirs []DiskDir, brokerFilter, query, sortBy string, desc bool) []DiskDir {
	brokerFilter = strings.TrimSpace(brokerFilter)
	q := strings.ToLower(strings.TrimSpace(query))
	out := make([]DiskDir, 0, len(dirs))
	for _, d := range dirs {
		if brokerFilter != "" && strconv.Itoa(int(d.Broker)) != brokerFilter {
			continue
		}
		if q != "" && !strings.Contains(strings.ToLower(d.Dir), q) {
			continue
		}
		out = append(out, d)
	}
	// primaryCmp compares the active sort key in descending preference:
	// negative means a comes before b when sorting descending.
	primaryCmp := func(a, b DiskDir) int {
		switch sortBy {
		case LogDirSortLogBytes:
			if a.LogBytes != b.LogBytes {
				if a.LogBytes > b.LogBytes {
					return -1
				}
				return 1
			}
		case LogDirSortPartitions:
			if a.Partitions != b.Partitions {
				if a.Partitions > b.Partitions {
					return -1
				}
				return 1
			}
		case LogDirSortBroker:
			if a.Broker != b.Broker {
				if a.Broker > b.Broker {
					return -1
				}
				return 1
			}
		default: // usage
			aKnown, bKnown := a.Usage >= 0, b.Usage >= 0
			if aKnown != bKnown {
				if aKnown {
					return -1
				}
				return 1
			}
			if aKnown && a.Usage != b.Usage {
				if a.Usage > b.Usage {
					return -1
				}
				return 1
			}
		}
		return 0
	}
	// Directories without a usage value (Usage < 0) always sort last,
	// regardless of the direction toggle.
	unknownUsage := func(d DiskDir) int {
		if sortBy != "" && sortBy != LogDirSortUsage {
			return 0
		}
		if d.Usage < 0 {
			return 1
		}
		return 0
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if ra, rb := unknownUsage(a), unknownUsage(b); ra != rb {
			return ra < rb
		}
		if c := primaryCmp(a, b); c != 0 {
			if desc {
				return c < 0
			}
			return c > 0
		}
		if a.Broker != b.Broker {
			return a.Broker < b.Broker
		}
		return a.Dir < b.Dir
	})
	return out
}
