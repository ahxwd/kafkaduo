// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestLogDirFailedBrokersFromShardErrors(t *testing.T) {
	if got := logDirFailedBrokers(nil); got != nil {
		t.Errorf("nil error -> %v, want nil", got)
	}
	if got := logDirFailedBrokers(errors.New("dial tcp: connection refused")); got != nil {
		t.Errorf("non-shard error -> %v, want nil", got)
	}
	se := &kadm.ShardErrors{
		Name: "DescribeLogDirs",
		Errs: []kadm.ShardError{
			{Err: errors.New("dial"), Broker: kgo.BrokerMetadata{NodeID: 2}},
			{Err: errors.New("dial"), Broker: kgo.BrokerMetadata{NodeID: 0}},
			{Err: errors.New("dial"), Broker: kgo.BrokerMetadata{NodeID: 2}},
			{Err: errors.New("unmapped"), Broker: kgo.BrokerMetadata{NodeID: -1}},
		},
	}
	got := logDirFailedBrokers(se)
	if len(got) != 2 || got[0] != 0 || got[1] != 2 {
		t.Fatalf("failed brokers = %v, want sorted unique [0 2]", got)
	}
}

func TestCollectLogDirsPartialFailureKfake(t *testing.T) {
	cluster := kfake.MustCluster(kfake.NumBrokers(3), kfake.SeedTopics(2, "orders"))
	defer cluster.Close()
	p := plainProfile(cluster.ListenAddrs())

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	brokers, err := Brokers(ctx, p)
	if err != nil {
		t.Fatalf("Brokers: %v", err)
	}
	if len(brokers) != 3 {
		t.Fatalf("brokers = %+v", brokers)
	}
	bad := brokers[0].ID
	// Make one broker answer DescribeLogDirs with a non-retriable top-level
	// error while the other two keep answering normally.
	cluster.Fault(kfake.Fault{
		Keys: []kmsg.Key{kmsg.DescribeLogDirs}, Nodes: []int32{bad},
		TopLevel: true, Err: kerr.UnknownServerError, Count: -1,
	})

	snap, err := CollectLogDirs(ctx, p)
	if err != nil {
		t.Fatalf("CollectLogDirs: %v", err)
	}
	if !snap.Partial {
		t.Fatalf("snapshot should be partial: %+v", snap)
	}
	if len(snap.Failed) != 1 || snap.Failed[0] != bad {
		t.Fatalf("failed brokers = %v, want [%d] (err=%q)", snap.Failed, bad, snap.Err)
	}
	if len(snap.Dirs) == 0 {
		t.Fatalf("partial snapshot dropped every directory: %+v", snap)
	}
	for _, d := range snap.Dirs {
		if d.Broker == bad {
			t.Errorf("failed broker %d still has directory rows: %+v", bad, d)
		}
	}
	if snap.Disk.Dirs != len(snap.Dirs) {
		t.Errorf("disk summary inconsistent with partial dirs: %+v dirs=%d", snap.Disk, len(snap.Dirs))
	}
	if snap.Err == "" {
		t.Error("partial snapshot should carry the underlying error message")
	}
	if len(snap.Brokers) != 3 {
		t.Errorf("broker list = %v, want all 3 brokers", snap.Brokers)
	}

	// CollectHealth shares the same tolerance: one failed broker must not
	// discard the health snapshot.
	h, _, err := CollectHealth(ctx, p, "", nil)
	if err != nil {
		t.Fatalf("CollectHealth: %v", err)
	}
	if !h.LogDirsPartial || len(h.FailedLogDirBrokers) != 1 || h.FailedLogDirBrokers[0] != bad {
		t.Fatalf("health partial flags = %v brokers=%v", h.LogDirsPartial, h.FailedLogDirBrokers)
	}
	if len(h.Dirs) == 0 {
		t.Fatalf("health dropped dirs on partial failure: %+v", h)
	}
	if h.Topics != 1 || h.Partitions != 2 {
		t.Errorf("health metadata affected by partial log dirs failure: topics=%d partitions=%d", h.Topics, h.Partitions)
	}
	foundIssue := false
	for _, issue := range h.Issues {
		if strings.Contains(issue.Title, "部分 Broker 日志目录采集失败") {
			foundIssue = true
		}
	}
	if !foundIssue {
		t.Errorf("partial log dirs issue missing: %+v", h.Issues)
	}
}

func TestCollectLogDirsHealthyKfake(t *testing.T) {
	cluster := kfake.MustCluster(kfake.NumBrokers(2), kfake.SeedTopics(2, "orders"))
	defer cluster.Close()
	p := plainProfile(cluster.ListenAddrs())
	snap, err := CollectLogDirs(context.Background(), p)
	if err != nil {
		t.Fatalf("CollectLogDirs: %v", err)
	}
	if snap.Partial || snap.Unsupported || snap.Err != "" || len(snap.Failed) != 0 {
		t.Errorf("healthy snapshot has failure flags: %+v", snap)
	}
	if len(snap.Dirs) == 0 || snap.Disk.Dirs != len(snap.Dirs) {
		t.Errorf("healthy snapshot dirs = %d summary=%+v", len(snap.Dirs), snap.Disk)
	}
	foundTopics := false
	for _, d := range snap.Dirs {
		if len(d.Topics) == 0 {
			continue
		}
		foundTopics = true
		var sum int64
		for _, dt := range d.Topics {
			sum += dt.Bytes
			if dt.Topic == "" || dt.Partitions <= 0 {
				t.Errorf("topic breakdown entry invalid: %+v", dt)
			}
		}
		if sum != d.LogBytes {
			t.Errorf("dir %s topic breakdown sum=%d logBytes=%d", d.Dir, sum, d.LogBytes)
		}
	}
	if !foundTopics {
		t.Errorf("healthy snapshot did not include per-topic directory breakdown: %+v", snap.Dirs)
	}
}

func TestFilterAndSortLogDirs(t *testing.T) {
	dirs := []DiskDir{
		{Broker: 2, Dir: "/data/b", LogBytes: 4 << 30, Partitions: 7, Usage: 0.8},
		{Broker: 1, Dir: "/data/a", LogBytes: 1 << 30, Partitions: 3, Usage: 0.5},
		{Broker: 2, Dir: "/data/unknown", LogBytes: 2 << 30, Partitions: 1, Usage: -1},
		{Broker: 1, Dir: "/var/x", LogBytes: 3 << 30, Partitions: 9, Usage: 0.5},
		{Broker: 3, Dir: "/data/c", LogBytes: 2 << 30, Partitions: 5, Usage: 0.9},
	}
	names := func(in []DiskDir) []string {
		out := make([]string, len(in))
		for i, d := range in {
			out[i] = d.Dir
		}
		return out
	}
	// Broker filter and case-insensitive path search combine.
	got := FilterAndSortLogDirs(dirs, "2", "DATA", LogDirSortLogBytes, true)
	if len(got) != 2 {
		t.Fatalf("broker+query rows = %v", names(got))
	}
	for _, d := range got {
		if d.Broker != 2 || !strings.Contains(strings.ToLower(d.Dir), "data") {
			t.Errorf("filter leaked row %+v", d)
		}
	}
	if only := FilterAndSortLogDirs(dirs, "3", "DATA", LogDirSortLogBytes, true); len(only) != 1 || only[0].Dir != "/data/c" {
		t.Errorf("broker 3 + data query = %v, want /data/c", names(only))
	}

	// Log size descending and ascending (ties break by Broker then Dir).
	got = FilterAndSortLogDirs(dirs, "", "", LogDirSortLogBytes, true)
	wantDesc := []string{"/data/b", "/var/x", "/data/unknown", "/data/c", "/data/a"}
	if strings.Join(names(got), ",") != strings.Join(wantDesc, ",") {
		t.Errorf("log bytes desc = %v, want %v", names(got), wantDesc)
	}
	got = FilterAndSortLogDirs(dirs, "", "", LogDirSortLogBytes, false)
	wantAsc := []string{"/data/a", "/data/unknown", "/data/c", "/var/x", "/data/b"}
	if strings.Join(names(got), ",") != strings.Join(wantAsc, ",") {
		t.Errorf("log bytes asc = %v, want %v", names(got), wantAsc)
	}

	// Usage descending keeps known usages ordered and unknown last.
	got = FilterAndSortLogDirs(dirs, "", "", LogDirSortUsage, true)
	wantUsage := []string{"/data/c", "/data/b", "/data/a", "/var/x", "/data/unknown"}
	if strings.Join(names(got), ",") != strings.Join(wantUsage, ",") {
		t.Errorf("usage desc = %v, want %v", names(got), wantUsage)
	}
	// Usage ascending still keeps the unknown usage directory last.
	got = FilterAndSortLogDirs(dirs, "", "", LogDirSortUsage, false)
	if last := names(got)[len(got)-1]; last != "/data/unknown" {
		t.Errorf("usage asc last = %q, want unknown dir last (%v)", last, names(got))
	}

	// Partitions and broker sorting.
	got = FilterAndSortLogDirs(dirs, "", "", LogDirSortPartitions, true)
	if first := names(got)[0]; first != "/var/x" {
		t.Errorf("partitions desc first = %q, want /var/x (%v)", first, names(got))
	}
	got = FilterAndSortLogDirs(dirs, "", "", LogDirSortBroker, false)
	prev := int32(0)
	for _, d := range got {
		if d.Broker < prev {
			t.Errorf("broker asc order broken: %v", names(got))
		}
		prev = d.Broker
	}
	if len(FilterAndSortLogDirs(dirs, "nope", "", LogDirSortUsage, true)) != 0 {
		t.Error("unknown broker filter should return no rows")
	}
}
