// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestEnvAndReadOnlyGuards(t *testing.T) {
	if got := NormalizeEnv(""); got != EnvDev {
		t.Errorf("NormalizeEnv(\"\") = %q, want dev", got)
	}
	if got := NormalizeEnv(" PROD "); got != EnvProd {
		t.Errorf("NormalizeEnv(PROD) = %q", got)
	}
	if got := NormalizeEnv("unknown"); got != EnvDev {
		t.Errorf("NormalizeEnv(unknown) = %q, want dev", got)
	}
	if !IsSupportedEnv(EnvStaging) || IsSupportedEnv("qa") {
		t.Error("IsSupportedEnv mismatch")
	}
	if opts := EnvOptions(); len(opts) != 4 {
		t.Errorf("EnvOptions = %v", opts)
	}

	p := NewProfile()
	if p.EffectiveEnv() != EnvDev || p.ReadOnly {
		t.Fatalf("new profile defaults: env=%q readOnly=%v", p.EffectiveEnv(), p.ReadOnly)
	}
	if err := p.GuardWrite(WriteDeleteTopic); err != nil {
		t.Fatalf("writable profile blocked: %v", err)
	}

	p.ReadOnly = true
	err := p.GuardWrite(WriteDeleteTopic)
	if !errors.Is(err, ErrReadOnly) {
		t.Fatalf("GuardWrite error = %v, want ErrReadOnly", err)
	}
	if !strings.Contains(err.Error(), "删除 Topic") {
		t.Errorf("GuardWrite message missing operation label: %v", err)
	}
	for _, op := range []WriteOp{WriteCreateTopic, WriteDeleteTopic, WriteAlterTopicConfig, WriteAddPartitions,
		WriteDeleteRecords, WriteSendMessage, WriteResetGroupOffsets, WriteDeleteGroup} {
		if !errors.Is(p.GuardWrite(op), ErrReadOnly) {
			t.Errorf("read-only profile did not block %s", op)
		}
	}

	// Only prod escalates high-risk operations to typed confirmation.
	typed := map[WriteOp]bool{
		WriteDeleteTopic: true, WriteAlterTopicConfig: true, WriteAddPartitions: true,
		WriteDeleteRecords: true, WriteResetGroupOffsets: true, WriteDeleteGroup: true,
		WriteCreateTopic: false, WriteSendMessage: false,
	}
	for _, env := range []string{EnvDev, EnvTest, EnvStaging} {
		q := NewProfile()
		q.Env = env
		for op := range typed {
			if q.RequiresTypedConfirm(op) {
				t.Errorf("env %s should not require typed confirm for %s", env, op)
			}
		}
	}
	prod := NewProfile()
	prod.Env = EnvProd
	for op, want := range typed {
		if got := prod.RequiresTypedConfirm(op); got != want {
			t.Errorf("prod RequiresTypedConfirm(%s) = %v, want %v", op, got, want)
		}
	}

	// Legacy JSON without env / read_only still loads with safe defaults.
	legacy := `{"id":"conn-old","name":"旧连接","client_id":"kafkaduo-old","bootstrap_servers":"127.0.0.1:9092","security_protocol":"PLAINTEXT"}`
	var loaded ClusterProfile
	if err := json.Unmarshal([]byte(legacy), &loaded); err != nil {
		t.Fatal(err)
	}
	loaded.Normalize()
	if loaded.Env != EnvDev || loaded.ReadOnly {
		t.Errorf("legacy profile after Normalize: env=%q readOnly=%v", loaded.Env, loaded.ReadOnly)
	}
	// Unknown env values are reported by Validate and normalised to dev.
	bad := NewProfile()
	bad.Name = "bad-env"
	bad.Env = "qa"
	if probs := bad.Validate(); len(probs) == 0 {
		t.Error("Validate should reject unknown env")
	}
	bad.Normalize()
	if bad.Env != EnvDev {
		t.Errorf("Normalize env = %q, want dev", bad.Env)
	}
}

func TestIntegrationAddPartitionsAndDeleteRecords(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(2, "orders"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())

	// Produce 5 records into partition 0.
	if _, err := ProduceMessages(ctx, p, ProduceRequest{Topic: "orders", Partition: 0, Value: "v-{i}", ValueEnc: EncodingText, Count: 5}); err != nil {
		t.Fatalf("produce: %v", err)
	}

	// Add partitions: 2 -> 4.
	if err := AddPartitions(ctx, p, "orders", 4); err != nil {
		t.Fatalf("AddPartitions: %v", err)
	}
	topics, err := ListTopics(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	orders, ok := findTopicSummary(topics, "orders")
	if !ok || orders.PartitionCount != 4 {
		t.Fatalf("partition count after add = %d (ok=%v)", orders.PartitionCount, ok)
	}
	// Shrinking or keeping the same count is rejected locally.
	if err := AddPartitions(ctx, p, "orders", 4); err == nil {
		t.Error("AddPartitions to the current count should fail")
	}
	if err := AddPartitions(ctx, p, "orders", 2); err == nil {
		t.Error("AddPartitions shrinking should fail")
	}
	if err := AddPartitions(ctx, p, "missing-topic", 2); err == nil {
		t.Error("AddPartitions on a missing topic should fail")
	}

	// Delete records before offset 2 on partition 0.
	res, err := DeleteRecords(ctx, p, DeleteRecordsRequest{Topic: "orders", Partition: 0, Before: 2})
	if err != nil {
		t.Fatalf("DeleteRecords: %v", err)
	}
	if len(res) != 1 || res[0].Error != "" || res[0].LowWatermark != 2 {
		t.Fatalf("delete records result = %+v", res)
	}
	topics, err = ListTopics(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	orders, _ = findTopicSummary(topics, "orders")
	if orders.Partitions[0].Start != 2 {
		t.Errorf("partition 0 start = %d, want 2", orders.Partitions[0].Start)
	}

	// Deleting every partition before an offset past the end clamps to each
	// partition's log end instead of failing.
	res, err = DeleteRecords(ctx, p, DeleteRecordsRequest{Topic: "orders", Partition: -1, Before: 9999})
	if err != nil {
		t.Fatalf("DeleteRecords all: %v", err)
	}
	if len(res) != 4 {
		t.Fatalf("delete records all returned %d partitions, want 4", len(res))
	}
	for _, r := range res {
		if r.Error != "" {
			t.Errorf("partition %d delete error: %s", r.Partition, r.Error)
		}
	}
	topics, _ = ListTopics(ctx, p)
	orders, _ = findTopicSummary(topics, "orders")
	if orders.Partitions[0].Start != orders.Partitions[0].End {
		t.Errorf("partition 0 start=%d end=%d, want fully cleared", orders.Partitions[0].Start, orders.Partitions[0].End)
	}

	// Invalid requests.
	if _, err := DeleteRecords(ctx, p, DeleteRecordsRequest{Topic: "orders", Partition: 0, Before: -1}); err == nil {
		t.Error("negative delete offset should fail")
	}
	if _, err := DeleteRecords(ctx, p, DeleteRecordsRequest{Topic: "orders", Partition: 9, Before: 0}); err == nil {
		t.Error("unknown partition should fail")
	}

	// Read-only guard rejects both operations before any request.
	ro := p
	ro.ReadOnly = true
	if err := AddPartitions(ctx, ro, "orders", 6); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only AddPartitions error = %v", err)
	}
	if _, err := DeleteRecords(ctx, ro, DeleteRecordsRequest{Topic: "orders", Partition: 0, Before: 1}); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only DeleteRecords error = %v", err)
	}
	if err := DeleteTopic(ctx, ro, "orders"); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only DeleteTopic error = %v", err)
	}
	if err := CreateTopic(ctx, ro, "new-topic", 1, 1); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only CreateTopic error = %v", err)
	}
	if err := AlterTopicConfigs(ctx, ro, "orders", []TopicConfigChange{{Name: "retention.ms", NewValue: "1000"}}); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only AlterTopicConfigs error = %v", err)
	}
	if _, err := ProduceMessages(ctx, ro, ProduceRequest{Topic: "orders", Value: "x", Count: 1}); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only ProduceMessages error = %v", err)
	}
	if _, err := ResetGroupOffsets(ctx, ro, ResetRequest{Group: "g", Topic: "orders", Mode: ResetLatest}); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only ResetGroupOffsets error = %v", err)
	}
	if err := DeleteGroup(ctx, ro, "g"); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only DeleteGroup error = %v", err)
	}
}

func findTopicSummary(topics []TopicSummary, name string) (TopicSummary, bool) {
	for _, t := range topics {
		if t.Name == name {
			return t, true
		}
	}
	return TopicSummary{}, false
}

func TestIntegrationDeleteGroup(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(2, "orders"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())

	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	os := make(kadm.Offsets)
	os.Add(kadm.Offset{Topic: "orders", Partition: 0, At: 1})
	if _, err := adm.CommitOffsets(ctx, "g-empty", os); err != nil {
		t.Fatalf("commit offsets: %v", err)
	}

	// The committed group shows up in the list and is Empty with no members.
	groups, err := ListGroups(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, g := range groups {
		if g.Group == "g-empty" {
			found = true
			if g.State != "Empty" || g.Members != 0 {
				t.Errorf("group state=%q members=%d, want Empty/0", g.State, g.Members)
			}
		}
	}
	if !found {
		t.Fatalf("g-empty not listed: %+v", groups)
	}

	if err := DeleteGroup(ctx, p, "g-empty"); err != nil {
		t.Fatalf("DeleteGroup: %v", err)
	}
	groups, err = ListGroups(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range groups {
		if g.Group == "g-empty" {
			t.Fatalf("g-empty still listed after delete: %+v", groups)
		}
	}
	// Deleting a missing group reports a friendly error.
	if err := DeleteGroup(ctx, p, "g-empty"); err == nil {
		t.Error("deleting a missing group should fail")
	}
	if err := DeleteGroup(ctx, p, "  "); err == nil {
		t.Error("empty group id should fail")
	}

	// An active group with a live member is rejected before the delete.
	assigned := make(chan struct{}, 1)
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(cluster.ListenAddrs()...),
		kgo.ConsumerGroup("g-active"),
		kgo.ConsumeTopics("orders"),
		kgo.DisableAutoCommit(),
		kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) {
			select {
			case assigned <- struct{}{}:
			default:
			}
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	deadline := time.After(10 * time.Second)
waitAssigned:
	for {
		pollCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		consumer.PollFetches(pollCtx)
		cancel()
		select {
		case <-assigned:
			break waitAssigned
		case <-deadline:
			t.Skip("kfake consumer group did not assign partitions; skipping active-group check")
		}
	}
	err = DeleteGroup(ctx, p, "g-active")
	if err == nil || !strings.Contains(err.Error(), "活跃成员") {
		t.Fatalf("active group delete error = %v, want active-member rejection", err)
	}
}

func TestGroupLagSnapshotDelta(t *testing.T) {
	detail := &GroupDetail{
		Group: "g1",
		Partitions: []GroupPartitionLag{
			{Topic: "orders", Partition: 0, Lag: 10},
			{Topic: "orders", Partition: 1, Lag: 4},
		},
		TotalLag: 14,
	}
	snap := SnapshotGroupLag(detail, time.UnixMilli(1700000000000))
	if snap == nil || snap.Group != "g1" || snap.TotalLag != 14 || snap.SavedAt != 1700000000000 || len(snap.Partitions) != 2 {
		t.Fatalf("snapshot = %+v", snap)
	}
	// Snapshot copies the partition slice: later detail changes do not leak in.
	detail.Partitions[0].Lag = 99
	if base, ok := snap.LagOf("orders", 0); !ok || base != 10 {
		t.Errorf("LagOf = %d, %v; want 10, true", base, ok)
	}
	if _, ok := snap.LagOf("orders", 2); ok {
		t.Error("LagOf should miss partition 2")
	}
	if delta, ok := snap.Delta("orders", 0, 25); !ok || delta != 15 {
		t.Errorf("Delta p0 = %d, %v; want 15, true", delta, ok)
	}
	if delta, ok := snap.Delta("orders", 1, 1); !ok || delta != -3 {
		t.Errorf("Delta p1 = %d, %v; want -3, true", delta, ok)
	}
	if _, ok := snap.Delta("orders", 2, 5); ok {
		t.Error("Delta should miss partitions absent from the baseline")
	}
	if got := snap.TotalDelta(30); got != 16 {
		t.Errorf("TotalDelta = %d, want 16", got)
	}
	var nilSnap *GroupLagSnapshot
	if nilSnap.TotalDelta(5) != 0 {
		t.Error("nil snapshot TotalDelta should be 0")
	}
	if _, ok := nilSnap.LagOf("orders", 0); ok {
		t.Error("nil snapshot LagOf should miss")
	}
	if SnapshotGroupLag(nil, time.Now()) != nil {
		t.Error("SnapshotGroupLag(nil) should be nil")
	}
}
