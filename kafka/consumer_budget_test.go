// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
)

// TestFetchMessagesRespectsPreviewByteBudget verifies the retained-byte cap:
// Latest keeps the newest records that fit the budget, other start modes keep
// the oldest and stop fetching, and a single oversized record is still shown.
func TestFetchMessagesRespectsPreviewByteBudget(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "budget"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())

	value := strings.Repeat("x", 4096)
	for i := 0; i < 10; i++ {
		if _, err := ProduceMessages(ctx, p, ProduceRequest{
			Topic: "budget", Partition: 0, Value: fmt.Sprintf("%s-%02d", value, i), Count: 1,
		}); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}

	// Measure the retained size of one converted record from a normal fetch.
	all, err := FetchMessages(ctx, p, FetchRequest{Topic: "budget", Partition: 0, Start: StartEarliest, Limit: 100})
	if err != nil {
		t.Fatalf("baseline fetch: %v", err)
	}
	if len(all) != 10 {
		t.Fatalf("baseline fetched %d records, want 10", len(all))
	}
	perRecord := MessageRetainedBytes(all[0])
	if perRecord < len(value) {
		t.Fatalf("retained size %d smaller than payload %d", perRecord, len(value))
	}

	run := func(start StartMode, budget int) []MessageRecord {
		t.Helper()
		cl, _, err := BuildClient(ctx, p)
		if err != nil {
			t.Fatalf("BuildClient: %v", err)
		}
		defer cl.Close()
		msgs, _, err := fetchMessagesWithBudget(ctx, cl, FetchRequest{
			Topic: "budget", Partition: -1, Start: start, Limit: 100,
		}, 10*time.Second, budget)
		if err != nil {
			t.Fatalf("fetch %s: %v", start, err)
		}
		return msgs
	}

	// Three records fit exactly (plus half a record of slack would not), so
	// Latest must keep offsets 7..9 and Earliest must keep offsets 0..2.
	budget := perRecord*3 + perRecord/2
	latest := run(StartLatest, budget)
	if len(latest) != 3 {
		t.Fatalf("latest kept %d records under %d-byte budget, want 3", len(latest), budget)
	}
	if latest[0].Offset != 7 || latest[2].Offset != 9 {
		t.Errorf("latest offsets = %d..%d, want 7..9", latest[0].Offset, latest[2].Offset)
	}
	earliest := run(StartEarliest, budget)
	if len(earliest) != 3 {
		t.Fatalf("earliest kept %d records under %d-byte budget, want 3", len(earliest), budget)
	}
	if earliest[0].Offset != 0 || earliest[2].Offset != 2 {
		t.Errorf("earliest offsets = %d..%d, want 0..2", earliest[0].Offset, earliest[2].Offset)
	}

	// A budget below one record must still show a single record: the newest
	// for Latest (offset 9) and the oldest for Earliest (offset 0).
	tiny := run(StartLatest, 1)
	if len(tiny) != 1 || tiny[0].Offset != 9 {
		t.Errorf("latest tiny budget = %+v, want single offset 9", tiny)
	}
	tinyFirst := run(StartEarliest, 1)
	if len(tinyFirst) != 1 || tinyFirst[0].Offset != 0 {
		t.Errorf("earliest tiny budget = %+v, want single offset 0", tinyFirst)
	}

	// Sanity: the budget stays within the returned records' retained size.
	var kept int
	for i := range latest {
		kept += MessageRetainedBytes(latest[i])
	}
	if kept > budget {
		t.Errorf("retained %d bytes exceeds budget %d", kept, budget)
	}
}
