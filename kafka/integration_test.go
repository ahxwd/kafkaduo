// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
)

// Integration tests run the real protocol layer against kfake, an in-memory
// Kafka broker: PLAINTEXT, SASL_PLAINTEXT (PLAIN), SASL_SSL (PLAIN), topic
// admin, produce, read-only fetch and consumer-group lag / offset reset.

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func plainProfile(addrs []string) ClusterProfile {
	p := NewProfile()
	p.ID = "itest"
	p.Name = "integration"
	p.BootstrapServers = strings.Join(addrs, ",")
	p.ClientID = "kafkaduo-itest"
	p.SecurityProtocol = SecurityPlaintext
	return p
}

func selfSignedTLS(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "kfake-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
}

func TestIntegrationPlaintextFlow(t *testing.T) {
	cluster := kfake.MustCluster(
		kfake.NumBrokers(2),
		kfake.SeedTopics(2, "orders"),
	)
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())

	// --- Connection test ---
	res := TestConnection(ctx, p)
	if !res.OK {
		t.Fatalf("TestConnection failed: %+v", res)
	}
	if len(res.Steps) != 3 || res.Steps[0].Status != "ok" || res.Steps[1].Status != "ok" || res.Steps[2].Status != "ok" {
		t.Errorf("steps = %+v", res.Steps)
	}
	if res.Brokers != 2 || res.ControllerID < 0 || res.Effective.ClientID != "kafkaduo-itest" {
		t.Errorf("result = %+v", res)
	}
	if !strings.Contains(res.Steps[2].Detail, "client.id=kafkaduo-itest") {
		t.Errorf("handshake detail missing client.id: %q", res.Steps[2].Detail)
	}

	// --- Brokers ---
	brokers, err := Brokers(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	if len(brokers) != 2 {
		t.Fatalf("brokers = %+v", brokers)
	}
	controllers := 0
	for _, b := range brokers {
		if b.IsController {
			controllers++
		}
		if b.Source != "bootstrap" {
			t.Errorf("source = %q", b.Source)
		}
	}
	if controllers != 1 {
		t.Errorf("controllers = %d, want 1", controllers)
	}

	// --- Topics & watermarks ---
	topics, err := ListTopics(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	var orders *TopicSummary
	for i := range topics {
		if topics[i].Name == "orders" {
			orders = &topics[i]
		}
	}
	if orders == nil || orders.PartitionCount != 2 || orders.MessageCount != 0 {
		t.Fatalf("orders topic = %+v (all %+v)", orders, topics)
	}

	// --- Create / delete topic ---
	if err := CreateTopic(ctx, p, "events", 3, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if err := CreateTopic(ctx, p, "events", 3, 1); err == nil || !strings.Contains(err.Error(), "已存在") {
		t.Errorf("duplicate create error = %v", err)
	}
	topics, err = ListTopics(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	var events *TopicSummary
	for i := range topics {
		if topics[i].Name == "events" {
			events = &topics[i]
		}
	}
	if events == nil || events.PartitionCount != 3 || events.ReplicationFactor != 1 {
		t.Fatalf("events topic = %+v", events)
	}

	// --- Produce: single with explicit partition + headers ---
	results, err := ProduceMessages(ctx, p, ProduceRequest{
		Topic: "orders", Partition: 0, Key: "k1", Value: `{"n":1}`,
		Headers: []MessageHeader{{Key: "trace", Value: []byte("abc-123")}},
		Count:   1,
	})
	if err != nil {
		t.Fatalf("ProduceMessages: %v", err)
	}
	if len(results) != 1 || results[0].Partition != 0 || results[0].Offset != 0 {
		t.Errorf("produce result = %+v", results)
	}

	// --- Produce: batch with {i} placeholder on a chosen partition ---
	batch, err := ProduceMessages(ctx, p, ProduceRequest{
		Topic: "events", Partition: 1, Key: "batch-{i}", Value: "msg-{i}", Count: 3,
	})
	if err != nil {
		t.Fatalf("batch produce: %v", err)
	}
	if len(batch) != 3 {
		t.Fatalf("batch results = %+v", batch)
	}
	for i, r := range batch {
		if r.Partition != 1 || r.Offset != int64(i) {
			t.Errorf("batch[%d] = %+v", i, r)
		}
	}
	// Also produce one record to partition 0 for the all-partitions fetch.
	if _, err := ProduceMessages(ctx, p, ProduceRequest{Topic: "events", Partition: 0, Value: "zero"}); err != nil {
		t.Fatal(err)
	}

	// --- Fetch: earliest, all partitions ---
	msgs, err := FetchMessages(ctx, p, FetchRequest{Topic: "orders", Partition: -1, Start: StartEarliest, Limit: 10})
	if err != nil {
		t.Fatalf("FetchMessages earliest: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("fetched %d messages, want 1", len(msgs))
	}
	m := msgs[0]
	if string(m.Key) != "k1" || string(m.Value) != `{"n":1}` || len(m.Headers) != 1 ||
		m.Headers[0].Key != "trace" || string(m.Headers[0].Value) != "abc-123" {
		t.Errorf("message = %+v", m)
	}
	if m.Timestamp <= 0 || m.KeyPreview != "k1" || !strings.Contains(m.ValPreview, `"n":1`) {
		t.Errorf("previews/timestamp = %+v", m)
	}
	if m.PartitionEnd != 1 || m.PartitionStart != 0 {
		t.Errorf("watermarks = %d..%d", m.PartitionStart, m.PartitionEnd)
	}

	// --- Fetch: latest N across all partitions = the N most recent records ---
	msgs, err = FetchMessages(ctx, p, FetchRequest{Topic: "events", Partition: -1, Start: StartLatest, Limit: 2})
	if err != nil {
		t.Fatalf("FetchMessages latest: %v", err)
	}
	// "zero" was produced last and "msg-3" before it, so the two newest
	// records are p0@0 and p1@2; they come back sorted by partition then offset.
	if len(msgs) != 2 {
		t.Fatalf("latest fetched %d: %+v", len(msgs), msgs)
	}
	if msgs[0].Partition != 0 || msgs[0].Offset != 0 || string(msgs[0].Value) != "zero" {
		t.Errorf("first = %+v", msgs[0])
	}
	if msgs[1].Partition != 1 || msgs[1].Offset != 2 || string(msgs[1].Value) != "msg-3" {
		t.Errorf("second = %+v", msgs[1])
	}
	if string(msgs[1].Key) != "batch-3" {
		t.Errorf("placeholder expansion key = %q", msgs[1].Key)
	}
	// Latest on a single partition returns its last N.
	msgs, err = FetchMessages(ctx, p, FetchRequest{Topic: "events", Partition: 1, Start: StartLatest, Limit: 2})
	if err != nil || len(msgs) != 2 || msgs[0].Offset != 1 || msgs[1].Offset != 2 {
		t.Errorf("latest partition 1 = %+v err=%v", msgs, err)
	}
	// Latest with a larger limit than the topic holds returns everything.
	msgs, err = FetchMessages(ctx, p, FetchRequest{Topic: "events", Partition: -1, Start: StartLatest, Limit: 100})
	if err != nil || len(msgs) != 4 {
		t.Errorf("latest all = %d msgs err=%v", len(msgs), err)
	}

	// --- Fetch: explicit offset & single partition ---
	msgs, err = FetchMessages(ctx, p, FetchRequest{Topic: "events", Partition: 1, Start: StartOffset, Offset: 2, Limit: 10})
	if err != nil || len(msgs) != 1 || msgs[0].Offset != 2 || msgs[0].Partition != 1 {
		t.Errorf("offset fetch = %+v err=%v", msgs, err)
	}

	// --- Fetch: timestamp ---
	ts := time.Now().Add(-time.Hour).UnixMilli()
	msgs, err = FetchMessages(ctx, p, FetchRequest{Topic: "events", Partition: -1, Start: StartTimestamp, TimestampMs: ts, Limit: 10})
	if err != nil || len(msgs) != 4 {
		t.Errorf("timestamp fetch = %d msgs err=%v", len(msgs), err)
	}
	// A future timestamp resolves to the end offset: nothing to fetch.
	msgs, err = FetchMessages(ctx, p, FetchRequest{Topic: "events", Partition: -1, Start: StartTimestamp, TimestampMs: time.Now().Add(24 * time.Hour).UnixMilli(), Limit: 10})
	if err != nil || len(msgs) != 0 {
		t.Errorf("future timestamp fetch = %d msgs err=%v", len(msgs), err)
	}

	// --- Fetch: errors ---
	if _, err := FetchMessages(ctx, p, FetchRequest{Topic: "no-such-topic", Start: StartLatest, Limit: 10}); err == nil {
		t.Error("expected error for missing topic")
	}
	if _, err := FetchMessages(ctx, p, FetchRequest{Topic: "events", Partition: 99, Start: StartLatest, Limit: 10}); err == nil {
		t.Error("expected error for missing partition")
	}

	// --- Export JSON / CSV (value-only, one line per message) ---
	msgs, _ = FetchMessages(ctx, p, FetchRequest{Topic: "events", Partition: 1, Start: StartEarliest, Limit: 10})
	for _, format := range []string{"json", "csv", "txt"} {
		out, err := ExportMessages(msgs, format, DecodeText)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSuffix(string(out), "\n"), "\n")
		if len(lines) != len(msgs) {
			t.Errorf("%s export lines = %d, want %d (%q)", format, len(lines), len(msgs), out)
		}
		for i, m := range msgs {
			if i < len(lines) && lines[i] != string(m.Value) {
				t.Errorf("%s export line %d = %q, want %q", format, i, lines[i], string(m.Value))
			}
		}
		if strings.Contains(string(out), "events") || strings.Contains(string(out), `"count"`) {
			t.Errorf("%s export should contain values only: %s", format, out)
		}
	}

	// --- Delete topic ---
	if err := DeleteTopic(ctx, p, "events"); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}
	topics, _ = ListTopics(ctx, p)
	for _, tp := range topics {
		if tp.Name == "events" {
			t.Error("events still listed after delete")
		}
	}
}

func TestIntegrationSASLAndTLS(t *testing.T) {
	ctx := testCtx(t)

	// --- SASL_PLAINTEXT (PLAIN) ---
	saslCluster := kfake.MustCluster(
		kfake.EnableSASL(),
		kfake.User("PLAIN", "bob", "pw-sasl"),
		kfake.SeedTopics(1, "plain-sasl"),
	)
	defer saslCluster.Close()
	p := plainProfile(saslCluster.ListenAddrs())
	p.SecurityProtocol = SecuritySASLPlaintext
	p.SASLMechanism = SASLPlain
	p.SASLUsername = "bob"
	p.SASLPassword = "pw-sasl"

	res := TestConnection(ctx, p)
	if !res.OK {
		t.Fatalf("SASL_PLAINTEXT TestConnection failed: %+v", res)
	}
	if _, err := ProduceMessages(ctx, p, ProduceRequest{Topic: "plain-sasl", Partition: 0, Value: "via-sasl"}); err != nil {
		t.Fatalf("SASL produce: %v", err)
	}
	msgs, err := FetchMessages(ctx, p, FetchRequest{Topic: "plain-sasl", Start: StartEarliest, Limit: 10})
	if err != nil || len(msgs) != 1 || string(msgs[0].Value) != "via-sasl" {
		t.Errorf("SASL fetch = %+v err=%v", msgs, err)
	}

	// Wrong password fails with a SASL hint.
	bad := p
	bad.SASLPassword = "wrong"
	res = TestConnection(ctx, bad)
	if res.OK {
		t.Fatal("wrong SASL password unexpectedly succeeded")
	}
	if !strings.Contains(res.Error, "SASL") && !strings.Contains(res.Error, "认证") {
		t.Errorf("wrong password error = %q", res.Error)
	}

	// PLAINTEXT against a SASL cluster fails.
	plainOnSASL := plainProfile(saslCluster.ListenAddrs())
	res = TestConnection(ctx, plainOnSASL)
	if res.OK {
		t.Error("PLAINTEXT against SASL cluster unexpectedly succeeded")
	}

	// --- SASL_SSL (PLAIN) over TLS ---
	tlsCluster := kfake.MustCluster(
		kfake.EnableSASL(),
		kfake.TLS(selfSignedTLS(t)),
		kfake.User("PLAIN", "alice", "pw-tls"),
		kfake.SeedTopics(1, "secure"),
	)
	defer tlsCluster.Close()
	sp := plainProfile(tlsCluster.ListenAddrs())
	sp.SecurityProtocol = SecuritySASLSSL
	sp.SASLMechanism = SASLPlain
	sp.SASLUsername = "alice"
	sp.SASLPassword = "pw-tls"
	sp.TLSInsecureSkipVerify = true

	res = TestConnection(ctx, sp)
	if !res.OK {
		t.Fatalf("SASL_SSL TestConnection failed: %+v", res)
	}
	if _, err := ProduceMessages(ctx, sp, ProduceRequest{Topic: "secure", Partition: 0, Key: "s", Value: "tls-secret"}); err != nil {
		t.Fatalf("SASL_SSL produce: %v", err)
	}
	msgs, err = FetchMessages(ctx, sp, FetchRequest{Topic: "secure", Start: StartEarliest, Limit: 10})
	if err != nil || len(msgs) != 1 || string(msgs[0].Value) != "tls-secret" {
		t.Errorf("SASL_SSL fetch = %+v err=%v", msgs, err)
	}

	// Without skip-verify, the self-signed certificate is rejected.
	strict := sp
	strict.TLSInsecureSkipVerify = false
	res = TestConnection(ctx, strict)
	if res.OK {
		t.Error("SASL_SSL with self-signed cert and no skip-verify unexpectedly succeeded")
	}
}

func TestIntegrationConsumerGroupsAndReset(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(2, "orders"))
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())

	// Produce 4 messages to partition 0 and 2 to partition 1.
	for i := 0; i < 4; i++ {
		if _, err := ProduceMessages(ctx, p, ProduceRequest{Topic: "orders", Partition: 0, Value: "p0-{i}", Count: 1}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if _, err := ProduceMessages(ctx, p, ProduceRequest{Topic: "orders", Partition: 1, Value: "p1-{i}", Count: 1}); err != nil {
			t.Fatal(err)
		}
	}

	// Commit offsets for a group: p0 -> 2, p1 -> 1.
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	os := make(kadm.Offsets)
	os.Add(kadm.Offset{Topic: "orders", Partition: 0, At: 2, LeaderEpoch: -1})
	os.Add(kadm.Offset{Topic: "orders", Partition: 1, At: 1, LeaderEpoch: -1})
	if _, err := kadm.NewClient(cl).CommitOffsets(ctx, "itest-group", os); err != nil {
		cl.Close()
		t.Fatalf("commit offsets: %v", err)
	}
	cl.Close()

	// --- ListGroups ---
	groups, err := ListGroups(ctx, p)
	if err != nil {
		t.Fatalf("ListGroups: %v", err)
	}
	var found *GroupSummary
	for i := range groups {
		if groups[i].Group == "itest-group" {
			found = &groups[i]
		}
	}
	if found == nil {
		t.Fatalf("itest-group not listed: %+v", groups)
	}
	if found.TotalLag != 3 || found.Topics != 1 || found.Members != 0 {
		t.Errorf("summary = %+v", found)
	}
	if found.Error != "" {
		t.Errorf("summary error = %q", found.Error)
	}

	// --- Detail ---
	detail, err := GetGroupDetail(ctx, p, "itest-group")
	if err != nil {
		t.Fatalf("GetGroupDetail: %v", err)
	}
	if len(detail.Partitions) != 2 || detail.TotalLag != 3 || detail.TotalCurrent != 3 || detail.TotalEnd != 6 {
		t.Errorf("detail = %+v", detail)
	}
	byPart := map[int32]GroupPartitionLag{}
	for _, pl := range detail.Partitions {
		byPart[pl.Partition] = pl
	}
	if pl := byPart[0]; pl.Current != 2 || pl.LogEnd != 4 || pl.Lag != 2 {
		t.Errorf("partition 0 = %+v", pl)
	}
	if pl := byPart[1]; pl.Current != 1 || pl.LogEnd != 2 || pl.Lag != 1 {
		t.Errorf("partition 1 = %+v", pl)
	}

	// --- Reset to earliest ---
	results, err := ResetGroupOffsets(ctx, p, ResetRequest{Group: "itest-group", Topic: "orders", Mode: ResetEarliest})
	if err != nil {
		t.Fatalf("reset earliest: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %+v", results)
	}
	for _, r := range results {
		if r.Error != "" || r.NewOffset != 0 {
			t.Errorf("reset earliest result = %+v", r)
		}
	}
	if results[0].OldOffset != 2 || results[1].OldOffset != 1 {
		t.Errorf("old offsets = %+v", results)
	}
	detail, err = GetGroupDetail(ctx, p, "itest-group")
	if err != nil || detail.TotalLag != 6 || detail.TotalCurrent != 0 {
		t.Errorf("after earliest: %+v err=%v", detail, err)
	}

	// --- Reset to latest ---
	if _, err := ResetGroupOffsets(ctx, p, ResetRequest{Group: "itest-group", Topic: "orders", Mode: ResetLatest}); err != nil {
		t.Fatalf("reset latest: %v", err)
	}
	detail, _ = GetGroupDetail(ctx, p, "itest-group")
	if detail.TotalLag != 0 || detail.TotalCurrent != 6 {
		t.Errorf("after latest: %+v", detail)
	}

	// --- Reset a single partition to an explicit offset ---
	results, err = ResetGroupOffsets(ctx, p, ResetRequest{
		Group: "itest-group", Topic: "orders", Partitions: []int32{0}, Mode: ResetOffset, Offset: 1,
	})
	if err != nil {
		t.Fatalf("reset offset: %v", err)
	}
	if len(results) != 1 || results[0].Partition != 0 || results[0].NewOffset != 1 || results[0].Error != "" {
		t.Errorf("reset offset results = %+v", results)
	}
	detail, _ = GetGroupDetail(ctx, p, "itest-group")
	byPart = map[int32]GroupPartitionLag{}
	for _, pl := range detail.Partitions {
		byPart[pl.Partition] = pl
	}
	if byPart[0].Current != 1 || byPart[1].Current != 2 || detail.TotalLag != 3 {
		t.Errorf("after single reset: %+v", detail)
	}

	// --- Reset by timestamp (an hour ago resolves to the earliest offsets) ---
	if _, err := ResetGroupOffsets(ctx, p, ResetRequest{
		Group: "itest-group", Topic: "orders", Mode: ResetTimestamp, TimestampMs: time.Now().Add(-time.Hour).UnixMilli(),
	}); err != nil {
		t.Fatalf("reset timestamp: %v", err)
	}
	detail, _ = GetGroupDetail(ctx, p, "itest-group")
	if detail.TotalCurrent != 0 {
		t.Errorf("after timestamp reset: %+v", detail)
	}

	// --- Per-partition explicit targets ---
	results, err = ResetGroupOffsets(ctx, p, ResetRequest{
		Group: "itest-group", Topic: "orders", Mode: ResetPerPartition,
		Targets: map[int32]int64{0: 3, 1: 1},
	})
	if err != nil {
		t.Fatalf("reset per partition: %v", err)
	}
	if len(results) != 2 || results[0].Partition != 0 || results[0].NewOffset != 3 ||
		results[1].Partition != 1 || results[1].NewOffset != 1 {
		t.Errorf("per-partition results = %+v", results)
	}
	detail, err = GetGroupDetail(ctx, p, "itest-group")
	if err != nil {
		t.Fatalf("detail after per-partition: %v", err)
	}
	byPart = map[int32]GroupPartitionLag{}
	for _, pl := range detail.Partitions {
		byPart[pl.Partition] = pl
	}
	if byPart[0].Current != 3 || byPart[1].Current != 1 || detail.TotalLag != 2 {
		t.Errorf("after per-partition reset: %+v", detail)
	}

	// --- Export partition lag ---
	js, err := ExportGroupLag(detail, "json")
	if err != nil {
		t.Fatalf("ExportGroupLag json: %v", err)
	}
	var exported struct {
		Group        string                   `json:"group"`
		TotalLag     int64                    `json:"total_lag"`
		ExportedAtMs int64                    `json:"exported_at_ms"`
		Partitions   []ExportedGroupPartition `json:"partitions"`
	}
	if err := json.Unmarshal(js, &exported); err != nil {
		t.Fatalf("unmarshal lag export: %v", err)
	}
	if exported.Group != "itest-group" || exported.TotalLag != 2 || exported.ExportedAtMs <= 0 || len(exported.Partitions) != 2 {
		t.Errorf("json lag export = %+v", exported)
	}
	if exported.Partitions[0].Lag != 1 || exported.Partitions[0].LogEndOffset != 4 {
		t.Errorf("json partition row = %+v", exported.Partitions[0])
	}
	csvOut, err := ExportGroupLag(detail, "csv")
	if err != nil {
		t.Fatalf("ExportGroupLag csv: %v", err)
	}
	if !strings.Contains(string(csvOut), "group,topic,partition,current_offset,log_start_offset,log_end_offset,lag") ||
		!strings.Contains(string(csvOut), "itest-group,orders,0,3,0,4,1") {
		t.Errorf("csv lag export = %s", csvOut)
	}

	// --- Errors ---
	if _, err := ResetGroupOffsets(ctx, p, ResetRequest{Group: "itest-group", Topic: "orders", Mode: ResetOffset, Offset: -1}); err == nil {
		t.Error("expected error for negative offset")
	}
	if _, err := ResetGroupOffsets(ctx, p, ResetRequest{Group: "itest-group", Topic: "orders", Mode: ResetPerPartition}); err == nil {
		t.Error("expected error for empty per-partition targets")
	}
	if _, err := ResetGroupOffsets(ctx, p, ResetRequest{
		Group: "itest-group", Topic: "orders", Mode: ResetPerPartition,
		Targets: map[int32]int64{0: -1},
	}); err == nil {
		t.Error("expected error for negative per-partition target")
	}
	if _, err := ResetGroupOffsets(ctx, p, ResetRequest{
		Group: "itest-group", Topic: "orders", Mode: ResetPerPartition,
		Targets: map[int32]int64{99: 1},
	}); err == nil {
		t.Error("expected error for nonexistent partition")
	}
	if _, err := GetGroupDetail(ctx, p, ""); err == nil {
		t.Error("expected error for empty group")
	}
}
