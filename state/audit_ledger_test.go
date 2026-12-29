// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"os"
	"strings"
	"testing"

	"mygo-kafkatool/kafka"
)

func TestAuditLedgerAppendReloadAndPermissions(t *testing.T) {
	dir := t.TempDir()
	ledger := newAuditLedger(dir)
	if ledger.Path() == "" || !strings.HasSuffix(ledger.Path(), "audit.jsonl") {
		t.Fatalf("ledger path = %q", ledger.Path())
	}
	ledger.Append(AuditEntry{
		Connection: "Orders Prod", ProfileID: "p1", Environment: kafka.EnvProd,
		Operation: string(kafka.WriteDeleteTopic), ResourceType: "topic", Resource: "orders",
		Result: AuditResultOK, Detail: "ok",
	})
	ledger.Append(AuditEntry{
		Connection: "Orders Prod", ProfileID: "p1", Environment: kafka.EnvProd,
		Operation: "create_acl", ResourceType: "topic", Resource: "topic:orders", Result: AuditResultFailed, Error: "denied",
	})
	if info, err := os.Stat(ledger.Path()); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("audit file mode = %v err=%v", info, err)
	}
	snapshot := ledger.Snapshot()
	if len(snapshot) != 2 || snapshot[0].Time.IsZero() || snapshot[1].Result != AuditResultFailed {
		t.Fatalf("snapshot = %+v", snapshot)
	}
	reloaded := newAuditLedger(dir)
	if got := reloaded.Snapshot(); len(got) != 2 || got[1].Resource != "topic:orders" || got[1].Error != "denied" {
		t.Fatalf("reloaded = %+v", got)
	}
	if got := len(reloaded.Entries.Peek()); got != 2 {
		t.Errorf("Entries signal len = %d, want 2", got)
	}
}

func TestWriteBlockedAuditsDeniedOperation(t *testing.T) {
	p := kafka.NewProfile()
	p.ID = "ro-audit"
	p.Name = "只读审计"
	p.Env = kafka.EnvProd
	p.ReadOnly = true
	st := newV014State(t, p)
	if !st.writeBlocked(nil, p, kafka.WriteDeleteTopic) {
		t.Fatal("read-only profile should be blocked")
	}
	entries := st.Audit.Snapshot()
	if len(entries) != 1 {
		t.Fatalf("audit entries = %+v", entries)
	}
	e := entries[0]
	if e.Operation != string(kafka.WriteDeleteTopic) || e.Result != AuditResultDenied || e.Environment != kafka.EnvProd || e.Connection != p.Name {
		t.Errorf("audit entry = %+v", e)
	}
}
