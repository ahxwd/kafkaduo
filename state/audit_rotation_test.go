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
)

func TestAuditLedgerRotatesAtSizeCap(t *testing.T) {
	dir := t.TempDir()
	ledger := newAuditLedger(dir)
	ledger.Append(AuditEntry{Operation: "first", Detail: strings.Repeat("x", auditMaxFileBytes)})
	ledger.Append(AuditEntry{Operation: "second", Detail: "ok"})
	backup := ledger.Path() + ".1"
	if _, err := os.Stat(backup); err != nil {
		t.Fatalf("rotated audit archive missing: %v", err)
	}
	info, err := os.Stat(ledger.Path())
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("rotated audit file mode = %o, want 600", info.Mode().Perm())
	}
	if info.Size() >= auditMaxFileBytes {
		t.Errorf("active audit file size = %d, want below cap", info.Size())
	}
	reloaded := newAuditLedger(dir)
	got := reloaded.Snapshot()
	if len(got) != 1 || got[0].Operation != "second" {
		t.Fatalf("reloaded rotated ledger = %+v, want only second entry", got)
	}
}
