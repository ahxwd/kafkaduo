// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

const (
	auditFileName     = "audit.jsonl"
	auditMaxFileBytes = 4 << 20
	auditMaxInMemory  = 500
	AuditResultOK     = "success"
	AuditResultFailed = "failure"
	AuditResultDenied = "blocked"
)

// AuditEntry is one append-only structured record of a cluster write action.
// It never stores credentials or message payloads.
type AuditEntry struct {
	Time         time.Time `json:"time"`
	ProfileID    string    `json:"profile_id,omitempty"`
	Connection   string    `json:"connection,omitempty"`
	Environment  string    `json:"environment,omitempty"`
	Operation    string    `json:"operation"`
	ResourceType string    `json:"resource_type,omitempty"`
	Resource     string    `json:"resource,omitempty"`
	Result       string    `json:"result"`
	Detail       string    `json:"detail,omitempty"`
	Error        string    `json:"error,omitempty"`
}

// AuditLedger is an append-only local JSONL ledger of write operations. The
// file is kept at 0600 in the config directory and is never editable from the
// UI; only appending and read-only viewing are supported.
type AuditLedger struct {
	Entries *ui.Signal[[]AuditEntry]

	mu      sync.Mutex
	dir     string
	path    string
	entries []AuditEntry
}

func newAuditLedger(dir string) *AuditLedger {
	a := &AuditLedger{
		Entries: ui.NewSignalFunc([]AuditEntry{}, slices.Equal),
		dir:     dir,
		entries: []AuditEntry{},
	}
	if strings.TrimSpace(dir) != "" {
		a.path = filepath.Join(dir, auditFileName)
		a.loadLocked()
		a.Entries.Set(append([]AuditEntry(nil), a.entries...))
	}
	return a
}

// Path returns the audit ledger file path ("" without a config directory).
func (a *AuditLedger) Path() string {
	if a == nil {
		return ""
	}
	return a.path
}

func (a *AuditLedger) loadLocked() {
	if a.path == "" {
		return
	}
	f, err := os.Open(a.path)
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var loaded []AuditEntry
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var e AuditEntry
		if json.Unmarshal([]byte(line), &e) != nil {
			continue
		}
		loaded = append(loaded, e)
	}
	if len(loaded) > auditMaxInMemory {
		loaded = loaded[len(loaded)-auditMaxInMemory:]
	}
	a.entries = loaded
}

// Append writes one entry to the JSONL file (0600) and updates the in-memory
// read-only view. Append failures are ignored so auditing never blocks the
// cluster operation itself.
func (a *AuditLedger) Append(entry AuditEntry) {
	if a == nil {
		return
	}
	if entry.Time.IsZero() {
		entry.Time = time.Now()
	}
	if strings.TrimSpace(entry.Result) == "" {
		entry.Result = AuditResultOK
	}
	line, err := json.Marshal(entry)
	if err != nil {
		return
	}
	a.mu.Lock()
	if a.path != "" {
		// Bound the ledger on disk by rotating to a single previous archive
		// when the active file reaches the size cap.
		if info, serr := os.Stat(a.path); serr == nil && info.Size()+int64(len(line))+1 > auditMaxFileBytes {
			backup := a.path + ".1"
			_ = os.Remove(backup)
			_ = os.Rename(a.path, backup)
		}
		// Tighten an existing file before append so a legacy 0644 file is
		// never written with looser permissions first.
		_ = os.Chmod(a.path, 0o600)
		f, ferr := os.OpenFile(a.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if ferr == nil {
			_, _ = f.Write(append(line, '\n'))
			_ = f.Chmod(0o600)
			_ = f.Close()
		}
	}
	a.entries = append(a.entries, entry)
	if len(a.entries) > auditMaxInMemory {
		a.entries = a.entries[len(a.entries)-auditMaxInMemory:]
	}
	snapshot := append([]AuditEntry(nil), a.entries...)
	a.mu.Unlock()
	if a.Entries != nil {
		a.Entries.Set(snapshot)
	}
}

// Snapshot returns a copy of the in-memory audit entries (oldest first).
func (a *AuditLedger) Snapshot() []AuditEntry {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]AuditEntry(nil), a.entries...)
}

// auditWrite appends one structured audit record for a write operation.
func (s *AppState) auditWrite(p kafka.ClusterProfile, op, resourceType, resource, result, detail string, opErr error) {
	if s == nil || s.Audit == nil {
		return
	}
	entry := AuditEntry{
		Time:         time.Now(),
		ProfileID:    p.ID,
		Connection:   p.Name,
		Environment:  kafka.NormalizeEnv(p.Env),
		Operation:    op,
		ResourceType: resourceType,
		Resource:     resource,
		Result:       result,
		Detail:       detail,
	}
	if opErr != nil {
		entry.Error = kafka.FriendlyError(opErr)
	}
	s.Audit.Append(entry)
}
