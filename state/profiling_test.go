// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCaptureNamedProfileWritesPprofPayload(t *testing.T) {
	dir := t.TempDir()
	for _, kind := range []string{ProfileKindHeap, ProfileKindGoroutine, "allocs"} {
		path := filepath.Join(dir, kind+".pprof")
		if err := CaptureNamedProfile(path, kind); err != nil {
			t.Fatalf("CaptureNamedProfile(%s): %v", kind, err)
		}
		if err := ValidateProfileFile(path); err != nil {
			t.Errorf("ValidateProfileFile(%s): %v", kind, err)
		}
	}
	if err := CaptureNamedProfile(filepath.Join(dir, "missing.pprof"), "no-such-profile"); err == nil {
		t.Error("unknown profile kind should fail")
	}
	if err := CaptureNamedProfile(filepath.Join(dir, "x.pprof"), ""); err == nil {
		t.Error("empty profile kind should fail")
	}
}

func TestCaptureCPUProfileWritesGzipPayload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cpu.pprof")
	if err := CaptureCPUProfile(path, MinProfileSeconds); err != nil {
		t.Fatalf("CaptureCPUProfile: %v", err)
	}
	if err := ValidateProfileFile(path); err != nil {
		t.Errorf("ValidateProfileFile(cpu): %v", err)
	}
}

func TestClampProfileSeconds(t *testing.T) {
	if got := ClampProfileSeconds(0); got != MinProfileSeconds {
		t.Errorf("ClampProfileSeconds(0) = %d", got)
	}
	if got := ClampProfileSeconds(999); got != MaxProfileSeconds {
		t.Errorf("ClampProfileSeconds(999) = %d", got)
	}
	if got := ClampProfileSeconds(10); got != 10 {
		t.Errorf("ClampProfileSeconds(10) = %d", got)
	}
	if DefaultProfileSeconds < MinProfileSeconds || DefaultProfileSeconds > MaxProfileSeconds {
		t.Errorf("default CPU window %d outside bounds", DefaultProfileSeconds)
	}
}

func TestValidateProfileFileRejectsGarbage(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.pprof")
	if err := os.WriteFile(path, []byte("not a profile"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := ValidateProfileFile(path); err == nil {
		t.Error("garbage payload should be rejected")
	}
}
