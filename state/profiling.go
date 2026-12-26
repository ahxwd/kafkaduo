// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"errors"
	"fmt"
	"os"
	"runtime/pprof"
	"sync"
	"time"
)

// Runtime profiling export for troubleshooting: CPU sampling and instant
// memory / goroutine snapshots written as standard pprof files that
// `go tool pprof` (and every Go profiler UI) can read.

const (
	// MinProfileSeconds / MaxProfileSeconds bound the CPU sampling window.
	MinProfileSeconds = 1
	MaxProfileSeconds = 60
	// DefaultProfileSeconds is the CPU sampling window used by the settings
	// dialog button.
	DefaultProfileSeconds = 10
)

// profileMu serializes CPU captures: the runtime only supports one active
// CPU profile writer, and a second concurrent attempt would fail with an
// obscure internal error.
var profileMu sync.Mutex

// Profile formats are the pprof kinds the debug settings can export.
const (
	ProfileKindCPU       = "cpu"
	ProfileKindHeap      = "heap"
	ProfileKindGoroutine = "goroutine"
)

// ClampProfileSeconds bounds a CPU sampling window to the supported range.
func ClampProfileSeconds(seconds int) int {
	if seconds < MinProfileSeconds {
		return MinProfileSeconds
	}
	if seconds > MaxProfileSeconds {
		return MaxProfileSeconds
	}
	return seconds
}

// CaptureCPUProfile samples the whole-process CPU for seconds and writes a
// gzipped pprof profile to path. Only one capture may run at a time.
func CaptureCPUProfile(path string, seconds int) error {
	seconds = ClampProfileSeconds(seconds)
	profileMu.Lock()
	defer profileMu.Unlock()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("%s：%w", tr("无法创建剖析文件"), err)
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return fmt.Errorf("%s：%w", tr("无法设置剖析文件权限"), err)
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		_ = f.Close()
		return fmt.Errorf("%s：%w", tr("CPU 采样启动失败"), err)
	}
	time.Sleep(time.Duration(seconds) * time.Second)
	pprof.StopCPUProfile()
	if err := f.Close(); err != nil {
		return err
	}
	return nil
}

// CaptureNamedProfile writes one instant runtime profile (heap, goroutine,
// allocs, …) to path. Goroutine dumps are written in readable text form;
// everything else is a gzipped pprof profile.
func CaptureNamedProfile(path, name string) error {
	profileMu.Lock()
	defer profileMu.Unlock()
	p := pprof.Lookup(name)
	if p == nil {
		return fmt.Errorf("%s：%s", tr("未知的剖析类型"), name)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("%s：%w", tr("无法创建剖析文件"), err)
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return fmt.Errorf("%s：%w", tr("无法设置剖析文件权限"), err)
	}
	debug := 0
	if name == ProfileKindGoroutine {
		// Text form: readable directly, and still loadable by go tool pprof.
		debug = 1
	}
	if err := p.WriteTo(f, debug); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// ValidateProfileFile reports whether path holds a plausible pprof payload:
// gzipped profiles start with the gzip magic bytes, text dumps start with
// printable content. It is used by tests and callers to sanity-check an
// export without parsing the protobuf.
func ValidateProfileFile(path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if len(raw) < 2 {
		return errors.New(tr("剖析文件为空"))
	}
	// gzip magic 0x1f 0x8b covers CPU / heap profiles; text goroutine dumps
	// start with "goroutine " or a heap header line.
	if raw[0] == 0x1f && raw[1] == 0x8b {
		return nil
	}
	if len(raw) >= 9 && (string(raw[:9]) == "goroutine" || string(raw[:9]) == "heap prof") {
		return nil
	}
	return errors.New(tr("剖析文件内容异常"))
}
