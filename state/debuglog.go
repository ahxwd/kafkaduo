// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/egoist/mygo/ui"
)

const (
	debugLogFileName = "debug.log"
	debugRingMax     = 1000
	debugPreviewMax  = 200
)

// DebugLog collects timestamped runtime diagnostics for troubleshooting when
// debug mode is enabled. Entries stay in an in-memory ring (for preview, copy
// and export) and are appended to <config dir>/debug.log so an assistant can
// inspect the file after a bug is reproduced. Passwords and tokens are never
// logged by the callers.
type DebugLog struct {
	Enabled *ui.Signal[bool]
	Lines   *ui.Signal[[]string]

	mu      sync.Mutex
	dir     string
	path    string
	file    *os.File
	ring    []string
	enabled bool
}

func newDebugLog(dir string) *DebugLog {
	d := &DebugLog{
		Enabled: ui.NewSignal(false),
		Lines:   ui.NewSignalFunc([]string(nil), slices.Equal),
		dir:     dir,
	}
	if dir != "" {
		d.path = filepath.Join(dir, debugLogFileName)
	}
	return d
}

// Path returns the log file path, or "" when no config directory is set.
func (d *DebugLog) Path() string {
	if d == nil {
		return ""
	}
	return d.path
}

// SetEnabled turns log collection on or off. Enabling opens the log file in
// append mode and records a session banner; disabling closes the file handle
// while keeping the in-memory preview.
func (d *DebugLog) SetEnabled(on bool) {
	if d == nil {
		return
	}
	d.mu.Lock()
	changed := d.enabled != on
	d.enabled = on
	if on {
		d.openLocked()
	} else if d.file != nil {
		_ = d.file.Close()
		d.file = nil
	}
	d.mu.Unlock()
	if d.Enabled.Peek() != on {
		d.Enabled.Set(on)
	}
	if changed && on {
		d.Logf("app", tr("调试模式已开启 · 日志文件：%s"), d.path)
	}
}

func (d *DebugLog) openLocked() {
	if d.path == "" || d.file != nil {
		return
	}
	f, err := os.OpenFile(d.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	_ = f.Chmod(0o600)
	d.file = f
}

// Logf appends one formatted diagnostic line. It is safe to call when debug
// mode is off: lines are still kept in the ring for the settings preview.
func (d *DebugLog) Logf(category, format string, args ...any) {
	d.logf(true, category, format, args...)
}

// LogfQuiet appends a diagnostic line without updating the reactive preview
// signal. It is used from background protocol goroutines (which must not
// write UI signals); the next Logf call flushes the ring into the preview.
func (d *DebugLog) LogfQuiet(category, format string, args ...any) {
	d.logf(false, category, format, args...)
}

func (d *DebugLog) logf(notify bool, category, format string, args ...any) {
	if d == nil {
		return
	}
	msg := fmt.Sprintf(format, args...)
	msg = strings.ReplaceAll(msg, "\n", " ⏎ ")
	line := fmt.Sprintf("%s [%s] %s", time.Now().Format("2006-01-02 15:04:05.000"), category, msg)

	d.mu.Lock()
	d.ring = append(d.ring, line)
	if len(d.ring) > debugRingMax {
		d.ring = d.ring[len(d.ring)-debugRingMax:]
	}
	if d.enabled {
		if d.file == nil {
			d.openLocked()
		}
		if d.file != nil {
			_, _ = d.file.WriteString(line + "\n")
		}
	}
	previewLen := len(d.ring)
	if previewLen > debugPreviewMax {
		previewLen = debugPreviewMax
	}
	preview := append([]string(nil), d.ring[len(d.ring)-previewLen:]...)
	d.mu.Unlock()

	if notify {
		d.Lines.Set(preview)
	}
}

// Snapshot returns the collected log lines joined with newlines.
func (d *DebugLog) Snapshot() string {
	if d == nil {
		return ""
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.ring) == 0 {
		return ""
	}
	return strings.Join(d.ring, "\n") + "\n"
}

// Clear empties the in-memory ring and truncates the log file.
func (d *DebugLog) Clear() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.ring = nil
	if d.file != nil {
		_ = d.file.Close()
		d.file = nil
	}
	if d.path != "" {
		_ = os.Truncate(d.path, 0)
	}
	if d.enabled {
		d.openLocked()
	}
	d.mu.Unlock()
	d.Lines.Set(nil)
}

// Close releases the log file handle.
func (d *DebugLog) Close() {
	if d == nil {
		return
	}
	d.mu.Lock()
	if d.file != nil {
		_ = d.file.Close()
		d.file = nil
	}
	d.mu.Unlock()
}

// logStartup records environment details useful for diagnosing reports.
func (s *AppState) logStartup() {
	if s.Debug == nil {
		return
	}
	dir := ""
	if s.Store != nil {
		dir = s.Store.Dir
	}
	s.Debug.Logf("app", tr("KafkaDuo v%s · %s/%s · %s · 配置目录 %s"),
		s.CurrentVersion(), runtime.GOOS, runtime.GOARCH, runtime.Version(), dir)
}

// Debugf writes one diagnostic line when debug logging is configured.
func (s *AppState) Debugf(category, format string, args ...any) {
	if s.Debug == nil {
		return
	}
	s.Debug.Logf(category, format, args...)
}

// SetDebugEnabled toggles runtime log collection and mirrors it to the
// reactive state used by the settings dialog.
func (s *AppState) SetDebugEnabled(on bool) {
	if s.Debug == nil {
		return
	}
	s.Debug.SetEnabled(on)
	if on {
		s.logStartup()
	}
}
