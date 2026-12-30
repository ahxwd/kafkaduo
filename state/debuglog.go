// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/storage"
)

const (
	debugLogFileName         = "debug.log"
	debugArchivePrefix       = "debug-"
	debugArchiveSuffix       = ".log.gz"
	debugRingMax             = 1000
	debugPreviewMax          = 200
	debugLogMaxBytes         = 4 << 20
	debugMaintenanceInterval = time.Hour
	debugMaxArchiveFiles     = 200
	debugMaxArchiveBytes     = 64 << 20
)

// DebugLog collects timestamped runtime diagnostics for troubleshooting when
// debug mode is enabled. Entries stay in an in-memory ring (for preview, copy
// and export) and are appended to <config dir>/debug.log so an assistant can
// inspect the file after a bug is reproduced. Passwords and tokens are never
// logged by the callers.
type DebugLog struct {
	Enabled *ui.Signal[bool]
	Lines   *ui.Signal[[]string]

	mu            sync.Mutex
	dir           string
	path          string
	file          *os.File
	ring          []string
	enabled       bool
	retentionDays int
	logDay        string
	lastMaintain  time.Time
}

func newDebugLog(dir string) *DebugLog {
	d := &DebugLog{
		Enabled:       ui.NewSignal(false),
		Lines:         ui.NewSignalFunc([]string(nil), slices.Equal),
		dir:           dir,
		retentionDays: storage.DefaultLogRetentionDays,
		logDay:        time.Now().Format("2006-01-02"),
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
		_, _, _ = d.maintainLocked(time.Now(), false)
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
	// Tighten an existing file before opening it for append.
	_ = os.Chmod(d.path, 0o600)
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
	now := time.Now()
	today := now.Format("2006-01-02")
	needMaintain := d.logDay != today || d.lastMaintain.IsZero() || now.Sub(d.lastMaintain) >= debugMaintenanceInterval
	if !needMaintain && d.path != "" {
		if info, err := os.Stat(d.path); err == nil && info.Size() >= debugLogMaxBytes {
			needMaintain = true
		}
	}
	if needMaintain {
		_, _, _ = d.maintainLocked(now, false)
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
	d.logDay = time.Now().Format("2006-01-02")
	if d.enabled {
		d.openLocked()
	}
	d.mu.Unlock()
	d.Lines.Set(nil)
}

// SetRetentionDays configures how long compressed debug log archives are
// kept (clamped to 1–90 days) and immediately prunes expired archives.
func (d *DebugLog) SetRetentionDays(days int) {
	if d == nil {
		return
	}
	if days < storage.MinLogRetentionDays {
		days = storage.DefaultLogRetentionDays
	}
	if days > storage.MaxLogRetentionDays {
		days = storage.MaxLogRetentionDays
	}
	d.mu.Lock()
	d.retentionDays = days
	now := time.Now()
	_, _, _ = d.maintainLocked(now, false)
	d.mu.Unlock()
}

// Maintain immediately rotates/compresses the active log when needed, prunes
// expired archives, and returns the archived/removed counts plus remaining
// archive statistics.
func (d *DebugLog) Maintain(now time.Time) (archived int, removed int, count int, bytes int64, err error) {
	if d == nil {
		return 0, 0, 0, 0, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	archived, removed, err = d.maintainLocked(now, true)
	count, bytes, _ = d.archiveStatsLocked()
	return
}

// ArchiveStats reports the number and total byte size of compressed log
// archives currently stored in the config directory.
func (d *DebugLog) ArchiveStats() (count int, bytes int64, err error) {
	if d == nil {
		return 0, 0, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.archiveStatsLocked()
}

func (d *DebugLog) archiveDir() string {
	if d.dir != "" {
		return d.dir
	}
	if d.path != "" {
		return filepath.Dir(d.path)
	}
	return ""
}

func (d *DebugLog) archiveStatsLocked() (count int, bytes int64, err error) {
	dir := d.archiveDir()
	if dir == "" {
		return 0, 0, nil
	}
	matches, gerr := filepath.Glob(filepath.Join(dir, debugArchivePrefix+"*"+debugArchiveSuffix))
	if gerr != nil {
		return 0, 0, gerr
	}
	for _, path := range matches {
		info, ierr := os.Stat(path)
		if ierr != nil || info.IsDir() {
			continue
		}
		count++
		bytes += info.Size()
	}
	return count, bytes, nil
}

func (d *DebugLog) nextArchivePathLocked(now time.Time) string {
	dir := d.archiveDir()
	if dir == "" {
		return ""
	}
	base := debugArchivePrefix + now.Format("20060102-150405")
	path := filepath.Join(dir, base+debugArchiveSuffix)
	for i := 1; ; i++ {
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			return path
		}
		path = filepath.Join(dir, fmt.Sprintf("%s-%d%s", base, i, debugArchiveSuffix))
	}
}

// maintainLocked rotates debug.log into a gzip archive when it is too large
// or belongs to a previous day, then prunes archived logs older than the
// configured retention window (and caps the archive count). d.mu is held.
func (d *DebugLog) maintainLocked(now time.Time, force bool) (archived int, removed int, err error) {
	if d.path == "" {
		return 0, 0, nil
	}
	today := now.Format("2006-01-02")
	needRotate := false
	if info, statErr := os.Stat(d.path); statErr == nil && !info.IsDir() && info.Size() > 0 {
		if force || d.logDay != today || info.Size() >= debugLogMaxBytes {
			needRotate = true
		}
	}
	if needRotate {
		if a, rerr := d.rotateLocked(now); rerr == nil {
			if a {
				archived = 1
			}
		}
	}
	d.logDay = today
	removed, err = d.pruneArchivesLocked(now)
	d.lastMaintain = now
	if d.enabled && d.file == nil {
		d.openLocked()
	}
	return archived, removed, err
}

func (d *DebugLog) rotateLocked(now time.Time) (bool, error) {
	if d.path == "" {
		return false, nil
	}
	info, err := os.Stat(d.path)
	if err != nil || info.IsDir() || info.Size() == 0 {
		return false, nil
	}
	if d.file != nil {
		_ = d.file.Close()
		d.file = nil
	}
	archive := d.nextArchivePathLocked(now)
	if archive == "" {
		return false, errors.New("no log archive directory")
	}
	src, err := os.Open(d.path)
	if err != nil {
		if d.enabled {
			d.openLocked()
		}
		return false, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(archive), ".debug-archive-*")
	if err != nil {
		src.Close()
		if d.enabled {
			d.openLocked()
		}
		return false, err
	}
	tmpName := tmp.Name()
	gz := gzip.NewWriter(tmp)
	_, copyErr := io.Copy(gz, src)
	closeErr := gz.Close()
	src.Close()
	chmodErr := tmp.Chmod(0o600)
	closeFileErr := tmp.Close()
	if copyErr == nil {
		copyErr = closeErr
	}
	if copyErr == nil {
		copyErr = chmodErr
	}
	if copyErr == nil {
		copyErr = closeFileErr
	}
	if copyErr == nil {
		copyErr = os.Rename(tmpName, archive)
	}
	if copyErr != nil {
		_ = os.Remove(tmpName)
		if d.enabled {
			d.openLocked()
		}
		return false, copyErr
	}
	if err := os.Truncate(d.path, 0); err != nil {
		_ = os.Remove(archive)
		if d.enabled {
			d.openLocked()
		}
		return false, err
	}
	if d.enabled {
		d.openLocked()
	}
	return true, nil
}

func (d *DebugLog) pruneArchivesLocked(now time.Time) (removed int, err error) {
	dir := d.archiveDir()
	if dir == "" {
		return 0, nil
	}
	matches, _ := filepath.Glob(filepath.Join(dir, debugArchivePrefix+"*"+debugArchiveSuffix))
	type archiveFile struct {
		path    string
		modTime time.Time
		size    int64
	}
	files := make([]archiveFile, 0, len(matches))
	retention := d.retentionDays
	if retention < storage.MinLogRetentionDays {
		retention = storage.DefaultLogRetentionDays
	}
	keepCutoff := now.Add(-time.Duration(retention) * 24 * time.Hour)
	for _, path := range matches {
		info, ierr := os.Stat(path)
		if ierr != nil || info.IsDir() {
			continue
		}
		if info.ModTime().Before(keepCutoff) {
			if os.Remove(path) == nil {
				removed++
			}
			continue
		}
		files = append(files, archiveFile{path: path, modTime: info.ModTime(), size: info.Size()})
	}
	// Keep the archive count and total size bounded even under heavy
	// rotation/backlog, always retaining the newest archives first.
	sort.Slice(files, func(i, j int) bool { return files[i].modTime.After(files[j].modTime) })
	var kept int
	var keptBytes int64
	for _, f := range files {
		if kept >= debugMaxArchiveFiles || keptBytes+f.size > debugMaxArchiveBytes {
			if os.Remove(f.path) == nil {
				removed++
			}
			continue
		}
		kept++
		keptBytes += f.size
	}
	return removed, nil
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
