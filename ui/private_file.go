// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"io"
	"os"
)

// openPrivateFile creates or truncates path with owner-only permissions and
// tightens an existing file's mode as well. Exported message payloads, detail
// bodies and diagnostics may contain sensitive cluster data, so they should
// never remain group/world readable.
func openPrivateFile(path string) (*os.File, error) {
	// Tighten an existing file before truncating/writing so exported cluster
	// data never sits behind a looser mode even briefly.
	if info, err := os.Lstat(path); err == nil && info.Mode().IsRegular() {
		_ = os.Chmod(path, 0o600)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// writePrivateFile writes data to path with owner-only permissions.
func writePrivateFile(path string, data []byte) error {
	f, err := openPrivateFile(path)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// readFileLimited reads at most limit bytes from path, rejecting larger files
// instead of loading an unbounded config/backup/template selection into memory.
func readFileLimited(path string, limit int64) ([]byte, error) {
	if limit < 0 {
		limit = 0
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if info, serr := f.Stat(); serr == nil && info.Size() > limit {
		return nil, fmt.Errorf(tr("文件超过 %d MB 上限"), limit>>20)
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf(tr("文件超过 %d MB 上限"), limit>>20)
	}
	return data, nil
}

// readFileTail returns at most the last limit bytes of path, so reading a
// large log for a feedback bundle does not load the whole file first.
func readFileTail(path string, limit int64) ([]byte, error) {
	if limit < 0 {
		limit = 0
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if info, serr := f.Stat(); serr == nil && info.Size() > limit {
		if _, serr := f.Seek(info.Size()-limit, io.SeekStart); serr != nil {
			return nil, serr
		}
	}
	return io.ReadAll(io.LimitReader(f, limit))
}
