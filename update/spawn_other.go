// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

//go:build !windows

package update

import (
	"os"
	"os/exec"
)

// spawnDetachedProcess starts name without waiting for it. Windows builds use
// the hidden-window implementation in spawn_windows.go; this fallback keeps
// the package building and lets tests inject a fake launcher.
func spawnDetachedProcess(name string, env []string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Env = append(os.Environ(), env...)
	if err := cmd.Start(); err != nil {
		return err
	}
	_ = cmd.Process.Release()
	return nil
}
