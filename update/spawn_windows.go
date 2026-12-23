// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

//go:build windows

package update

import (
	"os"
	"os/exec"
	"syscall"
)

// createNoWindow keeps the detached PowerShell helper from flashing a console
// window over the app while the update installs.
const createNoWindow = 0x08000000

// spawnDetachedProcess starts name without waiting for it. The helper must
// outlive this process, so it is started directly (no cmd.exe shell quoting)
// with a hidden window and released.
func spawnDetachedProcess(name string, env []string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Env = append(os.Environ(), env...)
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true, CreationFlags: createNoWindow}
	if err := cmd.Start(); err != nil {
		return err
	}
	_ = cmd.Process.Release()
	return nil
}
