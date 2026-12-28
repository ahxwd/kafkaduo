// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import "runtime"

// primaryShortcutModifier returns the human-readable name of the platform's
// primary shortcut modifier used in UI hints: Cmd on macOS, Ctrl on Windows
// and Linux. Key handling uses ui.Cmd from MyGo, which follows the same
// platform mapping.
func primaryShortcutModifier() string {
	if runtime.GOOS == "darwin" {
		return "Cmd"
	}
	return "Ctrl"
}

// pasteShortcutLabel returns the platform-specific paste shortcut label
// (Cmd+V on macOS, Ctrl+V on Windows and Linux).
func pasteShortcutLabel() string {
	return primaryShortcutModifier() + "+V"
}
