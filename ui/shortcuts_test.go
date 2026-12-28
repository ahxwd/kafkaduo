// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"runtime"
	"testing"
)

func TestShortcutLabelsFollowPlatform(t *testing.T) {
	wantMod := "Ctrl"
	if runtime.GOOS == "darwin" {
		wantMod = "Cmd"
	}
	if got := primaryShortcutModifier(); got != wantMod {
		t.Fatalf("primaryShortcutModifier() = %q, want %q", got, wantMod)
	}
	if got, want := pasteShortcutLabel(), wantMod+"+V"; got != want {
		t.Fatalf("pasteShortcutLabel() = %q, want %q", got, want)
	}
}
