// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"testing"
)

// TestConnectionDotColorMergesEnvColor guards the single-dot sidebar design:
// the environment swatch is merged into the status dot once connected, so a
// test environment no longer shows two green dots. Transitional and error
// states keep their status color regardless of the environment color.
func TestConnectionDotColorMergesEnvColor(t *testing.T) {
	cases := []struct {
		name   string
		status string
		envHex string
		want   string
	}{
		{"connected test green", "connected", "#16a34a", "#16a34a"},
		{"connected prod red", "connected", "#dc2626", "#dc2626"},
		{"connected no env color", "connected", "", "success"},
		{"connecting keeps warning", "connecting", "#16a34a", "warning"},
		{"error keeps danger", "error", "#16a34a", "danger"},
		{"idle keeps muted", "disconnected", "#16a34a", "muted"},
	}
	for _, tc := range cases {
		if got := connectionDotColor(tc.status, tc.envHex); got != tc.want {
			t.Errorf("%s: connectionDotColor(%q, %q) = %q, want %q", tc.name, tc.status, tc.envHex, got, tc.want)
		}
	}
}
