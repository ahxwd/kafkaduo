// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package biometric

import "testing"

// TestAvailableReportsKnownKind checks that probing the platform biometric
// support never panics and returns one of the defined kinds.
func TestAvailableReportsKnownKind(t *testing.T) {
	switch got := Available(); got {
	case KindNone, KindTouchID, KindWindowsHello:
	default:
		t.Fatalf("Available() = %q, want a defined kind", got)
	}
}
