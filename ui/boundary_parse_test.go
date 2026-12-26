// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import "testing"

func TestParsePartitionsFieldRejectsInt32Overflow(t *testing.T) {
	if _, err := parsePartitionsField("4294967296"); err == nil {
		t.Fatal("parsePartitionsField accepted a value that overflows int32")
	}
	parts, err := parsePartitionsField("0, 1, 2")
	if err != nil || len(parts) != 3 || parts[2] != 2 {
		t.Fatalf("valid partitions = %v err=%v", parts, err)
	}
}
