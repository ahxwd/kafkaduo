// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import "testing"

func TestParsePartitionsFieldRejectsOverflow(t *testing.T) {
	for _, raw := range []string{
		"4294967296",          // above Kafka int32 partition range
		"9223372036854775808", // exceeds int64
		"999999999999999999999999",
	} {
		if _, err := parsePartitionsField(raw); err == nil {
			t.Fatalf("parsePartitionsField(%q) accepted an overflowing partition", raw)
		}
	}
	parts, err := parsePartitionsField("0, 1, 2")
	if err != nil || len(parts) != 3 || parts[2] != 2 {
		t.Fatalf("valid partitions = %v err=%v", parts, err)
	}
}
