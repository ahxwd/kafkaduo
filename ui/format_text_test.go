// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"testing"

	"mygo-kafkatool/i18n"
)

func TestFormatTextPluralization(t *testing.T) {
	i18n.Set(i18n.LanguageEnglish)
	defer i18n.Set(i18n.LanguageChinese)
	if got := dirSummaryText(1, 4<<30); got != "1 dir · log 4.0 GiB" {
		t.Errorf("dirSummaryText(1) = %q", got)
	}
	if got := anomalyCountText(1); got != "1 anomaly" {
		t.Errorf("anomalyCountText(1) = %q", got)
	}
	if got := anomalyTopicCountText(1); got != "1 anomalous topic" {
		t.Errorf("anomalyTopicCountText(1) = %q", got)
	}
	if got := dirSummaryText(6, 24<<30); got != "6 dirs · log 24.0 GiB" {
		t.Errorf("dirSummaryText(6) = %q", got)
	}
	if got := dirSummaryCompact(6, 24<<30); got != "6 dirs · 24.0 GiB" {
		t.Errorf("dirSummaryCompact(6) = %q", got)
	}
	if got := anomalyCountText(3); got != "3 anomalies" {
		t.Errorf("anomalyCountText(3) = %q", got)
	}
	if got := anomalyTopicCountText(3); got != "3 anomalous topics" {
		t.Errorf("anomalyTopicCountText(3) = %q", got)
	}
}
