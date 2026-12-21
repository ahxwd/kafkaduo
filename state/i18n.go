// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import "mygo-kafkatool/i18n"

// tr translates user-visible state messages and toast text.
func tr(s string) string { return i18n.T(s) }

// trf translates a format string before formatting.
func trf(format string, args ...any) string { return i18n.Tf(format, args...) }
