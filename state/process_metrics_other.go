// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

//go:build !darwin && !linux && !windows

package state

import "runtime"

func platformProcessSample() (processSample, bool) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return processSample{rssBytes: int64(ms.HeapAlloc)}, true
}
