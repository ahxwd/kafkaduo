// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

//go:build linux

package state

import (
	"os"
	"strconv"
	"strings"
)

func platformProcessSample() (processSample, bool) {
	stat, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return processSample{}, false
	}
	// Fields are space separated; the command name (field 2) is wrapped in
	// parentheses and may contain spaces, so parse after the last ')'.
	raw := string(stat)
	idx := strings.LastIndexByte(raw, ')')
	if idx < 0 || idx+2 >= len(raw) {
		return processSample{}, false
	}
	fields := strings.Fields(raw[idx+2:])
	// fields[0] is field 3 (state); utime is field 14 -> index 11, stime 12.
	if len(fields) < 13 {
		return processSample{}, false
	}
	utime, _ := strconv.ParseFloat(fields[11], 64)
	stime, _ := strconv.ParseFloat(fields[12], 64)
	const clockTicks = 100.0
	cpu := (utime + stime) / clockTicks
	var rss int64
	if statm, err := os.ReadFile("/proc/self/statm"); err == nil {
		parts := strings.Fields(string(statm))
		if len(parts) >= 2 {
			pages, _ := strconv.ParseInt(parts[1], 10, 64)
			rss = pages * int64(os.Getpagesize())
		}
	}
	return processSample{cpuSeconds: cpu, rssBytes: rss}, true
}
