// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

//go:build windows

package state

import (
	"syscall"
	"unsafe"
)

var (
	modKernel32              = syscall.NewLazyDLL("kernel32.dll")
	procGetCurrentProcess    = modKernel32.NewProc("GetCurrentProcess")
	procGetProcessTimes      = modKernel32.NewProc("GetProcessTimes")
	modPsapi                 = syscall.NewLazyDLL("psapi.dll")
	procGetProcessMemoryInfo = modPsapi.NewProc("GetProcessMemoryInfo")
)

type processMemoryCounters struct {
	CB                         uint32
	PageFaultCount             uint32
	PeakWorkingSetSize         uintptr
	WorkingSetSize             uintptr
	QuotaPeakPagedPoolUsage    uintptr
	QuotaPagedPoolUsage        uintptr
	QuotaPeakNonPagedPoolUsage uintptr
	QuotaNonPagedPoolUsage     uintptr
	PagefileUsage              uintptr
	PeakPagefileUsage          uintptr
}

func filetimeTicks(ft syscall.Filetime) uint64 {
	return uint64(ft.HighDateTime)<<32 | uint64(ft.LowDateTime)
}

func platformProcessSample() (processSample, bool) {
	h, _, _ := procGetCurrentProcess.Call()
	var creation, exit, kernel, user syscall.Filetime
	r1, _, _ := procGetProcessTimes.Call(h, uintptr(unsafe.Pointer(&creation)), uintptr(unsafe.Pointer(&exit)), uintptr(unsafe.Pointer(&kernel)), uintptr(unsafe.Pointer(&user)))
	if r1 == 0 {
		return processSample{}, false
	}
	// FILETIME is in 100-nanosecond units.
	cpu := float64(filetimeTicks(kernel)+filetimeTicks(user)) / 1e7
	var counters processMemoryCounters
	counters.CB = uint32(unsafe.Sizeof(counters))
	r2, _, _ := procGetProcessMemoryInfo.Call(h, uintptr(unsafe.Pointer(&counters)), uintptr(counters.CB))
	var rss int64
	if r2 != 0 {
		rss = int64(counters.WorkingSetSize)
	}
	return processSample{cpuSeconds: cpu, rssBytes: rss}, true
}
