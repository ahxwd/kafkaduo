// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"sync"
	"time"
)

// ProcessStats is a snapshot of the current KafkaDuo process's resource use.
type ProcessStats struct {
	// CPUPercent is the process CPU use since the previous sample, measured
	// as a percentage of one CPU core (may exceed 100 on multi-core).
	CPUPercent float64
	// MemoryBytes is the process resident set size when the platform reports
	// it, falling back to the Go heap allocation estimate.
	MemoryBytes int64
	SampledAt   time.Time
	OK          bool
}

type processSample struct {
	cpuSeconds float64
	rssBytes   int64
}

// ProcessSampler turns successive platform process counters into a CPU
// percentage and a resident memory estimate. It is safe for concurrent use.
type ProcessSampler struct {
	mu      sync.Mutex
	lastCPU float64
	lastAt  time.Time
	hasLast bool
}

// NewProcessSampler returns a fresh sampler.
func NewProcessSampler() *ProcessSampler {
	return &ProcessSampler{}
}

// Sample reads the current process counters and derives CPUPercent from the
// elapsed wall time since the previous call. The first call reports 0% CPU
// because there is no previous baseline.
func (p *ProcessSampler) Sample(now time.Time) ProcessStats {
	raw, ok := platformProcessSample()
	if !ok {
		return ProcessStats{SampledAt: now}
	}
	if now.IsZero() {
		now = time.Now()
	}
	p.mu.Lock()
	cpuPercent := 0.0
	if p.hasLast {
		dt := now.Sub(p.lastAt).Seconds()
		dc := raw.cpuSeconds - p.lastCPU
		if dt > 0 && dc >= 0 {
			cpuPercent = dc / dt * 100
		}
	}
	p.lastCPU = raw.cpuSeconds
	p.lastAt = now
	p.hasLast = true
	p.mu.Unlock()
	return ProcessStats{
		CPUPercent:  cpuPercent,
		MemoryBytes: raw.rssBytes,
		SampledAt:   now,
		OK:          true,
	}
}
