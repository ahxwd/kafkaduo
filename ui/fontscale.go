// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"math"
	"sync/atomic"
)

// fontScaleBits holds the active font size multiplier as float32 bits. A zero
// value means the design size (1). Every explicit font size goes through fs so
// the 字体大小 setting scales all text without changing the layout engine's
// zoom (which is controlled separately by the 缩放 setting).
var fontScaleBits atomic.Uint32

// curFontScale returns the active font size multiplier.
func curFontScale() float32 {
	bits := fontScaleBits.Load()
	if bits == 0 {
		return 1
	}
	return math.Float32frombits(bits)
}

// fs scales a design font size by the active font size multiplier.
func fs(base float32) float32 {
	if scale := curFontScale(); scale != 1 {
		return base * scale
	}
	return base
}

// setFontScale applies the font size multiplier and recomputes the shared
// style bundles. It is safe to call before the view is built.
func setFontScale(v float64) {
	if v < 0.8 {
		v = 0.8
	}
	if v > 1.4 {
		v = 1.4
	}
	fontScaleBits.Store(math.Float32bits(float32(v)))
	rebuildStyles()
}
