// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"github.com/egoist/mygo/ui"
)

// Dynamic content sizing helpers.
//
// Every list-like surface (cards, tables, scroll panes) computes its height
// from the number of rows it actually holds instead of reserving a fixed box.
// A one-row Brokers card therefore shrinks to one row, an empty card collapses
// to its empty-state line, and a long list stops growing at its row cap and
// scrolls inside the table. On narrow windows the caps step down so secondary
// rows fold away before the workspace or status anchors get squeezed.

const (
	// tableFitChrome is the frame above the data rows: MyGo's 32 DIP table
	// header + its 1 DIP divider + the 1 DIP top/bottom box border. Keeping
	// this exact means a short table ends right after its last row instead of
	// leaving a blank strip inside the box.
	tableFitChrome float32 = 32 + 1 + 2
	// tableFitMin is the smallest comfortable table box (header + one 30 DIP
	// row).
	tableFitMin float32 = tableFitChrome + 30
	// narrowWindowWidth is the width below which secondary rows fold sooner.
	narrowWindowWidth float32 = 1180
	// overviewCardMaxRows caps the overview tables on wide windows.
	overviewCardMaxRows = 8
	// overviewCardMaxRowsNarrow caps them further in narrow windows.
	overviewCardMaxRowsNarrow = 5
	// detailTableMaxRows caps detail tables (partitions, lag, members).
	detailTableMaxRows = 12
	// detailTableMaxRowsNarrow folds secondary detail rows sooner.
	detailTableMaxRowsNarrow = 7
)

// fitRowsHeight returns the height of a scroll pane holding rows rows of
// rowHeight, clamped to [minRows, maxRows] and never below floor.
func fitRowsHeight(rows, minRows, maxRows int, rowHeight, chrome, floor float32) float32 {
	if minRows < 1 {
		minRows = 1
	}
	if maxRows < minRows {
		maxRows = minRows
	}
	if rows < minRows {
		rows = minRows
	}
	if rows > maxRows {
		rows = maxRows
	}
	h := chrome + float32(rows)*rowHeight
	if h < floor {
		h = floor
	}
	return h
}

// fitTableHeight sizes a MyGo Table box for rows rows of rowHeight, showing at
// least minRows and at most maxRows before the table scrolls internally.
func fitTableHeight(rows int, rowHeight float32, minRows, maxRows int) float32 {
	return fitRowsHeight(rows, minRows, maxRows, rowHeight, tableFitChrome, tableFitMin)
}

// windowWidth returns the current layout width (logical DIPs). It is safe to
// call inside ui.Dynamic and defaults to a wide desktop width when no context
// is mounted (for example pure unit tests of the helpers).
func windowWidth() float32 {
	if c := ui.Current(); c != nil {
		if w := c.Size().Get().Width; w > 0 {
			return w
		}
	}
	return 1440
}

// fitCap returns wide on regular windows and narrow on narrow ones. It is used
// as the maxRows argument of fitTableHeight so secondary rows fold first.
func fitCap(wide, narrow int) int {
	if windowWidth() < narrowWindowWidth {
		return narrow
	}
	return wide
}

// isNarrowWindow reports whether secondary explanations should be folded.
func isNarrowWindow() bool {
	return windowWidth() < narrowWindowWidth
}
