// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"runtime"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/state"
)

// statusBarHeight is the fixed height of the bottom status bar. It is kept
// here so the status bar pinned inside modal dialogs and the one in the root
// layout agree.
const statusBarHeight float32 = 26

// appDialogBackdropPadding is the room a dialog keeps from the window edges.
const appDialogBackdropPadding float32 = 24

// dialogPanelStyle mirrors MyGo's built-in dialog panel look. appDialog uses
// DialogBase so it can pin the status bar above the dimmed backdrop, and
// therefore has to supply the panel look itself.
func dialogPanelStyle() s.Attr {
	return s.Of(
		s.MinWidth(280), s.MaxWidth(560), s.Padding(space4), s.Gap(space3), s.Radius(12),
		s.Background(s.Palette.Background), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
		s.Shadow(s.BoxShadow{Y: 12, Blur: 40, Color: s.RGBA(0, 0, 0, 0.25)}),
	)
}

// appDialog shows a modal dialog like ui.Dialog, but keeps the app's bottom
// status bar (with the one-click app lock) rendered and clickable above the
// dimmed backdrop, fixed at the bottom of the window on every page.
func appDialog(open *ui.Signal[bool], st *state.AppState, fn func(panel ui.Element)) {
	ui.DialogBase(open, func(backdrop, panel ui.Element) {
		backdrop.Style(
			s.Align(s.Center), s.Justify(s.Center),
			// Reserve the status bar height at the bottom so tall panels do
			// not slide under it.
			s.Padding(appDialogBackdropPadding, appDialogBackdropPadding,
				appDialogBackdropPadding+statusBarHeight, appDialogBackdropPadding),
			s.Background(s.RGBA(0, 0, 0, 0.4)),
		)
		panel.Style(dialogPanelStyle())
		fn(panel)
		// The status bar belongs to the backdrop (not the panel), pinned to
		// the window edges so it stays fixed, visible and clickable above
		// every dialog regardless of the panel's own clipping.
		backdrop.Children(func() {
			dialogWindowControls()
			statusBarRow(st,
				s.Position(s.Absolute),
				s.Left(0),
				s.Right(0),
				s.Bottom(0),
			)
		})
	})
}

// dialogWindowControls pins the custom macOS traffic-light buttons above a
// modal dialog's backdrop, so settings and every other dialog keep the window
// controls visible and clickable instead of dimming them under the backdrop.
// It is a no-op on systems that keep their native caption buttons.
func dialogWindowControls() {
	if runtime.GOOS != "darwin" {
		return
	}
	ui.Box().Style(
		s.Position(s.Absolute), s.Left(10), s.Top(13),
	).Children(func() {
		macWindowControls()
	})
}

// appDialogFor is appDialog for a dialog opened while item is not its zero
// value, like ui.DialogFor: closing the dialog clears item, and item becoming
// zero closes the dialog. It keeps DialogFor's refusal semantics (a dialog
// that restores item on dismissal stays open with its draft), and pins the
// status bar above it in an overlay layer.
func appDialogFor[T comparable](item *ui.Signal[T], st *state.AppState, fn func(v T, panel ui.Element)) {
	ui.DialogFor(item, func(v T, panel ui.Element) {
		fn(v, panel)
		dialogStatusBarOverlay(st)
	})
}

// dialogStatusBarOverlay pins the status bar to the bottom of the window in a
// non-modal overlay layer above the dialog currently being built. The
// overlay lets presses outside the status bar fall through to the dialog.
func dialogStatusBarOverlay(st *state.AppState) {
	ui.Overlay(func() {
		dialogWindowControls()
		ui.Box().Style(
			s.Position(s.Absolute), s.Left(0), s.Right(0), s.Bottom(0),
			s.Height(statusBarHeight),
		).OnClick(func() {}).Children(func() {
			statusBarRow(st)
		})
	})
}
