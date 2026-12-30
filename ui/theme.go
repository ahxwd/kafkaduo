// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

// Package uiapp holds KafkaDuo's MyGo native UI views. The package is named
// uiapp so that it can import the toolkit's package ui without aliasing.
package uiapp

import (
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// Design tokens. Layout spacing sits on a 4-point grid (space0 is the only
// hairline step), radii follow a 4/6/8 scale and controls share one 28px row
// height; the surface/border bundles below build the hierarchy from quiet
// canvas (Background) to raised card (Surface) to interactive feedback
// (SurfaceHover / SurfacePressed).
const (
	space0 float32 = 2
	space1 float32 = 4
	space2 float32 = 8
	space3 float32 = 12
	space4 float32 = 16
	space5 float32 = 24

	radiusSm float32 = 4
	radiusMd float32 = 6
	radiusLg float32 = 8

	// Control metrics shared across the sidebar, toolbars and cards.
	rowHeight     float32 = 28 // buttons, card header rows, top-level list rows
	treeRowHeight float32 = 24 // nested sidebar tree rows (dense lists)
	iconSm        float32 = 12
	iconMd        float32 = 14
	iconLg        float32 = 16
	treeIndent    float32 = 12
)

// Typography scale (DIP at 1.0 font scale). Every explicit font size goes
// through fs with one of these tokens; a regression test rejects raw numeric
// sizes outside this file so views cannot drift into ad-hoc sizes again.
const (
	fontCaption float32 = 12 // hints, labels, badges, table headers
	fontBody    float32 = 13 // body copy, table cells, controls
	fontSection float32 = 13 // card and section titles
	fontTitle   float32 = 16 // page / dialog titles, KPI values
	fontHero    float32 = 22 // empty-state brand, lock screen
)

// Shared style bundles. Later attributes win, so these compose by listing.
// rebuildStyles fills them in and runs again whenever the font size setting
// changes, so every font size is multiplied by fs.
var (
	fillCol            s.Attr
	sidebarBox         s.Attr
	mainBox            s.Attr
	sidebarHeader      s.Attr
	sectionHeader      s.Attr
	sectionTitle       s.Attr
	pageTitle          s.Attr
	cardTitle          s.Attr
	heroTitle          s.Attr
	groupLabelStyle    s.Attr
	toolbarGroupLabel  s.Attr
	topBar             s.Attr
	tabBar             s.Attr
	statusBar          s.Attr
	cardCol            s.Attr
	tableBox           s.Attr
	insetBox           s.Attr
	vizPanel           s.Attr
	vizPanelFull       s.Attr
	muted              s.Attr
	small              s.Attr
	tiny               s.Attr
	bold               s.Attr
	rowSelected        s.Attr
	sidebarRowSelected s.Attr
	sidebarRowActive   s.Attr
	clickRow           s.Attr
	smallBtn           s.Attr
	secondaryBtn       s.Attr
	chipBtn            s.Attr
	chipBtnActive      s.Attr
	chipDangerBtn      s.Attr
	iconBtn            s.Attr
	sidebarIconBtn     s.Attr
	chevronBtn         s.Attr
	letterStripBtn     s.Attr
	titleBarIconBtn    s.Attr
	compactActionBtn   s.Attr
	ghostBtn           s.Attr
	dangerBtn          s.Attr
	primaryDanger      s.Attr
	fieldLabelStyle    s.Attr
	hintStyle          s.Attr
	monoStyle          s.Attr
	tabChip            s.Attr
	tabChipActive      s.Attr
	tabGroupBox        s.Attr
	tabGroupBoxActive  s.Attr
	tabGroupHeaderBtn  s.Attr
	statusAnchorBtn    s.Attr
)

func init() { rebuildStyles() }

// rebuildStyles recomputes the shared style bundles with the active font
// scale. It runs at package init and whenever the font size preference
// changes.
func rebuildStyles() {
	fillCol = s.Of(s.Width(s.Fill), s.Height(s.Fill), s.Direction(s.Vertical))

	sidebarBox = s.Of(
		s.Width(s.Fill), s.Height(s.Fill), s.Direction(s.Vertical),
		s.Background(s.Palette.Surface),
	)
	mainBox = s.Of(s.Width(s.Fill), s.Height(s.Fill), s.Direction(s.Vertical), s.Background(s.Palette.Background))

	sidebarHeader = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2),
		s.Padding(space3, space3),
	)
	sectionHeader = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
		s.Padding(space3, space3, space1, space3),
	)
	sectionTitle = s.Of(s.FontSize(fs(fontCaption)), s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted), s.LetterSpacing(0.5))
	// Semantic title bundles: one look per role across every view.
	pageTitle = s.Of(s.FontSize(fs(fontTitle)), s.FontWeight(s.Bold))
	cardTitle = s.Of(s.FontSize(fs(fontSection)), s.FontWeight(s.Bold))
	heroTitle = s.Of(s.FontSize(fs(fontHero)), s.FontWeight(s.Bold))
	groupLabelStyle = s.Of(
		s.FontSize(fs(fontCaption)), s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted),
		s.LetterSpacing(0.3), s.NoShrink(true),
	)
	// toolbarGroupLabel is a fixed-width group heading so stacked toolbar rows
	// (拉取控制 / 过滤与导出) align their controls on the same vertical line.
	toolbarGroupLabel = s.Of(
		s.FontSize(fs(fontCaption)), s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted),
		s.LetterSpacing(0.3), s.Width(90), s.NoShrink(true), s.NoWrap(true),
	)

	// The top context bar and tab strip are deliberately slim: chrome stays
	// quiet so the data area gets the vertical space.
	topBar = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2),
		s.Padding(space1, space4), s.MinHeight(40),
		s.Background(s.Palette.Background),
	)
	tabBar = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
		s.Padding(space1, space3),
		s.Background(s.Palette.Surface),
	)
	statusBar = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2),
		s.Padding(0, space2, 0, space3), s.Height(statusBarHeight),
		s.Background(s.Palette.Surface),
	)
	statusAnchorBtn = s.Of(
		s.Width(statusAnchorSize), s.Height(statusAnchorSize),
		s.MinWidth(statusAnchorSize), s.MinHeight(statusAnchorSize), s.Padding(0),
		s.Radius(radiusSm), s.Align(s.Center), s.Justify(s.Center), s.NoShrink(true),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfaceHover), s.TextColor(s.Palette.Text)),
	)

	// Surfaces: Background is the quiet canvas, Surface is the raised card,
	// and tableBox / insetBox sit inside cards for tables and code previews.
	cardCol = s.Of(
		s.Width(s.Fill), s.Direction(s.Vertical), s.Gap(space2),
		s.Padding(space3), s.Radius(radiusLg),
		s.Background(s.Palette.Surface),
	)
	tableBox = s.Of(
		s.Radius(radiusMd), s.Background(s.Palette.Surface), s.Overflow(s.Clip),
	)
	insetBox = s.Of(
		s.Width(s.Fill), s.Padding(space2, space3), s.Radius(radiusMd),
		s.Background(s.Palette.Background),
	)
	// vizPanel is the inset panel used by the Topic / Consumer
	// visualization sub-blocks. Paired panels grow to share their row and
	// stretch to equal height, and full-width panels use vizPanelFull.
	vizPanel = s.Of(
		s.Direction(s.Vertical), s.Gap(space1), s.Padding(space2, space3), s.Radius(radiusMd),
		s.Background(s.Palette.Background),
		s.Grow(1), s.MinWidth(280),
	)
	vizPanelFull = s.Of(
		s.Width(s.Fill), s.Direction(s.Vertical), s.Gap(space1), s.Padding(space2, space3), s.Radius(radiusMd),
		s.Background(s.Palette.Background),
	)

	muted = s.TextColor(s.Palette.TextMuted)
	small = s.FontSize(fs(fontBody))
	tiny = s.FontSize(fs(fontCaption))
	bold = s.FontWeight(s.Semibold)

	// rowSelected marks the active connection with the theme's own pressed
	// surface plus a hairline strong border instead of the blue Selection
	// overlay, so the selected row stays in the same tonal family as the
	// sidebar chrome.
	rowSelected = s.Of(
		s.Background(s.Palette.Accent.Alpha(0.09)),
		s.BorderColor(s.Palette.Accent.Alpha(0.45)),
		s.Hover(s.Background(s.Palette.Accent.Alpha(0.13))),
	)

	// sidebarRowSelected marks Ctrl/Shift-selected connection rows so a batch
	// drag target set stays obvious beside the active connection highlight.
	sidebarRowSelected = s.Of(
		s.Background(s.Palette.Accent.Alpha(0.13)),
		s.BorderColor(s.Palette.Accent.Alpha(0.55)),
		s.Hover(s.Background(s.Palette.Accent.Alpha(0.18))),
	)

	clickRow = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
		s.Padding(space0, space2), s.MinHeight(treeRowHeight), s.Radius(radiusMd),
		s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)),
	)
	// sidebarRowActive highlights the sidebar Topic / consumer-group row that
	// belongs to the active workspace tab so tab clicks visibly reveal their
	// location in the tree.
	sidebarRowActive = s.Of(
		s.Background(s.Palette.Accent.Alpha(0.14)),
		s.BorderWidth(0, 0, 0, 2), s.BorderColor(s.Palette.Accent),
		s.Hover(s.Background(s.Palette.Accent.Alpha(0.20))),
		s.TextColor(s.Palette.Accent),
	)

	// smallBtn is layout-only so primary buttons keep their accent face when
	// composed with it (ui.PrimaryButton(...).Style(smallBtn)).
	smallBtn = s.Of(
		s.Padding(space1, space2), s.FontSize(fs(fontBody)), s.Radius(radiusMd), s.MinHeight(26), s.NoShrink(true),
	)
	// Secondary buttons sit one step above the card/canvas surface so they
	// stay visible on flat themes where Surface equals Background (GitHub
	// Light Flat) and keep the same contrast in every other palette.
	secondaryBtn = s.Of(
		smallBtn,
		s.Background(s.Palette.SurfaceHover),
		s.Hover(s.Background(s.Palette.SurfacePressed), s.BorderColor(s.Palette.BorderStrong)),
		s.Pressed(s.Background(s.Palette.SurfacePressed)),
	)
	iconBtn = s.Of(
		s.Padding(space0, space2), s.FontSize(fs(fontBody)), s.Radius(radiusSm), s.MinWidth(0), s.MinHeight(22),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfaceHover), s.TextColor(s.Palette.Text)),
	)
	// sidebarIconBtn is a comfortable 28×28 hit target for the sidebar tree
	// controls (expander, refresh, create, more) with a larger glyph.
	sidebarIconBtn = s.Of(
		s.Width(rowHeight), s.Height(rowHeight), s.MinWidth(rowHeight), s.MinHeight(rowHeight), s.Padding(0),
		s.FontSize(fs(fontTitle)), s.FontWeight(s.Medium), s.LineHeight(1), s.Radius(radiusMd),
		s.Align(s.Center), s.Justify(s.Center), s.NoShrink(true),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfacePressed), s.TextColor(s.Palette.Text)),
	)
	// chevronBtn is the compact 22×22 expand/collapse toggle used by
	// collapsible card headers, so a header row stays 28 high including its
	// padding instead of being inflated by the 28×28 sidebar icon button.
	chevronBtn = s.Of(
		s.Width(22), s.Height(22), s.MinWidth(22), s.MinHeight(22), s.Padding(0),
		s.FontSize(fs(fontCaption)), s.LineHeight(1), s.Radius(radiusSm),
		s.Align(s.Center), s.Justify(s.Center), s.NoShrink(true),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfaceHover), s.TextColor(s.Palette.Text)),
	)
	// letterStripBtn is a compact anchor letter on the sidebar's letter
	// strips: tapping one jumps the tree to that letter's first row.
	letterStripBtn = s.Of(
		s.Padding(space0, space1), s.MinHeight(20), s.Radius(radiusSm),
		s.FontSize(fs(fontCaption)), s.LineHeight(1), s.Align(s.Center), s.Justify(s.Center),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfaceHover), s.TextColor(s.Palette.Text)),
	)
	// titleBarIconBtn is the compact icon-only button used in the window
	// title bar (settings, sidebar toggle).
	titleBarIconBtn = s.Of(
		s.Width(30), s.Height(rowHeight), s.MinWidth(30), s.MinHeight(rowHeight), s.Padding(0),
		s.Radius(radiusMd), s.Align(s.Center), s.Justify(s.Center), s.NoShrink(true),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfaceHover), s.TextColor(s.Palette.Text)),
	)
	// compactActionBtn is the small inline action on a sidebar connection row
	// (connect / reconnect / disconnect).
	compactActionBtn = s.Of(
		s.Padding(space0, space1), s.FontSize(fs(fontCaption)), s.Radius(radiusSm), s.MinWidth(0), s.MinHeight(22),
		s.NoShrink(true), s.NoWrap(true),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfacePressed), s.TextColor(s.Palette.Text)),
	)
	ghostBtn = s.Of(
		s.Padding(space0, space2), s.FontSize(fs(fontCaption)), s.Radius(radiusSm), s.MinWidth(0), s.MinHeight(24),
		s.Background(s.Transparent), s.BorderWidth(1), s.BorderColor(s.Transparent), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfaceHover), s.BorderColor(s.Palette.Border), s.TextColor(s.Palette.Text)),
		s.Pressed(s.Background(s.Palette.SurfacePressed)),
	)
	// chipBtn is the explicit filter/action chip used by health filters and
	// inline toolbars: a visible hairline border and hover/pressed surface make
	// clickability obvious even before hovering.
	chipBtn = s.Of(
		s.Padding(space0, space2), s.FontSize(fs(fontCaption)), s.FontWeight(s.Medium), s.Radius(radiusMd), s.MinHeight(24),
		s.NoShrink(true), s.NoWrap(true),
		s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border), s.TextColor(s.Palette.Text),
		s.Cursor(s.CursorPointer),
		s.Hover(s.Background(s.Palette.SurfaceHover), s.BorderColor(s.Palette.BorderStrong)),
		s.Pressed(s.Background(s.Palette.SurfacePressed)),
		s.FocusVisible(s.BorderColor(s.Palette.Accent), s.Shadow(s.BoxShadow{Blur: 6, Color: s.Palette.Focus})),
	)
	chipBtnActive = s.Of(
		s.Background(s.Palette.Accent.Alpha(0.14)),
		s.BorderColor(s.Palette.Accent),
		s.TextColor(s.Palette.Accent),
		s.Hover(s.Background(s.Palette.Accent.Alpha(0.20)), s.BorderColor(s.Palette.Accent)),
	)
	chipDangerBtn = s.Of(
		s.TextColor(s.Palette.Danger),
		s.BorderColor(s.Palette.Danger.Alpha(0.35)),
		s.Hover(s.Background(s.Palette.Danger.Alpha(0.12)), s.BorderColor(s.Palette.Danger.Alpha(0.65)), s.TextColor(s.Palette.Danger)),
	)
	dangerBtn = s.Of(
		s.Padding(space1, space2), s.FontSize(fs(fontBody)), s.Radius(radiusMd), s.MinHeight(26), s.NoShrink(true),
		s.Background(s.Transparent), s.BorderWidth(1), s.BorderColor(s.Palette.Danger.Alpha(0.35)), s.TextColor(s.Palette.Danger),
		s.Hover(s.Background(s.Palette.Danger.Alpha(0.12)), s.BorderColor(s.Palette.Danger.Alpha(0.65)), s.TextColor(s.Palette.Danger)),
		s.Pressed(s.Background(s.Palette.Danger.Alpha(0.18))),
		s.FocusVisible(s.BorderColor(s.Palette.Danger), s.Shadow(s.BoxShadow{Blur: 6, Color: s.Palette.Focus})),
	)
	primaryDanger = s.Of(
		s.Padding(space1, space3), s.FontSize(fs(fontBody)), s.Radius(radiusMd), s.MinHeight(28),
		s.Background(s.Palette.Danger), s.TextColor(s.Palette.AccentText),
		s.Hover(s.Background(s.Palette.Danger)),
	)

	fieldLabelStyle = s.Of(s.FontSize(fs(fontCaption)), s.FontWeight(s.Medium), s.TextColor(s.Palette.TextMuted))
	hintStyle = s.Of(s.FontSize(fs(fontCaption)), s.TextColor(s.Palette.TextMuted))
	monoStyle = s.Of(s.FontSize(fs(fontBody)), s.LineHeight(1.6))

	tabChip = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
		s.Padding(space1, space2), s.Radius(radiusMd),
		s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
		s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)),
	)
	tabChipActive = s.Of(
		s.Background(s.Palette.Accent.Alpha(0.16)),
		s.BorderColor(s.Palette.Accent),
		s.TextColor(s.Palette.Accent),
	)
	tabGroupBox = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
		s.Padding(space0, space1), s.Height(32), s.MinHeight(32), s.MinWidth(0),
		s.Radius(radiusMd), s.Background(s.Palette.SurfaceHover.Alpha(0.45)),
		s.BorderWidth(1), s.BorderColor(s.Palette.Border.Alpha(0.65)),
		s.Shrink(1),
	)
	tabGroupBoxActive = s.Of(
		s.BorderColor(s.Palette.Accent.Alpha(0.75)),
	)
	tabGroupHeaderBtn = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
		s.Padding(0, space1), s.Height(s.Fill), s.MinWidth(0), s.Shrink(1),
		s.Radius(radiusSm), s.Cursor(s.CursorPointer),
		s.Hover(s.Background(s.Palette.Accent.Alpha(0.10))),
	)
}

// segmented is the app's switch between sibling views (Topic sub-tabs,
// message detail tabs, decode modes, ksqlDB views). MyGo's default checked
// segment paints Background over Surface, which turns both the track and
// the selected segment white in flat themes; here the track is SurfaceHover
// and the selected segment is filled with Accent/AccentText, so the active
// choice stays obvious in every palette.
func segmented(selected *ui.Signal[int], labels ...string) *ui.ChoiceElement {
	ch := ui.Segmented(selected, labels...)
	ch.Style(
		s.Background(s.Palette.SurfaceHover),
		s.BorderColor(s.Palette.Border),
	)
	for i := range labels {
		ch.Choice(i).Style(
			s.Background(s.Transparent),
			s.TextColor(s.Palette.TextMuted),
			s.Hover(s.Background(s.Palette.SurfacePressed), s.TextColor(s.Palette.Text)),
			s.Pressed(s.Background(s.Palette.SurfacePressed), s.TextColor(s.Palette.Text)),
			s.Checked(
				s.Background(s.Palette.Accent),
				s.TextColor(s.Palette.AccentText),
				s.FontWeight(s.Semibold),
				s.Shadow(s.BoxShadow{}),
			),
		)
	}
	return ch
}

// visibleHintRunes is the longest helper sentence still shown inline. Longer
// explanations fold into the label's tooltip so forms read as label + control
// while the full rationale stays one hover away.
const visibleHintRunes = 28

// labelledText renders a form/settings label. A hint longer than
// visibleHintRunes is attached as its tooltip instead of printing a paragraph.
func labelledText(label, hint string, style s.Attr) {
	if hint != "" && utf8.RuneCountInString(hint) > visibleHintRunes {
		ui.Text(label).Style(style).Tooltip(hint)
		return
	}
	ui.Text(label).Style(style)
}

// inlineHint prints a hint line only when it is short enough to stay a phrase.
func inlineHint(hint string, attrs ...s.Attr) {
	if hint == "" || utf8.RuneCountInString(hint) > visibleHintRunes {
		return
	}
	ui.Text(hint).Style(append([]s.Attr{hintStyle}, attrs...)...)
}

// collapsibleCardStyle is the card shell of a collapsible section: the
// regular card when expanded, and a slim header-only shell (smaller vertical
// padding, no body gap) when folded.
func collapsibleCardStyle(open bool) s.Attr {
	if open {
		return s.Of(cardCol, s.Gap(space3))
	}
	return s.Of(cardCol, s.Gap(0), s.Padding(space2, space3))
}

// collapseToggle renders the compact chevron used by collapsible card headers.
// The arrow carries the open state on its own; no "collapsed, click…" line is
// needed, so the collapsed card stays a single slim header row.
func collapseToggle(open *ui.Signal[bool], label, tooltip string) {
	ui.Button(func() string {
		if open.Get() {
			return "▾"
		}
		return "▸"
	}).Label(label).Tooltip(tooltip).Style(chevronBtn).OnClick(func() {
		open.Set(!open.Peek())
	})
}

// field wraps a label, control and optional hint in a column. Long hints live
// in the label tooltip; only short ones print below the control.
func field(label string, hint string, control func()) {
	ui.Column().Style(s.Gap(space1)).Children(func() {
		labelledText(label, hint, fieldLabelStyle)
		control()
		inlineHint(hint)
	})
}

// kvRow shows a muted label and a value.
func kvRow(label, value string) {
	ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Start), s.Gap(space3)).Selectable().Children(func() {
		ui.Text(label).Style(s.Width(92), s.NoShrink(true), hintStyle)
		ui.Text(value).Style(s.Grow(1), small)
	})
}

// sidebarDividerGradient fades the single sidebar/workspace divider out at
// the top and bottom edges so the transition between the sidebar surface and
// the workspace canvas looks soft instead of like a hard border.
var sidebarDividerGradient = ui.LinearGradient{
	Angle: 180,
	Stops: []ui.GradientStop{
		{Color: s.Palette.Border.Alpha(0), At: 0},
		{Color: s.Palette.Border.Alpha(0.55), At: 0.08},
		{Color: s.Palette.Border.Alpha(0.85), At: 0.5},
		{Color: s.Palette.Border.Alpha(0.55), At: 0.92},
		{Color: s.Palette.Border.Alpha(0), At: 1},
	},
}

// sidebarDividerStyle paints that gradient on the edge that touches the
// workspace, keeping the divider as the only panel separation line.
func sidebarDividerStyle(sidebarOnRight bool) s.Attr {
	if sidebarOnRight {
		return s.Of(s.BorderWidth(0, 0, 0, 1), ui.BorderGradient(sidebarDividerGradient))
	}
	return s.Of(s.BorderWidth(0, 1, 0, 0), ui.BorderGradient(sidebarDividerGradient))
}

// hDivider and vDivider intentionally add no divider lines: section
// hierarchy comes from spacing and surface tints so detail pages read as one
// unified surface without stacked panel borders.
func hDivider() {}

func vDivider() {}

// errorBanner shows a red-tinted message box.
func errorBanner(text func() string) {
	ui.Show(func() bool { return text() != "" }, func() {
		ui.Box().Style(
			s.Width(s.Fill), s.Padding(space2, space3), s.Radius(radiusMd),
			s.Background(s.Palette.Danger.Alpha(0.10)),
			s.BorderWidth(1), s.BorderColor(s.Palette.Danger.Alpha(0.35)),
		).Children(func() {
			ui.Text(text).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Danger), s.LineHeight(1.5))
		})
	})
}

// toneColor maps a semantic tone name to a palette color.
func toneColor(tone string) s.Color {
	switch tone {
	case "accent":
		return s.Palette.Accent
	case "success":
		return s.Palette.Success
	case "danger":
		return s.Palette.Danger
	case "warning":
		return s.Palette.Warning
	default:
		return s.Palette.BorderStrong
	}
}

// toneDot renders a tiny semantic dot, used in inspector section headers.
func toneDot(tone string) {
	ui.Box().Style(
		s.Width(6), s.Height(6), s.NoShrink(true), s.Radius(radiusSm),
		s.Background(toneColor(tone)),
	)
}

// connectionDotColor picks the sidebar connection status dot color. A
// connected cluster is always green regardless of its environment color;
// production environment warnings stay in the top guard border and the
// environment badge, never on the connection health dot. Transitional and
// error states keep their status color so failures stay visible.
func connectionDotColor(status, _ string) string {
	switch status {
	case "connected":
		return "success"
	case "connecting":
		return "warning"
	case "error":
		return "danger"
	default:
		return "muted"
	}
}

// statusDot renders a colored dot following a profile's connection state.
func statusDot(status func() string, envHex string) {
	ui.Box().Style(
		s.Width(8), s.Height(8), s.NoShrink(true), s.Radius(radiusSm),
		s.Dynamic(func() s.Attr {
			tone := connectionDotColor(status(), envHex)
			switch tone {
			case "success":
				return s.Background(s.Palette.Success)
			case "warning":
				return s.Background(s.Palette.Warning)
			case "danger":
				return s.Background(s.Palette.Danger)
			case "muted":
				return s.Background(s.Palette.BorderStrong)
			default:
				return s.Background(s.Hex(tone))
			}
		}),
	).Label(tr("连接状态"))
}

// pill renders a small rounded tag.
func pill(text string, tone string) ui.Element {
	base := s.Of(s.Padding(space0, space2), s.Radius(radiusSm), s.FontSize(fs(fontCaption)), s.FontWeight(s.Medium), s.NoWrap(true),
		s.Background(s.Palette.SurfaceHover), s.TextColor(s.Palette.TextMuted))
	switch tone {
	case "accent":
		base = s.Of(base, s.Background(s.Palette.Accent.Alpha(0.14)), s.TextColor(s.Palette.Accent))
	case "success":
		base = s.Of(base, s.Background(s.Palette.Success.Alpha(0.14)), s.TextColor(s.Palette.Success))
	case "danger":
		base = s.Of(base, s.Background(s.Palette.Danger.Alpha(0.14)), s.TextColor(s.Palette.Danger))
	case "warning":
		base = s.Of(base, s.Background(s.Palette.Warning.Alpha(0.16)), s.TextColor(s.Palette.Warning))
	}
	return ui.Text(text).Style(base)
}

// envLabel returns the short display label of a connection environment.
func envLabel(env string) string {
	switch kafka.NormalizeEnv(env) {
	case kafka.EnvProd:
		return tr("生产")
	case kafka.EnvStaging:
		return tr("预发")
	case kafka.EnvTest:
		return tr("测试")
	default:
		return tr("开发")
	}
}

// envTone maps an environment to the restrained badge tone.
func envTone(env string) string {
	switch kafka.NormalizeEnv(env) {
	case kafka.EnvProd:
		return "danger"
	case kafka.EnvStaging:
		return "warning"
	case kafka.EnvTest:
		return "accent"
	default:
		return ""
	}
}

// envBadge renders the environment tag pill of a connection.
func compactPill(text, tone string) {
	base := s.Of(s.Padding(0, space1), s.Radius(radiusSm), s.FontSize(fs(fontCaption)), s.FontWeight(s.Medium), s.NoWrap(true),
		s.Background(s.Palette.SurfaceHover), s.TextColor(s.Palette.TextMuted))
	switch tone {
	case "accent":
		base = s.Of(base, s.Background(s.Palette.Accent.Alpha(0.14)), s.TextColor(s.Palette.Accent))
	case "success":
		base = s.Of(base, s.Background(s.Palette.Success.Alpha(0.14)), s.TextColor(s.Palette.Success))
	case "danger":
		base = s.Of(base, s.Background(s.Palette.Danger.Alpha(0.14)), s.TextColor(s.Palette.Danger))
	case "warning":
		base = s.Of(base, s.Background(s.Palette.Warning.Alpha(0.16)), s.TextColor(s.Palette.Warning))
	}
	ui.Text(text).Style(base)
}

func envBadge(p kafka.ClusterProfile) {
	compactPill(envLabel(p.Env), envTone(p.Env))
}

// envColorLabel returns the localized label of a top-border warning color.
func envColorLabel(v string) string {
	switch kafka.NormalizeEnvColor(v) {
	case "red":
		return tr("红色警戒")
	case "orange":
		return tr("橙色警戒")
	case "yellow":
		return tr("黄色提醒")
	case "green":
		return tr("绿色安全")
	case "blue":
		return tr("蓝色标识")
	case "purple":
		return tr("紫色标识")
	case "gray":
		return tr("灰色标识")
	default:
		return tr("环境默认")
	}
}

// readOnlyBadge renders the read-only lock pill.
func readOnlyBadge() {
	compactPill(tr("只读"), "warning")
}

// writableBadge renders the neutral write-access pill shown for connections
// without read-only protection. Danger red stays reserved for production and
// destructive actions instead of competing with this routine state badge.
func writableBadge() {
	compactPill(tr("可写"), "")
}

// prodConfirmField renders the typed confirmation field required for
// high-risk operations on production connections. A copy button puts the
// exact resource name on the clipboard so long names can be pasted with the
// platform paste shortcut instead of typed by hand.
func prodConfirmField(input *ui.Signal[string], resourceLabel, want string) {
	copiedNote := ui.NewSignal("")
	ui.Column().Style(s.Gap(space1), s.Padding(space2, space3), s.Radius(radiusMd), s.Background(s.Palette.Danger.Alpha(0.1))).Children(func() {
		ui.Row().Style(s.Gap(space2), s.Align(s.Center)).Children(func() {
			ui.Text(fmt.Sprintf(tr("生产环境高危操作：请输入 %s “%s” 以确认。"), resourceLabel, want)).
				Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Danger), s.Width(s.Fill)).Selectable()
			ui.Button(tr("复制资源名")).Style(secondaryBtn).OnClick(func() {
				ui.Current().Clipboard().SetText(want)
				copiedNote.Set(trf("已复制到剪贴板，可在下方粘贴（%s）", pasteShortcutLabel()))
			})
		})
		ui.Textf("%s", copiedNote).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Success))
		ui.TextInput(input).Placeholder(want).Label(tr("输入资源名确认")).Style(s.Width(s.Fill))
	})
}

// typedConfirmOK reports whether the typed resource name matches the target.
func typedConfirmOK(input *ui.Signal[string], want string) bool {
	return strings.TrimSpace(input.Get()) == want
}

// deleteConfirmWord returns the word the user must type to confirm a delete
// action. Unlike the production resource-name gate, this applies to every
// connection environment (dev / test / staging / prod).
func deleteConfirmWord() string { return tr("确认") }

// deleteConfirmField renders the mandatory manual confirmation input for
// destructive delete actions (Topic / consumer group) in non-production
// environments. The target resource name is shown as selectable text with a
// one-click copy button so long names never need to be retyped manually.
func deleteConfirmField(input *ui.Signal[string], resourceLabel, want string) {
	confirmWord := deleteConfirmWord()
	copiedNote := ui.NewSignal("")
	ui.Column().Style(s.Gap(space1), s.Padding(space2, space3), s.Radius(radiusMd), s.Background(s.Palette.Danger.Alpha(0.1))).Children(func() {
		ui.Row().Style(s.Gap(space2), s.Align(s.Center)).Children(func() {
			ui.Text(fmt.Sprintf("%s：%s", resourceLabel, want)).
				Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.Width(s.Fill)).Selectable()
			ui.Button(tr("复制资源名")).Style(secondaryBtn).OnClick(func() {
				ui.Current().Clipboard().SetText(want)
				copiedNote.Set(trf("已复制到剪贴板，可在下方粘贴（%s）", pasteShortcutLabel()))
			})
		})
		ui.Textf("%s", copiedNote).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Success))
		ui.Text(fmt.Sprintf(tr("删除操作不可恢复：请输入“%s”以继续。"), confirmWord)).
			Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Danger))
		ui.TextInput(input).Placeholder(confirmWord).Label(tr("输入确认以删除")).Style(s.Width(s.Fill))
	})
}

// deleteConfirmOK reports whether the delete confirmation word was typed.
func deleteConfirmOK(input *ui.Signal[string]) bool {
	return strings.TrimSpace(input.Get()) == deleteConfirmWord()
}

// sidebarScrollbarStyle returns the sidebar tree's scrollbar look: a VS
// Code-style bar — wider than the default 6 DIP thumb so long topic / group
// lists can be grabbed without aiming, square and flush with its track, with
// a subtle track and darker hover / drag states.
const sidebarScrollbarTrackWidth float32 = 14

func sidebarScrollbarStyle() ui.ScrollbarStyle {
	thumb := s.Palette.Scrollbar
	return ui.ScrollbarStyle{
		TrackWidth: sidebarScrollbarTrackWidth, ThumbWidth: 10, Radius: 5, MinLength: 40,
		Track:  thumb.Alpha(0.12),
		Thumb:  thumb.Alpha(0.75),
		Hover:  thumb,
		Active: thumb,
	}
}

// lagDeltaTone maps a lag delta to a semantic tone: a growing backlog is a
// warning, a shrinking one is good news.
func lagDeltaTone(delta int64) string {
	switch {
	case delta > 0:
		return "warning"
	case delta < 0:
		return "success"
	default:
		return ""
	}
}

// discoveryLabel renders the sidebar badge for a profile's discovery mode.
func discoveryLabel(p kafka.ClusterProfile) string {
	zk := p.UsesZKDiscovery()
	direct := p.UsesBootstrap()
	switch {
	case zk && direct:
		return tr("直连 + ZK ") + kafka.ChrootDisplay(p.ZKChroot)
	case zk:
		return "ZK " + kafka.ChrootDisplay(p.ZKChroot)
	default:
		return tr("直连")
	}
}

// securityShort renders a compact security badge.
func securityShort(protocol string) string {
	switch protocol {
	case kafka.SecuritySASLSSL:
		return "SASL_SSL"
	case kafka.SecuritySASLPlaintext:
		return "SASL_PLAINTEXT"
	default:
		return "PLAINTEXT"
	}
}

func formatCount(n int64) string {
	if n < 0 {
		return "-"
	}
	if n < 1000 {
		return fmt.Sprintf("%d", n)
	}
	if n < 1_000_000 {
		return fmt.Sprintf("%.1fK", float64(n)/1000)
	}
	if n < 1_000_000_000 {
		return fmt.Sprintf("%.1fM", float64(n)/1_000_000)
	}
	return fmt.Sprintf("%.1fB", float64(n)/1_000_000_000)
}

// messageTimeMode holds the active timestamp display mode ("local", "utc"
// or "raw"). Views render timestamps deep inside tables, so the mode lives
// in an atomic value updated whenever preferences are loaded or saved.
var messageTimeMode atomic.Value

// timeLocation holds the selected IANA time zone used when the display mode
// is "local". It is updated whenever preferences are loaded or saved.
var timeLocation atomic.Value

func init() {
	messageTimeMode.Store("local")
	timeLocation.Store(time.Local)
}

func setMessageTimeMode(mode string) {
	switch mode {
	case "utc", "raw":
		messageTimeMode.Store(mode)
	default:
		messageTimeMode.Store("local")
	}
}

// setMessageTimeLocation installs the display time zone (nil = system local).
func setMessageTimeLocation(loc *time.Location) {
	if loc == nil {
		loc = time.Local
	}
	timeLocation.Store(loc)
}

// loadTimeZone resolves an IANA zone name, falling back to the system local
// zone when empty or unknown.
func loadTimeZone(name string) *time.Location {
	if strings.TrimSpace(name) == "" {
		return time.Local
	}
	if loc, err := time.LoadLocation(name); err == nil {
		return loc
	}
	return time.Local
}

func currentTimeLocation() *time.Location {
	if loc, ok := timeLocation.Load().(*time.Location); ok && loc != nil {
		return loc
	}
	return time.Local
}

func formatTime(ms int64) string {
	if ms <= 0 {
		return "-"
	}
	mode, _ := messageTimeMode.Load().(string)
	switch mode {
	case "raw":
		return strconv.FormatInt(ms, 10)
	case "utc":
		return time.UnixMilli(ms).UTC().Format("2006-01-02 15:04:05.000") + " UTC"
	default:
		return time.UnixMilli(ms).In(currentTimeLocation()).Format("2006-01-02 15:04:05.000")
	}
}

func joinInts(v []int32) string {
	parts := make([]string, len(v))
	for i, n := range v {
		parts[i] = fmt.Sprintf("%d", n)
	}
	return strings.Join(parts, ",")
}

func atoiDefault(sv string, def int) int {
	var n int
	if _, err := fmt.Sscanf(strings.TrimSpace(sv), "%d", &n); err != nil {
		return def
	}
	return n
}
