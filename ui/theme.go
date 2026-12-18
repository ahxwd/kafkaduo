// Package uiapp holds KafkaDuo's MyGo native UI views. The package is named
// uiapp so that it can import the toolkit's package ui without aliasing.
package uiapp

import (
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// Design tokens. A compact 4/8/12/16 spacing scale and a 4/6/8 radius scale
// keep every view on the same rhythm; the surface/border bundles below build
// the hierarchy from quiet canvas (Background) to raised card (Surface) to
// interactive feedback (SurfaceHover / SurfacePressed).
const (
	space1 float32 = 4
	space2 float32 = 8
	space3 float32 = 12
	space4 float32 = 16

	radiusSm float32 = 4
	radiusMd float32 = 6
	radiusLg float32 = 8
)

// Shared style bundles. Later attributes win, so these compose by listing.
// rebuildStyles fills them in and runs again whenever the font size setting
// changes, so every font size is multiplied by fs.
var (
	fillCol           s.Attr
	sidebarBox        s.Attr
	mainBox           s.Attr
	sidebarHeader     s.Attr
	sectionHeader     s.Attr
	sectionTitle      s.Attr
	groupLabelStyle   s.Attr
	toolbarGroupLabel s.Attr
	topBar            s.Attr
	tabBar            s.Attr
	statusBar         s.Attr
	cardCol           s.Attr
	tableBox          s.Attr
	insetBox          s.Attr
	muted             s.Attr
	small             s.Attr
	tiny              s.Attr
	bold              s.Attr
	rowSelected       s.Attr
	clickRow          s.Attr
	smallBtn          s.Attr
	iconBtn           s.Attr
	sidebarIconBtn    s.Attr
	titleBarIconBtn   s.Attr
	compactActionBtn  s.Attr
	ghostBtn          s.Attr
	dangerBtn         s.Attr
	primaryDanger     s.Attr
	fieldLabelStyle   s.Attr
	hintStyle         s.Attr
	monoStyle         s.Attr
	tabChip           s.Attr
	tabChipActive     s.Attr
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
		s.BorderWidth(0, 1, 0, 0), s.BorderColor(s.Palette.Border),
	)
	mainBox = s.Of(s.Width(s.Fill), s.Height(s.Fill), s.Direction(s.Vertical), s.Background(s.Palette.Background))

	sidebarHeader = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2),
		s.Padding(space3, space3), s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border),
	)
	sectionHeader = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
		s.Padding(space3, space3, space1, space3),
	)
	sectionTitle = s.Of(s.FontSize(fs(11)), s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted), s.LetterSpacing(0.5))
	groupLabelStyle = s.Of(
		s.FontSize(fs(11)), s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted),
		s.LetterSpacing(0.3), s.NoShrink(true),
	)
	// toolbarGroupLabel is a fixed-width group heading so stacked toolbar rows
	// (拉取控制 / 过滤与导出) align their controls on the same vertical line.
	toolbarGroupLabel = s.Of(
		s.FontSize(fs(11)), s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted),
		s.LetterSpacing(0.3), s.Width(76), s.NoShrink(true),
	)

	// The top context bar and tab strip are deliberately slim: chrome stays
	// quiet so the data area gets the vertical space.
	topBar = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2),
		s.Padding(space1, space4), s.MinHeight(40),
		s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border),
		s.Background(s.Palette.Background),
	)
	tabBar = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
		s.Padding(space1, space3), s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border),
		s.Background(s.Palette.Surface),
	)
	statusBar = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space3),
		s.Padding(0, space4), s.Height(26),
		s.BorderWidth(1, 0, 0, 0), s.BorderColor(s.Palette.Border),
		s.Background(s.Palette.Surface),
	)

	// Surfaces: Background is the quiet canvas, Surface is the raised card,
	// and tableBox / insetBox sit inside cards for tables and code previews.
	cardCol = s.Of(
		s.Width(s.Fill), s.Direction(s.Vertical), s.Gap(space2),
		s.Padding(space3), s.Radius(radiusLg),
		s.Background(s.Palette.Surface),
		s.BorderWidth(1), s.BorderColor(s.Palette.Border),
	)
	tableBox = s.Of(
		s.BorderWidth(1), s.BorderColor(s.Palette.Border), s.Radius(radiusMd),
		s.Background(s.Palette.Surface), s.Overflow(s.Clip),
	)
	insetBox = s.Of(
		s.Width(s.Fill), s.Padding(space2, space3), s.Radius(radiusMd),
		s.Background(s.Palette.Background),
		s.BorderWidth(1), s.BorderColor(s.Palette.Border),
	)

	muted = s.TextColor(s.Palette.TextMuted)
	small = s.FontSize(fs(12))
	tiny = s.FontSize(fs(11))
	bold = s.FontWeight(s.Semibold)

	// rowSelected marks the active connection with the theme's own pressed
	// surface plus a hairline strong border instead of the blue Selection
	// overlay, so the selected row stays in the same tonal family as the
	// sidebar chrome.
	rowSelected = s.Of(
		s.Background(s.Palette.SurfacePressed),
		s.BorderColor(s.Palette.BorderStrong.Alpha(0.55)),
		s.Hover(s.Background(s.Palette.SurfacePressed)),
	)

	clickRow = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
		s.Padding(3, space2), s.Radius(radiusSm),
		s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)),
	)

	smallBtn = s.Of(s.Padding(4, 10), s.FontSize(fs(12)), s.Radius(radiusMd), s.MinHeight(26), s.NoShrink(true))
	iconBtn = s.Of(
		s.Padding(2, 6), s.FontSize(fs(12)), s.Radius(radiusSm), s.MinWidth(0), s.MinHeight(22),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfaceHover), s.TextColor(s.Palette.Text)),
	)
	// sidebarIconBtn is a comfortable 28×28 hit target for the sidebar tree
	// controls (expander, refresh, create, more) with a larger glyph.
	sidebarIconBtn = s.Of(
		s.Width(28), s.Height(28), s.MinWidth(28), s.MinHeight(28), s.Padding(0),
		s.FontSize(fs(16)), s.FontWeight(s.Medium), s.LineHeight(1), s.Radius(radiusMd),
		s.Align(s.Center), s.Justify(s.Center), s.NoShrink(true),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfacePressed), s.TextColor(s.Palette.Text)),
	)
	// titleBarIconBtn is the compact icon-only button used in the window
	// title bar (settings, sidebar toggle).
	titleBarIconBtn = s.Of(
		s.Width(30), s.Height(28), s.MinWidth(30), s.MinHeight(28), s.Padding(0),
		s.Radius(radiusMd), s.Align(s.Center), s.Justify(s.Center), s.NoShrink(true),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfaceHover), s.TextColor(s.Palette.Text)),
	)
	// compactActionBtn is the small inline action on a sidebar connection row
	// (connect / reconnect / disconnect).
	compactActionBtn = s.Of(
		s.Padding(1, 5), s.FontSize(fs(10)), s.Radius(radiusSm), s.MinWidth(0), s.MinHeight(20),
		s.NoShrink(true), s.NoWrap(true),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfacePressed), s.TextColor(s.Palette.Text)),
	)
	ghostBtn = s.Of(
		s.Padding(3, 7), s.FontSize(fs(11)), s.Radius(radiusSm), s.MinWidth(0), s.MinHeight(22),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.SurfaceHover), s.TextColor(s.Palette.Text)),
	)
	dangerBtn = s.Of(
		s.Padding(4, 10), s.FontSize(fs(12)), s.Radius(radiusMd), s.MinHeight(26), s.NoShrink(true),
		s.Background(s.Transparent), s.BorderWidth(0), s.TextColor(s.Palette.TextMuted),
		s.Hover(s.Background(s.Palette.Danger.Alpha(0.12)), s.TextColor(s.Palette.Danger)),
	)
	primaryDanger = s.Of(
		s.Padding(5, 14), s.FontSize(fs(12)), s.Radius(radiusMd), s.MinHeight(28),
		s.Background(s.Palette.Danger), s.TextColor(s.Palette.AccentText),
		s.Hover(s.Background(s.Palette.Danger)),
	)

	fieldLabelStyle = s.Of(s.FontSize(fs(11)), s.FontWeight(s.Medium), s.TextColor(s.Palette.TextMuted))
	hintStyle = s.Of(s.FontSize(fs(11)), s.TextColor(s.Palette.TextMuted))
	monoStyle = s.Of(s.FontSize(fs(12)), s.LineHeight(1.65))

	tabChip = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
		s.Padding(4, 10), s.Radius(radiusMd),
		s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
		s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)),
	)
	tabChipActive = s.Of(
		s.Background(s.Palette.Accent.Alpha(0.12)),
		s.BorderColor(s.Palette.Accent.Alpha(0.45)),
		s.TextColor(s.Palette.Accent),
	)
}

// field wraps a label, control and optional hint in a column.
func field(label string, hint string, control func()) {
	ui.Column().Style(s.Gap(space1)).Children(func() {
		ui.Text(label).Style(fieldLabelStyle)
		control()
		if hint != "" {
			ui.Text(hint).Style(hintStyle)
		}
	})
}

// kvRow shows a muted label and a value.
func kvRow(label, value string) {
	ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Start), s.Gap(10)).Selectable().Children(func() {
		ui.Text(label).Style(s.Width(92), s.NoShrink(true), hintStyle)
		ui.Text(value).Style(s.Grow(1), small)
	})
}

// hDivider renders a hairline divider between toolbar groups.
func hDivider() {
	ui.Box().Style(s.Width(s.Fill), s.Height(1), s.Background(s.Palette.Border))
}

// vDivider renders a short vertical separator inside a toolbar row.
func vDivider() {
	ui.Box().Style(s.Width(1), s.Height(14), s.NoShrink(true), s.Background(s.Palette.Border))
}

// errorBanner shows a red-tinted message box.
func errorBanner(text func() string) {
	ui.Show(func() bool { return text() != "" }, func() {
		ui.Box().Style(
			s.Width(s.Fill), s.Padding(space2, space3), s.Radius(radiusMd),
			s.Background(s.Palette.Danger.Alpha(0.10)),
			s.BorderWidth(1), s.BorderColor(s.Palette.Danger.Alpha(0.35)),
		).Children(func() {
			ui.Text(text).Style(s.FontSize(fs(12)), s.TextColor(s.Palette.Danger), s.LineHeight(1.5))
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
		s.Width(6), s.Height(6), s.NoShrink(true), s.Radius(3),
		s.Background(toneColor(tone)),
	)
}

// statusDot renders a colored dot following a profile's connection state.
func statusDot(status func() string) {
	ui.Box().Style(
		s.Width(8), s.Height(8), s.NoShrink(true), s.Radius(4),
		s.Dynamic(func() s.Attr {
			switch status() {
			case "connected":
				return s.Background(s.Palette.Success)
			case "connecting":
				return s.Background(s.Palette.Warning)
			case "error":
				return s.Background(s.Palette.Danger)
			default:
				return s.Background(s.Palette.BorderStrong)
			}
		}),
	)
}

// pill renders a small rounded tag.
func pill(text string, tone string) {
	base := s.Of(s.Padding(1, 6), s.Radius(radiusSm), s.FontSize(fs(10)), s.FontWeight(s.Medium), s.NoWrap(true),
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

func init() {
	messageTimeMode.Store("local")
}

func setMessageTimeMode(mode string) {
	switch mode {
	case "utc", "raw":
		messageTimeMode.Store(mode)
	default:
		messageTimeMode.Store("local")
	}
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
		return time.UnixMilli(ms).Format("2006-01-02 15:04:05.000")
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
