// Package uiapp holds KafkaDuo's MyGo native UI views. The package is named
// uiapp so that it can import the toolkit's package ui without aliasing.
package uiapp

import (
	"fmt"
	"strings"
	"time"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// Shared style bundles. Later attributes win, so these compose by listing.
var (
	fillCol = s.Of(s.Width(s.Fill), s.Height(s.Fill), s.Direction(s.Vertical))
	fillRow = s.Of(s.Width(s.Fill), s.Height(s.Fill), s.Direction(s.Horizontal))

	sidebarBox = s.Of(
		s.Width(s.Fill), s.Height(s.Fill), s.Direction(s.Vertical),
		s.Background(s.Palette.Surface),
		s.BorderWidth(0, 1, 0, 0), s.BorderColor(s.Palette.Border),
	)
	mainBox = s.Of(s.Width(s.Fill), s.Height(s.Fill), s.Direction(s.Vertical), s.Background(s.Palette.Background))

	sidebarHeader = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(8),
		s.Padding(12, 12), s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border),
	)
	sectionHeader = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(6),
		s.Padding(12, 10, 4, 12),
	)
	sectionTitle = s.Of(s.FontSize(11), s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted), s.LetterSpacing(0.4))

	topBar = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(8),
		s.Padding(8, 14), s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border),
		s.Background(s.Palette.Background),
	)
	tabBar = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(4),
		s.Padding(6, 10), s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border),
		s.Background(s.Palette.Surface),
	)
	statusBar = s.Of(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(12),
		s.Padding(0, 14), s.Height(28),
		s.BorderWidth(1, 0, 0, 0), s.BorderColor(s.Palette.Border),
		s.Background(s.Palette.Surface),
	)

	cardBox = s.Of(
		s.Padding(12), s.Gap(8), s.Radius(8),
		s.Background(s.Palette.Surface),
		s.BorderWidth(1), s.BorderColor(s.Palette.Border),
	)
	cardCol = s.Of(s.Width(s.Fill), s.Direction(s.Vertical), s.Gap(8), s.Padding(12), s.Radius(8),
		s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border))

	muted = s.TextColor(s.Palette.TextMuted)
	small = s.FontSize(12)
	tiny  = s.FontSize(11)
	bold  = s.FontWeight(s.Semibold)

	rowBase = s.Of(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(8), s.Padding(5, 10), s.Radius(6),
		s.Hover(s.Background(s.Palette.SurfaceHover)))
	rowSelected = s.Of(s.Background(s.Palette.Selection), s.Hover(s.Background(s.Palette.Selection)))

	clickRow = s.Of(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(6), s.Padding(4, 10), s.Radius(6),
		s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)))

	smallBtn  = s.Of(s.Padding(3, 8), s.FontSize(12), s.Radius(5))
	iconBtn   = s.Of(s.Padding(2, 6), s.FontSize(12), s.Radius(4), s.MinWidth(0))
	dangerBtn = s.Of(s.Padding(3, 8), s.FontSize(12), s.Radius(5),
		s.Hover(s.TextColor(s.Palette.Danger)))
	primaryDanger = s.Of(s.Padding(4, 12), s.FontSize(12), s.Radius(5),
		s.Background(s.Palette.Danger), s.TextColor(s.Palette.AccentText),
		s.Hover(s.Background(s.Palette.Danger)))

	fieldLabelStyle = s.Of(s.FontSize(12), s.FontWeight(s.Medium), s.TextColor(s.Palette.TextMuted))
	hintStyle       = s.Of(s.FontSize(11), s.TextColor(s.Palette.TextMuted))
	monoStyle       = s.Of(s.FontSize(12))

	tabChip = s.Of(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(4), s.Padding(4, 8), s.Radius(6),
		s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border))
	tabChipActive = s.Of(s.Background(s.Palette.Accent), s.BorderColor(s.Palette.Accent), s.TextColor(s.Palette.AccentText))
)

// field wraps a label, control and optional hint in a column.
func field(label string, hint string, control func()) {
	ui.Column().Style(s.Gap(4)).Children(func() {
		ui.Text(label).Style(fieldLabelStyle)
		control()
		if hint != "" {
			ui.Text(hint).Style(hintStyle)
		}
	})
}

// kvRow shows a muted label and a value.
func kvRow(label, value string) {
	ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Start), s.Gap(10)).Children(func() {
		ui.Text(label).Style(s.Width(92), s.NoShrink(true), hintStyle)
		ui.Text(value).Style(s.Grow(1), small)
	})
}

// errorBanner shows a red-tinted message box.
func errorBanner(text func() string) {
	ui.Show(func() bool { return text() != "" }, func() {
		ui.Box().Style(
			s.Width(s.Fill), s.Padding(8, 10), s.Radius(6),
			s.Background(s.Palette.Danger.Alpha(0.12)),
			s.BorderWidth(1), s.BorderColor(s.Palette.Danger.Alpha(0.4)),
		).Children(func() {
			ui.Text(text).Style(s.FontSize(12), s.TextColor(s.Palette.Danger))
		})
	})
}

// infoBanner shows a neutral hint box.
func infoBanner(text func() string) {
	ui.Box().Style(
		s.Width(s.Fill), s.Padding(8, 10), s.Radius(6),
		s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
	).Children(func() {
		ui.Text(text).Style(s.FontSize(12), muted)
	})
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
	base := s.Of(s.Padding(1, 6), s.Radius(4), s.FontSize(10), s.NoWrap(true),
		s.Background(s.Palette.SurfaceHover), s.TextColor(s.Palette.TextMuted))
	switch tone {
	case "accent":
		base = s.Of(base, s.Background(s.Palette.Accent.Alpha(0.15)), s.TextColor(s.Palette.Accent))
	case "success":
		base = s.Of(base, s.Background(s.Palette.Success.Alpha(0.15)), s.TextColor(s.Palette.Success))
	case "danger":
		base = s.Of(base, s.Background(s.Palette.Danger.Alpha(0.15)), s.TextColor(s.Palette.Danger))
	case "warning":
		base = s.Of(base, s.Background(s.Palette.Warning.Alpha(0.18)), s.TextColor(s.Palette.Warning))
	}
	ui.Text(text).Style(base)
}

// discoveryLabel renders the sidebar badge for a profile's discovery mode.
func discoveryLabel(p kafka.ClusterProfile) string {
	if p.DiscoveryMode == kafka.DiscoveryZooKeeper {
		return "ZK " + kafka.ChrootDisplay(p.ZKChroot)
	}
	return "直连"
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

func formatTime(ms int64) string {
	if ms <= 0 {
		return "-"
	}
	return time.UnixMilli(ms).Format("2006-01-02 15:04:05.000")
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
