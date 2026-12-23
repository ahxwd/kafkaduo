// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"time"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// heartbeatTone maps a heartbeat trend to a semantic tone.
func heartbeatTone(trend string) string {
	switch trend {
	case kafka.HeartbeatCatchingUp:
		return "success"
	case kafka.HeartbeatSlowing:
		return "warning"
	case kafka.HeartbeatStalled:
		return "danger"
	case kafka.HeartbeatStable:
		return "accent"
	default:
		return ""
	}
}

// heartbeatTrendLabel localizes a heartbeat trend.
func heartbeatTrendLabel(trend string) string {
	switch trend {
	case kafka.HeartbeatCatchingUp:
		return tr("正在追赶：Lag 下降")
	case kafka.HeartbeatSlowing:
		return tr("正在变慢：Lag 上升")
	case kafka.HeartbeatStalled:
		return tr("疑似卡死：Lag 不降且无提交进展")
	case kafka.HeartbeatStable:
		return tr("稳定：已追平或消费速率匹配")
	default:
		return tr("采样中：等待更多数据")
	}
}

// heartbeatSnapshot reads the reactive inputs (monitor window preference and
// heartbeat tick) and returns the computed heartbeat of one group. It must be
// called inside a reactive scope (Dynamic / Memo / view body).
func heartbeatSnapshot(st *state.AppState, gd *state.GroupsData, group string) kafka.GroupHeartbeat {
	if st == nil || gd == nil || gd.Heartbeat == nil || group == "" {
		return kafka.GroupHeartbeat{}
	}
	mins := st.Prefs.Get().EffectiveMonitorWindowMinutes()
	_ = gd.HeartbeatTick.Get()
	return gd.Heartbeat.Snapshot(group, time.Duration(mins)*time.Minute)
}

// lagSeries extracts total-lag values from a heartbeat snapshot.
func lagSeries(hb kafka.GroupHeartbeat) []float64 {
	out := make([]float64, 0, len(hb.Samples))
	for _, sm := range hb.Samples {
		out = append(out, float64(sm.TotalLag))
	}
	return out
}

// tpsSeries derives per-interval TPS from consecutive committed-offset
// samples. Intervals without committed offsets yield 0.
func tpsSeries(hb kafka.GroupHeartbeat) []float64 {
	if len(hb.Samples) < 2 {
		return nil
	}
	out := make([]float64, 0, len(hb.Samples)-1)
	for i := 1; i < len(hb.Samples); i++ {
		prev, cur := hb.Samples[i-1], hb.Samples[i]
		dt := float64(cur.At-prev.At) / 1000.0
		if dt <= 0 || !prev.HasCommitted || !cur.HasCommitted || cur.Committed < prev.Committed {
			out = append(out, 0)
			continue
		}
		out = append(out, float64(cur.Committed-prev.Committed)/dt)
	}
	return out
}

// drawSparkline paints a compact line chart of values inside r: a baseline,
// a soft area fill under the line and the polyline itself. Fewer than two
// values draw only the baseline.
func drawSparkline(p *ui.Painter, r ui.Rect, values []float64, color s.Color) {
	if r.W <= 0 || r.H <= 0 {
		return
	}
	p.Line(r.X, r.Y+r.H-0.5, r.X+r.W, r.Y+r.H-0.5, 1, s.Palette.Border)
	if len(values) < 2 {
		return
	}
	minV, maxV := values[0], values[0]
	for _, v := range values[1:] {
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	if maxV == minV {
		maxV = minV + 1
	}
	const pad float32 = 2
	h := r.H - 2*pad
	if h < 1 {
		h = 1
	}
	pts := make([][2]float32, len(values))
	for i, v := range values {
		x := r.X + float32(i)/float32(len(values)-1)*r.W
		y := r.Y + pad + (1-float32((v-minV)/(maxV-minV)))*h
		pts[i] = [2]float32{x, y}
	}
	path := &ui.Path{}
	path.MoveTo(pts[0][0], r.Y+r.H)
	for _, pt := range pts {
		path.LineTo(pt[0], pt[1])
	}
	path.LineTo(pts[len(pts)-1][0], r.Y+r.H)
	path.Close()
	p.FillPath(path, color.Alpha(0.14))
	p.StrokePolyline(pts, 1.5, color)
	last := pts[len(pts)-1]
	p.Fill(ui.Rect{X: last[0] - 2, Y: last[1] - 2, W: 4, H: 4}, color, 2)
}

// heartbeatChart renders one labelled mini chart (title, latest value and a
// sparkline box). The column grows to share its row so both charts fill the
// workspace width instead of sitting at a fixed narrow size.
func heartbeatChart(title, value string, values []float64, color s.Color) {
	ui.Column().Style(s.Gap(space0), s.Grow(1), s.MinWidth(220)).Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space1)).Children(func() {
			ui.Text(title).Style(fieldLabelStyle, s.NoWrap(true))
			ui.Spacer()
			ui.Text(value).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Semibold), s.NoWrap(true))
		})
		ui.Box().Style(
			s.Width(s.Fill), s.Height(42), s.Radius(radiusSm),
			s.Background(s.Palette.Background), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
		).Draw(func(p *ui.Painter, r ui.Rect) {
			inner := ui.Rect{X: r.X + 6, Y: r.Y + 5, W: r.W - 12, H: r.H - 10}
			drawSparkline(p, inner, values, color)
		})
	})
}

// heartbeatInline renders the zero-config Lag / TPS heartbeat section inside
// the merged overview & trend card. Until at least two samples exist it
// collapses into a centered single-line empty state instead of drawing two
// blank chart boxes; once samples arrive the header splits into a left
// status column and a right metrics column with explicit spacing.
func heartbeatInline(st *state.AppState, gd *state.GroupsData, group string) {
	ui.Dynamic(func() {
		hb := heartbeatSnapshot(st, gd, group)
		mins := st.Prefs.Get().EffectiveMonitorWindowMinutes()
		tone := heartbeatTone(hb.Trend)
		if len(hb.Samples) < 2 {
			ui.Row().Style(
				s.Width(s.Fill), s.Align(s.Center), s.Justify(s.Center),
				s.Gap(space2), s.Wrap(true),
			).Children(func() {
				ui.Text(tr("Lag / TPS 心跳")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Semibold), s.NoWrap(true))
				pill(tr("采样中：等待更多数据"), "")
				ui.Text(fmt.Sprintf(tr("已记录 %d 个样本 · 最近 %d 分钟"), len(hb.Samples), mins)).Style(hintStyle).
					Tooltip(tr("刷新消费组列表或详情后积累 2 个以上样本自动绘制趋势折线"))
			})
			return
		}
		tpsText := "—"
		if hb.TPS >= 0 {
			tpsText = fmt.Sprintf(tr("%.1f 条/秒"), hb.TPS)
		}
		ui.Column().Style(s.Width(s.Fill), s.Gap(space2)).Children(func() {
			// Two-column header: title / trend / window hint on the left,
			// metrics on the right, separated by an explicit gap so the
			// hint text can never overlap the numbers.
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Start), s.Gap(space4), s.Wrap(true)).Children(func() {
				ui.Column().Style(s.Gap(space1), s.Grow(1), s.MinWidth(280)).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						ui.Text(tr("Lag / TPS 心跳")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Semibold), s.NoWrap(true))
						pill(heartbeatTrendLabel(hb.Trend), tone)
					})
					ui.Text(fmt.Sprintf(tr("最近 %d 分钟 · 样本 %d 个"), mins, len(hb.Samples))).Style(hintStyle).
						Tooltip(tr("本地内存缓存，无需 Prometheus"))
				})
				ui.Column().Style(s.Gap(space1), s.Grow(1), s.MinWidth(220), s.Align(s.End)).Children(func() {
					ui.Text(fmt.Sprintf(tr("TPS %s · Lag Δ %+d · 当前 Lag %s"), tpsText, hb.LagDelta, formatCount(hb.LatestLag))).Style(small, s.NoWrap(true))
				})
			})
			ui.Row().Style(s.Width(s.Fill), s.Gap(space3), s.Wrap(true), s.Align(s.Stretch)).Children(func() {
				heartbeatChart(tr("积压趋势（Lag）"), formatCount(hb.LatestLag), lagSeries(hb), toneColor(tone))
				heartbeatChart(tr("消费速率（TPS）"), tpsText, tpsSeries(hb), s.Palette.Accent)
			})
		})
	})
}

// heartbeatSidebarSparkline renders a tiny lag sparkline for one group in the
// sidebar tree; nothing is drawn until at least two samples exist. Horizontal
// padding keeps the line clear of the lag number next to it.
func heartbeatSidebarSparkline(st *state.AppState, gd *state.GroupsData, group string) {
	ui.Dynamic(func() {
		hb := heartbeatSnapshot(st, gd, group)
		vals := lagSeries(hb)
		if len(vals) < 2 {
			return
		}
		color := toneColor(heartbeatTone(hb.Trend))
		ui.Box().Style(s.Padding(0, space1), s.NoShrink(true)).Children(func() {
			ui.Box().Style(s.Width(42), s.Height(14), s.NoShrink(true)).Label(tr("Lag 迷你趋势")).Tooltip(tr("Lag / TPS 心跳")).Draw(func(p *ui.Painter, r ui.Rect) {
				drawSparkline(p, r, vals, color)
			})
		})
	})
}
