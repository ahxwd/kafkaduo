// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"image/color"
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// TestConnectionDotColorMergesEnvColor guards the single-dot sidebar design:
// every connected connection shows the green success dot regardless of its
// environment color (production warnings live on the guard border/badge, not
// the connection health dot). Transitional and error states keep their status
// color regardless of the environment color.
func TestConnectionDotColorMergesEnvColor(t *testing.T) {
	cases := []struct {
		name   string
		status string
		envHex string
		want   string
	}{
		{"connected test green", "connected", "#16a34a", "success"},
		{"connected prod green", "connected", "#dc2626", "success"},
		{"connected custom env green", "connected", "#f59e0b", "success"},
		{"connected no env color", "connected", "", "success"},
		{"connecting keeps warning", "connecting", "#16a34a", "warning"},
		{"error keeps danger", "error", "#16a34a", "danger"},
		{"idle keeps muted", "disconnected", "#16a34a", "muted"},
	}
	for _, tc := range cases {
		if got := connectionDotColor(tc.status, tc.envHex); got != tc.want {
			t.Errorf("%s: connectionDotColor(%q, %q) = %q, want %q", tc.name, tc.status, tc.envHex, got, tc.want)
		}
	}
}

// TestSidebarWritableBadge verifies every writable connection (production,
// staging, test or dev) shows the red 可写 warning pill in the sidebar, while
// read-only connections show 只读 instead.
func TestSidebarWritableBadge(t *testing.T) {
	for _, env := range []string{kafka.EnvProd, kafka.EnvStaging, kafka.EnvTest, kafka.EnvDev} {
		t.Run(env, func(t *testing.T) {
			p := sampleProfile()
			p.Env = env
			p.ReadOnly = false
			st := newTestState(t, p)
			tt := ui.NewTester(func() { Root(st) }, 1200, 760)
			t.Cleanup(tt.Close)
			tt.Frame()
			if !tt.HasText("可写") {
				t.Errorf("writable %s connection missing 可写 badge; texts=%q", env, tt.Texts())
			}
			if tt.HasText("只读") {
				t.Errorf("writable %s connection should not show 只读 badge", env)
			}
			checkClean(t, tt)
		})
	}
	p := sampleProfile()
	p.Env = kafka.EnvTest
	p.ReadOnly = true
	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1200, 760)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("只读") || tt.HasText("可写") {
		t.Errorf("read-only connection badges wrong: texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestConnectedProductionSidebarDotIsGreen renders a connected production
// connection and verifies its sidebar status dot is the theme success green,
// not the production environment red.
func TestConnectedProductionSidebarDotIsGreen(t *testing.T) {
	p := sampleProfile()
	p.Env = kafka.EnvProd
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tt := ui.NewTester(func() { Root(st) }, 1200, 760)
	t.Cleanup(tt.Close)
	tt.Frame()
	r, ok := tt.Find("连接状态")
	if !ok {
		t.Fatalf("sidebar status dot missing; texts=%q", tt.Texts())
	}
	got := tt.Image().RGBAAt(int(r.Center().X), int(r.Center().Y))
	want := color.RGBA{0x1a, 0x7f, 0x37, 0xff} // GitHub Light Flat Success
	if got != want {
		t.Errorf("connected production dot = %v, want success green %v (rect %+v)", got, want, r)
	}
	checkClean(t, tt)
}
