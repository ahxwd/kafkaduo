// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/egoist/mygo/ui"
)

// TestDesignTokensAreUsedEverywhere guards the design system: views must not
// reintroduce raw font sizes (use the font* tokens through fs or a semantic
// title bundle) or off-grid positive gaps (use space0..space5 tokens). Only
// this file defines the token values; zero gaps (flush dividers) stay legal.
// Round dots/bars and the lock-screen illustration may still use half-height
// radii where a token radius does not apply.
func TestDesignTokensAreUsedEverywhere(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	rawFont := regexp.MustCompile(`FontSize\(fs\(\d`)
	rawFS := regexp.MustCompile(`\bfs\(\d`)
	rawGap := regexp.MustCompile(`s\.Gap\([1-9]`)
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		for i, line := range strings.Split(string(data), "\n") {
			for _, re := range []*regexp.Regexp{rawFont, rawFS} {
				if re.MatchString(line) {
					t.Errorf("%s:%d uses a raw font size (%s); use a font* token or semantic title style",
						name, i+1, strings.TrimSpace(line))
				}
			}
			if rawGap.MatchString(line) {
				t.Errorf("%s:%d uses an off-grid Gap (%s); use space0..space5",
					name, i+1, strings.TrimSpace(line))
			}
		}
	}
}

// TestCollapsedCardsStayCompact verifies collapsible group cards fold into a
// slim single-line header: the toggle is the compact 22px chevron, the
// redundant "collapsed" hint copy is gone, and expanding grows the card again.
func TestCollapsedCardsStayCompact(t *testing.T) {
	st, _ := groupDynamicState(t, 3, 2)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	members, ok := tt.Find("card:members")
	if !ok {
		t.Fatalf("members card missing; texts=%q", tt.Texts())
	}
	viz, ok := tt.Find("card:group-viz")
	if !ok {
		t.Fatalf("group viz card missing; texts=%q", tt.Texts())
	}
	if members.H > 48 {
		t.Errorf("collapsed members card too tall: %.1f, want <= 48", members.H)
	}
	if viz.H > 48 {
		t.Errorf("collapsed group viz card too tall: %.1f, want <= 48", viz.H)
	}
	for _, label := range []string{"展开或收起成员", "收起或展开消费组可视化"} {
		toggle, ok := tt.Find(label)
		if !ok {
			t.Fatalf("collapse toggle %q missing; texts=%q", label, tt.Texts())
		}
		if toggle.W > 22.5 || toggle.H > 22.5 {
			t.Errorf("collapse toggle %q should be 22x22, got %+v", label, toggle)
		}
	}
	if tt.HasText("已收起，点击箭头展开成员列表") {
		t.Errorf("redundant collapsed hint copy should be removed; texts=%q", tt.Texts())
	}

	if err := tt.Click("展开或收起成员"); err != nil {
		t.Fatalf("expand members: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	membersOpen, ok := tt.Find("card:members")
	if !ok {
		t.Fatalf("expanded members card missing; texts=%q", tt.Texts())
	}
	if membersOpen.H <= members.H+24 {
		t.Errorf("expanded members card should grow: collapsed=%.1f expanded=%.1f", members.H, membersOpen.H)
	}
	if _, ok := tt.Find("消费组成员"); !ok {
		t.Errorf("member table not rendered after expanding; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestGovernanceOverviewCardHugsContent verifies the selected-connections
// overview card sizes to its rows instead of stretching to the full page
// height and leaving a large bordered empty area.
func TestGovernanceOverviewCardHugsContent(t *testing.T) {
	st := screenshotState(t, "zh-CN", "06-governance")
	openGovernance(st, &governanceRequest{
		Tab: "edit",
		IDs: []string{"conn-orders", "conn-analytics", "conn-payments", "conn-search"},
	})
	tt := ui.NewTester(func() { Root(st) }, 1440, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	card, ok := tt.Find("card:governance-overview")
	if !ok {
		t.Fatalf("governance overview card missing; texts=%q", tt.Texts())
	}
	t.Logf("governance overview card = %+v", card)
	if card.H > 260 {
		t.Errorf("governance overview card should hug its 4 rows, got height %.1f", card.H)
	}
	checkClean(t, tt)
}
