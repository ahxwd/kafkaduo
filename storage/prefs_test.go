// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package storage

import "testing"

func TestPreferencesEffectiveNewOptions(t *testing.T) {
	var p Preferences
	if got := p.EffectiveMessageTimeMode(); got != "local" {
		t.Errorf("default time mode = %q, want local", got)
	}
	if got := p.EffectiveDefaultTopicPartitions(); got != DefaultTopicPartitions {
		t.Errorf("default partitions = %d, want %d", got, DefaultTopicPartitions)
	}
	if got := p.EffectiveDefaultTopicReplicas(); got != DefaultTopicReplicas {
		t.Errorf("default replicas = %d, want %d", got, DefaultTopicReplicas)
	}
	if got := p.EffectiveLagWarnThreshold(); got != DefaultLagWarnThreshold {
		t.Errorf("default lag threshold = %d, want %d", got, DefaultLagWarnThreshold)
	}

	p.MessageTimeMode = "utc"
	p.DefaultTopicPartitions = 12
	p.DefaultTopicReplicas = 3
	p.LagWarnThreshold = 50
	if p.EffectiveMessageTimeMode() != "utc" || p.EffectiveDefaultTopicPartitions() != 12 ||
		p.EffectiveDefaultTopicReplicas() != 3 || p.EffectiveLagWarnThreshold() != 50 {
		t.Errorf("explicit prefs not respected: %+v", p)
	}

	p.DefaultTopicPartitions = 9999
	p.DefaultTopicReplicas = 999
	if got := p.EffectiveDefaultTopicPartitions(); got != 4096 {
		t.Errorf("clamped partitions = %d, want 4096", got)
	}
	if got := p.EffectiveDefaultTopicReplicas(); got != 64 {
		t.Errorf("clamped replicas = %d, want 64", got)
	}
	p.MessageTimeMode = "weird"
	if got := p.EffectiveMessageTimeMode(); got != "local" {
		t.Errorf("unknown time mode = %q, want local", got)
	}
}

func TestPreferencesEffectiveDisplayOptions(t *testing.T) {
	var p Preferences
	if got := p.EffectiveSidebarPosition(); got != "left" {
		t.Errorf("default sidebar position = %q, want left", got)
	}
	if got := p.EffectiveFontScale(); got != DefaultFontScale {
		t.Errorf("default font scale = %v, want %v", got, DefaultFontScale)
	}
	if got := p.EffectiveZoom(); got != DefaultZoom {
		t.Errorf("default zoom = %v, want %v", got, DefaultZoom)
	}
	if got := p.EffectiveWindowOpacity(); got != DefaultWindowOpacity {
		t.Errorf("default opacity = %v, want %v", got, DefaultWindowOpacity)
	}

	p.SidebarPosition = "right"
	p.FontScale = 1.2
	p.Zoom = 1.25
	p.WindowOpacity = 0.9
	if p.EffectiveSidebarPosition() != "right" || p.EffectiveFontScale() != 1.2 ||
		p.EffectiveZoom() != 1.25 || p.EffectiveWindowOpacity() != 0.9 {
		t.Errorf("explicit display prefs not respected: %+v", p)
	}

	p.SidebarPosition = "top"
	p.FontScale = 5
	p.Zoom = 0.1
	p.WindowOpacity = 0.1
	if got := p.EffectiveSidebarPosition(); got != "left" {
		t.Errorf("unknown sidebar position = %q, want left", got)
	}
	if got := p.EffectiveFontScale(); got != MaxFontScale {
		t.Errorf("clamped font scale = %v, want %v", got, MaxFontScale)
	}
	if got := p.EffectiveZoom(); got != MinZoom {
		t.Errorf("clamped zoom = %v, want %v", got, MinZoom)
	}
	if got := p.EffectiveWindowOpacity(); got != MinWindowOpacity {
		t.Errorf("clamped opacity = %v, want %v", got, MinWindowOpacity)
	}
}

func TestPreferencesEffectiveLogRetention(t *testing.T) {
	var p Preferences
	if got := p.EffectiveLogRetentionDays(); got != DefaultLogRetentionDays {
		t.Errorf("default log retention = %d, want %d", got, DefaultLogRetentionDays)
	}
	p.LogRetentionDays = 30
	if got := p.EffectiveLogRetentionDays(); got != 30 {
		t.Errorf("explicit log retention = %d, want 30", got)
	}
	p.LogRetentionDays = -1
	if got := p.EffectiveLogRetentionDays(); got != DefaultLogRetentionDays {
		t.Errorf("invalid log retention = %d, want %d", got, DefaultLogRetentionDays)
	}
	p.LogRetentionDays = 999
	if got := p.EffectiveLogRetentionDays(); got != MaxLogRetentionDays {
		t.Errorf("clamped log retention = %d, want %d", got, MaxLogRetentionDays)
	}
}
