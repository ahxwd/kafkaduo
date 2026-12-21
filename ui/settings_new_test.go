// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// TestWindowTitleBarHostsSettingsAndSidebarToggle verifies that the settings
// button and the sidebar collapse/expand toggle live in the custom title bar,
// so both stay reachable while the sidebar is collapsed.
func TestWindowTitleBarHostsSettingsAndSidebarToggle(t *testing.T) {
	st := newTestState(t, sampleProfile())
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("收起侧边栏"); err != nil {
		t.Fatalf("collapse sidebar from title bar: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.Prefs.Peek().SidebarCollapsed {
		t.Fatal("sidebar collapse not persisted")
	}
	if tt.HasText("搜索连接") {
		t.Errorf("sidebar still visible after collapse; texts=%q", tt.Texts())
	}
	// Settings stays in the title bar and still opens while collapsed.
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings while collapsed: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("外观") || !tt.HasText("保存设置") {
		t.Fatalf("settings dialog did not open while collapsed; texts=%q", tt.Texts())
	}
	if err := tt.Click("关闭"); err != nil {
		t.Fatalf("close settings: %v", err)
	}
	tt.Frame()
	if err := tt.Click("展开侧边栏"); err != nil {
		t.Fatalf("expand sidebar from title bar: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if st.Prefs.Peek().SidebarCollapsed {
		t.Fatal("sidebar expand not persisted")
	}
	if !tt.HasText("搜索连接") {
		t.Errorf("sidebar not restored; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestSettingsCategorizedNewOptionsPersist exercises the new categorized
// settings dialog and the added configurable options: hiding internal topics,
// create-topic defaults, message time format and the lag highlight threshold.
func TestSettingsCategorizedNewOptionsPersist(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{
		{Name: "orders", PartitionCount: 1},
		{Name: "__consumer_offsets", PartitionCount: 50, Internal: true},
	})
	st.TopicsProfile.Set(p.ID)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(func() {
		setMessageTimeMode("local")
		tt.Close()
	})
	tt.Frame()
	if !tt.HasText("__consumer_offsets") || !tt.HasText("orders") {
		t.Fatalf("expected internal and business topics in sidebar; texts=%q", tt.Texts())
	}

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	// General: hide internal topics. Create-topic defaults moved to Topics.
	if err := tt.Click("通用"); err != nil {
		t.Fatalf("open general category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "侧边栏隐藏内部 Topic（如 __consumer_offsets）")
	if err := tt.Click("侧边栏隐藏内部 Topic（如 __consumer_offsets）"); err != nil {
		t.Fatalf("toggle hide internal: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("消费者与 Topics"); err != nil {
		t.Fatalf("open topics category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "默认分区数")
	if err := tt.Click("默认分区数"); err != nil {
		t.Fatalf("focus default partitions: %v (texts=%q)", err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("6")
	if err := tt.Click("默认副本因子"); err != nil {
		t.Fatalf("focus default replicas: %v (texts=%q)", err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("2")

	// Message browsing: raw millisecond timestamps.
	if err := tt.Click("消息浏览"); err != nil {
		t.Fatalf("open message browsing category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("消息时间显示"); err != nil {
		t.Fatalf("open time display select: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("原始毫秒时间戳"); err != nil {
		t.Fatalf("choose raw time mode: %v (texts=%q)", err, tt.Texts())
	}

	// Consumers: lag highlight threshold.
	if err := tt.Click("消费者与 Topics"); err != nil {
		t.Fatalf("open consumer category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "Lag 高亮阈值")
	if err := tt.Click("Lag 高亮阈值"); err != nil {
		t.Fatalf("focus lag threshold: %v (texts=%q)", err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("5")
	tt.Frame()

	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	waitFor(t, tt, "prefs saved", func() bool { return st.Prefs.Peek().HideInternalTopics })
	if tt.HasText("__consumer_offsets") {
		t.Errorf("internal topic still shown after enabling hide; texts=%q", tt.Texts())
	}
	if !tt.HasText("orders") {
		t.Errorf("business topic missing after filtering internal topics; texts=%q", tt.Texts())
	}
	if got := formatTime(1234567890123); got != "1234567890123" {
		t.Errorf("formatTime raw = %q", got)
	}

	prefs := st.Prefs.Peek()
	if !prefs.HideInternalTopics || prefs.DefaultTopicPartitions != 6 || prefs.DefaultTopicReplicas != 2 ||
		prefs.EffectiveMessageTimeMode() != "raw" || prefs.LagWarnThreshold != 5 {
		t.Fatalf("prefs not updated: %+v", prefs)
	}
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	lp := loaded.Preferences
	if !lp.HideInternalTopics || lp.DefaultTopicPartitions != 6 || lp.DefaultTopicReplicas != 2 ||
		lp.MessageTimeMode != "raw" || lp.LagWarnThreshold != 5 {
		t.Errorf("prefs not persisted: %+v", lp)
	}
	checkClean(t, tt)
}
