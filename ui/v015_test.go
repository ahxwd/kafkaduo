// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestConnectionDialogEnvColorPersists chooses an explicit top-border warning
// color in the connection dialog and verifies it is saved on the profile.
func TestConnectionDialogEnvColorPersists(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("new connection: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("连接名称"); err != nil {
		t.Fatalf("focus name: %v", err)
	}
	tt.Type("测试集群-绿框")
	if err := tt.Click("bootstrap.servers"); err != nil {
		t.Fatalf("focus bootstrap: %v", err)
	}
	tt.Type("10.0.0.2:9092")
	tt.Frame()
	if err := tt.Click("顶部警戒边框颜色"); err != nil {
		t.Fatalf("open env color select: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, opt := range []string{"跟随环境默认", "红色警戒", "绿色安全", "蓝色标识"} {
		if !tt.HasText(opt) {
			t.Errorf("env color option %q missing; texts=%q", opt, tt.Texts())
		}
	}
	if err := tt.Click("绿色安全"); err != nil {
		t.Fatalf("choose green: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("save connection: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	profiles := st.Profiles.Peek()
	if len(profiles) != 1 || profiles[0].EnvColor != "green" {
		t.Fatalf("saved profiles = %+v, want EnvColor=green", profiles)
	}

	// Default environment colors: prod red, staging orange, test green, dev none.
	prod := kafka.NewProfile()
	prod.Env = kafka.EnvProd
	if prod.EffectiveEnvColorHex() != "#dc2626" {
		t.Errorf("prod default color = %q", prod.EffectiveEnvColorHex())
	}
	testEnv := kafka.NewProfile()
	testEnv.Env = kafka.EnvTest
	if testEnv.EffectiveEnvColorHex() != "#16a34a" {
		t.Errorf("test default color = %q", testEnv.EffectiveEnvColorHex())
	}
	dev := kafka.NewProfile()
	if dev.EffectiveEnvColorHex() != "" {
		t.Errorf("dev default color = %q, want empty", dev.EffectiveEnvColorHex())
	}
	checkClean(t, tt)
}

// TestSettingsTimezoneMonitorWindowAndAutoDecode saves the new time zone,
// heartbeat window and smart decode default through the settings dialog.
func TestSettingsTimezoneMonitorWindowAndAutoDecode(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(func() {
		setMessageTimeMode("local")
		setMessageTimeLocation(nil)
		tt.Close()
	})
	tt.Frame()

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v", err)
	}
	tt.Frame()
	if err := tt.Click("消息浏览"); err != nil {
		t.Fatalf("open browse category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("时区") {
		t.Fatalf("timezone setting missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("默认解码方式"); err != nil {
		t.Fatalf("open decode select: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("Auto（智能识别）"); err != nil {
		t.Fatalf("choose auto decode: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("时区"); err != nil {
		t.Fatalf("open timezone select: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("中国 · 北京 (UTC+8)") || !tt.HasText("美国 · 纽约 (UTC-5/-4)") {
		t.Fatalf("timezone options missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("中国 · 北京 (UTC+8)"); err != nil {
		t.Fatalf("choose Asia/Shanghai: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	if err := tt.Click("消费者与 Topics"); err != nil {
		t.Fatalf("open monitor category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "Lag 心跳窗口")
	if err := tt.Click("Lag 心跳窗口"); err != nil {
		t.Fatalf("open heartbeat window select: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("最近 30 分钟"); err != nil {
		t.Fatalf("choose 30 minutes: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	waitFor(t, tt, "prefs saved", func() bool {
		prefs := st.Prefs.Peek()
		return prefs.TimeZone == "Asia/Shanghai" && prefs.MonitorWindowMinutes == 30 && prefs.DefaultDecodeMode == "auto"
	})
	// 1700000000000 ms = 2023-11-14 22:13:20 UTC = 2023-11-15 06:13:20 Asia/Shanghai.
	if got := formatTime(1700000000000); !strings.Contains(got, "2023-11-15 06:13:20") {
		t.Errorf("formatTime in Asia/Shanghai = %q, want 2023-11-15 06:13:20", got)
	}
	// A new topic tab picks up the smart decode default (index of "auto").
	d := st.TopicDataFor("tab-new", "orders")
	if got := state.DecodeModeKey(d.DecodeMode.Peek()); got != "auto" {
		t.Errorf("new tab decode mode = %q, want auto", got)
	}
	checkClean(t, tt)
}

// TestACLViewRendersMatrixAndValidatesShortcut renders the ACL permission
// matrix from seeded bindings and checks the one-click grant form validates
// its inputs before touching the cluster.
func TestACLViewRendersMatrixAndValidatesShortcut(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "acl:" + p.ID, Kind: state.TabACL, Title: "ACL 权限", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	acl := st.ACLs()
	acl.Loaded.Set(true)
	acl.Bindings.Set([]kafka.ACLBinding{
		{Principal: "User:alice", Host: "*", ResourceType: kafka.ACLResourceTopic, ResourceName: "orders", Pattern: kafka.ACLPatternLiteral, Operation: "read", Permission: kafka.ACLPermissionAllow},
		{Principal: "User:alice", Host: "*", ResourceType: kafka.ACLResourceTopic, ResourceName: "orders", Pattern: kafka.ACLPatternLiteral, Operation: "write", Permission: kafka.ACLPermissionAllow},
		{Principal: "User:bob", Host: "10.0.0.1", ResourceType: kafka.ACLResourceGroup, ResourceName: "g1", Pattern: kafka.ACLPatternLiteral, Operation: "delete", Permission: kafka.ACLPermissionDeny},
	})

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	for _, want := range []string{"ACL 权限管理", "一键读写授权", "权限矩阵", "User:alice", "User:bob", "orders", "g1", "撤销读写"} {
		if !tt.HasText(want) {
			t.Errorf("ACL view missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Empty principal is rejected locally with a form error.
	if err := tt.Click("授予读写权限"); err != nil {
		t.Fatalf("click grant: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("请填写 Principal") {
		t.Errorf("missing principal validation error; texts=%q", tt.Texts())
	}
	if acl.Submitting.Peek() {
		t.Error("invalid grant should not start a submission")
	}
	checkClean(t, tt)
}

// TestTopicViewScanSummaryAndSkewReport renders the streaming scan summary
// pill, scan progress row and partition skew diagnosis card.
func TestTopicViewScanSummaryAndSkewReport(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.Partitions.Set([]kafka.PartitionWatermark{
		{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, Start: 0, End: 100, Count: 100},
		{Partition: 1, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, Start: 0, End: 10, Count: 10},
	})
	d.SkewReport.Set(&kafka.PartitionSkewReport{
		Topic: "orders", TotalCount: 110, TotalBytes: 11000, BytesKnown: true,
		Skewed: []int32{0}, Severity: kafka.SkewCritical, Hint: kafka.SkewHintKey,
		Threshold: kafka.SkewRatioThreshold, DiagnosisBasis: "count+bytes",
		CheckedAt: time.Now(),
		Partitions: []kafka.PartitionSkewItem{
			{Partition: 0, Count: 100, Bytes: 10000, HasBytes: true, CountShare: 100.0 / 110, BytesShare: 10000.0 / 11000, CountRatio: 2.7, Skewed: true, SkewCount: true},
			{Partition: 1, Count: 10, Bytes: 1000, HasBytes: true, CountShare: 10.0 / 110, BytesShare: 1000.0 / 11000, CountRatio: 0.27},
		},
	})
	d.Fetched.Set(true)
	d.ScanSummary.Set(&kafka.ScanSummary{Topic: "orders", Scanned: 1000000, Matched: 2000, Kept: 2000, ScannedBytes: 120 << 20, KeptBytes: 4 << 20, LimitReached: true, ElapsedMs: 1500})

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	for _, want := range []string{"倾斜诊断", "分区倾斜诊断", "严重分区倾斜", "Key 分布问题", "倾斜分区：0"} {
		if !tt.HasText(want) {
			t.Errorf("skew diagnosis UI missing %q; texts=%q", want, tt.Texts())
		}
	}

	// Browse sub-tab shows the streaming scan summary and running progress.
	d.SubTab.Set(state.SubTabMessages)
	tt.Frame()
	if !tt.HasText("扫描结果") || !tt.HasText("已达扫描上限") || !tt.HasText("已扫描 1000000 条") {
		t.Errorf("scan summary UI missing; texts=%q", tt.Texts())
	}
	d.ScanRunning.Set(true)
	d.ScanProgress.Set(kafka.ScanProgress{Scanned: 5000, Matched: 12, Kept: 12, ScannedBytes: 1 << 20})
	tt.Frame()
	if !tt.HasText("停止扫描") || !tt.HasText("扫描中：已扫描 5000 条") {
		t.Errorf("scan running UI missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestGroupsHeartbeatCardRendersTrend renders the Lag / TPS heartbeat card
// from two in-memory samples and checks the trend label and stats.
func TestGroupsHeartbeatCardRendersTrend(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	tab := state.WorkspaceTab{ID: "groups:" + p.ID, Kind: state.TabGroups, Title: "消费组", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.GroupsProfile.Set(p.ID)
	gd.Groups.Set([]kafka.GroupSummary{{Group: "orders-group", State: "Stable", TotalLag: 40}})
	gd.Detail.Set(&kafka.GroupDetail{
		Group: "orders-group", State: "Stable",
		Partitions: []kafka.GroupPartitionLag{{Topic: "orders", Partition: 0, Current: 1600, LogStart: 0, LogEnd: 1640, Lag: 40}},
		TotalLag:   40, TotalCurrent: 1600, TotalEnd: 1640,
	})
	gd.SelectedGroup.Set("orders-group")
	now := time.Now()
	gd.Heartbeat.Record("orders-group", now.Add(-10*time.Second), 100, 1000, true)
	gd.Heartbeat.Record("orders-group", now, 40, 1600, true)
	gd.HeartbeatTick.Set(1)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	for _, want := range []string{"Lag / TPS 心跳", "正在追赶：Lag 下降", "样本 2 个", "积压趋势（Lag）", "消费速率（TPS）"} {
		if !tt.HasText(want) {
			t.Errorf("heartbeat card missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}
