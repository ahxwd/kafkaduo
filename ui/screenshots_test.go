// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"image/png"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestGenerateScreenshots is a maintenance helper: with KAFKADUO_SCREENSHOTS=1
// it renders the documentation screenshots (including the v0.1.8 health,
// LogDirs and reassignment views) in English and Chinese at 1440x900 against
// deterministic in-memory state (no network), writing them to
// docs/screenshots/<lang>/ and website/public/assets/img/screenshots/<lang>/.
// registerScreenshotCJKFont registers a CJK-capable font with MyGo's headless
// text engine under the first "sans" candidate family for the host platform.
// The tester renderer does not inherit desktop font fallback, so without this
// the Chinese documentation screenshots lose every CJK glyph.
func registerScreenshotCJKFont(t *testing.T) bool {
	t.Helper()
	cands := fontFamilyCandidates("sans")
	if len(cands) == 0 {
		return false
	}
	family := cands[0]
	paths := []string{
		os.Getenv("KAFKADUO_CJK_FONT"),
		"/System/Library/Fonts/Supplemental/Arial Unicode.ttf",
		"/Library/Fonts/Arial Unicode.ttf",
		"/System/Library/Fonts/Hiragino Sans GB.ttc",
		"/System/Library/Fonts/PingFang.ttc",
		"/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
		"/usr/share/fonts/truetype/noto/NotoSansCJK-Regular.ttc",
		"/usr/share/fonts/truetype/noto/NotoSansSC-Regular.ttf",
		"/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
		"/usr/share/fonts/truetype/droid/DroidSansFallbackFull.ttf",
		`C:\Windows\Fonts\msyh.ttc`,
		`C:\Windows\Fonts\msyh.ttf`,
		`C:\Windows\Fonts\simhei.ttf`,
		`C:\Windows\Fonts\arialuni.ttf`,
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil || len(data) == 0 {
			continue
		}
		if err := ui.RegisterFont(data, family); err == nil {
			return true
		}
	}
	t.Log("no CJK font found for headless screenshots; Chinese glyphs may be missing")
	return false
}

// TestScreenshotFontRendersCJK guards the documentation screenshot pipeline:
// when a CJK font is available it must be drawn, not silently dropped.
func TestScreenshotFontRendersCJK(t *testing.T) {
	if !registerScreenshotCJKFont(t) {
		t.Skip("no CJK font available on this host")
	}
	tt := ui.NewTester(func() {
		ui.Text("中文渲染验证").Style(s.Font(fontFamilyCandidates("sans")[0]), s.FontSize(20))
	}, 220, 60)
	t.Cleanup(tt.Close)
	tt.Frame()
	r, ok := tt.Find("中文渲染验证")
	if !ok || r.W < 40 || r.H < 10 {
		t.Fatalf("CJK text box = %+v ok=%v, want visible glyphs", r, ok)
	}
	// Verify the glyphs actually paint dark pixels inside the text box.
	img := tt.Image()
	dark := 0
	for y := int(r.Y); y < int(r.Y+r.H); y++ {
		for x := int(r.X); x < int(r.X+r.W); x++ {
			if x >= 0 && y >= 0 && x < img.Rect.Dx() && y < img.Rect.Dy() {
				if img.RGBAAt(x, y).R < 128 && img.RGBAAt(x, y).G < 128 && img.RGBAAt(x, y).B < 128 {
					dark++
				}
			}
		}
	}
	if dark < 20 {
		t.Fatalf("CJK test text painted only %d dark pixels; font fallback is not working", dark)
	}
}

func TestGenerateScreenshots(t *testing.T) {
	if os.Getenv("KAFKADUO_SCREENSHOTS") == "" {
		t.Skip("set KAFKADUO_SCREENSHOTS=1 to regenerate documentation screenshots")
	}
	registerScreenshotCJKFont(t)
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	langs := []struct {
		code string
		dir  string
	}{
		{"zh-CN", "zh-CN"},
		{"en-US", "en"},
	}
	for _, lang := range langs {
		for _, shot := range []string{"01-overview", "02-topic", "03-messages", "04-group", "05-settings", "06-governance", "07-connection", "08-logdirs", "09-reassign", "10-health"} {
			st := screenshotState(t, lang.code, shot)
			tt := ui.NewTester(func() { Root(st) }, 1440, 900)
			tt.Frame()
			if shot == "04-group" {
				// Let the mounted groups view settle on the seeded detail.
				seedGroupScreenshot(t, st)
				tt.Frame()
			}
			if shot == "02-topic" || shot == "03-messages" {
				seedTopicScreenshot(t, st, shot)
				tt.Frame()
			}
			if shot == "06-governance" {
				openGovernance(st, &governanceRequest{
					Tab: "edit",
					IDs: []string{"conn-orders", "conn-analytics", "conn-payments", "conn-search"},
				})
				tt.Frame()
			}
			if shot == "07-connection" {
				newLabel, nameLabel := "新建连接", "连接名称"
				if lang.code == "en-US" {
					newLabel, nameLabel = "New Connection", "Connection name"
				}
				if err := tt.Click(newLabel); err != nil {
					t.Fatalf("open connection dialog: %v", err)
				}
				tt.Frame()
				if err := tt.Click(nameLabel); err == nil {
					tt.Type("Order Platform")
				}
				if err := tt.Click("bootstrap.servers"); err == nil {
					tt.Type("127.0.0.1:19092")
				}
				tt.Frame()
			}
			img := tt.Image()
			tt.Close()
			name := shot + ".png"
			for _, dir := range []string{
				filepath.Join(root, "docs", "screenshots", lang.dir),
				filepath.Join(root, "website", "public", "assets", "img", "screenshots", lang.dir),
			} {
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatalf("mkdir %s: %v", dir, err)
				}
				f, err := os.Create(filepath.Join(dir, name))
				if err != nil {
					t.Fatalf("create screenshot %s: %v", dir, err)
				}
				if err := png.Encode(f, img); err != nil {
					f.Close()
					t.Fatalf("encode screenshot %s: %v", name, err)
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
			}
			t.Logf("wrote %s/%s", lang.dir, name)
		}
	}
}

func screenshotState(t *testing.T, lang, shot string) *state.AppState {
	t.Helper()
	p1 := kafka.NewProfile()
	p1.ID = "conn-orders"
	p1.Name = "Order Platform"
	p1.BootstrapServers = "127.0.0.1:19092"
	p1.ClientID = "kafkaduo-orders-01"
	p1.Env = kafka.EnvProd
	p1.KafkaVersion = "3.7"
	p2 := kafka.NewProfile()
	p2.ID = "conn-analytics"
	p2.Name = "Analytics Cluster"
	p2.BootstrapServers = "127.0.0.1:19093"
	p2.ClientID = "kafkaduo-analytics-01"
	p2.Env = kafka.EnvStaging

	st := newTestState(t, p1, p2)
	prefs := st.Prefs.Peek()
	prefs.Language = lang
	// Use the sans candidate family so the registered CJK font picked by the
	// headless screenshot renderer is applied to every text element.
	prefs.FontFamily = "sans"
	prefs.Theme = themeGitHubLightFlat
	prefs.SidebarWidth = 312
	prefs.ConnectionFolders = []string{"Production", "Staging"}
	st.Prefs.Set(prefs)
	p1.Folder = "Production"
	p2.Folder = "Staging"
	profiles := []kafka.ClusterProfile{p1, p2}
	if shot == "06-governance" {
		// A richer tree makes the batch-governance selection list meaningful.
		extra := []struct {
			id, name, address, folder string
			env                       string
		}{
			{"conn-payments", "Payments Gateway", "10.0.0.31:9092", "Production/Payments", kafka.EnvProd},
			{"conn-search", "Search Cluster", "10.0.0.42:9092", "Staging/Search", kafka.EnvStaging},
			{"conn-dev", "Dev Sandbox", "10.0.0.53:9092", "Sandbox", kafka.EnvDev},
		}
		prefs = st.Prefs.Peek()
		prefs.ConnectionFolders = []string{"Production", "Production/Payments", "Staging", "Staging/Search", "Sandbox"}
		st.Prefs.Set(prefs)
		for _, e := range extra {
			p := kafka.NewProfile()
			p.ID, p.Name, p.BootstrapServers, p.Folder, p.Env = e.id, e.name, e.address, e.folder, e.env
			profiles = append(profiles, p)
		}
	}
	st.Profiles.Set(profiles)
	st.ActiveProfileID.Set(p1.ID)
	st.ConnStates.Set(map[string]state.ConnState{
		p1.ID: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: 6},
		p2.ID: {Status: state.StatusIdle},
	})
	st.ProcessCPU.Set(18.0)
	st.ProcessMem.Set(142 << 20)

	topics := []kafka.TopicSummary{
		{Name: "dead-letter-queue", PartitionCount: 3, ReplicationFactor: 1, MessageCount: 120},
		{Name: "inventory-updates", PartitionCount: 3, ReplicationFactor: 1, MessageCount: 864},
		{Name: "orders", PartitionCount: 6, ReplicationFactor: 2, MessageCount: 242},
		{Name: "payments", PartitionCount: 3, ReplicationFactor: 1, MessageCount: 1280},
		{Name: "user-events", PartitionCount: 3, ReplicationFactor: 1, MessageCount: 506},
		{Name: "__consumer_offsets", PartitionCount: 6, ReplicationFactor: 1, Internal: true},
	}
	counts := []int64{46, 28, 41, 43, 42, 42}
	parts := make([]kafka.PartitionWatermark, len(counts))
	for i, c := range counts {
		parts[i] = kafka.PartitionWatermark{
			Partition: int32(i), Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2},
			Start: 0, End: c, Count: c,
		}
	}
	topics[2].Partitions = parts
	st.Topics.Set(topics)
	st.TopicsProfile.Set(p1.ID)

	brokers := []kafka.BrokerInfo{
		{ID: 1, Host: "127.0.0.1", Port: 19092, IsController: true, Source: "bootstrap"},
		{ID: 2, Host: "127.0.0.1", Port: 19093, Source: "bootstrap"},
	}
	st.Brokers.Set(brokers)
	health := sampleClusterHealth()
	health.ClusterID = "kafka-cluster-01"
	health.Controller = 1
	health.Brokers = 2
	health.ExpectedBrokers = 2
	health.Topics = 5
	health.Partitions = 18
	health.LeaderPartitions = 18
	health.UnderReplicated = 0
	health.Score = 100
	health.Status = kafka.HealthHealthy
	health.StatusLabel = "Healthy"
	if strings.HasPrefix(lang, "zh") {
		health.StatusLabel = "健康"
	}
	health.Issues = nil
	health.CheckedAt = time.Date(2026, 12, 22, 0, 30, 0, 0, time.Local)
	st.Health.Set(health)

	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.GroupsProfile.Set(p1.ID)
	gd.Groups.Set([]kafka.GroupSummary{
		{Group: "analytics-stream", State: "Stable", Members: 1, TotalLag: 83},
		{Group: "inventory-sync", State: "Stable", Members: 1, TotalLag: 89},
		{Group: "order-sync", State: "Empty", Members: 0, TotalLag: 116},
		{Group: "payment-worker", State: "Stable", Members: 1, TotalLag: 92},
	})

	brokersTab := state.WorkspaceTab{ID: "brokers:" + p1.ID, Kind: state.TabBrokers, Title: "Cluster overview", ProfileID: p1.ID}
	topicTab := state.WorkspaceTab{ID: "topic:" + p1.ID + ":orders", Kind: state.TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: p1.ID}
	groupsTab := state.WorkspaceTab{ID: "groups:" + p1.ID, Kind: state.TabGroups, Title: "Consumer groups", ProfileID: p1.ID}
	logDirsTab := state.WorkspaceTab{ID: "logdirs:" + p1.ID, Kind: state.TabLogDirs, Title: "LogDirs analysis", ProfileID: p1.ID}
	reassignTab := state.WorkspaceTab{ID: "reassign:" + p1.ID, Kind: state.TabReassign, Title: "Partition reassignment", ProfileID: p1.ID}
	if strings.HasPrefix(lang, "zh") {
		brokersTab.Title = "集群概览"
		topicTab.Title = "Topic · orders"
		groupsTab.Title = "消费组详情"
		logDirsTab.Title = "日志目录分析"
		reassignTab.Title = "分区副本重分配"
	}
	tabs := []state.WorkspaceTab{brokersTab, topicTab, groupsTab}
	if shot == "08-logdirs" {
		tabs = append(tabs, logDirsTab)
	}
	if shot == "09-reassign" {
		tabs = append(tabs, reassignTab)
	}
	st.Tabs.Set(tabs)
	switch shot {
	case "01-overview":
		st.ActiveTabID.Set(brokersTab.ID)
		st.TopicsProfile.Set(p1.ID)
	case "02-topic", "03-messages":
		st.ActiveTabID.Set(topicTab.ID)
		seedTopicScreenshot(t, st, shot)
	case "04-group":
		st.ActiveTabID.Set(groupsTab.ID)
		gd.SelectedGroup.Set("order-sync")
		seedGroupScreenshot(t, st)
	case "05-settings":
		st.ActiveTabID.Set(brokersTab.ID)
		st.SettingsOpen.Set(true)
	case "08-logdirs":
		st.ActiveTabID.Set(logDirsTab.ID)
		st.TopicsProfile.Set(p1.ID)
		seedLogDirsScreenshot(st, p1.ID)
	case "09-reassign":
		st.ActiveTabID.Set(reassignTab.ID)
		st.TopicsProfile.Set(p1.ID)
		seedReassignScreenshot(st, p1.ID)
	case "10-health":
		st.ActiveTabID.Set(brokersTab.ID)
		st.TopicsProfile.Set(p1.ID)
		st.Health.Set(screenshotAnomalyHealth(lang))
	}
	return st
}

// seedLogDirsScreenshot populates a deterministic six-directory LogDirs
// snapshot across three brokers (known capacity, no partial failure) so the
// standalone analysis tab mirrors the overview card's healthy drill-down.
func seedLogDirsScreenshot(st *state.AppState, profileID string) {
	ld := st.Runtime(profileID).LogDirs
	ld.Snapshot.Set(&kafka.LogDirSnapshot{
		ClusterID: "kafka-cluster-01",
		Brokers:   []int32{1, 2, 3},
		Dirs: []kafka.DiskDir{
			{Broker: 1, Dir: "/data/kafka-logs", LogBytes: 4 << 30, TotalBytes: 100 << 30, UsableBytes: 20 << 30, UsedBytes: 80 << 30, Usage: 0.80, Partitions: 10},
			{Broker: 1, Dir: "/data/kafka-logs-2", LogBytes: 1 << 30, TotalBytes: 100 << 30, UsableBytes: 20 << 30, UsedBytes: 80 << 30, Usage: 0.80, Partitions: 4},
			{Broker: 2, Dir: "/var/lib/kafka/data", LogBytes: 8 << 30, TotalBytes: 200 << 30, UsableBytes: 50 << 30, UsedBytes: 150 << 30, Usage: 0.75, Partitions: 20},
			{Broker: 2, Dir: "/var/lib/kafka/data-2", LogBytes: 2 << 30, TotalBytes: 200 << 30, UsableBytes: 50 << 30, UsedBytes: 150 << 30, Usage: 0.75, Partitions: 7},
			{Broker: 3, Dir: "/mnt/kafka/logs", LogBytes: 6 << 30, TotalBytes: 150 << 30, UsableBytes: 45 << 30, UsedBytes: 105 << 30, Usage: 0.70, Partitions: 14},
			{Broker: 3, Dir: "/mnt/kafka/logs-b", LogBytes: 3 << 30, TotalBytes: 150 << 30, UsableBytes: 55 << 30, UsedBytes: 95 << 30, Usage: 0.633, Partitions: 9},
		},
		Disk: kafka.DiskSummary{
			TotalBytes: 900 << 30, UsableBytes: 240 << 30, UsedBytes: 660 << 30,
			Usage: 0.7333, LogBytes: 24 << 30, CapacityKnown: true, Dirs: 6,
		},
		CollectedAt: time.Date(2026, 12, 24, 0, 30, 0, 0, time.Local),
	})
	ld.Loaded.Set(true)
}

// seedReassignScreenshot builds an orders topic plan across three brokers with
// a valid two-partition draft preview and one in-flight reassignment, matching
// the guide's walkthrough of the workspace.
func seedReassignScreenshot(st *state.AppState, profileID string) {
	plan := &kafka.ReassignPlan{
		Topic:     "orders",
		ClusterID: "kafka-cluster-01",
		Brokers: []kafka.BrokerInfo{
			{ID: 1, Host: "10.0.0.1", Port: 9092},
			{ID: 2, Host: "10.0.0.2", Port: 9092},
			{ID: 3, Host: "10.0.0.3", Port: 9092},
		},
		Partitions: []kafka.PartitionAssignment{
			{Topic: "orders", Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}},
			{Topic: "orders", Partition: 1, Leader: 2, Replicas: []int32{2, 3}, ISR: []int32{2, 3}},
			{Topic: "orders", Partition: 2, Leader: 3, Replicas: []int32{3, 1}, ISR: []int32{3, 1}},
			{Topic: "orders", Partition: 3, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}},
			{Topic: "orders", Partition: 4, Leader: 2, Replicas: []int32{2, 3}, ISR: []int32{2, 3}},
			{Topic: "orders", Partition: 5, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1}},
		},
		Active: []kafka.ReassignmentProgress{{
			Topic: "orders", Partition: 5, Replicas: []int32{2, 3}, Adding: []int32{3}, Removing: []int32{1},
		}},
		LoadedAt: time.Date(2026, 12, 24, 0, 30, 0, 0, time.Local),
	}
	targets := map[int32][]int32{
		0: {2, 3},
		3: {2, 3},
	}
	pv, err := kafka.BuildReassignPreview(plan, targets)
	if err != nil {
		// Deterministic seed data must always validate; surface a clear test
		// failure through the preview signal instead of panicking here.
		rd := st.Runtime(profileID).Reassign
		rd.PreviewErr.Set(err.Error())
		return
	}
	rd := st.Runtime(profileID).Reassign
	rd.Topic.Set("orders")
	rd.Plan.Set(plan)
	rd.Targets.Set(targets)
	rd.Preview.Set(pv)
	rd.Loaded.Set(true)
	rd.Progress.Set([]kafka.ReassignmentProgress{{
		Topic: "orders", Partition: 5, Replicas: []int32{2, 3}, Adding: []int32{3}, Removing: []int32{1},
	}})
	rd.Polling.Set(true)
}

// screenshotAnomalyHealth returns a deterministic warning-state snapshot with
// Topic / partition health findings so the health strip and Topics filter row
// appear in the guide screenshot.
func screenshotAnomalyHealth(lang string) *kafka.ClusterHealth {
	h := sampleClusterHealth()
	h.ClusterID = "kafka-cluster-01"
	h.Controller = 1
	h.Brokers = 2
	h.ExpectedBrokers = 2
	h.Topics = 5
	h.Partitions = 18
	h.LeaderPartitions = 17
	h.OfflinePartitions = 1
	h.OfflineReplicas = 1
	h.UnderReplicated = 3
	h.LeaderSkew = 2
	h.Score = 78
	h.Status = kafka.HealthWarning
	h.StatusLabel = "Warning"
	h.OfflineSamples = []string{"orders-0"}
	h.UnderReplicatedSamples = []string{"orders-0 (ISR 0/2)", "orders-1 (ISR 1/2)", "payments-0 (ISR 1/2)"}
	h.Issues = []kafka.HealthIssue{
		{Severity: "critical", Title: "1 offline partition", Detail: "orders P0 has no leader"},
		{Severity: "warning", Title: "3 under-replicated partitions", Detail: "orders P0/P1 and payments P0 have ISR below replicas"},
		{Severity: "warning", Title: "2 Leader-skewed partitions", Detail: "orders P1 and user-events P0 concentrate leaders on Broker 1"},
	}
	ordersDetail := "Leader concentrated on Broker 1 (5/6 partitions)"
	if strings.HasPrefix(lang, "zh") {
		h.StatusLabel = "警告"
		h.Issues = []kafka.HealthIssue{
			{Severity: "critical", Title: "1 个分区无 Leader", Detail: "orders P0 分区不可用"},
			{Severity: "warning", Title: "3 个副本不足分区", Detail: "orders P0/P1 与 payments P0 的 ISR 少于副本数"},
			{Severity: "warning", Title: "2 个 Leader 倾斜分区", Detail: "orders P1 与 user-events P0 的 Leader 集中在 Broker 1"},
		}
		ordersDetail = "Leader 集中在 Broker 1（该 Topic 共 5/6 个分区由它领导）"
	}
	h.TopicHealth = []kafka.TopicHealth{
		{
			Topic: "orders", Partitions: 6, Offline: 1, UnderReplicated: 2, LeaderSkew: 1,
			Anomalies: []kafka.PartitionAnomaly{
				{Partition: 0, Leader: -1, Replicas: []int32{1, 2}, Offline: true, UnderReplicated: true,
					Detail: "无 Leader（分区不可用）；ISR 0/2 少于副本数"},
				{Partition: 1, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1}, UnderReplicated: true,
					Detail: "ISR 1/2 少于副本数"},
				{Partition: 2, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}, LeaderSkew: true,
					Detail: ordersDetail},
			},
		},
		{
			Topic: "payments", Partitions: 3, UnderReplicated: 1,
			Anomalies: []kafka.PartitionAnomaly{
				{Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1}, UnderReplicated: true,
					Detail: "ISR 1/2 少于副本数"},
			},
		},
		{
			Topic: "user-events", Partitions: 3, LeaderSkew: 1,
			Anomalies: []kafka.PartitionAnomaly{
				{Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}, LeaderSkew: true,
					Detail: "Leader 集中在 Broker 1（该 Topic 共 3/3 个分区由它领导）"},
			},
		},
		{Topic: "inventory-updates", Partitions: 3},
		{Topic: "dead-letter-queue", Partitions: 3},
	}
	h.CheckedAt = time.Date(2026, 12, 24, 0, 30, 0, 0, time.Local)
	return h
}

func seedTopicScreenshot(t *testing.T, st *state.AppState, shot string) {
	t.Helper()
	tabID := "topic:conn-orders:orders"
	d := st.TopicDataFor(tabID, "orders")
	counts := []int64{46, 28, 41, 43, 42, 42}
	parts := make([]kafka.PartitionWatermark, len(counts))
	for i, c := range counts {
		parts[i] = kafka.PartitionWatermark{
			Partition: int32(i), Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2},
			Start: 0, End: c, Count: c,
		}
	}
	d.Partitions.Set(parts)
	d.SubTab.Set(state.SubTabPartitions)
	if shot != "03-messages" {
		d.ScanSummary.Set(nil)
		return
	}
	d.SubTab.Set(state.SubTabMessages)
	records := make([]kafka.MessageRecord, 0, 8)
	payloads := []string{
		`{"eventId":"evt-ord-00147","eventType":"order.created","orderId":"ORD-20261220-0148","amount":6597,"currency":"USD","status":"created","items":[{"sku":"SKU-1024","qty":2}]}`,
		`{"eventId":"evt-ord-00148","eventType":"order.created","orderId":"ORD-20261220-0149","amount":6634,"currency":"USD","status":"created"}`,
		`{"eventId":"evt-ord-00149","eventType":"order.created","orderId":"ORD-20261220-0150","amount":6671,"currency":"USD","status":"created"}`,
		`{"eventId":"evt-ord-00150","eventType":"order.paid","orderId":"ORD-20261220-0151","amount":6708,"currency":"USD","status":"paid"}`,
		`{"eventId":"evt-ord-00151","eventType":"order.paid","orderId":"ORD-20261220-0152","amount":6745,"currency":"USD","status":"paid"}`,
		`{"eventId":"evt-ord-00152","eventType":"order.paid","orderId":"ORD-20261220-0153","amount":6782,"currency":"USD","status":"paid"}`,
		`{"eventId":"evt-ord-00153","eventType":"order.shipped","orderId":"ORD-20261220-0154","amount":6819,"currency":"USD","status":"shipped"}`,
		`{"eventId":"evt-ord-00154","eventType":"order.shipped","orderId":"ORD-20261220-0155","amount":6856,"currency":"USD","status":"shipped"}`,
	}
	base := time.Date(2026, 12, 21, 0, 49, 40, 272_000_000, time.Local)
	for i, payload := range payloads {
		key := fmt.Sprintf("ORD-20261220-%04d", 148+i)
		val := []byte(payload)
		rec := kafka.MessageRecord{
			Topic: "orders", Partition: 0, Offset: int64(34 + i),
			Timestamp: base.Add(time.Duration(i) * time.Second).UnixMilli(),
			Key:       []byte(key), Value: val,
			Headers: []kafka.MessageHeader{{Key: "trace-id", Value: []byte(fmt.Sprintf("trace-%04d", i+1))}},
			KeySize: len(key), ValueSize: len(val),
			KeyPreview: key, ValPreview: payload,
			PartitionStart: 0, PartitionEnd: 46,
		}
		if len(rec.ValPreview) > 60 {
			rec.ValPreview = rec.ValPreview[:60] + "…"
		}
		records = append(records, rec)
	}
	d.Messages.Set(records)
	d.Loading.Set(false)
	d.Fetched.Set(true)
	d.FetchLimit.Set("100")
	d.DecodeMode.Set(0)
	d.DetailVisible.Set(true)
	d.DetailTab.Set(state.DetailTabMessage)
	d.SelectedKey.Set(state.MessageKey(records[0]))
	d.ScanSummary.Set(&kafka.ScanSummary{Topic: "orders", Scanned: 242, Matched: 242, ScannedBytes: 242 * 334, Kept: 100, KeptBytes: 100 * 334, Partitions: 6, ElapsedMs: 4})
}

func seedGroupScreenshot(t *testing.T, st *state.AppState) {
	t.Helper()
	gd := st.Groups()
	gd.DetailLoading.Set(false)
	gd.DetailErr.Set("")
	gd.Detail.Set(&kafka.GroupDetail{
		Group: "order-sync", State: "Empty", ProtocolType: "consumer", Protocol: "",
		CoordinatorID: 1, CoordinatorHost: "127.0.0.1",
		TotalLag: 116, TotalCurrent: 126, TotalEnd: 242,
		Partitions: []kafka.GroupPartitionLag{
			{Topic: "orders", Partition: 0, Current: 46, LogStart: 0, LogEnd: 46, Lag: 0},
			{Topic: "orders", Partition: 1, Current: 28, LogStart: 0, LogEnd: 28, Lag: 0},
			{Topic: "orders", Partition: 2, Current: 41, LogStart: 0, LogEnd: 41, Lag: 0},
			{Topic: "orders", Partition: 3, Current: 11, LogStart: 0, LogEnd: 43, Lag: 32},
			{Topic: "orders", Partition: 4, Current: 0, LogStart: 0, LogEnd: 42, Lag: 42},
			{Topic: "orders", Partition: 5, Current: 0, LogStart: 0, LogEnd: 42, Lag: 42},
		},
	})
	gd.SelectedGroup.Set("order-sync")
}
