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

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestGenerateScreenshots is a maintenance helper: with KAFKADUO_SCREENSHOTS=1
// it renders the five documentation screenshots in English and Chinese at
// 1440x900 against deterministic in-memory state (no network), writing them to
// docs/screenshots/<lang>/ and website/public/assets/img/screenshots/<lang>/.
func TestGenerateScreenshots(t *testing.T) {
	if os.Getenv("KAFKADUO_SCREENSHOTS") == "" {
		t.Skip("set KAFKADUO_SCREENSHOTS=1 to regenerate documentation screenshots")
	}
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
		for _, shot := range []string{"01-overview", "02-topic", "03-messages", "04-group", "05-settings", "06-governance", "07-connection"} {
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
	prefs.Theme = themeGitHubLightFlat
	prefs.SidebarWidth = 290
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
	if strings.HasPrefix(lang, "zh") {
		brokersTab.Title = "集群概览"
		topicTab.Title = "Topic · orders"
		groupsTab.Title = "消费组详情"
	}
	st.Tabs.Set([]state.WorkspaceTab{brokersTab, topicTab, groupsTab})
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
	}
	return st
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
