// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
)

func TestCollectHealthKfake(t *testing.T) {
	cluster := kfake.MustCluster(kfake.NumBrokers(3), kfake.SeedTopics(4, "orders", "payments"))
	defer cluster.Close()

	p := NewProfile()
	p.ID = "health"
	p.Name = "health"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-health"

	h, prev, err := CollectHealth(context.Background(), p, "", nil)
	if err != nil {
		t.Fatalf("CollectHealth: %v", err)
	}
	if prev != nil {
		t.Errorf("prev should stay nil without metrics source, got %+v", prev)
	}
	if h.Brokers != 3 || h.ExpectedBrokers != 3 {
		t.Errorf("brokers = %d expected = %d", h.Brokers, h.ExpectedBrokers)
	}
	if !h.ControllerOnline || h.Controller < 0 {
		t.Errorf("controller = %d online=%v", h.Controller, h.ControllerOnline)
	}
	if h.Topics != 2 || h.Partitions != 8 || h.LeaderPartitions != 8 {
		t.Errorf("topics=%d partitions=%d leaders=%d", h.Topics, h.Partitions, h.LeaderPartitions)
	}
	if h.OfflinePartitions != 0 || h.UnderReplicated != 0 {
		t.Errorf("offline=%d under=%d", h.OfflinePartitions, h.UnderReplicated)
	}
	if h.Status != HealthHealthy || h.Score != 100 {
		t.Errorf("status=%s score=%d issues=%+v", h.Status, h.Score, h.Issues)
	}
	if h.LogDirsErr != "" {
		t.Errorf("log dirs error: %s", h.LogDirsErr)
	}
	if len(h.Dirs) == 0 || h.Disk.Dirs != len(h.Dirs) {
		t.Errorf("dirs=%d disk.dirs=%d", len(h.Dirs), h.Disk.Dirs)
	}
	if !h.Disk.CapacityKnown || h.Disk.TotalBytes <= 0 {
		t.Errorf("disk capacity not reported: %+v", h.Disk)
	}
	if h.Metrics.Configured || h.Metrics.Available {
		t.Errorf("metrics should be unconfigured: %+v", h.Metrics)
	}
	var leaders, replicas int
	for _, bh := range h.BrokersHealth {
		leaders += bh.LeaderPartitions
		replicas += bh.ReplicaPartitions
	}
	if leaders != 8 {
		t.Errorf("sum leader partitions = %d", leaders)
	}
	if replicas < 8 {
		t.Errorf("sum replica partitions = %d", replicas)
	}
}

func TestCollectHealthWithMetricsSource(t *testing.T) {
	cluster := kfake.MustCluster(kfake.NumBrokers(2), kfake.SeedTopics(2, "orders"))
	defer cluster.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `# HELP process_cpu_load JVM process CPU load
process_cpu_load 0.37
jvm_memory_bytes_used{area="heap"} 268435456
jvm_memory_bytes_max{area="heap"} 1073741824
jvm_memory_bytes_used{area="nonheap"} 134217728
`)
	}))
	defer srv.Close()

	p := NewProfile()
	p.ID = "health-metrics"
	p.Name = "health-metrics"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-health"

	h, _, err := CollectHealth(context.Background(), p, srv.URL, nil)
	if err != nil {
		t.Fatalf("CollectHealth: %v", err)
	}
	if !h.Metrics.Configured || !h.Metrics.Available {
		t.Fatalf("metrics not available: %+v", h.Metrics)
	}
	if !h.Metrics.CPUAvailable || h.Metrics.CPUPercent < 36.9 || h.Metrics.CPUPercent > 37.1 {
		t.Errorf("cpu = %v available=%v", h.Metrics.CPUPercent, h.Metrics.CPUAvailable)
	}
	if !h.Metrics.MemAvailable || h.Metrics.MemUsedBytes != 268435456 || h.Metrics.MemTotalBytes != 1073741824 {
		t.Errorf("mem = %+v", h.Metrics)
	}
	if h.Metrics.MemPercent < 24.9 || h.Metrics.MemPercent > 25.1 {
		t.Errorf("mem percent = %v", h.Metrics.MemPercent)
	}
}

// TestBrokerTooOldErr covers the kadm ShardErrors shape that old clusters
// produce for DescribeLogDirs ("request describeLogDir has N separate shard
// errors, first: broker is too old; ...").
func TestBrokerTooOldErr(t *testing.T) {
	tooOld := errors.New("broker is too old; the broker has already indicated it will not know how to handle the request")
	se := &kadm.ShardErrors{
		Name:      "DescribeLogDirs",
		AllFailed: true,
		Errs:      []kadm.ShardError{{Err: tooOld}, {Err: tooOld}},
	}
	if !brokerTooOldErr(se) {
		t.Error("ShardErrors with all broker-too-old errors should be detected")
	}
	if !brokerTooOldErr(tooOld) {
		t.Error("direct broker-too-old error should be detected")
	}
	mixed := &kadm.ShardErrors{Errs: []kadm.ShardError{{Err: tooOld}, {Err: errors.New("permission denied")}}}
	if brokerTooOldErr(mixed) {
		t.Error("mixed shard errors must not be treated as version-unsupported")
	}
	if brokerTooOldErr(errors.New("connection refused")) || brokerTooOldErr(nil) {
		t.Error("unrelated errors must not be treated as broker-too-old")
	}

	// The version-unsupported degradation is informational, not a raw shard
	// error dump, and must not downgrade the cluster status.
	h := &ClusterHealth{
		Controller: 1, ControllerOnline: true, Brokers: 7, ExpectedBrokers: 7,
		Topics: 2, Partitions: 8, LeaderPartitions: 8,
		Disk:               DiskSummary{Usage: -1},
		LogDirsErr:         "当前 Kafka 集群版本过旧，不支持 DescribeLogDirs（需要 Kafka 1.0+），已跳过日志目录与卷容量采集",
		LogDirsUnsupported: true,
	}
	evaluateClusterHealth(h)
	if h.Status != HealthHealthy || h.Score != 100 {
		t.Errorf("old-broker log dirs should not lower health: status=%s score=%d", h.Status, h.Score)
	}
	if len(h.Issues) != 1 || h.Issues[0].Severity != "info" || strings.Contains(h.Issues[0].Detail, "separate shard errors") {
		t.Errorf("unexpected issues: %+v", h.Issues)
	}
}

func TestEvaluateClusterHealth(t *testing.T) {
	healthy := &ClusterHealth{
		Controller: 1, ControllerOnline: true, Brokers: 3, ExpectedBrokers: 3,
		Topics: 2, Partitions: 8, LeaderPartitions: 8,
		Disk: DiskSummary{Usage: -1},
	}
	evaluateClusterHealth(healthy)
	if healthy.Status != HealthHealthy || healthy.Score != 100 || len(healthy.Issues) != 0 {
		t.Errorf("healthy: status=%s score=%d issues=%+v", healthy.Status, healthy.Score, healthy.Issues)
	}

	warning := &ClusterHealth{
		Controller: 1, ControllerOnline: true, Brokers: 3, ExpectedBrokers: 3,
		Topics: 2, Partitions: 8, LeaderPartitions: 8,
		UnderReplicated: 2, UnderReplicatedSamples: []string{"orders-0 (ISR 1/2)"},
		Disk: DiskSummary{Usage: -1},
	}
	evaluateClusterHealth(warning)
	if warning.Status != HealthWarning {
		t.Errorf("warning status = %s", warning.Status)
	}
	if warning.Score >= 100 {
		t.Errorf("warning score = %d", warning.Score)
	}
	if len(warning.Issues) == 0 || warning.Issues[0].Title != "副本同步不足" {
		t.Errorf("warning issues = %+v", warning.Issues)
	}

	critical := &ClusterHealth{
		Controller: 1, ControllerOnline: true, Brokers: 2, ExpectedBrokers: 3,
		OfflineBrokerIDs: []int32{3},
		Topics:           2, Partitions: 8, LeaderPartitions: 6,
		OfflinePartitions: 2, OfflineSamples: []string{"orders-0", "orders-1"},
		UnderReplicated: 3, UnderReplicatedSamples: []string{"orders-0 (ISR 0/2)"},
		Disk: DiskSummary{Usage: 0.95},
		Dirs: []DiskDir{{Broker: 1, Dir: "/data", Usage: 0.95, TotalBytes: 100, UsedBytes: 95, UsableBytes: 5}},
		Metrics: ResourceMetrics{
			Available: true, CPUAvailable: true, CPUPercent: 93,
			MemAvailable: true, MemPercent: 91,
		},
	}
	evaluateClusterHealth(critical)
	if critical.Status != HealthCritical {
		t.Errorf("critical status = %s", critical.Status)
	}
	if critical.Score > 40 {
		t.Errorf("critical score = %d", critical.Score)
	}
	titles := map[string]bool{}
	for _, is := range critical.Issues {
		titles[is.Title] = true
	}
	for _, want := range []string{"存在无 Leader 分区", "副本同步不足", "Broker 离线", "磁盘使用率偏高", "CPU 使用率偏高", "内存使用率偏高"} {
		if !titles[want] {
			t.Errorf("missing issue %q in %+v", want, critical.Issues)
		}
	}
}

func TestParsePrometheus(t *testing.T) {
	text := `# HELP test metric
# TYPE test counter
kafka_server_requests_total{cluster="prod",topic="orders"} 42
node_disk_read_bytes_total{device="sda",mountpoint="/data"} 1024.5
label_with_escape{path="a\"b\\c"} 7
malformed line without value
empty_metric{}
`
	samples := parsePrometheus(text)
	if len(samples) != 3 {
		t.Fatalf("samples = %d: %+v", len(samples), samples)
	}
	if samples[0].name != "kafka_server_requests_total" || samples[0].labels["topic"] != "orders" || samples[0].value != 42 {
		t.Errorf("sample[0] = %+v", samples[0])
	}
	if samples[1].labels["mountpoint"] != "/data" || samples[1].value != 1024.5 {
		t.Errorf("sample[1] = %+v", samples[1])
	}
	if samples[2].labels["path"] != `a"b\c` || samples[2].value != 7 {
		t.Errorf("sample[2] = %+v", samples[2])
	}
}

func TestComputeMetricsGauges(t *testing.T) {
	at := time.Now()
	samples := parsePrometheus(`process_cpu_load 0.42
jvm_memory_bytes_used{area="heap"} 536870912
jvm_memory_bytes_max{area="heap"} 1073741824
process_io_read_bytes_total 100
process_io_write_bytes_total 200
`)
	prev := &seriesPrev{At: at.Add(-2 * time.Second), Series: map[string]float64{
		"process_io_read_bytes_total":  0,
		"process_io_write_bytes_total": 100,
	}}
	v := computeMetrics(samples, prev, at)
	if !v.CPUAvailable || v.CPUPercent < 41.9 || v.CPUPercent > 42.1 {
		t.Errorf("cpu = %v available=%v", v.CPUPercent, v.CPUAvailable)
	}
	if !v.MemAvailable || v.MemPercent < 49.9 || v.MemPercent > 50.1 || v.MemUsedBytes != 536870912 || v.MemTotalBytes != 1073741824 {
		t.Errorf("mem = %+v", v)
	}
	if !v.IOAvailable || v.DiskReadBps < 49.9 || v.DiskReadBps > 50.1 || v.DiskWriteBps < 49.9 || v.DiskWriteBps > 50.1 {
		t.Errorf("io read=%v write=%v avail=%v", v.DiskReadBps, v.DiskWriteBps, v.IOAvailable)
	}
	if v.Note != "" {
		t.Errorf("unexpected note: %q", v.Note)
	}
}

func TestComputeMetricsCountersFirstAndSecondScrape(t *testing.T) {
	body := `node_cpu_seconds_total{cpu="0",mode="idle"} 75
node_cpu_seconds_total{cpu="0",mode="user"} 20
node_cpu_seconds_total{cpu="0",mode="system"} 5
node_memory_MemTotal_bytes 1000
node_memory_MemAvailable_bytes 250
node_disk_read_bytes_total{device="sda"} 2048
node_disk_written_bytes_total{device="sda"} 1024
node_disk_io_time_seconds_total{device="sda"} 0.1
node_disk_read_bytes_total{device="loop0"} 999999
node_network_receive_bytes_total{interface="eth0"} 4096
node_network_transmit_bytes_total{interface="eth0"} 2048
node_network_receive_bytes_total{interface="lo"} 999999
node_load1 0.75
`
	at := time.Now()
	samples := parsePrometheus(body)

	first := computeMetrics(samples, nil, at)
	if first.CPUAvailable || first.IOAvailable || first.NetAvailable {
		t.Errorf("first scrape should not have counter rates: %+v", first)
	}
	if !strings.Contains(first.Note, "首次采样") {
		t.Errorf("first scrape note = %q", first.Note)
	}
	if !first.MemAvailable || first.MemUsedBytes != 750 || first.MemPercent != 75 {
		t.Errorf("first scrape mem = %+v", first)
	}

	// Advance all counters by one second.
	prev := &seriesPrev{At: at, Series: map[string]float64{
		"node_cpu_seconds_total{cpu=\"0\",mode=\"idle\"}":       67.5,
		"node_cpu_seconds_total{cpu=\"0\",mode=\"user\"}":       17.5,
		"node_cpu_seconds_total{cpu=\"0\",mode=\"system\"}":     5,
		"node_disk_read_bytes_total{device=\"sda\"}":            1024,
		"node_disk_written_bytes_total{device=\"sda\"}":         512,
		"node_disk_io_time_seconds_total{device=\"sda\"}":       0,
		"node_network_receive_bytes_total{interface=\"eth0\"}":  0,
		"node_network_transmit_bytes_total{interface=\"eth0\"}": 0,
	}}
	second := computeMetrics(samples, prev, at.Add(time.Second))
	if !second.CPUAvailable || second.CPUPercent < 24.9 || second.CPUPercent > 25.1 {
		t.Errorf("second cpu = %v available=%v", second.CPUPercent, second.CPUAvailable)
	}
	if !second.IOAvailable || second.DiskReadBps < 1023 || second.DiskReadBps > 1025 || second.DiskWriteBps < 511 || second.DiskWriteBps > 513 {
		t.Errorf("second io read=%v write=%v avail=%v", second.DiskReadBps, second.DiskWriteBps, second.IOAvailable)
	}
	if second.DiskIOUtil < 9.9 || second.DiskIOUtil > 10.1 {
		t.Errorf("second io util = %v", second.DiskIOUtil)
	}
	if !second.NetAvailable || second.NetRxBps < 4095 || second.NetRxBps > 4097 || second.NetTxBps < 2047 || second.NetTxBps > 2049 {
		t.Errorf("second net rx=%v tx=%v avail=%v", second.NetRxBps, second.NetTxBps, second.NetAvailable)
	}
	if !second.LoadAvailable || second.Load1 != 0.75 {
		t.Errorf("second load = %+v", second)
	}
}

func TestCollectMetricsPerBrokerTemplate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/b1/metrics":
			fmt.Fprint(w, "process_cpu_load 0.20\nprocess_resident_memory_bytes 1048576\n")
		case "/b2/metrics":
			fmt.Fprint(w, "process_cpu_load 0.60\nprocess_resident_memory_bytes 2097152\n")
		default:
			http.Error(w, "boom", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	brokers := []BrokerInfo{{ID: 1, Host: "127.0.0.1"}, {ID: 2, Host: "127.0.0.1"}}
	m, prev := collectMetrics(context.Background(), srv.URL+"/b{broker}/metrics", brokers, nil)
	if !m.Configured || !m.PerBroker || !m.Available {
		t.Fatalf("metrics = %+v", m)
	}
	if len(m.Brokers) != 2 {
		t.Fatalf("brokers = %+v", m.Brokers)
	}
	if m.Brokers[0].CPUPercent < 19.9 || m.Brokers[0].CPUPercent > 20.1 {
		t.Errorf("broker 1 cpu = %v", m.Brokers[0].CPUPercent)
	}
	if m.Brokers[1].CPUPercent < 59.9 || m.Brokers[1].CPUPercent > 60.1 {
		t.Errorf("broker 2 cpu = %v", m.Brokers[1].CPUPercent)
	}
	if m.CPUPercent < 39.9 || m.CPUPercent > 40.1 {
		t.Errorf("aggregate cpu = %v", m.CPUPercent)
	}
	if m.MemUsedBytes != 1048576+2097152 {
		t.Errorf("aggregate mem = %d", m.MemUsedBytes)
	}
	if prev == nil || len(prev.Brokers) != 2 {
		t.Errorf("prev = %+v", prev)
	}

	// Partial failure: broker 2 path fails, broker 1 still succeeds.
	brokers[1].ID = 9
	m2, _ := collectMetrics(context.Background(), srv.URL+"/b{broker}/metrics", brokers, nil)
	if !m2.Available {
		t.Errorf("partial failure should still be available: %+v", m2)
	}
	if m2.Brokers[1].Error == "" {
		t.Errorf("expected error for broker 9: %+v", m2.Brokers[1])
	}
	if !strings.Contains(m2.Note, "部分 Broker") {
		t.Errorf("note = %q", m2.Note)
	}
}

func TestCollectMetricsUnconfiguredAndError(t *testing.T) {
	m, prev := collectMetrics(context.Background(), "   ", nil, nil)
	if m.Configured || m.Available || prev != nil {
		t.Errorf("unconfigured metrics = %+v prev=%v", m, prev)
	}
	if m.CPUPercent != -1 || m.MemPercent != -1 || m.DiskIOUtil != -1 {
		t.Errorf("unconfigured sentinels = %+v", m)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusBadGateway)
	}))
	defer srv.Close()
	m2, _ := collectMetrics(context.Background(), srv.URL, nil, nil)
	if !m2.Configured || m2.Available || !strings.Contains(m2.Error, "HTTP 502") {
		t.Errorf("error metrics = %+v", m2)
	}
}

func TestFormatBytes(t *testing.T) {
	cases := map[int64]string{
		-1:            "-",
		0:             "0 B",
		1023:          "1023 B",
		1024:          "1.0 KiB",
		1536:          "1.5 KiB",
		1048576:       "1.0 MiB",
		1073741824:    "1.0 GiB",
		1099511627776: "1.0 TiB",
	}
	for in, want := range cases {
		if got := formatBytes(in); got != want {
			t.Errorf("formatBytes(%d) = %q, want %q", in, got, want)
		}
	}
}
