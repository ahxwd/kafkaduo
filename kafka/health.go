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
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Cluster health status values.
const (
	HealthHealthy  = "healthy"
	HealthWarning  = "warning"
	HealthCritical = "critical"
)

// HealthIssue is one actionable finding of the cluster health check.
type HealthIssue struct {
	Severity string `json:"severity"` // "critical" | "warning" | "info"
	Title    string `json:"title"`
	Detail   string `json:"detail"`
}

// DiskDirTopic is one topic's aggregate log size inside a log directory.
type DiskDirTopic struct {
	Topic      string `json:"topic"`
	Bytes      int64  `json:"bytes"`
	Partitions int    `json:"partitions,omitempty"`
}

// DiskDir is one log directory reported by DescribeLogDirs.
type DiskDir struct {
	Broker     int32  `json:"broker"`
	Dir        string `json:"dir"`
	LogBytes   int64  `json:"log_bytes"`
	Partitions int    `json:"partitions"`
	// Topics breaks the directory's log bytes down by topic, largest first.
	Topics []DiskDirTopic `json:"topics,omitempty"`
	// Capacity fields are -1 when the broker does not report them (Kafka
	// below 3.3, remote storage, or old protocol versions).
	TotalBytes  int64   `json:"total_bytes"`
	UsableBytes int64   `json:"usable_bytes"`
	UsedBytes   int64   `json:"used_bytes"`
	Usage       float64 `json:"usage"` // 0..1, -1 when unknown
	IsCordoned  bool    `json:"is_cordoned,omitempty"`
	Err         string  `json:"error,omitempty"`
}

// DiskSummary aggregates disk capacity and Kafka log size across all log dirs.
type DiskSummary struct {
	TotalBytes    int64   `json:"total_bytes"`
	UsableBytes   int64   `json:"usable_bytes"`
	UsedBytes     int64   `json:"used_bytes"`
	Usage         float64 `json:"usage"` // 0..1, -1 when unknown
	LogBytes      int64   `json:"log_bytes"`
	CapacityKnown bool    `json:"capacity_known"`
	Dirs          int     `json:"dirs"`
	CordonedDirs  int     `json:"cordoned_dirs"`
}

// BrokerHealth is the protocol-derived health and disk view of one broker.
type BrokerHealth struct {
	ID                int32   `json:"id"`
	Host              string  `json:"host"`
	Port              int32   `json:"port"`
	Rack              string  `json:"rack,omitempty"`
	IsController      bool    `json:"is_controller"`
	LeaderPartitions  int     `json:"leader_partitions"`
	ReplicaPartitions int     `json:"replica_partitions"`
	LogBytes          int64   `json:"log_bytes"`
	DiskDirs          int     `json:"disk_dirs"`
	CordonedDirs      int     `json:"cordoned_dirs"`
	DiskTotalBytes    int64   `json:"disk_total_bytes"`
	DiskUsableBytes   int64   `json:"disk_usable_bytes"`
	DiskUsedBytes     int64   `json:"disk_used_bytes"`
	DiskUsage         float64 `json:"disk_usage"` // 0..1, -1 when unknown
}

// ClusterHealth is a full health & resource snapshot of a cluster. Everything
// except Metrics comes straight from the Kafka protocol (Metadata +
// DescribeLogDirs); Metrics comes from the optional Prometheus metrics source.
type ClusterHealth struct {
	ClusterID        string `json:"cluster_id,omitempty"`
	Controller       int32  `json:"controller"`
	ControllerOnline bool   `json:"controller_online"`

	Brokers          int     `json:"brokers"`
	ExpectedBrokers  int     `json:"expected_brokers"`
	OfflineBrokerIDs []int32 `json:"offline_broker_ids,omitempty"`

	Topics            int `json:"topics"`
	InternalTopics    int `json:"internal_topics"`
	Partitions        int `json:"partitions"`
	LeaderPartitions  int `json:"leader_partitions"`
	UnderReplicated   int `json:"under_replicated"`
	OfflinePartitions int `json:"offline_partitions"`
	OfflineReplicas   int `json:"offline_replicas"`
	LeaderSkew        int `json:"leader_skew"`
	TopicErrors       int `json:"topic_errors"`
	// TopicHealth classifies every topic's partitions into offline,
	// under-replicated and leader-skew anomalies (read-only).
	TopicHealth []TopicHealth `json:"topic_health,omitempty"`

	UnderReplicatedSamples []string `json:"under_replicated_samples,omitempty"`
	OfflineSamples         []string `json:"offline_samples,omitempty"`

	Score       int           `json:"score"`
	Status      string        `json:"status"`
	StatusLabel string        `json:"status_label"`
	Issues      []HealthIssue `json:"issues,omitempty"`
	CheckedAt   time.Time     `json:"checked_at"`

	Disk       DiskSummary `json:"disk"`
	Dirs       []DiskDir   `json:"dirs,omitempty"`
	LogDirsErr string      `json:"log_dirs_error,omitempty"`
	// LogDirsPartial is true when some brokers failed DescribeLogDirs while
	// other brokers still returned usable directory data. FailedLogDirBrokers
	// lists the node IDs that failed so the UI can report partial results.
	LogDirsPartial      bool    `json:"log_dirs_partial,omitempty"`
	FailedLogDirBrokers []int32 `json:"failed_log_dir_brokers,omitempty"`
	// LogDirsUnsupported is true when DescribeLogDirs failed because the
	// cluster's Kafka version predates the API (Kafka < 1.0). It is an
	// expected limitation of old clusters, not a fault of the cluster.
	LogDirsUnsupported bool           `json:"log_dirs_unsupported,omitempty"`
	BrokersHealth      []BrokerHealth `json:"brokers_health"`

	Metrics ResourceMetrics `json:"metrics"`
}

// CollectHealth gathers cluster health from Metadata, DescribeLogDirs and the
// optional Prometheus metrics endpoint. Metadata failure is returned as an
// error; DescribeLogDirs and metrics failures degrade gracefully into the
// snapshot (LogDirsErr / Metrics.Error) so the rest stays visible.
func CollectHealth(ctx context.Context, p ClusterProfile, metricsURL string, prev *MetricsPrev) (*ClusterHealth, *MetricsPrev, error) {
	cl, target, err := BuildClient(ctx, p)
	if err != nil {
		debugf("health", "CollectHealth BuildClient error: %v", err)
		return nil, prev, err
	}
	defer cl.Close()
	return CollectHealthWithClient(ctx, cl, p, target, metricsURL, prev)
}

// CollectHealthWithClient collects cluster health using an already connected
// session client. It never closes cl. target may be nil for callers that only
// have a client; the loopback rewrite and ZK offline checks then degrade
// gracefully.
func CollectHealthWithClient(ctx context.Context, cl *kgo.Client, p ClusterProfile, target *ResolvedTarget, metricsURL string, prev *MetricsPrev) (*ClusterHealth, *MetricsPrev, error) {
	if cl == nil {
		return CollectHealth(ctx, p, metricsURL, prev)
	}
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()

	adm := kadm.NewClient(cl)
	meta, err := freshMetadata(cctx, cl, false)
	if err != nil {
		debugf("health", "CollectHealth metadata error: %v", err)
		return nil, prev, errors.New(FriendlyError(err))
	}
	logMetadataBrokers("health", "CollectHealth", meta)

	h := &ClusterHealth{
		ClusterID:  meta.Cluster,
		Controller: meta.Controller,
		Topics:     0,
		Disk:       DiskSummary{Usage: -1},
		Metrics:    newEmptyMetrics(),
		CheckedAt:  time.Now(),
	}

	// Brokers from metadata.
	rewriteHost := ""
	if target != nil {
		rewriteHost = loopbackRewriteHost(target.Bootstrap)
	}
	brokers := make([]BrokerInfo, 0, len(meta.Brokers))
	index := make(map[int32]int, len(meta.Brokers))
	for _, b := range meta.Brokers {
		host := b.Host
		if rewriteHost != "" && isLoopbackHost(host) {
			host = rewriteHost
		}
		bh := BrokerHealth{
			ID: b.NodeID, Host: host, Port: b.Port,
			IsController: b.NodeID == meta.Controller,
			DiskUsage:    -1,
		}
		if b.Rack != nil {
			bh.Rack = *b.Rack
		}
		index[b.NodeID] = len(h.BrokersHealth)
		h.BrokersHealth = append(h.BrokersHealth, bh)
		brokers = append(brokers, BrokerInfo{
			ID: b.NodeID, Host: host, Port: b.Port, Rack: bh.Rack,
			IsController: bh.IsController,
		})
	}
	sort.Slice(h.BrokersHealth, func(i, j int) bool { return h.BrokersHealth[i].ID < h.BrokersHealth[j].ID })
	sort.Slice(brokers, func(i, j int) bool { return brokers[i].ID < brokers[j].ID })
	index = make(map[int32]int, len(h.BrokersHealth))
	for i, bh := range h.BrokersHealth {
		index[bh.ID] = i
	}
	h.Brokers = len(h.BrokersHealth)
	_, h.ControllerOnline = index[meta.Controller]

	// Offline brokers detectable through ZooKeeper discovery.
	if target != nil && target.Discovery != nil {
		h.ExpectedBrokers = len(target.Discovery.Brokers)
		for _, zb := range target.Discovery.Brokers {
			id, err := strconv.Atoi(strings.TrimSpace(zb.ID))
			if err != nil {
				continue
			}
			if _, ok := index[int32(id)]; !ok {
				h.OfflineBrokerIDs = append(h.OfflineBrokerIDs, int32(id))
			}
		}
		sort.Slice(h.OfflineBrokerIDs, func(i, j int) bool { return h.OfflineBrokerIDs[i] < h.OfflineBrokerIDs[j] })
	} else {
		h.ExpectedBrokers = len(h.BrokersHealth)
	}

	// Partition / ISR health from metadata.
	for _, name := range meta.Topics.Names() {
		td := meta.Topics[name]
		h.Topics++
		if td.IsInternal {
			h.InternalTopics++
		}
		if td.Err != nil {
			h.TopicErrors++
		}
		parts := td.Partitions.Sorted()
		for _, pd := range parts {
			h.Partitions++
			if pd.Leader >= 0 {
				h.LeaderPartitions++
				if idx, ok := index[pd.Leader]; ok {
					h.BrokersHealth[idx].LeaderPartitions++
				}
			} else {
				h.OfflinePartitions++
				if len(h.OfflineSamples) < 3 {
					h.OfflineSamples = append(h.OfflineSamples, fmt.Sprintf("%s-%d", name, pd.Partition))
				}
			}
			for _, rep := range pd.Replicas {
				if idx, ok := index[rep]; ok {
					h.BrokersHealth[idx].ReplicaPartitions++
				}
			}
			h.OfflineReplicas += len(pd.OfflineReplicas)
			if len(pd.Replicas) > 0 && len(pd.ISR) < len(pd.Replicas) {
				h.UnderReplicated++
				if len(h.UnderReplicatedSamples) < 3 {
					h.UnderReplicatedSamples = append(h.UnderReplicatedSamples,
						fmt.Sprintf("%s-%d (ISR %d/%d)", name, pd.Partition, len(pd.ISR), len(pd.Replicas)))
				}
			}
		}
		h.recordTopicHealth(BuildTopicHealth(name, td.IsInternal, parts, len(meta.Brokers)))
	}

	// Log dirs: partition sizes and (Kafka 3.3+) volume capacity.
	dirs, dirErr := adm.DescribeAllLogDirs(cctx, nil)
	if dirErr != nil {
		if brokerTooOldErr(dirErr) {
			h.LogDirsUnsupported = true
			if len(dirs) == 0 {
				h.LogDirsErr = "当前 Kafka 集群版本过旧，不支持 DescribeLogDirs（需要 Kafka 1.0+），已跳过日志目录与卷容量采集"
			} else {
				h.LogDirsErr = "部分 Broker 版本过旧，不支持 DescribeLogDirs（需要 Kafka 1.0+），仅显示支持该接口的节点"
			}
			debugf("health", "DescribeLogDirs unsupported by broker version: %v", dirErr)
		} else {
			h.LogDirsErr = FriendlyError(dirErr)
			h.FailedLogDirBrokers = logDirFailedBrokers(dirErr)
			h.LogDirsPartial = len(h.FailedLogDirBrokers) > 0 && len(dirs) > 0
			debugf("health", "DescribeLogDirs partial failure: brokers=%v err=%v", h.FailedLogDirBrokers, dirErr)
		}
	}
	for _, d := range dirs.Sorted() {
		dd := DiskDir{
			Broker: d.Broker, Dir: d.Dir,
			LogBytes: d.Size(), Partitions: countDirPartitions(d.Topics),
			Topics:     diskDirTopics(d.Topics),
			TotalBytes: d.TotalBytes, UsableBytes: d.UsableBytes,
			Usage: -1, IsCordoned: d.IsCordoned,
		}
		if d.Err != nil {
			dd.Err = FriendlyError(d.Err)
		}
		if d.TotalBytes > 0 && d.UsableBytes >= 0 {
			usable := d.UsableBytes
			if usable > d.TotalBytes {
				usable = d.TotalBytes
			}
			dd.UsableBytes = usable
			dd.UsedBytes = d.TotalBytes - usable
			dd.Usage = float64(dd.UsedBytes) / float64(d.TotalBytes)
		}
		h.Dirs = append(h.Dirs, dd)

		idx, ok := index[d.Broker]
		if !ok || d.Err != nil {
			continue
		}
		bh := &h.BrokersHealth[idx]
		bh.LogBytes += dd.LogBytes
		bh.DiskDirs++
		if d.IsCordoned {
			bh.CordonedDirs++
		}
		if dd.TotalBytes > 0 && dd.UsableBytes >= 0 {
			bh.DiskTotalBytes += dd.TotalBytes
			bh.DiskUsableBytes += dd.UsableBytes
			bh.DiskUsedBytes += dd.UsedBytes
		}
		h.Disk.LogBytes += dd.LogBytes
		h.Disk.Dirs++
		if d.IsCordoned {
			h.Disk.CordonedDirs++
		}
		if dd.TotalBytes > 0 && dd.UsableBytes >= 0 {
			h.Disk.TotalBytes += dd.TotalBytes
			h.Disk.UsableBytes += dd.UsableBytes
			h.Disk.UsedBytes += dd.UsedBytes
			h.Disk.CapacityKnown = true
		}
	}
	for i := range h.BrokersHealth {
		bh := &h.BrokersHealth[i]
		if bh.DiskTotalBytes > 0 {
			bh.DiskUsage = float64(bh.DiskUsedBytes) / float64(bh.DiskTotalBytes)
		}
	}
	if h.Disk.TotalBytes > 0 {
		h.Disk.Usage = float64(h.Disk.UsedBytes) / float64(h.Disk.TotalBytes)
	}

	// Optional host metrics.
	nextPrev := prev
	h.Metrics, nextPrev = collectMetrics(cctx, metricsURL, brokers, prev)

	evaluateClusterHealth(h)
	return h, nextPrev, nil
}

// brokerTooOldErr reports whether err is franz-go's "broker is too old"
// error, either directly or wrapped inside kadm's per-broker ShardErrors
// (for example "request describeLogDir has 7 separate shard errors, first:
// broker is too old; ...").
func brokerTooOldErr(err error) bool {
	if err == nil {
		return false
	}
	const marker = "broker is too old"
	isTooOld := func(e error) bool {
		return e != nil && strings.Contains(strings.ToLower(e.Error()), marker)
	}
	var se *kadm.ShardErrors
	if errors.As(err, &se) {
		if len(se.Errs) == 0 {
			return false
		}
		for _, shard := range se.Errs {
			if !isTooOld(shard.Err) {
				return false
			}
		}
		return true
	}
	return isTooOld(err)
}

func countDirPartitions(topics kadm.DescribedLogDirTopics) int {
	n := 0
	topics.Each(func(kadm.DescribedLogDirPartition) { n++ })
	return n
}

// evaluateClusterHealth derives the score, status label and issue list from
// the raw counters, disk usage and metrics.
func evaluateClusterHealth(h *ClusterHealth) {
	score := 100
	add := func(sev, title, detail string) {
		h.Issues = append(h.Issues, HealthIssue{Severity: sev, Title: title, Detail: detail})
	}

	if h.OfflinePartitions > 0 {
		score -= 35
		add("critical", "存在无 Leader 分区",
			fmt.Sprintf("%d 个分区没有 Leader，相关 Topic 无法写入与消费（如 %s）", h.OfflinePartitions, strings.Join(h.OfflineSamples, "、")))
	}
	if h.UnderReplicated > 0 {
		penalty := 5 + h.UnderReplicated
		if penalty > 20 {
			penalty = 20
		}
		score -= penalty
		add("warning", "副本同步不足",
			fmt.Sprintf("%d 个分区 ISR 少于副本数（如 %s），副本缺失时存在数据丢失风险", h.UnderReplicated, strings.Join(h.UnderReplicatedSamples, "、")))
	}
	if len(h.OfflineBrokerIDs) > 0 {
		score -= 25
		add("critical", "Broker 离线",
			fmt.Sprintf("ZooKeeper 中登记但元数据缺失的 Broker：%s", joinInt32(h.OfflineBrokerIDs)))
	}
	if !h.ControllerOnline {
		score -= 25
		add("critical", "Controller 不可用", fmt.Sprintf("Controller ID=%d 不在在线 Broker 列表中，集群管理操作可能失败", h.Controller))
	}
	if h.TopicErrors > 0 {
		score -= 5
		add("warning", "部分 Topic 元数据异常", fmt.Sprintf("%d 个 Topic 返回错误，可能正在删除或分区不可用", h.TopicErrors))
	}
	if h.LeaderSkew > 0 {
		score -= 5
		add("warning", "Leader 分布不均",
			fmt.Sprintf("%d 个分区的 Leader 集中在少数 Broker 上，可能造成热点与负载倾斜", h.LeaderSkew))
	}

	// Disk usage: report the worst directories (capacity reported by Kafka 3.3+).
	maxUsage := -1.0
	var badDirs []DiskDir
	for _, d := range h.Dirs {
		if d.Err != "" {
			continue
		}
		if d.Usage > maxUsage {
			maxUsage = d.Usage
		}
		if d.Usage >= 0.8 || d.IsCordoned {
			badDirs = append(badDirs, d)
		}
	}
	sort.SliceStable(badDirs, func(i, j int) bool { return badDirs[i].Usage > badDirs[j].Usage })
	for i, d := range badDirs {
		if i >= 3 {
			break
		}
		if d.IsCordoned {
			add("warning", "日志目录已隔离",
				fmt.Sprintf("Broker %d · %s 已被标记为 cordoned，新的副本不会分配到该目录", d.Broker, d.Dir))
			continue
		}
		sev := "warning"
		if d.Usage >= 0.9 {
			sev = "critical"
		}
		add(sev, "磁盘使用率偏高",
			fmt.Sprintf("Broker %d · %s 已用 %.1f%%（已用 %s / 总量 %s，剩余 %s）",
				d.Broker, d.Dir, d.Usage*100, formatBytes(d.UsedBytes), formatBytes(d.TotalBytes), formatBytes(d.UsableBytes)))
	}
	switch {
	case maxUsage >= 0.9:
		score -= 15
	case maxUsage >= 0.8:
		score -= 8
	case maxUsage >= 0.7:
		score -= 4
	}
	if h.LogDirsPartial && len(h.FailedLogDirBrokers) > 0 {
		add("warning", "部分 Broker 日志目录采集失败",
			fmt.Sprintf("Broker %s 的 DescribeLogDirs 失败，其余节点数据正常：%s", joinInt32(h.FailedLogDirBrokers), h.LogDirsErr))
	} else if h.LogDirsErr != "" {
		if h.LogDirsUnsupported {
			add("info", "日志目录信息不可用",
				h.LogDirsErr+"；Broker、Topic、分区与消费组信息不受影响")
		} else {
			add("info", "日志目录信息不可用",
				"DescribeLogDirs 失败："+h.LogDirsErr+"（可能是 Kafka 版本较旧或当前账号缺少 Describe 权限）")
		}
	}

	// Resource pressure warnings from the optional metrics source.
	if h.Metrics.Available {
		if h.Metrics.CPUAvailable && h.Metrics.CPUPercent >= 90 {
			score -= 5
			add("warning", "CPU 使用率偏高", fmt.Sprintf("集群平均 CPU 使用率 %.1f%%，可能影响请求处理延迟", h.Metrics.CPUPercent))
		}
		if h.Metrics.MemAvailable && h.Metrics.MemPercent >= 90 {
			score -= 5
			add("warning", "内存使用率偏高", fmt.Sprintf("集群内存使用率 %.1f%%，接近上限", h.Metrics.MemPercent))
		}
		if h.Metrics.IOAvailable && h.Metrics.DiskIOUtil >= 95 {
			score -= 3
			add("warning", "磁盘 IO 繁忙", fmt.Sprintf("磁盘 IO 利用率 %.1f%%，写入可能成为瓶颈", h.Metrics.DiskIOUtil))
		}
	}

	score = clampInt(score, 0, 100)
	h.Score = score
	switch {
	case h.OfflinePartitions > 0 || len(h.OfflineBrokerIDs) > 0 || !h.ControllerOnline || maxUsage >= 0.9 || score < 60:
		h.Status = HealthCritical
		h.StatusLabel = "严重"
	case h.UnderReplicated > 0 || h.TopicErrors > 0 || h.LeaderSkew > 0 || maxUsage >= 0.8 || score < 85:
		h.Status = HealthWarning
		h.StatusLabel = "警告"
	default:
		h.Status = HealthHealthy
		h.StatusLabel = "健康"
	}
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func joinInt32(v []int32) string {
	parts := make([]string, len(v))
	for i, n := range v {
		parts[i] = strconv.Itoa(int(n))
	}
	return strings.Join(parts, ", ")
}

// formatBytes renders a byte count with binary units.
func formatBytes(n int64) string {
	if n < 0 {
		return "-"
	}
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	units := []string{"KiB", "MiB", "GiB", "TiB", "PiB"}
	val := float64(n)
	idx := -1
	for val >= unit && idx < len(units)-1 {
		val /= unit
		idx++
	}
	return fmt.Sprintf("%.1f %s", val, units[idx])
}
