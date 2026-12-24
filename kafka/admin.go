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
	"net"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestStep is one stage of a connection test, shown as a checklist in the UI.
type TestStep struct {
	Name       string `json:"name"`
	Status     string `json:"status"` // "ok" | "error" | "skipped"
	Detail     string `json:"detail"`
	DurationMs int64  `json:"duration_ms"`
}

// ConnectionTestResult is the structured outcome of TestConnection.
type ConnectionTestResult struct {
	OK           bool            `json:"ok"`
	Steps        []TestStep      `json:"steps"`
	Bootstrap    []string        `json:"bootstrap,omitempty"`
	ZK           *ZKDiscovery    `json:"zk,omitempty"`
	Effective    EffectiveConfig `json:"effective"`
	Brokers      int             `json:"brokers"`
	Topics       int             `json:"topics"`
	ControllerID int32           `json:"controller_id"`
	ClusterID    string          `json:"cluster_id,omitempty"`
	ElapsedMs    int64           `json:"elapsed_ms"`
	Error        string          `json:"error,omitempty"`
}

// FriendlyError turns common Kafka / network errors into actionable Chinese
// messages while keeping the original error text for diagnosis.
func FriendlyError(err error) string {
	if err == nil {
		return ""
	}
	raw := err.Error()
	// Already formatted by an inner call (for example a layer returning
	// errors.New(FriendlyError(err))): keep the message as-is instead of
	// nesting the same prefix twice.
	for _, prefix := range []string{
		"操作超时：", "操作已取消", "连接被拒绝：目标端口未监听或被防火墙拦截",
		"域名解析失败，请检查主机名：", "TLS 握手失败：", "连接超时：请检查网络、端口与防火墙",
		"SASL 认证失败：", "已触发客户端配额限制：", "当前账号没有执行该操作的权限：",
		"Topic 或分区不存在：", "消费组不存在：", "副本因子无效：", "分区数无效：",
		"Topic 名称不合法", "Broker 未开启 Topic 删除", "消费组正在重平衡或有活跃成员",
		"消费组仍有活跃成员，无法删除：", "消费组不存在：",
		"Offset 超出范围：", "Broker 不支持该 SASL 机制：", "Topic 已存在",
	} {
		if strings.HasPrefix(raw, prefix) {
			return raw
		}
	}
	var ke *kerr.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "操作超时：请检查网络连通性、地址端口，或适当增大超时配置（" + raw + "）"
	case errors.Is(err, context.Canceled):
		return "操作已取消"
	case errors.As(err, &ke):
		switch ke {
		case kerr.SaslAuthenticationFailed:
			return "SASL 认证失败：请检查用户名、密码与 sasl_mechanism（" + raw + "）"
		case kerr.UnsupportedSaslMechanism:
			return "Broker 不支持该 SASL 机制：" + raw
		case kerr.TopicAlreadyExists:
			return "Topic 已存在"
		case kerr.UnknownTopicOrPartition:
			return "Topic 或分区不存在：" + raw
		case kerr.InvalidReplicationFactor:
			return "副本因子无效：不能超过存活 Broker 数量"
		case kerr.InvalidReplicaAssignment:
			return "目标副本分配无效：请检查 Broker 是否存在且副本列表合法"
		case kerr.NoReassignmentInProgress:
			return "当前没有进行中的重分配：" + raw
		case kerr.InvalidPartitions:
			return "分区数无效：必须大于 0"
		case kerr.InvalidTopicException:
			return "Topic 名称不合法（只允许字母、数字、点、下划线和短横线）：" + raw
		case kerr.ClusterAuthorizationFailed, kerr.TopicAuthorizationFailed, kerr.GroupAuthorizationFailed:
			return "当前账号没有执行该操作的权限：" + raw
		case kerr.TopicDeletionDisabled:
			return "Broker 未开启 Topic 删除（delete.topic.enable=false）"
		case kerr.GroupIDNotFound:
			return "消费组不存在：" + raw
		case kerr.NonEmptyGroup:
			return "消费组仍有活跃成员，无法删除：" + raw
		case kerr.UnknownMemberID, kerr.IllegalGeneration:
			return "消费组正在重平衡或有活跃成员，请稍后重试：" + raw
		case kerr.OffsetOutOfRange:
			return "Offset 超出范围：" + raw
		default:
			return raw
		}
	}
	lower := strings.ToLower(raw)
	switch {
	case strings.Contains(lower, "no such host"):
		return "域名解析失败，请检查主机名：" + raw
	case strings.Contains(lower, "connection refused"), strings.Contains(lower, "actively refused"), strings.Contains(lower, "connectex"):
		return "连接被拒绝：目标端口未监听或被防火墙拦截（" + raw + "）"
	case strings.Contains(lower, "x509") || strings.Contains(lower, "tls:") || strings.Contains(lower, "certificate"):
		return "TLS 握手失败：请检查证书，或开启“跳过 TLS 证书校验”用于自签名集群（" + raw + "）"
	case strings.Contains(lower, "i/o timeout"), strings.Contains(lower, "timeout"):
		return "连接超时：请检查网络、端口与防火墙（" + raw + "）"
	case strings.Contains(lower, "authentication") || strings.Contains(lower, "sasl"):
		return "SASL 认证失败：请检查用户名、密码与认证机制（" + raw + "）"
	case strings.Contains(lower, "client quota"):
		return "已触发客户端配额限制：" + raw
	case strings.Contains(lower, "broker is too old"):
		return "Broker 版本过旧或不支持该请求：该功能需要较新的 Kafka 协议（例如 Topic 配置查看/修改需要 Kafka 0.11+，Topic 创建/删除需要 0.10.1+）；请确认连接配置中的 Kafka 版本与集群实际版本一致，或升级集群（" + raw + "）"
	}
	return raw
}

// connectionProbe is the internal outcome of a connection handshake. When the
// probe succeeds it carries the live client, resolved target and metadata so
// the caller can reuse the same connection for the initial broker/topic load
// instead of opening several short-lived clients.
type connectionProbe struct {
	Result   *ConnectionTestResult
	Client   *kgo.Client
	Target   *ResolvedTarget
	Metadata kadm.Metadata
}

// TestConnection validates the profile, resolves brokers (directly or through
// ZooKeeper) and performs a Kafka handshake with metadata requests. Each
// stage is reported as a step so ZK/chroot issues can be told apart from
// Kafka authentication or network issues.
func TestConnection(ctx context.Context, p ClusterProfile) *ConnectionTestResult {
	probe := probeConnection(ctx, p)
	if probe.Client != nil {
		probe.Client.Close()
	}
	return probe.Result
}

func probeConnection(ctx context.Context, p ClusterProfile) *connectionProbe {
	start := time.Now()
	p.Normalize()
	res := &ConnectionTestResult{Effective: p.Effective(""), ControllerID: -1}
	debugf("test", "TestConnection name=%q mode=%s bootstrap=%q zk_enabled=%v zk_hosts=%q chroot=%q security=%s version=%s client.id=%s",
		p.Name, p.DiscoveryMode, p.BootstrapServers, p.ZKDiscoveryEnabled, p.ZKHosts, ChrootDisplay(p.ZKChroot), p.SecurityProtocol, p.EffectiveKafkaVersion(), p.ClientID)
	defer func() { res.ElapsedMs = time.Since(start).Milliseconds() }()

	// Step 1: validation.
	t0 := time.Now()
	problems := p.Validate()
	// Duplicate-key notices are warnings, not blocking errors.
	var blocking []string
	for _, pr := range problems {
		if !strings.Contains(pr, "后者将覆盖前者") {
			blocking = append(blocking, pr)
		}
	}
	if len(blocking) > 0 {
		res.Steps = append(res.Steps, TestStep{
			Name: "配置校验", Status: "error",
			Detail: strings.Join(blocking, "；"), DurationMs: time.Since(t0).Milliseconds(),
		})
		res.Error = "配置校验未通过"
		return &connectionProbe{Result: res}
	}
	res.Steps = append(res.Steps, TestStep{
		Name: "配置校验", Status: "ok", Detail: "基础字段完整", DurationMs: time.Since(t0).Milliseconds(),
	})

	// Step 2: resolve bootstrap servers. Direct bootstrap.servers and
	// ZooKeeper discovery may both be configured; the resolved lists are
	// merged and deduplicated.
	t0 = time.Now()
	var bootstrap []string
	seen := map[string]bool{}
	addAddrs := func(list []string) {
		for _, a := range list {
			if a == "" || seen[a] {
				continue
			}
			seen[a] = true
			bootstrap = append(bootstrap, a)
		}
	}
	if p.UsesBootstrap() {
		hosts, err := ParseHostPorts(p.BootstrapServers)
		if err != nil {
			res.Steps = append(res.Steps, TestStep{
				Name: "Broker 地址解析", Status: "error", Detail: err.Error(), DurationMs: time.Since(t0).Milliseconds(),
			})
			res.Error = err.Error()
			return &connectionProbe{Result: res}
		}
		addAddrs(hosts)
		res.Steps = append(res.Steps, TestStep{
			Name: "Broker 地址解析", Status: "ok",
			Detail: "直连种子节点：" + strings.Join(hosts, ", "), DurationMs: time.Since(t0).Milliseconds(),
		})
	}
	if p.UsesZKDiscovery() {
		zt0 := time.Now()
		disc, err := ResolveFromZK(ctx, p)
		res.ZK = disc
		if err != nil {
			msg := FriendlyError(err)
			if !p.UsesBootstrap() {
				res.Steps = append(res.Steps, TestStep{
					Name: "ZooKeeper 连通与 chroot 节点发现", Status: "error",
					Detail: msg, DurationMs: time.Since(zt0).Milliseconds(),
				})
				res.Error = msg
				return &connectionProbe{Result: res}
			}
			res.Steps = append(res.Steps, TestStep{
				Name: "ZooKeeper 连通与 chroot 节点发现", Status: "warning",
				Detail: "ZooKeeper 发现失败，已回退使用 bootstrap.servers：" + msg, DurationMs: time.Since(zt0).Milliseconds(),
			})
		} else {
			// When bootstrap.servers is configured, keep the Kafka client
			// seeds to those configured addresses and use Kafka metadata
			// for the remaining brokers. ZooKeeper discovery remains for
			// broker IDs, offline detection and warnings only.
			if !p.UsesBootstrap() {
				addAddrs(disc.Resolved)
			}
			detail := fmt.Sprintf("ZK %s 已连通，chroot=%s，发现 %d 个 Broker（ID: %s），解析地址：%s",
				disc.Server, disc.ChrootDisplay, len(disc.Brokers), strings.Join(disc.BrokerIDs, ","), strings.Join(disc.Resolved, ","))
			if p.UsesBootstrap() {
				detail += fmt.Sprintf("；已配置 bootstrap.servers=%s，建连种子仅使用已配置地址，其余 Broker 由 Kafka 元数据返回", p.BootstrapServers)
			}
			if len(disc.Warnings) > 0 {
				detail += "；提示：" + strings.Join(disc.Warnings, "；")
			}
			res.Steps = append(res.Steps, TestStep{
				Name: "ZooKeeper 连通与 chroot 节点发现", Status: "ok",
				Detail: detail, DurationMs: time.Since(zt0).Milliseconds(),
			})
		}
	}
	if len(bootstrap) == 0 {
		msg := "没有可用的 Broker 地址：请填写 bootstrap.servers 或启用 ZooKeeper 发现"
		res.Steps = append(res.Steps, TestStep{
			Name: "Broker 地址解析", Status: "error", Detail: msg, DurationMs: time.Since(t0).Milliseconds(),
		})
		res.Error = msg
		return &connectionProbe{Result: res}
	}
	res.Bootstrap = bootstrap
	res.Effective = p.Effective(strings.Join(bootstrap, ","))

	// Step 3: Kafka handshake + metadata. A short TCP preflight first gives
	// fast, clear feedback when every seed address refuses connections or is
	// unreachable, instead of waiting for the Kafka client's retry budget.
	t0 = time.Now()
	if err := preflightTCP(ctx, bootstrap, 3*time.Second); err != nil {
		msg := "无法建立 TCP 连接：" + FriendlyError(err)
		res.Steps = append(res.Steps, TestStep{
			Name: "Kafka Broker 握手与元数据", Status: "error", Detail: msg, DurationMs: time.Since(t0).Milliseconds(),
		})
		res.Error = msg
		return &connectionProbe{Result: res}
	}
	target := &ResolvedTarget{Bootstrap: bootstrap, Discovery: res.ZK, Effective: res.Effective}
	opts, err := clientOpts(p, target)
	if err != nil {
		res.Steps = append(res.Steps, TestStep{
			Name: "Kafka Broker 握手与元数据", Status: "error", Detail: err.Error(), DurationMs: time.Since(t0).Milliseconds(),
		})
		res.Error = err.Error()
		return &connectionProbe{Result: res}
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		res.Steps = append(res.Steps, TestStep{
			Name: "Kafka Broker 握手与元数据", Status: "error", Detail: err.Error(), DurationMs: time.Since(t0).Milliseconds(),
		})
		res.Error = err.Error()
		return &connectionProbe{Result: res}
	}

	handshakeCtx, cancel := withTimeout(ctx, 15*time.Second)
	defer cancel()
	adm := kadm.NewClient(cl)
	meta, err := adm.Metadata(handshakeCtx)
	if err != nil {
		cl.Close()
		debugf("test", "TestConnection metadata error: %v", err)
		msg := FriendlyError(err)
		res.Steps = append(res.Steps, TestStep{
			Name: "Kafka Broker 握手与元数据", Status: "error", Detail: msg, DurationMs: time.Since(t0).Milliseconds(),
		})
		res.Error = msg
		return &connectionProbe{Result: res}
	}
	logMetadataBrokers("test", "TestConnection", meta)
	res.Brokers = len(meta.Brokers)
	res.ControllerID = meta.Controller
	res.ClusterID = meta.Cluster
	res.Topics = len(meta.Topics)
	detail := fmt.Sprintf("握手成功：client.id=%s，Kafka 版本=%s，%d 个 Broker，%d 个 Topic，Controller=%s，Cluster=%s",
		res.Effective.ClientID, p.EffectiveKafkaVersion(), res.Brokers, res.Topics, brokerIDString(meta.Controller), meta.Cluster)
	if res.Effective.ClientIDFromExtra {
		detail += "（client.id 由扩展属性覆盖）"
	}
	if rewriteHost := loopbackRewriteHost(bootstrap); rewriteHost != "" {
		seenLoop := map[string]bool{}
		var loopAddrs []string
		for _, b := range meta.Brokers {
			if !isLoopbackHost(b.Host) {
				continue
			}
			addr := net.JoinHostPort(b.Host, fmt.Sprintf("%d", b.Port))
			if !seenLoop[addr] {
				seenLoop[addr] = true
				loopAddrs = append(loopAddrs, addr)
			}
		}
		if len(loopAddrs) > 0 {
			sort.Strings(loopAddrs)
			detail += fmt.Sprintf("；检测到 Broker 元数据返回回环地址（%s），已按远程种子主机 %s 自动改写建连；建议将 Kafka 的 advertised.listeners 设为客户端可达地址",
				strings.Join(loopAddrs, ", "), rewriteHost)
		}
	}
	res.Steps = append(res.Steps, TestStep{
		Name: "Kafka Broker 握手与元数据", Status: "ok", Detail: detail, DurationMs: time.Since(t0).Milliseconds(),
	})
	res.OK = true
	return &connectionProbe{Result: res, Client: cl, Target: target, Metadata: meta}
}

// preflightTCP dials every address concurrently and succeeds if any of them
// accepts a TCP connection within timeout.
func preflightTCP(ctx context.Context, addrs []string, timeout time.Duration) error {
	if len(addrs) == 0 {
		return errors.New("没有可用的 Broker 地址")
	}
	type result struct {
		addr string
		err  error
	}
	ch := make(chan result, len(addrs))
	for _, a := range addrs {
		go func(addr string) {
			d := net.Dialer{Timeout: timeout}
			c, err := d.DialContext(ctx, "tcp", addr)
			if err == nil {
				_ = c.Close()
			}
			ch <- result{addr: addr, err: err}
		}(a)
	}
	var errs []string
	for range addrs {
		r := <-ch
		if r.err == nil {
			return nil
		}
		errs = append(errs, r.addr+"："+r.err.Error())
	}
	return errors.New(strings.Join(errs, "；"))
}

func brokerIDString(id int32) string {
	if id < 0 {
		return "-"
	}
	return fmt.Sprintf("%d", id)
}

// logMetadataBrokers writes the raw broker list returned by a Metadata
// request to the diagnostic log, before any loopback rewriting, so dial
// failures can be traced to the advertised host:port.
func logMetadataBrokers(category, op string, meta kadm.Metadata) {
	parts := make([]string, 0, len(meta.Brokers))
	loopback := make([]string, 0, 2)
	for _, b := range meta.Brokers {
		parts = append(parts, fmt.Sprintf("id=%d %s:%d", b.NodeID, b.Host, b.Port))
		if isLoopbackHost(b.Host) {
			loopback = append(loopback, fmt.Sprintf("%s:%d", b.Host, b.Port))
		}
	}
	debugf(category, "%s metadata controller=%d brokers=[%s] loopbackAdvertised=%v",
		op, meta.Controller, strings.Join(parts, "; "), loopback)
}

// BrokerInfo is one broker with its role and discovery provenance.
type BrokerInfo struct {
	ID           int32  `json:"id"`
	Host         string `json:"host"`
	Port         int32  `json:"port"`
	Rack         string `json:"rack,omitempty"`
	IsController bool   `json:"is_controller"`
	Source       string `json:"source"` // "bootstrap" | "zookeeper"
	Chroot       string `json:"chroot,omitempty"`
	Listener     string `json:"listener,omitempty"`
}

// Brokers lists the cluster brokers with controller flags and provenance.
func Brokers(ctx context.Context, p ClusterProfile) ([]BrokerInfo, error) {
	cl, target, err := BuildClient(ctx, p)
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	return BrokersWithClient(ctx, cl, p, target)
}

// BrokersWithClient lists brokers using an already connected session client.
// It never closes cl; the per-profile session pool owns its lifecycle.
func BrokersWithClient(ctx context.Context, cl *kgo.Client, p ClusterProfile, target *ResolvedTarget) ([]BrokerInfo, error) {
	if cl == nil {
		return Brokers(ctx, p)
	}
	cctx, cancel := withTimeout(ctx, 20*time.Second)
	defer cancel()
	// Broker-only metadata request: no topic list is needed here, and a
	// fresh direct request avoids cached stale broker/controller data.
	meta, err := freshMetadata(cctx, cl, true)
	if err != nil {
		debugf("brokers", "Brokers metadata error: %v", err)
		return nil, errors.New(FriendlyError(err))
	}
	logMetadataBrokers("brokers", "Brokers", meta)
	return brokerInfosFromMetadata(meta, target, p), nil
}

func brokerInfosFromMetadata(meta kadm.Metadata, target *ResolvedTarget, p ClusterProfile) []BrokerInfo {
	byAddr := map[string]ZKBroker{}
	chroot := ""
	if target != nil && target.Discovery != nil {
		chroot = target.Discovery.ChrootDisplay
		for _, b := range target.Discovery.Brokers {
			byAddr[net.JoinHostPort(b.Host, fmt.Sprintf("%d", b.Port))] = b
		}
	}
	rewriteHost := ""
	if target != nil {
		rewriteHost = loopbackRewriteHost(target.Bootstrap)
	}
	out := make([]BrokerInfo, 0, len(meta.Brokers))
	for _, b := range meta.Brokers {
		origHost := b.Host
		info := BrokerInfo{
			ID: b.NodeID, Host: origHost, Port: b.Port,
			IsController: b.NodeID == meta.Controller,
			Source:       "bootstrap",
		}
		if b.Rack != nil {
			info.Rack = *b.Rack
		}
		if target != nil && target.Discovery != nil {
			info.Source = "zookeeper"
			info.Chroot = chroot
			if zb, ok := byAddr[net.JoinHostPort(origHost, fmt.Sprintf("%d", b.Port))]; ok {
				if addr, matched := SelectBrokerAddress(zb, p.SecurityProtocol); matched {
					info.Listener = addr
				}
			}
		}
		// Show the host actually dialed instead of an unreachable loopback
		// advertised by metadata.
		if rewriteHost != "" && isLoopbackHost(origHost) {
			info.Host = rewriteHost
		}
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// PartitionWatermark is a partition with its range of offsets.
type PartitionWatermark struct {
	Partition       int32   `json:"partition"`
	Leader          int32   `json:"leader"`
	Replicas        []int32 `json:"replicas,omitempty"`
	ISR             []int32 `json:"isr,omitempty"`
	OfflineReplicas []int32 `json:"offline_replicas,omitempty"`
	Start           int64   `json:"start_offset"`
	End             int64   `json:"end_offset"`
	Count           int64   `json:"count"`
}

// PartitionHealth summarises whether a partition's replicas are healthy.
type PartitionHealth struct {
	// Status is a short Chinese label: 健康 / 副本不足 / 无 Leader / 离线副本.
	Status string `json:"status"`
	// Healthy is true only when a leader exists and every replica is in sync.
	Healthy bool `json:"healthy"`
	// Detail explains the counts behind Status, e.g. "ISR 1/3".
	Detail string `json:"detail"`
}

// EvaluatePartitionHealth derives the ISR health of a partition: a partition
// is healthy when it has a leader and every replica is in the ISR.
func EvaluatePartitionHealth(p PartitionWatermark) PartitionHealth {
	isr := len(p.ISR)
	replicas := len(p.Replicas)
	detail := fmt.Sprintf("ISR %d/%d", isr, replicas)
	switch {
	case p.Leader < 0:
		return PartitionHealth{Status: "无 Leader", Healthy: false, Detail: detail}
	case len(p.OfflineReplicas) > 0:
		return PartitionHealth{Status: "离线副本", Healthy: false, Detail: detail}
	case replicas > 0 && isr < replicas:
		return PartitionHealth{Status: "副本不足", Healthy: false, Detail: detail}
	case replicas == 0:
		return PartitionHealth{Status: "未知", Healthy: false, Detail: detail}
	default:
		return PartitionHealth{Status: "健康", Healthy: true, Detail: detail}
	}
}

// TopicSummary is a topic with its partition watermarks.
type TopicSummary struct {
	Name              string               `json:"name"`
	Internal          bool                 `json:"internal"`
	PartitionCount    int                  `json:"partition_count"`
	ReplicationFactor int                  `json:"replication_factor"`
	Start             int64                `json:"start_offset"`
	End               int64                `json:"end_offset"`
	MessageCount      int64                `json:"message_count"`
	Partitions        []PartitionWatermark `json:"partitions"`
	Error             string               `json:"error,omitempty"`
}

// ListTopics returns all topics with partition watermarks (start/end offsets
// and estimated message counts). Internal topics are included and flagged.
func ListTopics(ctx context.Context, p ClusterProfile) ([]TopicSummary, error) {
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		debugf("topics", "ListTopics BuildClient error: %v", err)
		return nil, err
	}
	defer cl.Close()
	return ListTopicsWithClient(ctx, cl)
}

// ListTopicsWithClient lists topics and watermarks using an already connected
// session client. It never closes cl.
func ListTopicsWithClient(ctx context.Context, cl *kgo.Client) ([]TopicSummary, error) {
	if cl == nil {
		return nil, errors.New("Kafka 客户端未连接")
	}
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()
	out, err := listTopicsWithClient(cctx, cl)
	if err != nil {
		debugf("topics", "ListTopics error: %v", err)
	} else {
		debugf("topics", "ListTopics ok: %d topics", len(out))
	}
	return out, err
}

func listTopicsWithClient(ctx context.Context, cl *kgo.Client) ([]TopicSummary, error) {
	// Bypass franz-go's cached metadata so topic create/delete/partition
	// changes are visible immediately on the reused session client.
	meta, err := freshMetadata(ctx, cl, false)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	details := meta.Topics
	starts, startErr := listOffsetsCompat(ctx, cl, -2)
	ends, endErr := listOffsetsCompat(ctx, cl, -1)
	if startErr != nil {
		debugf("topics", "ListStartOffsets error: %v", startErr)
	}
	if endErr != nil {
		debugf("topics", "ListEndOffsets error: %v", endErr)
	}
	loggedWMErrs := 0
	logWMErr := func(topic string, part int32, side string, err error) {
		// Keep diagnostics bounded on clusters with many broken partitions.
		if loggedWMErrs >= 20 {
			return
		}
		loggedWMErrs++
		debugf("topics", "watermark %s topic=%q partition=%d error: %v", side, topic, part, err)
	}

	out := make([]TopicSummary, 0, len(details))
	for _, td := range details.Sorted() {
		ts := TopicSummary{
			Name:              td.Topic,
			Internal:          td.IsInternal,
			PartitionCount:    len(td.Partitions),
			ReplicationFactor: td.Partitions.NumReplicas(),
		}
		if td.Err != nil {
			ts.Error = FriendlyError(td.Err)
			out = append(out, ts)
			continue
		}
		parts := td.Partitions.Sorted()
		for _, pd := range parts {
			pw := PartitionWatermark{
				Partition:       pd.Partition,
				Leader:          pd.Leader,
				Replicas:        pd.Replicas,
				ISR:             pd.ISR,
				OfflineReplicas: pd.OfflineReplicas,
				Start:           -1,
				End:             -1,
			}
			if lo, ok := starts.Lookup(td.Topic, pd.Partition); ok {
				if lo.Err != nil {
					logWMErr(td.Topic, pd.Partition, "start", lo.Err)
				} else {
					pw.Start = lo.Offset
				}
			} else if startErr == nil {
				logWMErr(td.Topic, pd.Partition, "start", errors.New("missing partition in response"))
			}
			if lo, ok := ends.Lookup(td.Topic, pd.Partition); ok {
				if lo.Err != nil {
					logWMErr(td.Topic, pd.Partition, "end", lo.Err)
				} else {
					pw.End = lo.Offset
				}
			} else if endErr == nil {
				logWMErr(td.Topic, pd.Partition, "end", errors.New("missing partition in response"))
			}
			if pw.Start >= 0 && pw.End >= 0 && pw.End >= pw.Start {
				pw.Count = pw.End - pw.Start
				ts.Start += pw.Start
				ts.End += pw.End
				ts.MessageCount += pw.Count
			}
			ts.Partitions = append(ts.Partitions, pw)
		}
		if startErr != nil && endErr != nil {
			ts.Error = "读取分区水位失败：" + FriendlyError(startErr)
		}
		out = append(out, ts)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Internal != out[j].Internal {
			return !out[i].Internal
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// CreateTopic creates a topic with the given partition count and replication
// factor.
func CreateTopic(ctx context.Context, p ClusterProfile, name string, partitions int32, replication int16) error {
	return CreateTopicWithConfig(ctx, p, name, partitions, replication, nil)
}

// CreateTopicWithConfig creates a topic with optional topic-level configs
// (for example retention.ms). A nil or empty map uses the cluster defaults.
func CreateTopicWithConfig(ctx context.Context, p ClusterProfile, name string, partitions int32, replication int16, configs map[string]string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return errors.New("Topic 名称不能为空")
	}
	if err := p.GuardWrite(WriteCreateTopic); err != nil {
		return err
	}
	if partitions <= 0 {
		return errors.New("分区数必须大于 0")
	}
	if replication <= 0 {
		return errors.New("副本因子必须大于 0")
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()
	var cfg map[string]*string
	if len(configs) > 0 {
		cfg = make(map[string]*string, len(configs))
		for k, v := range configs {
			k, v := strings.TrimSpace(k), v
			if k == "" {
				continue
			}
			cfg[k] = &v
		}
	}
	resp, err := kadm.NewClient(cl).CreateTopic(cctx, partitions, replication, cfg, name)
	if err != nil {
		return errors.New(FriendlyError(err))
	}
	if resp.Err != nil {
		return errors.New(FriendlyError(resp.Err))
	}
	return nil
}

// DeleteTopic deletes a topic.
func DeleteTopic(ctx context.Context, p ClusterProfile, name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return errors.New("Topic 名称不能为空")
	}
	if err := p.GuardWrite(WriteDeleteTopic); err != nil {
		return err
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()
	resp, err := kadm.NewClient(cl).DeleteTopic(cctx, name)
	if err != nil {
		return errors.New(FriendlyError(err))
	}
	if resp.Err != nil {
		return errors.New(FriendlyError(resp.Err))
	}
	return nil
}

// AddPartitions increases a topic's partition count to total. Shrinking is
// rejected locally because Kafka cannot remove partitions.
func AddPartitions(ctx context.Context, p ClusterProfile, topic string, total int32) error {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return errors.New("Topic 名称不能为空")
	}
	if err := p.GuardWrite(WriteAddPartitions); err != nil {
		return err
	}
	if total <= 0 {
		return errors.New("分区总数必须大于 0")
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()
	adm := kadm.NewClient(cl)
	details, err := adm.ListTopics(cctx, topic)
	if err != nil {
		return errors.New(FriendlyError(err))
	}
	detail, ok := details[topic]
	if !ok {
		return fmt.Errorf("Topic %q 不存在", topic)
	}
	if detail.Err != nil {
		return errors.New(FriendlyError(detail.Err))
	}
	current := int32(len(detail.Partitions))
	if total <= current {
		return fmt.Errorf("新的分区总数必须大于当前分区数 %d", current)
	}
	resp, err := adm.UpdatePartitions(cctx, int(total), topic)
	if err != nil {
		return errors.New(FriendlyError(err))
	}
	if r, ok := resp[topic]; ok {
		if r.Err != nil {
			return errors.New(FriendlyError(r.Err))
		}
		if r.ErrMessage != "" {
			return errors.New(r.ErrMessage)
		}
		return nil
	}
	if err := resp.Error(); err != nil {
		return errors.New(FriendlyError(err))
	}
	return nil
}

// DeleteRecordsRequest asks to delete records before a given offset.
type DeleteRecordsRequest struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"` // -1 = every partition of the topic
	Before    int64  `json:"before"`    // delete records whose offset is < Before
}

// DeleteRecordsResult reports the new low watermark of one partition.
type DeleteRecordsResult struct {
	Topic        string `json:"topic"`
	Partition    int32  `json:"partition"`
	LowWatermark int64  `json:"low_watermark"`
	Error        string `json:"error,omitempty"`
}

// DeleteRecords advances the log start offset of one (or every) partition of
// a topic, discarding records before req.Before. The requested offset is
// clamped to each partition's log end so "delete everything before N" still
// succeeds when N is past the end.
func DeleteRecords(ctx context.Context, p ClusterProfile, req DeleteRecordsRequest) ([]DeleteRecordsResult, error) {
	req.Topic = strings.TrimSpace(req.Topic)
	if req.Topic == "" {
		return nil, errors.New("Topic 名称不能为空")
	}
	if err := p.GuardWrite(WriteDeleteRecords); err != nil {
		return nil, err
	}
	if req.Before < 0 {
		return nil, errors.New("删除位点不能为负数")
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()
	adm := kadm.NewClient(cl)

	details, err := adm.ListTopics(cctx, req.Topic)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	detail, ok := details[req.Topic]
	if !ok {
		return nil, fmt.Errorf("Topic %q 不存在", req.Topic)
	}
	if detail.Err != nil {
		return nil, errors.New(FriendlyError(detail.Err))
	}
	var parts []int32
	if req.Partition >= 0 {
		if _, ok := detail.Partitions[req.Partition]; !ok {
			return nil, fmt.Errorf("Topic %q 不存在分区 %d", req.Topic, req.Partition)
		}
		parts = []int32{req.Partition}
	} else {
		for part := range detail.Partitions {
			parts = append(parts, part)
		}
		sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })
	}
	if len(parts) == 0 {
		return nil, fmt.Errorf("Topic %q 没有可操作的分区", req.Topic)
	}
	ends, err := listOffsetsCompat(cctx, cl, -1, req.Topic)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	offsets := make(kadm.Offsets)
	for _, part := range parts {
		at := req.Before
		if lo, ok := ends.Lookup(req.Topic, part); ok && lo.Err == nil && lo.Offset >= 0 && at > lo.Offset {
			at = lo.Offset
		}
		offsets.Add(kadm.Offset{Topic: req.Topic, Partition: part, At: at})
	}
	resp, err := adm.DeleteRecords(cctx, offsets)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	out := make([]DeleteRecordsResult, 0, len(parts))
	for _, part := range parts {
		res := DeleteRecordsResult{Topic: req.Topic, Partition: part, LowWatermark: -1}
		if rr, ok := resp.Lookup(req.Topic, part); ok {
			if rr.Err != nil {
				res.Error = FriendlyError(rr.Err)
			} else {
				res.LowWatermark = rr.LowWatermark
			}
		} else if err := resp.Error(); err != nil {
			res.Error = FriendlyError(err)
		} else {
			res.Error = "未收到该分区的删除结果"
		}
		out = append(out, res)
	}
	return out, nil
}
