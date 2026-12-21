// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-zookeeper/zk"
)

// ZKBroker is one broker registered under <chroot>/brokers/ids/<id>.
type ZKBroker struct {
	ID                string            `json:"id"`
	Host              string            `json:"host"`
	Port              int               `json:"port"`
	Endpoints         []string          `json:"endpoints,omitempty"`
	Rack              string            `json:"rack,omitempty"`
	Version           int               `json:"version,omitempty"`
	JMXPort           int               `json:"jmx_port,omitempty"`
	SecurityProtocols map[string]string `json:"security_protocols,omitempty"`
}

// zkBrokerJSON mirrors the JSON ZooKeeper stores for a broker.
type zkBrokerJSON struct {
	Endpoints              []string          `json:"endpoints"`
	Host                   string            `json:"host"`
	Port                   int               `json:"port"`
	Version                int               `json:"version"`
	JMXPort                int               `json:"jmx_port"`
	Rack                   string            `json:"rack"`
	ListenerSecurityProtos map[string]string `json:"listener_security_protocol_map"`
}

// ParseZKBroker decodes the JSON of one broker node. It is exported so the
// parsing rules can be unit tested without a ZooKeeper server.
func ParseZKBroker(id string, data []byte) (ZKBroker, error) {
	var raw zkBrokerJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		return ZKBroker{}, fmt.Errorf("解析 Broker %s 的 ZK 节点数据失败：%w", id, err)
	}
	b := ZKBroker{
		ID:                id,
		Host:              raw.Host,
		Port:              raw.Port,
		Endpoints:         raw.Endpoints,
		Rack:              raw.Rack,
		Version:           raw.Version,
		JMXPort:           raw.JMXPort,
		SecurityProtocols: raw.ListenerSecurityProtos,
	}
	if b.Host == "" && len(raw.Endpoints) > 0 {
		// Some registrations only carry endpoints; derive host/port from the
		// first endpoint.
		if host, port, ok := splitEndpoint(raw.Endpoints[0]); ok {
			b.Host, b.Port = host, port
		}
	}
	if b.Host == "" {
		return ZKBroker{}, fmt.Errorf("Broker %s 的 ZK 节点既没有 host 也没有可用 endpoints", id)
	}
	if b.Port == 0 {
		b.Port = 9092
	}
	return b, nil
}

// splitEndpoint splits "PLAINTEXT://host:9092" into host and port.
func splitEndpoint(ep string) (host string, port int, ok bool) {
	ep = strings.TrimSpace(ep)
	if ep == "" {
		return "", 0, false
	}
	if i := strings.Index(ep, "://"); i >= 0 {
		ep = ep[i+3:]
	}
	ep = strings.TrimSuffix(ep, "/")
	h, p, err := net.SplitHostPort(ep)
	if err != nil {
		return "", 0, false
	}
	n, err := strconv.Atoi(p)
	if err != nil || n < 1 || n > 65535 {
		return "", 0, false
	}
	return h, n, true
}

// listenerProtocolsFor returns the listener names a security protocol may be
// registered under, most specific first.
func listenerProtocolsFor(securityProtocol string) []string {
	switch strings.ToUpper(strings.TrimSpace(securityProtocol)) {
	case SecuritySASLSSL:
		return []string{"SASL_SSL", "SSL"}
	case SecuritySASLPlaintext:
		return []string{"SASL_PLAINTEXT"}
	default:
		return []string{"PLAINTEXT"}
	}
}

// endpointListenerProtocol resolves the security protocol of a named
// listener. Kafka's ZK registration uses custom listener names such as
// EXTERNAL/INTERNAL in "endpoints" and maps them to protocols in
// listener_security_protocol_map; legacy registrations name endpoints after
// the protocol itself.
func endpointListenerProtocol(b ZKBroker, name string) string {
	name = strings.TrimSpace(name)
	for k, v := range b.SecurityProtocols {
		if strings.EqualFold(strings.TrimSpace(k), name) {
			return strings.ToUpper(strings.TrimSpace(v))
		}
	}
	switch up := strings.ToUpper(name); up {
	case "PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL":
		return up
	}
	return ""
}

// SelectBrokerAddress picks the listener matching the profile's security
// protocol from a broker's endpoints, falling back to host:port.
// The second return value reports whether an endpoint with the matching
// listener was found.
func SelectBrokerAddress(b ZKBroker, securityProtocol string) (addr string, matched bool) {
	want := listenerProtocolsFor(securityProtocol)
	matchesProtocol := func(p string) bool {
		for _, w := range want {
			if strings.EqualFold(w, p) {
				return true
			}
		}
		return false
	}
	bestRank := int(^uint(0) >> 1)
	bestAddr := ""
	for _, ep := range b.Endpoints {
		name, rest, ok := strings.Cut(strings.TrimSpace(ep), "://")
		if !ok {
			continue
		}
		name = strings.TrimSpace(name)
		proto := endpointListenerProtocol(b, name)
		if proto == "" || !matchesProtocol(proto) {
			continue
		}
		host, port, ok := splitEndpoint(rest)
		if !ok {
			continue
		}
		// Prefer the external listener, then any non-internal listener,
		// then internal; deprioritize loopback hosts when an alternative
		// exists.
		listener := strings.ToUpper(name)
		rank := 2
		switch listener {
		case "EXTERNAL":
			rank = 0
		case "INTERNAL":
			rank = 2
		default:
			rank = 1
		}
		if isLoopbackHost(host) {
			rank += 10
		}
		if rank < bestRank {
			bestRank = rank
			bestAddr = net.JoinHostPort(host, strconv.Itoa(port))
		}
	}
	if bestAddr != "" {
		return bestAddr, true
	}
	return net.JoinHostPort(b.Host, strconv.Itoa(b.Port)), false
}

// ZKDiscovery is the outcome of resolving brokers through ZooKeeper.
type ZKDiscovery struct {
	Hosts         []string   `json:"hosts"`
	Server        string     `json:"server"`         // the ZK server that answered
	Chroot        string     `json:"chroot"`         // canonical chroot ("" for root)
	ChrootDisplay string     `json:"chroot_display"` // "/" or "/kafka"
	BrokerIDsPath string     `json:"broker_ids_path"`
	BrokerIDs     []string   `json:"broker_ids"`
	Brokers       []ZKBroker `json:"brokers"`
	Resolved      []string   `json:"resolved"` // bootstrap.servers candidates
	Warnings      []string   `json:"warnings,omitempty"`
}

// ResolveFromZK connects to ZooKeeper, lists <chroot>/brokers/ids and builds
// the bootstrap.servers list for the profile's security protocol.
func ResolveFromZK(ctx context.Context, p ClusterProfile) (*ZKDiscovery, error) {
	hosts, err := ParseHostPorts(p.ZKHosts)
	if err != nil {
		return nil, fmt.Errorf("ZooKeeper 地址无效：%w", err)
	}
	timeout := p.ZKTimeout()
	if timeout <= 0 {
		timeout = DefaultZKTimeout
	}
	deadline := time.Now().Add(timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}

	conn, events, err := zk.Connect(hosts, timeout, zk.WithLogInfo(false))
	if err != nil {
		return nil, fmt.Errorf("无法连接 ZooKeeper：%w", err)
	}
	defer conn.Close()

	// Wait for a usable session.
	var lastErr error
	connected := false
	waitTimer := time.NewTimer(time.Until(deadline))
	defer waitTimer.Stop()
	for !connected {
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("连接 ZooKeeper 被取消或超时：%w", ctx.Err())
		case <-waitTimer.C:
			if lastErr != nil {
				return nil, fmt.Errorf("连接 ZooKeeper 超时（%s）：%w", timeout, lastErr)
			}
			return nil, fmt.Errorf("连接 ZooKeeper 超时（%s），请检查 zk_hosts 与网络", timeout)
		case ev, ok := <-events:
			if !ok {
				return nil, errors.New("ZooKeeper 事件通道已关闭，连接失败")
			}
			switch ev.State {
			case zk.StateHasSession, zk.StateConnected:
				connected = true
			case zk.StateAuthFailed:
				return nil, errors.New("ZooKeeper 认证失败")
			case zk.StateDisconnected, zk.StateExpired:
				if ev.Err != nil {
					lastErr = ev.Err
				}
			default:
				if ev.Err != nil {
					lastErr = ev.Err
				}
			}
		}
	}

	chroot := NormalizeChroot(p.ZKChroot)
	idsPath := chroot + "/brokers/ids"
	// Run the ZK reads with the remaining deadline.
	type readResult struct {
		ids []string
		err error
	}
	resCh := make(chan readResult, 1)
	go func() {
		ids, _, err := conn.Children(idsPath)
		resCh <- readResult{ids: ids, err: err}
	}()
	var ids []string
	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("读取 ZooKeeper 节点被取消：%w", ctx.Err())
	case <-time.After(time.Until(deadline)):
		return nil, fmt.Errorf("读取 %s 超时（%s）", idsPath, timeout)
	case r := <-resCh:
		if r.err != nil {
			if errors.Is(r.err, zk.ErrNoNode) {
				return nil, fmt.Errorf("ZK 已连通，但 chroot 路径 %s 下不存在 %s，请检查 zk_chroot 是否正确", ChrootDisplay(chroot), idsPath)
			}
			return nil, fmt.Errorf("读取 %s 失败：%w", idsPath, r.err)
		}
		ids = r.ids
	}

	disc := &ZKDiscovery{
		Hosts:         hosts,
		Server:        conn.Server(),
		Chroot:        chroot,
		ChrootDisplay: ChrootDisplay(chroot),
		BrokerIDsPath: idsPath,
		BrokerIDs:     ids,
	}
	if len(ids) == 0 {
		return disc, fmt.Errorf("ZK 路径 %s 下没有任何活跃 Broker 注册", idsPath)
	}
	// Sort numerically when possible so the order is stable.
	sort.SliceStable(ids, func(i, j int) bool {
		a, ea := strconv.Atoi(ids[i])
		b, eb := strconv.Atoi(ids[j])
		if ea == nil && eb == nil {
			return a < b
		}
		return ids[i] < ids[j]
	})
	disc.BrokerIDs = append([]string(nil), ids...)

	seen := map[string]bool{}
	for _, id := range ids {
		nodePath := idsPath + "/" + id
		type getResult struct {
			data []byte
			err  error
		}
		gch := make(chan getResult, 1)
		go func() {
			data, _, err := conn.Get(nodePath)
			gch <- getResult{data: data, err: err}
		}()
		var data []byte
		select {
		case <-ctx.Done():
			return disc, fmt.Errorf("读取 %s 被取消：%w", nodePath, ctx.Err())
		case <-time.After(time.Until(deadline)):
			return disc, fmt.Errorf("读取 %s 超时", nodePath)
		case r := <-gch:
			if r.err != nil {
				disc.Warnings = append(disc.Warnings, fmt.Sprintf("读取 Broker 节点 %s 失败：%v", nodePath, r.err))
				continue
			}
			data = r.data
		}
		b, err := ParseZKBroker(id, data)
		if err != nil {
			disc.Warnings = append(disc.Warnings, err.Error())
			continue
		}
		disc.Brokers = append(disc.Brokers, b)
		addr, matched := SelectBrokerAddress(b, p.SecurityProtocol)
		if !matched {
			disc.Warnings = append(disc.Warnings, fmt.Sprintf("Broker %s 未注册 %s 监听器，回退使用 %s", id, p.SecurityProtocol, addr))
		}
		if !seen[addr] {
			seen[addr] = true
			disc.Resolved = append(disc.Resolved, addr)
		}
	}
	if len(disc.Resolved) == 0 {
		return disc, fmt.Errorf("在 %s 下没有解析出可用的 Broker 地址", idsPath)
	}
	return disc, nil
}
