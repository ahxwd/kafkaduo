// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// extraOptionKeys maps librdkafka-style property names that KafkaDuo knows
// how to translate into franz-go client options.
var extraOptionKeys = map[string]string{
	// Keys managed by the form layer rather than by extraPropertyOpts; they
	// are listed here so they are not reported as unmapped.
	"security.protocol": "由表单安全协议接管",
	"sasl.mechanism":    "由表单认证机制接管",
	"sasl.username":     "由表单用户名接管",
	"sasl.password":     "由表单密码接管",
	"sasl.jaas.config":  "由 JAAS 配置解析接管",

	"request.timeout.ms":                 "请求超时开销",
	"metadata.max.age.ms":                "元数据最大缓存时间",
	"metadata.min.age.ms":                "元数据最小刷新间隔",
	"fetch.max.bytes":                    "单次拉取最大字节数",
	"max.partition.fetch.bytes":          "单分区拉取最大字节数",
	"fetch.wait.max.ms":                  "拉取最长等待",
	"fetch.min.bytes":                    "拉取最小字节数",
	"socket.timeout.ms":                  "连接/读写超时",
	"socket.connection.setup.timeout.ms": "连接建立超时",
	"retry.backoff.ms":                   "重试退避",
	"reconnect.backoff.ms":               "重连退避（近似映射为重试退避）",
	"message.max.bytes":                  "生产批次最大字节数",
	"batch.size":                         "生产批次最大字节数",
	"max.request.size":                   "生产批次最大字节数",
	"compression.type":                   "生产压缩算法",
	"acks":                               "生产确认级别",
	"linger.ms":                          "生产批次等待",
	"delivery.timeout.ms":                "生产投递超时",
}

// isLoopbackHost reports whether host is a loopback or unspecified address.
// Brokers that advertise such a host are unreachable from another machine
// (typically a missing advertised.listeners setting), and dialing them would
// silently fall back to the local Kafka port.
func isLoopbackHost(host string) bool {
	h := strings.TrimSpace(host)
	h = strings.Trim(h, "[]")
	if h == "" {
		return false
	}
	if strings.EqualFold(h, "localhost") {
		return true
	}
	ip := net.ParseIP(h)
	if ip == nil {
		return false
	}
	return ip.IsLoopback() || ip.IsUnspecified()
}

// loopbackRewritePlan maps reachable broker addresses advertised by metadata
// or ZooKeeper onto remote seed hosts. Seeds often mix a public bootstrap
// address with internal hostnames that may resolve to loopback or fail DNS on
// the client machine, so the plan keeps every distinct candidate host.
type loopbackRewritePlan struct {
	fallbackHost  string
	byPort        map[string]string
	literalHosts  []string
	hostnameHosts []string
	portHosts     map[string][]string
}

func isHostname(host string) bool {
	return net.ParseIP(strings.Trim(host, "[]")) == nil
}

// newLoopbackRewritePlan builds a rewrite plan from seed addresses. It
// returns nil when there is no non-loopback seed to rewrite to.
func newLoopbackRewritePlan(seeds []string) *loopbackRewritePlan {
	plan := &loopbackRewritePlan{
		byPort:    map[string]string{},
		portHosts: map[string][]string{},
	}
	seenHost := map[string]bool{}
	seenPortHost := map[string]bool{}
	for _, seed := range seeds {
		s := strings.TrimSpace(seed)
		if s == "" {
			continue
		}
		h, port, err := net.SplitHostPort(s)
		if err != nil || isLoopbackHost(h) {
			continue
		}
		h = strings.Trim(h, "[]")
		if !seenHost[h] {
			seenHost[h] = true
			if isHostname(h) {
				plan.hostnameHosts = append(plan.hostnameHosts, h)
			} else {
				plan.literalHosts = append(plan.literalHosts, h)
			}
		}
		key := net.JoinHostPort(h, port)
		if !seenPortHost[key] {
			seenPortHost[key] = true
			plan.portHosts[port] = append(plan.portHosts[port], h)
		}
	}
	// Literal non-loopback IPs are more likely to be reachable than
	// hostnames, so prefer them as the fallback host.
	if len(plan.literalHosts) > 0 {
		plan.fallbackHost = plan.literalHosts[0]
	} else if len(plan.hostnameHosts) > 0 {
		plan.fallbackHost = plan.hostnameHosts[0]
	}
	if plan.fallbackHost == "" {
		return nil
	}
	// Register a same-port host when seeds share a port; literal IPs first.
	for port, hosts := range plan.portHosts {
		ordered := make([]string, 0, len(hosts))
		for _, h := range hosts {
			if !isHostname(h) {
				ordered = append(ordered, h)
			}
		}
		for _, h := range hosts {
			if isHostname(h) {
				ordered = append(ordered, h)
			}
		}
		plan.portHosts[port] = ordered
		if len(ordered) > 0 {
			plan.byPort[port] = ordered[0]
		}
	}
	return plan
}

// candidateHosts returns ordered remote seed hosts to try for a broker
// advertised on port, preferring seeds registered on the same port, then
// literal remote IPs, then hostnames. The list never contains loopback
// hosts.
func (pl *loopbackRewritePlan) candidateHosts(port string) []string {
	if pl == nil {
		return nil
	}
	out := make([]string, 0, len(pl.portHosts[port])+len(pl.literalHosts)+len(pl.hostnameHosts))
	seen := map[string]bool{}
	add := func(h string) {
		if h == "" || seen[h] || isLoopbackHost(h) {
			return
		}
		seen[h] = true
		out = append(out, h)
	}
	for _, h := range pl.portHosts[port] {
		add(h)
	}
	for _, h := range pl.literalHosts {
		add(h)
	}
	for _, h := range pl.hostnameHosts {
		add(h)
	}
	return out
}

// rewrite rewrites a loopback dial address to a reachable seed host while
// keeping the broker's advertised port. Non-loopback addresses are returned
// unchanged.
func (pl *loopbackRewritePlan) rewrite(addr string) string {
	if pl == nil {
		return addr
	}
	h, port, err := net.SplitHostPort(addr)
	if err != nil || !isLoopbackHost(h) {
		return addr
	}
	host := pl.byPort[port]
	if host == "" {
		host = pl.fallbackHost
	}
	return net.JoinHostPort(host, port)
}

// String renders the plan for diagnostic logs.
func (pl *loopbackRewritePlan) String() string {
	if pl == nil {
		return "none"
	}
	return fmt.Sprintf("fallback=%s literal=%v hostnames=%v byPort=%v", pl.fallbackHost, pl.literalHosts, pl.hostnameHosts, pl.byPort)
}

// keepRemoteSeeds drops loopback seeds when a reachable remote seed exists so
// the client does not waste dial attempts on localhost addresses that the
// dialer would only rewrite anyway.
func keepRemoteSeeds(seeds []string) []string {
	if newLoopbackRewritePlan(seeds) == nil {
		return seeds
	}
	out := make([]string, 0, len(seeds))
	for _, s := range seeds {
		h, _, err := net.SplitHostPort(strings.TrimSpace(s))
		if err != nil || isLoopbackHost(h) {
			continue
		}
		out = append(out, s)
	}
	if len(out) == 0 {
		return seeds
	}
	return out
}

// loopbackRewriteHost returns the first non-loopback seed host that can be
// substituted for loopback hosts advertised by broker metadata or ZooKeeper.
// It returns "" only when every seed is loopback.
func loopbackRewriteHost(seeds []string) string {
	if pl := newLoopbackRewritePlan(seeds); pl != nil {
		return pl.fallbackHost
	}
	return ""
}

// rewriteLoopbackAddr replaces a loopback host in addr with rewriteHost while
// keeping the broker's advertised port.
func rewriteLoopbackAddr(addr, rewriteHost string) string {
	if rewriteHost == "" {
		return addr
	}
	h, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	if !isLoopbackHost(h) {
		return addr
	}
	return net.JoinHostPort(rewriteHost, port)
}

// dialWithRewrite dials using rewrite to map advertised addresses. When the
// rewritten dial fails it retries the original address, so a Kafka broker
// that really is local to the client still works.
func dialWithRewrite(rewrite func(string) string, tlsCfg *tls.Config, timeout time.Duration) func(context.Context, string, string) (net.Conn, error) {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	dialOne := func(ctx context.Context, network, addr string) (net.Conn, error) {
		d := &net.Dialer{Timeout: timeout}
		conn, err := d.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		if tlsCfg == nil {
			return conn, nil
		}
		cfg := tlsCfg.Clone()
		if cfg.ServerName == "" {
			h, _, herr := net.SplitHostPort(addr)
			if herr != nil {
				_ = conn.Close()
				return nil, herr
			}
			cfg.ServerName = h
		}
		tc := tls.Client(conn, cfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			return nil, err
		}
		return tc, nil
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
		target := rewrite(addr)
		conn, err := dialOne(ctx, network, target)
		if err == nil || target == addr {
			return conn, err
		}
		return dialOne(ctx, network, addr)
	}
}

// loopbackRewritingDialer dials broker addresses, substituting rewriteHost
// for loopback advertised hosts. When tlsCfg is non-nil it also performs the
// TLS handshake (mirroring kgo.DialTLSConfig, which cannot be combined with
// kgo.Dialer).
func loopbackRewritingDialer(rewriteHost string, tlsCfg *tls.Config, timeout time.Duration) func(context.Context, string, string) (net.Conn, error) {
	return dialWithRewrite(func(addr string) string {
		return rewriteLoopbackAddr(addr, rewriteHost)
	}, tlsCfg, timeout)
}

// lookupHostFn is swappable in tests to simulate DNS results.
var lookupHostFn = func(ctx context.Context, host string) ([]string, error) {
	return net.DefaultResolver.LookupHost(ctx, host)
}

// resolveHostIPs resolves host to IP strings, returning the literal IP
// directly when host is already an IP.
func resolveHostIPs(ctx context.Context, host string) ([]string, error) {
	h := strings.Trim(host, "[]")
	if ip := net.ParseIP(h); ip != nil {
		return []string{h}, nil
	}
	lctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return lookupHostFn(lctx, h)
}

// allLoopbackIPs reports whether ips is non-empty and every address is
// loopback or unspecified.
func allLoopbackIPs(ips []string) bool {
	if len(ips) == 0 {
		return false
	}
	for _, ip := range ips {
		if !isLoopbackHost(ip) {
			return false
		}
	}
	return true
}

// dialWithPlan dials a Kafka broker address. When the address is a loopback
// literal, or a hostname that resolves only to loopback, it tries reachable
// seed hosts from the plan (same port first, literal IPs before hostnames)
// and only then falls back to the original address. DNS failures are logged
// but never rewritten to another host: a private-DNS / hosts override must
// keep resolving to its intended address instead of being redirected.
// TLS ServerName keeps the original advertised hostname when it is a domain.
func dialWithPlan(plan *loopbackRewritePlan, tlsCfg *tls.Config, timeout time.Duration) func(context.Context, string, string) (net.Conn, error) {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	const candidateTimeout = 4 * time.Second
	dialAddr := func(ctx context.Context, network, addr, serverName string, attempt time.Duration) (net.Conn, error) {
		if attempt <= 0 {
			attempt = timeout
		}
		actx, cancel := context.WithTimeout(ctx, attempt)
		defer cancel()
		d := &net.Dialer{Timeout: attempt}
		conn, err := d.DialContext(actx, network, addr)
		if err != nil {
			return nil, err
		}
		if tlsCfg == nil {
			return conn, nil
		}
		cfg := tlsCfg.Clone()
		if cfg.ServerName == "" {
			cfg.ServerName = serverName
		}
		tc := tls.Client(conn, cfg)
		if err := tc.HandshakeContext(actx); err != nil {
			_ = conn.Close()
			return nil, err
		}
		return tc, nil
	}
	var logMu sync.Mutex
	logged := map[string]bool{}
	logOnce := func(key, format string, args ...any) {
		logMu.Lock()
		if logged[key] {
			logMu.Unlock()
			return
		}
		logged[key] = true
		logMu.Unlock()
		debugf("dial", format, args...)
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, splitErr := net.SplitHostPort(addr)
		if splitErr != nil {
			return dialAddr(ctx, network, addr, "", timeout)
		}
		ips, dnsErr := resolveHostIPs(ctx, host)
		literalLoopback := isLoopbackHost(host)
		dnsLoopback := !literalLoopback && dnsErr == nil && allLoopbackIPs(ips)
		dnsFailed := !literalLoopback && dnsErr != nil
		preferRewrite := plan != nil && (literalLoopback || dnsLoopback)
		logOnce("probe:"+addr, "dial probe %s -> literalLoopback=%v dnsLoopback=%v dnsFailed=%v ips=%v dnsErr=%v plan=[%s]",
			addr, literalLoopback, dnsLoopback, dnsFailed, ips, dnsErr, plan)
		if !preferRewrite {
			conn, err := dialAddr(ctx, network, addr, host, timeout)
			if err != nil {
				logOnce("orig-fail:"+addr, "dial %s failed: %v", addr, err)
				return nil, err
			}
			logOnce("orig-ok:"+addr, "dial %s ok", addr)
			return conn, nil
		}

		// Try candidate remote seed hosts first.
		cands := plan.candidateHosts(port)
		serverName := host
		if isLoopbackHost(host) || net.ParseIP(strings.Trim(host, "[]")) != nil {
			serverName = "" // derive from the dialed candidate host
		}
		for _, candHost := range cands {
			candAddr := net.JoinHostPort(candHost, port)
			if candAddr == addr {
				continue
			}
			candIPs, candErr := resolveHostIPs(ctx, candHost)
			if candErr != nil {
				logOnce("cand-skip-dns:"+candAddr, "dial candidate %s skipped: dns error: %v", candAddr, candErr)
				continue
			}
			if allLoopbackIPs(candIPs) {
				logOnce("cand-skip-loop:"+candAddr, "dial candidate %s skipped: resolves to loopback %v", candAddr, candIPs)
				continue
			}
			sn := serverName
			if sn == "" {
				sn = candHost
			}
			conn, err := dialAddr(ctx, network, candAddr, sn, candidateTimeout)
			if err == nil {
				logOnce("cand-ok:"+addr+">"+candAddr, "dial %s -> candidate %s ok (ips=%v)", addr, candAddr, candIPs)
				return conn, nil
			}
			logOnce("cand-fail:"+addr+">"+candAddr, "dial %s -> candidate %s failed (ips=%v): %v", addr, candAddr, candIPs, err)
		}

		// Finally honor a genuinely local broker, if any.
		conn, err := dialAddr(ctx, network, addr, host, timeout)
		if err == nil {
			logOnce("orig-ok:"+addr, "dial %s ok after candidates", addr)
			return conn, nil
		}
		logOnce("orig-fail:"+addr, "dial %s failed after rewrite attempts: %v", addr, err)
		return nil, err
	}
}

// extraDialTimeout mirrors the socket timeout extra properties so a custom
// dialer keeps honoring them.
func extraDialTimeout(items []ExtraPropItem) time.Duration {
	timeout := 10 * time.Second
	for _, item := range items {
		if !item.Enabled {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(item.Key))
		if key != "socket.timeout.ms" && key != "socket.connection.setup.timeout.ms" {
			continue
		}
		if n, err := strconv.ParseInt(strings.TrimSpace(item.Value), 10, 64); err == nil && n > 0 {
			timeout = time.Duration(n) * time.Millisecond
		}
	}
	return timeout
}

// ResolvedTarget is what a profile resolves to before the Kafka client is built.
type ResolvedTarget struct {
	Bootstrap []string
	Discovery *ZKDiscovery // non-nil when ZooKeeper discovery ran
	Effective EffectiveConfig
	// ZKWarning is set when ZooKeeper discovery was enabled alongside direct
	// bootstrap.servers but failed; the profile still connects via bootstrap.
	ZKWarning string
}

func appendUnique(addrs []string, seen map[string]bool, more ...string) []string {
	for _, a := range more {
		if a == "" || seen[a] {
			continue
		}
		seen[a] = true
		addrs = append(addrs, a)
	}
	return addrs
}

// ResolveTarget resolves bootstrap.servers for the profile. Direct
// bootstrap.servers and ZooKeeper discovery can coexist: both address lists
// are merged and deduplicated. When ZooKeeper is enabled alone it must
// succeed; when direct addresses are also configured a ZooKeeper failure is
// reported through ZKWarning and the direct addresses stay usable.
func ResolveTarget(ctx context.Context, p ClusterProfile) (*ResolvedTarget, error) {
	p.Normalize()
	eff := p.Effective("")
	target := &ResolvedTarget{Effective: eff}
	mode := strings.ToLower(strings.TrimSpace(p.DiscoveryMode))
	if !p.UsesZKDiscovery() && mode != "" && mode != DiscoveryBootstrap {
		return target, fmt.Errorf("未知的发现方式 %q", p.DiscoveryMode)
	}
	seen := map[string]bool{}
	if p.UsesBootstrap() {
		hosts, err := ParseHostPorts(p.BootstrapServers)
		if err != nil {
			return target, fmt.Errorf("bootstrap.servers 无效：%w", err)
		}
		target.Bootstrap = appendUnique(target.Bootstrap, seen, hosts...)
		debugf("resolve", "bootstrap.servers parsed: %v", hosts)
	}
	if p.UsesZKDiscovery() {
		debugf("resolve", "zookeeper discovery enabled: zk_hosts=%q chroot=%q timeout_ms=%d security=%s",
			p.ZKHosts, ChrootDisplay(NormalizeChroot(p.ZKChroot)), p.ZKTimeout(), p.SecurityProtocol)
		disc, err := ResolveFromZK(ctx, p)
		if disc != nil {
			target.Discovery = disc
			for _, b := range disc.Brokers {
				debugf("resolve", "zk broker id=%s host=%s port=%d endpoints=%v security=%v",
					b.ID, b.Host, b.Port, b.Endpoints, b.SecurityProtocols)
			}
			debugf("resolve", "zk resolved=%v warnings=%v server=%s chroot=%s",
				disc.Resolved, disc.Warnings, disc.Server, disc.ChrootDisplay)
		}
		if err != nil {
			debugf("resolve", "zookeeper discovery error: %v", err)
			if len(target.Bootstrap) == 0 {
				return target, err
			}
			target.ZKWarning = err.Error()
		} else if len(target.Bootstrap) == 0 {
			// ZooKeeper discovery is the only address source; use the
			// resolved listener addresses as bootstrap seeds.
			target.Bootstrap = appendUnique(target.Bootstrap, seen, disc.Resolved...)
		} else {
			// Direct bootstrap.servers are configured. Keep client seeds
			// strictly to the configured addresses: Kafka metadata already
			// advertises every broker, while ZK registration may carry
			// listener names/hosts that are not dialable from this client.
			debugf("resolve", "bootstrap.servers configured; client seeds use configured addresses only (zk resolved=%v)", disc.Resolved)
		}
	}
	if len(target.Bootstrap) == 0 {
		return target, fmt.Errorf("没有可用的 Broker 地址：请填写 bootstrap.servers 或启用 ZooKeeper 发现")
	}
	debugf("resolve", "final seeds=%v (mode=%s)", target.Bootstrap, p.DiscoveryMode)
	return target, nil
}

// kafkaVersionsFor maps the selected cluster version to franz-go's protocol
// version table so the client never negotiates APIs newer than the cluster.
func kafkaVersionsFor(v string) (*kversion.Versions, error) {
	switch strings.TrimSpace(v) {
	case "", "3.7":
		return kversion.V3_7_0(), nil
	case "0.10.0":
		return kversion.V0_10_0(), nil
	case "0.10.1":
		return kversion.V0_10_1(), nil
	case "0.10.2":
		return kversion.V0_10_2(), nil
	case "0.11":
		return kversion.V0_11_0(), nil
	case "1.0":
		return kversion.V1_0_0(), nil
	case "1.1":
		return kversion.V1_1_0(), nil
	case "2.0":
		return kversion.V2_0_0(), nil
	case "2.1":
		return kversion.V2_1_0(), nil
	case "2.2":
		return kversion.V2_2_0(), nil
	case "2.3":
		return kversion.V2_3_0(), nil
	case "2.4":
		return kversion.V2_4_0(), nil
	case "2.5":
		return kversion.V2_5_0(), nil
	case "2.6":
		return kversion.V2_6_0(), nil
	case "2.7":
		return kversion.V2_7_0(), nil
	case "2.8":
		return kversion.V2_8_0(), nil
	case "3.0":
		return kversion.V3_0_0(), nil
	case "3.1":
		return kversion.V3_1_0(), nil
	case "3.2":
		return kversion.V3_2_0(), nil
	case "3.3":
		return kversion.V3_3_0(), nil
	case "3.4":
		return kversion.V3_4_0(), nil
	case "3.5":
		return kversion.V3_5_0(), nil
	case "3.6":
		return kversion.V3_6_0(), nil
	default:
		return nil, fmt.Errorf("不支持的 Kafka 版本 %q", v)
	}
}

// BuildClient constructs a franz-go client for the profile. The caller owns
// the client and must Close it. Extra options are appended after the
// profile's own (for example a manual partitioner when producing).
func BuildClient(ctx context.Context, p ClusterProfile, extra ...kgo.Opt) (*kgo.Client, *ResolvedTarget, error) {
	target, err := ResolveTarget(ctx, p)
	if err != nil {
		debugf("client", "BuildClient resolve error: %v", err)
		return nil, target, err
	}
	opts, err := clientOpts(p, target)
	if err != nil {
		debugf("client", "BuildClient options error: %v", err)
		return nil, target, err
	}
	opts = append(opts, extra...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		debugf("client", "kgo.NewClient error: %v", err)
		return nil, target, fmt.Errorf("创建 Kafka 客户端失败：%w", err)
	}
	return cl, target, nil
}

// clientOpts turns a profile plus its resolved target into franz-go options.
func clientOpts(p ClusterProfile, target *ResolvedTarget) ([]kgo.Opt, error) {
	plan := newLoopbackRewritePlan(target.Bootstrap)
	seeds := target.Bootstrap
	if plan != nil {
		seeds = keepRemoteSeeds(target.Bootstrap)
	}
	eff := target.Effective
	opts := []kgo.Opt{
		kgo.SeedBrokers(seeds...),
		kgo.ClientID(eff.ClientID),
	}
	// Baseline timeouts mirroring the effective preview defaults.
	opts = append(opts, kgo.RequestTimeoutOverhead(30*time.Second), kgo.MetadataMaxAge(5*time.Minute))
	// Keep consumer-side memory bounded for previews and live tail. franz-go
	// defaults to 50 MiB per broker fetch and unlimited concurrent fetches
	// (one per broker), so a single preview can buffer hundreds of MiB, and a
	// compressed batch may decompress up to 1 GiB. ExtraProperties are applied
	// afterwards, so an explicit fetch.* override still wins.
	opts = append(opts,
		kgo.FetchMaxBytes(8<<20),
		kgo.FetchMaxWait(500*time.Millisecond),
		kgo.MaxConcurrentFetches(2),
		kgo.MaxDecompressBatchBytes(64<<20),
	)
	if vers, verr := kafkaVersionsFor(p.EffectiveKafkaVersion()); verr != nil {
		return nil, verr
	} else {
		opts = append(opts, kgo.MaxVersions(vers))
	}

	if p.UsesSASL() {
		mech, user, pass, err := p.EffectiveSASL()
		if err != nil {
			return nil, err
		}
		scramAuth := scram.Auth{User: user, Pass: pass}
		switch strings.ToUpper(strings.TrimSpace(mech)) {
		case SASLScramSHA256:
			opts = append(opts, kgo.SASL(scramAuth.AsSha256Mechanism()))
		case SASLScramSHA512:
			opts = append(opts, kgo.SASL(scramAuth.AsSha512Mechanism()))
		default:
			opts = append(opts, kgo.SASL(plain.Auth{
				User: user,
				Pass: pass,
			}.AsMechanism()))
		}
	}
	var tlsCfg *tls.Config
	if p.UsesTLS() {
		tlsCfg = &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: p.TLSInsecureSkipVerify, //nolint:gosec // explicit user opt-in for self-signed clusters
		}
	}
	// Brokers behind Docker/NAT often advertise 127.0.0.1:9092. Map loopback
	// advertised addresses onto a reachable remote seed host while keeping
	// the broker's port; this stays enabled even when ZooKeeper discovery
	// yields several distinct remote hosts.
	if plan != nil {
		opts = append(opts, kgo.Dialer(dialWithPlan(plan, tlsCfg, extraDialTimeout(p.ExtraProperties))))
	} else if tlsCfg != nil {
		opts = append(opts, kgo.DialTLSConfig(tlsCfg))
	}
	debugf("client", "clientOpts client.id=%s version=%s seeds=%v dialPlan=[%s]", eff.ClientID, p.EffectiveKafkaVersion(), seeds, plan)
	extraOpts, err := extraPropertyOpts(p.ExtraProperties)
	if err != nil {
		return nil, err
	}
	opts = append(opts, extraOpts...)
	return opts, nil
}

// extraPropertyOpts translates enabled ExtraProperties into franz-go options.
// Unknown keys are ignored here (they still show up in Effective().Unmapped).
func extraPropertyOpts(items []ExtraPropItem) ([]kgo.Opt, error) {
	var opts []kgo.Opt
	for _, item := range items {
		if !item.Enabled {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(item.Key))
		val := strings.TrimSpace(item.Value)
		if key == "" || key == "client.id" {
			continue
		}
		ms := func() (time.Duration, error) {
			n, err := strconv.ParseInt(val, 10, 64)
			if err != nil || n < 0 {
				return 0, fmt.Errorf("扩展属性 %s 需要非负整数毫秒值，收到 %q", item.Key, item.Value)
			}
			return time.Duration(n) * time.Millisecond, nil
		}
		i32 := func() (int32, error) {
			n, err := strconv.ParseInt(val, 10, 64)
			if err != nil || n < 0 || n > int64(^uint32(0)>>1) {
				return 0, fmt.Errorf("扩展属性 %s 需要非负整数，收到 %q", item.Key, item.Value)
			}
			return int32(n), nil
		}
		switch key {
		case "request.timeout.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.RequestTimeoutOverhead(d))
		case "metadata.max.age.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.MetadataMaxAge(d))
		case "metadata.min.age.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.MetadataMinAge(d))
		case "fetch.max.bytes":
			n, err := i32()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.FetchMaxBytes(n))
		case "max.partition.fetch.bytes":
			n, err := i32()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.FetchMaxPartitionBytes(n))
		case "fetch.wait.max.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.FetchMaxWait(d))
		case "fetch.min.bytes":
			n, err := i32()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.FetchMinBytes(n))
		case "socket.timeout.ms", "socket.connection.setup.timeout.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.DialTimeout(d))
		case "retry.backoff.ms", "reconnect.backoff.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			backoff := d
			opts = append(opts, kgo.RetryBackoffFn(func(int) time.Duration { return backoff }))
		case "message.max.bytes", "batch.size", "max.request.size":
			n, err := i32()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.ProducerBatchMaxBytes(n))
		case "compression.type":
			switch strings.ToLower(val) {
			case "none":
				opts = append(opts, kgo.ProducerBatchCompression(kgo.NoCompression()))
			case "gzip":
				opts = append(opts, kgo.ProducerBatchCompression(kgo.GzipCompression()))
			case "snappy":
				opts = append(opts, kgo.ProducerBatchCompression(kgo.SnappyCompression()))
			case "lz4":
				opts = append(opts, kgo.ProducerBatchCompression(kgo.Lz4Compression()))
			case "zstd":
				opts = append(opts, kgo.ProducerBatchCompression(kgo.ZstdCompression()))
			default:
				return nil, fmt.Errorf("扩展属性 compression.type 不支持 %q（可选 none/gzip/snappy/lz4/zstd）", item.Value)
			}
		case "acks":
			switch strings.ToLower(val) {
			case "0":
				opts = append(opts, kgo.RequiredAcks(kgo.NoAck()), kgo.DisableIdempotentWrite())
			case "1":
				opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
			case "-1", "all":
				opts = append(opts, kgo.RequiredAcks(kgo.AllISRAcks()))
			default:
				return nil, fmt.Errorf("扩展属性 acks 不支持 %q（可选 0/1/all）", item.Value)
			}
		case "linger.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.ProducerLinger(d))
		case "delivery.timeout.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.RecordDeliveryTimeout(d))
		}
	}
	return opts, nil
}

// withTimeout derives a context with a deadline when the parent has none or
// a longer one.
func withTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithCancel(ctx)
	}
	if existing, ok := ctx.Deadline(); ok && time.Until(existing) <= d {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, d)
}
