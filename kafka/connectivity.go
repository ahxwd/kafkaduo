package kafka

import (
	"context"
	"net"
	"sync"
	"time"
)

// DefaultConnectivityTimeout is the per-address TCP probe timeout used when
// the caller passes a non-positive timeout.
const DefaultConnectivityTimeout = 3 * time.Second

// ConnectivityResult is the TCP reachability probe of one discovery endpoint.
type ConnectivityResult struct {
	Address   string `json:"address"`
	OK        bool   `json:"ok"`
	LatencyMs int64  `json:"latency_ms"`
	Error     string `json:"error,omitempty"`
}

// ConnectivityReport is the outcome of probing every endpoint of a profile's
// discovery mode (bootstrap servers or ZooKeeper hosts).
type ConnectivityReport struct {
	Mode      string               `json:"mode"`
	Results   []ConnectivityResult `json:"results,omitempty"`
	OK        bool                 `json:"ok"`
	ElapsedMs int64                `json:"elapsed_ms"`
	Error     string               `json:"error,omitempty"`
}

// ConnectivityTargets returns the normalized host:port endpoints that
// TestConnectivity probes for the profile's discovery mode.
func ConnectivityTargets(p ClusterProfile) ([]string, error) {
	raw := p.BootstrapServers
	if p.DiscoveryMode == DiscoveryZooKeeper {
		raw = p.ZKHosts
	}
	return ParseHostPorts(raw)
}

// TestConnectivity dials every discovery endpoint over TCP concurrently and
// reports whether each port accepts connections. It performs no Kafka or
// ZooKeeper protocol handshake, so it proves only network and port
// reachability (DNS resolution, routing, listener, firewall).
func TestConnectivity(ctx context.Context, p ClusterProfile, timeout time.Duration) ConnectivityReport {
	start := time.Now()
	mode := p.DiscoveryMode
	if mode == "" {
		mode = DiscoveryBootstrap
	}
	rep := ConnectivityReport{Mode: mode}
	targets, err := ConnectivityTargets(p)
	if err != nil {
		rep.Error = err.Error()
		rep.ElapsedMs = time.Since(start).Milliseconds()
		return rep
	}
	if timeout <= 0 {
		timeout = DefaultConnectivityTimeout
	}
	results := make([]ConnectivityResult, len(targets))
	var wg sync.WaitGroup
	for i, addr := range targets {
		wg.Add(1)
		go func(i int, addr string) {
			defer wg.Done()
			t0 := time.Now()
			d := net.Dialer{Timeout: timeout}
			conn, derr := d.DialContext(ctx, "tcp", addr)
			latency := time.Since(t0).Milliseconds()
			if derr != nil {
				results[i] = ConnectivityResult{
					Address: addr, OK: false, LatencyMs: latency, Error: FriendlyError(derr),
				}
				return
			}
			_ = conn.Close()
			results[i] = ConnectivityResult{Address: addr, OK: true, LatencyMs: latency}
		}(i, addr)
	}
	wg.Wait()
	rep.Results = results
	rep.OK = len(results) > 0
	for _, r := range results {
		if !r.OK {
			rep.OK = false
		}
	}
	rep.ElapsedMs = time.Since(start).Milliseconds()
	return rep
}
