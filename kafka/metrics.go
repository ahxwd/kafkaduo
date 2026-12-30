// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// metricsScrapeConcurrency bounds parallel per-broker Prometheus scrapes so a
// large cluster does not wait for every unreachable endpoint sequentially.
const metricsScrapeConcurrency = 8

// ResourceMetrics is the host-level resource snapshot of a cluster. Kafka's
// protocol does not expose CPU, memory or disk IO, so those values come from
// an optional Prometheus-format metrics endpoint (JMX Exporter, node_exporter,
// kafka_exporter, ...). Disk capacity and log sizes are collected separately
// through DescribeLogDirs and live in ClusterHealth.Disk / BrokerHealth.
type ResourceMetrics struct {
	// Configured is true when a metrics source URL is set.
	Configured bool `json:"configured"`
	// Available is true when at least one metric family was parsed.
	Available bool `json:"available"`
	// PerBroker is true when the URL template was expanded per broker.
	PerBroker bool      `json:"per_broker"`
	Source    string    `json:"source,omitempty"`
	Error     string    `json:"error,omitempty"`
	Note      string    `json:"note,omitempty"`
	ScrapedAt time.Time `json:"scraped_at,omitempty"`

	CPUPercent   float64 `json:"cpu_percent"` // -1 when unavailable
	CPUAvailable bool    `json:"cpu_available"`
	CPUCores     float64 `json:"cpu_cores,omitempty"`

	MemUsedBytes  int64   `json:"mem_used_bytes"`
	MemTotalBytes int64   `json:"mem_total_bytes"`
	MemPercent    float64 `json:"mem_percent"` // -1 when unknown
	MemAvailable  bool    `json:"mem_available"`

	DiskReadBps  float64 `json:"disk_read_bps"`
	DiskWriteBps float64 `json:"disk_write_bps"`
	DiskIOUtil   float64 `json:"disk_io_util"` // 0..100, -1 unknown
	IOAvailable  bool    `json:"io_available"`

	NetRxBps      float64 `json:"net_rx_bps"`
	NetTxBps      float64 `json:"net_tx_bps"`
	NetAvailable  bool    `json:"net_available"`
	Load1         float64 `json:"load1"`
	LoadAvailable bool    `json:"load_available"`

	Brokers []BrokerMetrics `json:"brokers,omitempty"`
}

// BrokerMetrics is the resource snapshot for one broker. When the metrics URL
// is a cluster-wide endpoint (no {host}/{broker} placeholder) this list is
// empty and only the aggregate values are available.
type BrokerMetrics struct {
	Broker int32  `json:"broker"`
	Host   string `json:"host"`
	URL    string `json:"url,omitempty"`
	Error  string `json:"error,omitempty"`

	CPUPercent   float64 `json:"cpu_percent"`
	CPUAvailable bool    `json:"cpu_available"`
	CPUCores     float64 `json:"cpu_cores,omitempty"`

	MemUsedBytes  int64   `json:"mem_used_bytes"`
	MemTotalBytes int64   `json:"mem_total_bytes"`
	MemPercent    float64 `json:"mem_percent"`
	MemAvailable  bool    `json:"mem_available"`

	DiskReadBps  float64 `json:"disk_read_bps"`
	DiskWriteBps float64 `json:"disk_write_bps"`
	DiskIOUtil   float64 `json:"disk_io_util"`
	IOAvailable  bool    `json:"io_available"`

	Load1         float64 `json:"load1"`
	LoadAvailable bool    `json:"load_available"`
}

// MetricsPrev keeps the previous scrape's series so counters (CPU seconds,
// disk IO bytes, network bytes) can be turned into rates on the next refresh.
type MetricsPrev struct {
	At      time.Time
	Cluster map[string]float64
	Brokers map[int32]map[string]float64
}

// seriesPrev is the per-endpoint view used by computeMetrics.
type seriesPrev struct {
	At     time.Time
	Series map[string]float64
}

// promSample is one parsed Prometheus sample.
type promSample struct {
	name   string
	labels map[string]string
	key    string
	value  float64
}

// metricValues is the computed result for one scrape.
type metricValues struct {
	CPUPercent    float64
	CPUAvailable  bool
	CPUCores      float64
	MemUsedBytes  int64
	MemTotalBytes int64
	MemPercent    float64
	MemAvailable  bool
	DiskReadBps   float64
	DiskWriteBps  float64
	DiskIOUtil    float64
	IOAvailable   bool
	NetRxBps      float64
	NetTxBps      float64
	NetAvailable  bool
	Load1         float64
	LoadAvailable bool
	Note          string
	Series        map[string]float64
}

func newEmptyMetrics() ResourceMetrics {
	return ResourceMetrics{
		CPUPercent: -1,
		MemPercent: -1,
		DiskIOUtil: -1,
	}
}

// collectMetrics scrapes the configured Prometheus endpoint(s). When the URL
// contains {host} or {broker} it is expanded for every broker and the results
// are kept per broker; otherwise a single cluster-wide scrape is performed.
// Scrape failures are reported in ResourceMetrics.Error instead of failing the
// whole health collection.
func collectMetrics(ctx context.Context, rawURL string, brokers []BrokerInfo, prev *MetricsPrev) (ResourceMetrics, *MetricsPrev) {
	res := newEmptyMetrics()
	url := strings.TrimSpace(rawURL)
	if url == "" {
		return res, prev
	}
	res.Configured = true
	res.Source = url
	now := time.Now()
	next := &MetricsPrev{At: now, Brokers: map[int32]map[string]float64{}}
	if prev != nil {
		for id, series := range prev.Brokers {
			next.Brokers[id] = series
		}
	}

	template := strings.Contains(url, "{host}") || strings.Contains(url, "{broker}")
	res.PerBroker = template

	if !template {
		samples, err := scrapePrometheus(ctx, url)
		if err != nil {
			res.Error = friendlyMetricsError(err)
			return res, next
		}
		sub := &seriesPrev{At: prevTime(prev), Series: prevSeries(prev)}
		vals := computeMetrics(samples, sub, now)
		next.Cluster = vals.Series
		applyValues(&res, vals)
		res.Available = vals.CPUAvailable || vals.MemAvailable || vals.IOAvailable || vals.NetAvailable || vals.LoadAvailable
		res.ScrapedAt = now
		res.Note = vals.Note
		return res, next
	}

	var (
		rows      []BrokerMetrics
		errs      []string
		okCount   int
		cpuSum    float64
		cpuN      int
		coresSum  float64
		coresN    int
		memUsed   int64
		memTotal  int64
		memAny    bool
		readBps   float64
		writeBps  float64
		ioUtilSum float64
		ioUtilN   int
		rxSum     float64
		txSum     float64
		loadSum   float64
		loadN     int
		note      string
		anyAvail  bool
	)
	type brokerScrapeResult struct {
		row     BrokerMetrics
		vals    metricValues
		ok      bool
		errText string
	}
	results := make([]brokerScrapeResult, len(brokers))
	sem := make(chan struct{}, metricsScrapeConcurrency)
	var wg sync.WaitGroup
	for i, b := range brokers {
		i, b := i, b
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			u := expandMetricsURL(url, b)
			row := BrokerMetrics{
				Broker: b.ID, Host: b.Host, URL: u,
				CPUPercent: -1, MemPercent: -1, DiskIOUtil: -1,
			}
			samples, err := scrapePrometheus(ctx, u)
			if err != nil {
				row.Error = friendlyMetricsError(err)
				results[i] = brokerScrapeResult{
					row:     row,
					errText: fmt.Sprintf("Broker %d：%s", b.ID, row.Error),
				}
				return
			}
			var sub *seriesPrev
			if prev != nil && prev.Brokers != nil {
				sub = &seriesPrev{At: prev.At, Series: prev.Brokers[b.ID]}
			}
			vals := computeMetrics(samples, sub, now)
			row.CPUPercent = vals.CPUPercent
			row.CPUAvailable = vals.CPUAvailable
			row.CPUCores = vals.CPUCores
			row.MemUsedBytes = vals.MemUsedBytes
			row.MemTotalBytes = vals.MemTotalBytes
			row.MemPercent = vals.MemPercent
			row.MemAvailable = vals.MemAvailable
			row.DiskReadBps = vals.DiskReadBps
			row.DiskWriteBps = vals.DiskWriteBps
			row.DiskIOUtil = vals.DiskIOUtil
			row.IOAvailable = vals.IOAvailable
			row.Load1 = vals.Load1
			row.LoadAvailable = vals.LoadAvailable
			results[i] = brokerScrapeResult{row: row, vals: vals, ok: true}
		}()
	}
	wg.Wait()
	for _, result := range results {
		rows = append(rows, result.row)
		if result.errText != "" {
			errs = append(errs, result.errText)
			continue
		}
		if !result.ok {
			continue
		}
		vals := result.vals
		next.Brokers[result.row.Broker] = vals.Series
		okCount++
		if vals.CPUAvailable {
			cpuSum += vals.CPUPercent
			cpuN++
			if vals.CPUCores > 0 {
				coresSum += vals.CPUCores
				coresN++
			}
		}
		if vals.MemAvailable {
			memUsed += vals.MemUsedBytes
			memTotal += vals.MemTotalBytes
			memAny = true
		}
		if vals.IOAvailable {
			readBps += vals.DiskReadBps
			writeBps += vals.DiskWriteBps
		}
		if vals.DiskIOUtil >= 0 {
			ioUtilSum += vals.DiskIOUtil
			ioUtilN++
		}
		if vals.NetAvailable {
			rxSum += vals.NetRxBps
			txSum += vals.NetTxBps
		}
		if vals.LoadAvailable {
			loadSum += vals.Load1
			loadN++
		}
		if note == "" && vals.Note != "" {
			note = vals.Note
		}
		if vals.CPUAvailable || vals.MemAvailable || vals.IOAvailable || vals.NetAvailable || vals.LoadAvailable {
			anyAvail = true
		}
	}
	res.Brokers = rows
	res.Available = okCount > 0 && anyAvail
	res.ScrapedAt = now
	res.Note = note
	if cpuN > 0 {
		res.CPUPercent = clampFloat(cpuSum/float64(cpuN), 0, 100)
		res.CPUAvailable = true
		if coresN > 0 {
			res.CPUCores = coresSum / float64(coresN)
		}
	}
	if memAny {
		res.MemUsedBytes = memUsed
		res.MemTotalBytes = memTotal
		res.MemAvailable = true
		if memTotal > 0 {
			res.MemPercent = clampFloat(float64(memUsed)/float64(memTotal)*100, 0, 100)
		}
	}
	if readBps > 0 || writeBps > 0 || ioUtilN > 0 {
		res.IOAvailable = true
		res.DiskReadBps = readBps
		res.DiskWriteBps = writeBps
	}
	if ioUtilN > 0 {
		res.DiskIOUtil = clampFloat(ioUtilSum/float64(ioUtilN), 0, 100)
	}
	if rxSum > 0 || txSum > 0 {
		res.NetAvailable = true
		res.NetRxBps = rxSum
		res.NetTxBps = txSum
	}
	if loadN > 0 {
		res.LoadAvailable = true
		res.Load1 = loadSum / float64(loadN)
	}
	if okCount == 0 {
		if len(errs) > 0 {
			res.Error = strings.Join(errs, "；")
		} else {
			res.Error = "没有可抓取的 Broker 指标端点"
		}
	} else if len(errs) > 0 {
		extra := "部分 Broker 指标抓取失败：" + strings.Join(errs, "；")
		if res.Note != "" {
			res.Note += "；" + extra
		} else {
			res.Note = extra
		}
	}
	return res, next
}

func applyValues(res *ResourceMetrics, vals metricValues) {
	res.CPUPercent = vals.CPUPercent
	res.CPUAvailable = vals.CPUAvailable
	res.CPUCores = vals.CPUCores
	res.MemUsedBytes = vals.MemUsedBytes
	res.MemTotalBytes = vals.MemTotalBytes
	res.MemPercent = vals.MemPercent
	res.MemAvailable = vals.MemAvailable
	res.DiskReadBps = vals.DiskReadBps
	res.DiskWriteBps = vals.DiskWriteBps
	res.DiskIOUtil = vals.DiskIOUtil
	res.IOAvailable = vals.IOAvailable
	res.NetRxBps = vals.NetRxBps
	res.NetTxBps = vals.NetTxBps
	res.NetAvailable = vals.NetAvailable
	res.Load1 = vals.Load1
	res.LoadAvailable = vals.LoadAvailable
}

func prevTime(prev *MetricsPrev) time.Time {
	if prev == nil {
		return time.Time{}
	}
	return prev.At
}

func prevSeries(prev *MetricsPrev) map[string]float64 {
	if prev == nil {
		return nil
	}
	return prev.Cluster
}

func expandMetricsURL(template string, b BrokerInfo) string {
	host := b.Host
	if strings.Contains(host, ":") && !strings.HasPrefix(host, "[") {
		host = "[" + host + "]"
	}
	u := strings.ReplaceAll(template, "{host}", host)
	u = strings.ReplaceAll(u, "{broker}", strconv.Itoa(int(b.ID)))
	return u
}

func friendlyMetricsError(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if strings.Contains(msg, "unsupported protocol scheme") {
		return "指标源地址需以 http:// 或 https:// 开头（" + msg + "）"
	}
	if strings.Contains(msg, "connection refused") {
		return "无法连接指标源：" + msg
	}
	if strings.Contains(msg, "no such host") {
		return "指标源域名解析失败：" + msg
	}
	return msg
}

func scrapePrometheus(ctx context.Context, url string) ([]promSample, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	if scheme := strings.ToLower(req.URL.Scheme); scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("指标源仅支持 http / https 协议，收到 %q", req.URL.Scheme)
	}
	req.Header.Set("Accept", "text/plain; version=0.0.4")
	req.Header.Set("User-Agent", "KafkaDuo-Metrics/1.0")
	// Each scrape owns its HTTP transport and connection pool: clusters
	// checked concurrently must not share goroutines or keep-alive sockets.
	tr := http.DefaultTransport.(*http.Transport).Clone()
	defer tr.CloseIdleConnections()
	client := &http.Client{Timeout: 8 * time.Second, Transport: tr, CheckRedirect: safeHTTPRedirectPolicy}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("指标源返回 HTTP %d", resp.StatusCode)
	}
	const maxMetricsBody = 8 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMetricsBody+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxMetricsBody {
		return nil, fmt.Errorf("指标源响应超过 %d MiB 上限", maxMetricsBody>>20)
	}
	samples := parsePrometheusBytes(body)
	if len(samples) == 0 {
		return nil, errors.New("指标源响应中没有可解析的 Prometheus 指标")
	}
	return samples, nil
}

// parsePrometheus parses the Prometheus text exposition format. Comments,
// blank lines and malformed lines are skipped.
func parsePrometheus(text string) []promSample {
	var out []promSample
	for len(text) > 0 {
		line := text
		if i := strings.IndexByte(text, '\n'); i >= 0 {
			line, text = text[:i], text[i+1:]
		} else {
			text = ""
		}
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		s, ok := parsePromLine(line)
		if !ok {
			continue
		}
		out = append(out, s)
	}
	return out
}

// parsePrometheusBytes parses the exposition format directly from bytes,
// converting one line at a time to a string. This avoids holding a copy of the
// whole (up to 8 MiB) response body and a full line-slice tree alongside it.
func parsePrometheusBytes(data []byte) []promSample {
	var out []promSample
	for len(data) > 0 {
		var line []byte
		if i := bytes.IndexByte(data, '\n'); i >= 0 {
			line, data = data[:i], data[i+1:]
		} else {
			line, data = data, nil
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] == '#' {
			continue
		}
		s, ok := parsePromLine(string(line))
		if !ok {
			continue
		}
		out = append(out, s)
	}
	return out
}

func parsePromLine(line string) (promSample, bool) {
	var s promSample
	i := 0
	for i < len(line) && line[i] != '{' && line[i] != ' ' && line[i] != '\t' {
		i++
	}
	if i == 0 {
		return s, false
	}
	s.name = line[:i]
	s.labels = map[string]string{}
	if i < len(line) && line[i] == '{' {
		j := i + 1
		for j < len(line) && line[j] != '}' {
			for j < len(line) && (line[j] == ' ' || line[j] == '\t' || line[j] == ',') {
				j++
			}
			if j >= len(line) || line[j] == '}' {
				break
			}
			ks := j
			for j < len(line) && line[j] != '=' && line[j] != '}' && line[j] != ' ' {
				j++
			}
			if j >= len(line) || line[j] != '=' {
				break
			}
			key := line[ks:j]
			j++ // skip '='
			if j >= len(line) || line[j] != '"' {
				break
			}
			j++ // skip opening quote
			var vb strings.Builder
			for j < len(line) {
				c := line[j]
				if c == '\\' && j+1 < len(line) {
					j++
					switch line[j] {
					case 'n':
						vb.WriteByte('\n')
					case 't':
						vb.WriteByte('\t')
					default:
						vb.WriteByte(line[j])
					}
					j++
					continue
				}
				if c == '"' {
					j++
					break
				}
				vb.WriteByte(c)
				j++
			}
			s.labels[key] = vb.String()
		}
		if j < len(line) && line[j] == '}' {
			i = j + 1
		} else {
			i = j
		}
	}
	rest := strings.TrimSpace(line[i:])
	if rest == "" {
		return s, false
	}
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return s, false
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return s, false
	}
	s.value = v
	s.key = seriesKey(s.name, s.labels)
	return s, true
}

func seriesKey(name string, labels map[string]string) string {
	if len(labels) == 0 {
		return name
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(name)
	b.WriteByte('{')
	for idx, k := range keys {
		if idx > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteString("=\"")
		b.WriteString(strings.ReplaceAll(strings.ReplaceAll(labels[k], "\\", "\\\\"), "\"", "\\\""))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

func firstGauge(samples []promSample, names ...string) (float64, bool) {
	for _, n := range names {
		for _, s := range samples {
			if s.name == n {
				return s.value, true
			}
		}
	}
	return 0, false
}

func sumSamples(samples []promSample, match func(promSample) bool) (float64, bool) {
	var total float64
	found := false
	for _, s := range samples {
		if match(s) {
			total += s.value
			found = true
		}
	}
	return total, found
}

func sumPositive(samples []promSample, match func(promSample) bool) (float64, bool) {
	var total float64
	found := false
	for _, s := range samples {
		if match(s) && s.value > 0 {
			total += s.value
			found = true
		}
	}
	return total, found
}

func rateOf(prev *seriesPrev, at time.Time, key string, value float64) (float64, bool) {
	if prev == nil || prev.Series == nil || prev.At.IsZero() || !at.After(prev.At) {
		return 0, false
	}
	pv, ok := prev.Series[key]
	if !ok {
		return 0, false
	}
	dt := at.Sub(prev.At).Seconds()
	if dt <= 0 {
		return 0, false
	}
	d := value - pv
	if d < 0 {
		return 0, false // counter reset
	}
	return d / dt, true
}

func clampFloat(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func skipBlockDevice(s promSample) bool {
	d := strings.ToLower(s.labels["device"])
	if d == "" {
		return false
	}
	return strings.HasPrefix(d, "loop") || strings.HasPrefix(d, "ram")
}

func skipLoopback(s promSample) bool {
	iface := strings.ToLower(s.labels["device"])
	if iface == "" {
		iface = strings.ToLower(s.labels["interface"])
	}
	return iface == "lo"
}

// computeMetrics turns raw Prometheus samples into CPU / memory / disk IO /
// network values, using prev to derive rates from cumulative counters.
// metricNeededForRate reports whether a Prometheus metric family is read by
// rateOf. MetricsPrev only needs these counter series; retaining every sample
// of an 8 MiB scrape would otherwise keep tens of thousands of label strings
// alive per connected cluster between health refreshes.
func metricNeededForRate(name string) bool {
	switch name {
	case "node_cpu_seconds_total",
		"process_cpu_seconds_total", "cpu_seconds_total",
		"node_disk_read_bytes_total", "process_io_read_bytes_total", "io_read_bytes_total",
		"node_disk_written_bytes_total", "process_io_write_bytes_total", "io_write_bytes_total",
		"node_disk_io_time_seconds_total",
		"node_network_receive_bytes_total", "process_network_receive_bytes_total",
		"node_network_transmit_bytes_total", "process_network_transmit_bytes_total":
		return true
	}
	return false
}

func computeMetrics(samples []promSample, prev *seriesPrev, at time.Time) metricValues {
	v := metricValues{
		CPUPercent: -1,
		MemPercent: -1,
		DiskIOUtil: -1,
		Series:     make(map[string]float64, 64),
	}
	for _, s := range samples {
		if metricNeededForRate(s.name) {
			v.Series[s.key] = s.value
		}
	}
	if cores, ok := firstGauge(samples, "system_cpu_count", "machine_cpu_cores", "cpu_count"); ok && cores >= 1 {
		v.CPUCores = cores
	}

	// ---- CPU: prefer gauge, fall back to counter rates ----
	if val, ok := firstGauge(samples, "process_cpu_load", "process_cpu_usage", "system_cpu_load", "jvm_cpu_load"); ok {
		v.CPUPercent = clampFloat(val*100, 0, 100)
		v.CPUAvailable = true
	} else if val, ok := firstGauge(samples, "cpu_usage_percent", "cpu_percent", "node_cpu_utilization_percent"); ok {
		v.CPUPercent = clampFloat(val, 0, 100)
		v.CPUAvailable = true
	} else if hasMetric(samples, "node_cpu_seconds_total") {
		type cpuAcc struct{ total, idle float64 }
		acc := map[string]*cpuAcc{}
		for _, s := range samples {
			if s.name != "node_cpu_seconds_total" {
				continue
			}
			r, ok := rateOf(prev, at, s.key, s.value)
			if !ok {
				continue
			}
			cpu := s.labels["cpu"]
			a := acc[cpu]
			if a == nil {
				a = &cpuAcc{}
				acc[cpu] = a
			}
			a.total += r
			if s.labels["mode"] == "idle" {
				a.idle += r
			}
		}
		var sum float64
		var n int
		for _, a := range acc {
			if a.total > 0 {
				sum += clampFloat(100*(1-a.idle/a.total), 0, 100)
				n++
			}
		}
		if n > 0 {
			v.CPUPercent = sum / float64(n)
			v.CPUAvailable = true
		}
	} else if hasMetric(samples, "process_cpu_seconds_total") || hasMetric(samples, "cpu_seconds_total") {
		var rate float64
		found := false
		for _, s := range samples {
			if s.name != "process_cpu_seconds_total" && s.name != "cpu_seconds_total" {
				continue
			}
			if r, ok := rateOf(prev, at, s.key, s.value); ok {
				rate += r
				found = true
			}
		}
		if found {
			cores := v.CPUCores
			if cores < 1 {
				cores = 1
			}
			v.CPUPercent = clampFloat(rate*100/cores, 0, 100)
			v.CPUAvailable = true
		}
	}

	// ---- Memory: node exporter host memory first, then JVM heap, then RSS ----
	if total, okT := firstGauge(samples, "node_memory_MemTotal_bytes"); okT && total > 0 {
		avail, okA := firstGauge(samples, "node_memory_MemAvailable_bytes", "node_memory_MemFree_bytes")
		if okA {
			used := total - avail
			if used < 0 {
				used = 0
			}
			v.MemUsedBytes = int64(used)
			v.MemTotalBytes = int64(total)
			v.MemPercent = clampFloat(used/total*100, 0, 100)
			v.MemAvailable = true
		}
	}
	if !v.MemAvailable {
		heapUsed, okU := sumPositive(samples, func(s promSample) bool {
			return s.name == "jvm_memory_bytes_used" && s.labels["area"] == "heap"
		})
		heapMax, okM := sumPositive(samples, func(s promSample) bool {
			return (s.name == "jvm_memory_bytes_max" || s.name == "jvm_memory_bytes_committed") && s.labels["area"] == "heap"
		})
		if okU {
			v.MemUsedBytes = int64(heapUsed)
			v.MemAvailable = true
			if okM && heapMax > 0 {
				v.MemTotalBytes = int64(heapMax)
				v.MemPercent = clampFloat(heapUsed/heapMax*100, 0, 100)
			}
		}
	}
	if !v.MemAvailable {
		if rss, ok := firstGauge(samples, "process_resident_memory_bytes"); ok && rss > 0 {
			v.MemUsedBytes = int64(rss)
			v.MemAvailable = true
		}
	}

	// ---- Disk IO: cumulative byte counters → per-second rates ----
	readNames := map[string]bool{
		"node_disk_read_bytes_total": true, "process_io_read_bytes_total": true, "io_read_bytes_total": true,
	}
	writeNames := map[string]bool{
		"node_disk_written_bytes_total": true, "process_io_write_bytes_total": true, "io_write_bytes_total": true,
	}
	hasIOCounter := false
	for _, s := range samples {
		if !readNames[s.name] && !writeNames[s.name] && s.name != "node_disk_io_time_seconds_total" {
			continue
		}
		if skipBlockDevice(s) {
			continue
		}
		hasIOCounter = true
		r, ok := rateOf(prev, at, s.key, s.value)
		if !ok {
			continue
		}
		switch {
		case readNames[s.name]:
			v.DiskReadBps += r
			v.IOAvailable = true
		case writeNames[s.name]:
			v.DiskWriteBps += r
			v.IOAvailable = true
		case s.name == "node_disk_io_time_seconds_total":
			util := clampFloat(r*100, 0, 100)
			if util > v.DiskIOUtil {
				v.DiskIOUtil = util
			}
		}
	}

	// ---- Network ----
	rxNames := map[string]bool{"node_network_receive_bytes_total": true, "process_network_receive_bytes_total": true}
	txNames := map[string]bool{"node_network_transmit_bytes_total": true, "process_network_transmit_bytes_total": true}
	hasNetCounter := false
	for _, s := range samples {
		if !rxNames[s.name] && !txNames[s.name] {
			continue
		}
		if skipLoopback(s) {
			continue
		}
		hasNetCounter = true
		r, ok := rateOf(prev, at, s.key, s.value)
		if !ok {
			continue
		}
		if rxNames[s.name] {
			v.NetRxBps += r
		} else {
			v.NetTxBps += r
		}
		v.NetAvailable = true
	}

	// ---- Load average ----
	if load, ok := firstGauge(samples, "node_load1", "load_average_1m", "system_load_average_1m"); ok {
		v.Load1 = load
		v.LoadAvailable = true
	}

	if prev == nil || prev.At.IsZero() {
		needNote := false
		if !v.CPUAvailable && (hasMetric(samples, "node_cpu_seconds_total") || hasMetric(samples, "process_cpu_seconds_total") || hasMetric(samples, "cpu_seconds_total")) {
			needNote = true
		}
		if !v.IOAvailable && hasIOCounter {
			needNote = true
		}
		if !v.NetAvailable && hasNetCounter {
			needNote = true
		}
		if needNote {
			v.Note = "首次采样：CPU / 磁盘 IO 速率将在下次刷新时计算"
		}
	}
	return v
}

func hasMetric(samples []promSample, name string) bool {
	for _, s := range samples {
		if s.name == name {
			return true
		}
	}
	return false
}
