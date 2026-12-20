package state

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// ScanLimitExceedsPreview reports whether the tab's "条数" field asks for
// more records than the in-memory preview path allows, so the UI routes the
// fetch to the streaming low-memory scan instead.
func ScanLimitExceedsPreview(d *TopicData) bool {
	if d == nil {
		return false
	}
	raw := strings.TrimSpace(d.FetchLimit.Peek())
	if raw == "" {
		return false
	}
	n, err := parseInt64Field(raw, tr("拉取条数"))
	if err != nil {
		return false
	}
	return n > MaxFetchLimit
}

// BuildScanRequest turns the topic tab's form signals into a StreamRequest.
// Unlike BuildFetchRequest it accepts up to kafka.MaxStreamScanLimit records
// and attaches a keyword / regex matcher built from the current filter, which
// also searches the smart-decoded form of each message value.
func BuildScanRequest(topic string, d *TopicData) (kafka.StreamRequest, error) {
	req := kafka.StreamRequest{
		Topic:     topic,
		Partition: -1,
	}
	if ps := strings.TrimSpace(d.FetchPartition.Peek()); ps != "" {
		n, err := parseInt64Field(ps, tr("分区"))
		if err != nil || n < 0 {
			return req, errors.New(tr("分区选择无效"))
		}
		req.Partition = int32(n)
	}
	switch kafka.StartMode(d.FetchStart.Peek()) {
	case kafka.StartEarliest:
		req.Start = kafka.StartEarliest
	case kafka.StartOffset:
		req.Start = kafka.StartOffset
		v, err := parseInt64Field(d.FetchOffset.Peek(), tr("指定 Offset"))
		if err != nil {
			return req, err
		}
		if v < 0 {
			return req, errors.New(tr("指定 Offset 不能为负数"))
		}
		req.Offset = v
	case kafka.StartTimestamp:
		req.Start = kafka.StartTimestamp
		ts, err := ParseTimestampField(d.FetchTimestamp.Peek())
		if err != nil {
			return req, err
		}
		req.TimestampMs = ts
	default:
		req.Start = kafka.StartLatest
	}
	if s := strings.TrimSpace(d.FetchLimit.Peek()); s != "" {
		n, err := parseInt64Field(s, tr("扫描条数"))
		if err != nil {
			return req, err
		}
		if n < 1 || n > kafka.MaxStreamScanLimit {
			return req, fmt.Errorf(tr("扫描条数需在 1–%d 之间"), kafka.MaxStreamScanLimit)
		}
		req.Limit = int(n)
	}
	matcher, err := compileScanMatcher(d.MessageFilter.Peek(), d.FilterMode.Peek())
	if err != nil {
		return req, err
	}
	req.Match = matcher
	keep := req.Limit
	if keep <= 0 || keep > kafka.DefaultScanKeep {
		keep = kafka.DefaultScanKeep
	}
	req.Keep = keep
	req.KeepBytes = kafka.DefaultScanKeepBytes
	return req, nil
}

// compileScanMatcher builds a ScanRecord matcher for keyword or regex mode.
// A nil matcher means "match every record". When the raw key/value/headers do
// not match, the matcher also searches the smart-decoded value text so
// filtering works on compressed or binary payloads without manual decoding.
func compileScanMatcher(expr, mode string) (func(kafka.ScanRecord) bool, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return nil, nil
	}
	if mode == FilterRegex {
		re, err := regexp.Compile(trimmed)
		if err != nil {
			return nil, fmt.Errorf(tr("正则表达式无效：%w"), err)
		}
		return func(r kafka.ScanRecord) bool {
			if re.Match(r.Key) || re.Match(r.Value) {
				return true
			}
			for _, h := range r.Headers {
				if re.MatchString(h.Key) || re.Match(h.Value) {
					return true
				}
			}
			return smartDecodeMatches(r.Value, func(text string) bool { return re.MatchString(text) })
		}, nil
	}
	q := strings.ToLower(trimmed)
	return func(r kafka.ScanRecord) bool {
		if containsFoldBytes(r.Key, q) || containsFoldBytes(r.Value, q) {
			return true
		}
		for _, h := range r.Headers {
			if ContainsFold(h.Key, q) || containsFoldBytes(h.Value, q) {
				return true
			}
		}
		return smartDecodeMatches(r.Value, func(text string) bool { return ContainsFold(text, q) })
	}, nil
}

// smartDecodeMatches reports whether the smart-decoded text of value matches.
// Hex fallbacks are skipped because their hex dump adds no searchable meaning.
func smartDecodeMatches(value []byte, match func(string) bool) bool {
	if len(value) == 0 {
		return false
	}
	res := kafka.SmartDecodeBytes(value)
	if res.Format == "Hex" || res.Text == "" {
		return false
	}
	return match(res.Text)
}

// ScanMessages starts a bounded-memory streaming scan over the tab's topic
// using the current fetch form and filter. It may scan up to
// kafka.MaxStreamScanLimit records (10 million) while retaining only the
// first Keep matching records, and stops early if the heap exceeds the
// 200 MiB budget. Unlike the preview fetch it can run for much longer and can
// be cancelled with StopScan.
func (s *AppState) ScanMessages(c *ui.Context, tabID string) {
	tab, ok := s.TabByID(tabID)
	if !ok {
		return
	}
	d := s.TopicDataFor(tabID, tab.Topic)
	if d.ScanRunning.Peek() {
		return
	}
	p, ok := s.Profile(tab.ProfileID)
	if !ok {
		return
	}
	if s.ConnStateOf(p.ID).Status != StatusConnected {
		d.ScanErr.Set(tr("当前连接已断开，请重新连接后再扫描消息"))
		return
	}
	req, err := BuildScanRequest(tab.Topic, d)
	if err != nil {
		d.ScanErr.Set(err.Error())
		return
	}
	parent := s.Runtime(p.ID).ctx
	if parent == nil {
		parent = context.Background()
	}
	d.scanGen++
	gen := d.scanGen
	scanCtx, cancel := context.WithCancel(parent)
	d.scanCancel = cancel
	d.ScanRunning.Set(true)
	d.ScanErr.Set("")
	d.ScanProgress.Set(kafka.ScanProgress{})
	d.ScanSummary.Set(nil)
	s.Debugf("scan", tr("开始流式扫描 %s（分区=%d 起始=%s 条数=%d 过滤=%q）"),
		req.Topic, req.Partition, req.Start, req.Limit, strings.TrimSpace(d.MessageFilter.Peek()))

	req.OnProgress = func(pr kafka.ScanProgress) {
		c.Post(func() {
			if gen != d.scanGen {
				return
			}
			d.ScanProgress.Set(pr)
		})
	}

	go func() {
		runCtx, runCancel := context.WithTimeout(scanCtx, 30*time.Minute)
		defer runCancel()
		msgs, sum, err := kafka.StreamScanMessages(runCtx, p, req)
		c.Post(func() {
			if parent.Err() != nil {
				return
			}
			if gen != d.scanGen {
				return
			}
			cancel()
			d.scanCancel = nil
			d.ScanRunning.Set(false)
			d.ScanProgress.Set(kafka.ScanProgress{
				Scanned: sum.Scanned, Matched: sum.Matched, ScannedBytes: sum.ScannedBytes,
				Kept: sum.Kept, KeptBytes: sum.KeptBytes, Partitions: sum.Partitions,
				ElapsedMs: sum.ElapsedMs, Done: true,
			})
			if err != nil && !sum.Canceled {
				msg := kafka.FriendlyError(err)
				d.ScanErr.Set(msg)
				s.Debugf("scan", tr("流式扫描失败 %s：%s"), tab.Topic, msg)
				return
			}
			summary := sum
			d.ScanSummary.Set(&summary)
			d.ScanErr.Set("")
			d.Err.Set("")
			d.Fetched.Set(true)
			d.TailReceived.Set(0)
			d.Messages.Set(msgs)
			if sum.Canceled {
				s.Debugf("scan", tr("流式扫描已取消 %s：已扫描 %d 条，保留 %d 条"), tab.Topic, sum.Scanned, sum.Kept)
			} else {
				s.Debugf("scan", tr("流式扫描完成 %s：扫描 %d 条，匹配 %d 条，保留 %d 条，耗时 %dms"),
					tab.Topic, sum.Scanned, sum.Matched, sum.Kept, sum.ElapsedMs)
			}
			if len(msgs) == 0 {
				d.SelectedKey.Set("")
				return
			}
			cur := d.SelectedKey.Peek()
			found := false
			for _, m := range msgs {
				if MessageKey(m) == cur {
					found = true
					break
				}
			}
			if !found {
				d.SelectedKey.Set(MessageKey(msgs[0]))
			}
		})
	}()
}

// StopScan cancels a running streaming scan; the partial kept records and the
// summary marked Canceled are delivered by the scan completion handler.
func (s *AppState) StopScan(tabID string) {
	d, ok := s.topicData[tabID]
	if !ok {
		return
	}
	if d.scanCancel != nil {
		d.scanCancel()
	}
}

// DiagnoseTopicSkew runs the one-click partition skew diagnosis for the tab's
// topic: it compares message counts and on-disk bytes across partitions and
// flags partitions holding an outsized share.
func (s *AppState) DiagnoseTopicSkew(c *ui.Context, tabID string) {
	tab, ok := s.TabByID(tabID)
	if !ok || tab.Kind != TabTopic {
		return
	}
	d := s.TopicDataFor(tabID, tab.Topic)
	if d.SkewLoading.Peek() {
		return
	}
	p, ok := s.Profile(tab.ProfileID)
	if !ok {
		return
	}
	if s.ConnStateOf(p.ID).Status != StatusConnected {
		d.SkewErr.Set(tr("当前连接已断开，请重新连接"))
		return
	}
	d.skewGen++
	gen := d.skewGen
	d.SkewLoading.Set(true)
	d.SkewErr.Set("")
	s.Debugf("skew", tr("开始分区倾斜诊断 %s"), tab.Topic)
	s.RunProfileAsync(c, p.ID, 35*time.Second, func(ctx context.Context) (*kafka.PartitionSkewReport, error) {
		return kafka.DiagnosePartitionSkew(ctx, p, tab.Topic)
	}, func(rep *kafka.PartitionSkewReport, err error) {
		if gen != d.skewGen {
			return
		}
		d.SkewLoading.Set(false)
		if err != nil {
			msg := kafka.FriendlyError(err)
			d.SkewErr.Set(msg)
			s.Debugf("skew", tr("分区倾斜诊断失败 %s：%s"), tab.Topic, msg)
			return
		}
		s.Debugf("skew", tr("分区倾斜诊断完成 %s：严重度=%s 倾斜分区=%v"), tab.Topic, rep.Severity, rep.Skewed)
		d.SkewReport.Set(rep)
	})
}
