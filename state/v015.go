// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// compileFetchMatcher builds a zero-allocation ScanRecord matcher for keyword
// or regex mode. A nil matcher means "match every record". Matching runs on
// the raw Key / Value / Headers bytes with a reused scan buffer in the
// protocol layer, so large scans do not decode or copy every record. The
// keywords that can span field separators fall back to keeping every record
// here and let the UI-side combined-text filter narrow the retained set.
func compileFetchMatcher(expr, mode string) (func(kafka.ScanRecord) bool, error) {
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
			return false
		}, nil
	}
	q := strings.ToLower(trimmed)
	if strings.ContainsAny(q, "\n=") {
		return func(kafka.ScanRecord) bool { return true }, nil
	}
	return func(r kafka.ScanRecord) bool {
		if containsFoldBytes(r.Key, q) || containsFoldBytes(r.Value, q) {
			return true
		}
		for _, h := range r.Headers {
			if ContainsFold(h.Key, q) || containsFoldBytes(h.Value, q) {
				return true
			}
		}
		return false
	}, nil
}

// StopScan cancels the running fetch / scan of a topic tab; the partial kept
// records and the summary marked Canceled are delivered by the completion
// handler.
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
