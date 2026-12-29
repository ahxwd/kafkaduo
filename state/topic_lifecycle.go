// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// RefreshTopicLifecycle loads topic-level configs and checks recent write
// activity for the active profile. It is read-only and triggered after every
// successful Topic refresh.
func (s *AppState) RefreshTopicLifecycle(c *ui.Context) {
	id := s.ActiveProfileID.Peek()
	if id == "" || s.ConnStateOf(id).Status != StatusConnected {
		return
	}
	s.RefreshTopicLifecycleFor(c, id)
}

// RefreshTopicLifecycleFor computes lifecycle diagnostics for one explicit
// profile without touching other connections' state.
func (s *AppState) RefreshTopicLifecycleFor(c *ui.Context, id string) {
	p, ok := s.connectedProfile(id)
	if !ok {
		return
	}
	rt := s.Runtime(id)
	if rt.TopicLifecycleLoading.Peek() {
		return
	}
	topics := append([]kafka.TopicSummary(nil), rt.Topics.Peek()...)
	if len(topics) == 0 {
		rt.TopicLifecycle.Set(map[string]kafka.TopicLifecycle{})
		rt.TopicLifecycleErr.Set("")
		return
	}
	rt.TopicLifecycleLoading.Set(true)
	rt.TopicLifecycleErr.Set("")
	since := time.Now().AddDate(0, 0, -kafka.DefaultColdTopicDays)
	type lifecycleResult struct {
		rows       map[string]kafka.TopicLifecycle
		activityEr string
	}
	s.RunProfileAsync(c, id, 45*time.Second, func(ctx context.Context) (lifecycleResult, error) {
		names := make([]string, 0, len(topics))
		for _, t := range topics {
			if !t.Internal && t.Name != "" {
				names = append(names, t.Name)
			}
		}
		if len(names) == 0 {
			return lifecycleResult{rows: map[string]kafka.TopicLifecycle{}}, nil
		}
		var configs map[string][]kafka.TopicConfig
		inactive := map[string]bool{}
		activityEr := ""
		if cl, release, ok := rt.clientPool.borrowShared(); ok {
			defer release()
			configs, _ = kafka.DescribeTopicsConfigsWithClient(ctx, cl, names)
			if detected, err := kafka.DetectInactiveTopics(ctx, cl, topics, since); err != nil {
				activityEr = kafka.FriendlyError(err)
			} else {
				inactive = detected
			}
		} else {
			configs, _, _ = kafka.DescribeTopicsConfigs(ctx, p, names)
			cl, _, err := kafka.BuildClient(ctx, p)
			if err != nil {
				activityEr = kafka.FriendlyError(err)
			} else {
				if detected, derr := kafka.DetectInactiveTopics(ctx, cl, topics, since); derr != nil {
					activityEr = kafka.FriendlyError(derr)
				} else {
					inactive = detected
				}
				cl.Close()
			}
		}
		return lifecycleResult{
			rows:       kafka.BuildTopicLifecycle(topics, configs, inactive),
			activityEr: activityEr,
		}, nil
	}, func(res lifecycleResult, err error) {
		rt.TopicLifecycleLoading.Set(false)
		if err != nil {
			msg := kafka.FriendlyError(err)
			rt.TopicLifecycleErr.Set(msg)
			s.Debugf("topics", tr("加载 Topic 生命周期诊断失败：%s"), msg)
			return
		}
		rt.TopicLifecycle.Set(res.rows)
		rt.TopicLifecycleErr.Set(res.activityEr)
		if res.activityEr != "" {
			s.Debugf("topics", tr("检测冷 Topic 失败：%s"), res.activityEr)
		}
	})
}
