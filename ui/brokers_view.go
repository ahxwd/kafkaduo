// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// Overview signal helpers. The active profile's mirrored signals are updated
// in lockstep with its runtime and remain the fast path for the visible tab;
// any other profile resolves its own runtime signals so an overview tab can
// never display or refresh another cluster's data.
func profileHealthSignal(st *state.AppState, profileID string) *ui.Signal[*kafka.ClusterHealth] {
	if st.ActiveProfileID.Peek() == profileID {
		return st.Health
	}
	return st.Runtime(profileID).Health
}

func profileHealthLoadingSignal(st *state.AppState, profileID string) *ui.Signal[bool] {
	if st.ActiveProfileID.Peek() == profileID {
		return st.HealthLoading
	}
	return st.Runtime(profileID).HealthLoading
}

func profileHealthErrorSignal(st *state.AppState, profileID string) *ui.Signal[string] {
	if st.ActiveProfileID.Peek() == profileID {
		return st.HealthError
	}
	return st.Runtime(profileID).HealthError
}

func profileBrokersSignal(st *state.AppState, profileID string) *ui.Signal[[]kafka.BrokerInfo] {
	if st.ActiveProfileID.Peek() == profileID {
		return st.Brokers
	}
	return st.Runtime(profileID).Brokers
}

func profileBrokersErrorSignal(st *state.AppState, profileID string) *ui.Signal[string] {
	if st.ActiveProfileID.Peek() == profileID {
		return st.BrokersError
	}
	return st.Runtime(profileID).BrokersError
}

func profileTopicsSignal(st *state.AppState, profileID string) *ui.Signal[[]kafka.TopicSummary] {
	if st.ActiveProfileID.Peek() == profileID {
		return st.Topics
	}
	return st.Runtime(profileID).Topics
}

func profileTopicsLoadingSignal(st *state.AppState, profileID string) *ui.Signal[bool] {
	if st.ActiveProfileID.Peek() == profileID {
		return st.TopicsLoading
	}
	return st.Runtime(profileID).TopicsLoading
}

func profileTopicsErrorSignal(st *state.AppState, profileID string) *ui.Signal[string] {
	if st.ActiveProfileID.Peek() == profileID {
		return st.TopicsError
	}
	return st.Runtime(profileID).TopicsError
}

// BrokersView renders the cluster overview tab: health summary, resource
// monitoring, disk / log directories, the broker list with provenance,
// connection details and the effective configuration preview.
func BrokersView(st *state.AppState, tab state.WorkspaceTab) {
	p, ok := st.Profile(tab.ProfileID)
	if !ok {
		ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
			ui.Text(tr("连接配置已被删除")).Style(hintStyle)
		})
		return
	}
	eff := p.Effective("")
	profileID := tab.ProfileID

	var brokerCard ui.Element
	ui.Column().Style(fillCol).Children(func() {
		ui.Row().Style(topBar).Children(func() {
			ui.Text(tr("集群概览")).Style(pageTitle)
			ui.Text(profileTopTitle(st, p)).Style(small, muted, s.SingleLine(true), s.MaxWidth(260)).Tooltip(profileTooltipText(p))
			envBadge(p)
			ui.Dynamic(func() {
				h := profileHealthSignal(st, profileID).Get()
				if h == nil {
					if profileHealthLoadingSignal(st, profileID).Get() {
						pill(tr("健康采集中"), "")
					}
					return
				}
				pill(fmt.Sprintf("%s %d", h.StatusLabel, h.Score), clusterHealthTone(h.Status))
			})
			ui.Dynamic(func() {
				h := profileHealthSignal(st, profileID).Get()
				if h == nil || h.CheckedAt.IsZero() {
					return
				}
				ui.Text(fmt.Sprintf(tr("采集于 %s"), h.CheckedAt.Local().Format("15:04:05"))).Style(hintStyle, s.NoWrap(true)).
					Tooltip(tr("健康、Brokers 与 Topics 最近一次采集时间"))
			})
			ui.Spacer()
			ui.Button(tr("刷新")).Label(tr("刷新数据")).Tooltip(tr("刷新健康 / Brokers / Topics 或重新连接当前集群")).Style(secondaryBtn).
				PopoverMenuButton(func(m *ui.Menu) {
					m.Item(tr("刷新健康")).OnClick(func() { st.RefreshHealthFor(ui.Current(), profileID) })
					m.Item(tr("刷新 Brokers")).OnClick(func() { st.RefreshBrokersFor(ui.Current(), profileID) })
					m.Item(tr("刷新 Topics")).OnClick(func() { st.RefreshTopicsFor(ui.Current(), profileID) })
					m.Separator()
					m.Item(tr("重新连接")).OnClick(func() { st.ConnectProfile(ui.Current(), p.ID) })
				})
		})

		ui.ScrollView().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Padding(space4), s.Gap(space3)).Children(func() {
			healthCard(st, tab.ProfileID, func() {
				if brokerCard.Valid() {
					brokerCard.ScrollIntoView(ui.ScrollIntoViewOptions{Align: s.Start})
				}
			})
			resourceCard(st, profileID)
			// Disk/log directories and the Brokers table share a responsive
			// 1.35fr : 1fr grid on wide windows and stack on narrow ones.
			overviewGrid(st, profileID, &brokerCard)
			topicsCard(st, tab)

			// Connection summary.
			ui.Column().Style(cardCol).Children(func() {
				ui.Text(tr("连接信息")).Style(cardTitle)
				kvRow(tr("连接名称"), p.Name)
				kvRow("client.id", p.ClientID)
				kvRow(tr("Kafka 版本"), p.EffectiveKafkaVersion())
				if p.AllowExtraOverrideClientID {
					kvRow(tr("覆盖规则"), tr("扩展属性优先"))
				} else {
					kvRow(tr("覆盖规则"), tr("显式 ClientID 优先（默认）"))
				}
				direct, zk := p.UsesBootstrap(), p.UsesZKDiscovery()
				switch {
				case direct && zk:
					kvRow(tr("发现方式"), tr("直连 + ZooKeeper"))
				case zk:
					kvRow(tr("发现方式"), "ZooKeeper")
				default:
					kvRow(tr("发现方式"), "Bootstrap")
				}
				if direct {
					kvRow("bootstrap", p.BootstrapServers)
				}
				if zk {
					kvRow("ZooKeeper", p.ZKHosts)
					kvRow("chroot", kafka.ChrootDisplay(p.ZKChroot))
					kvRow(tr("ZK 超时"), fmt.Sprintf("%d ms", p.ZKTimeoutMs))
				}
				switch p.SecurityProtocol {
				case kafka.SecuritySASLSSL:
					kvRow(tr("安全协议"), fmt.Sprintf(tr("SASL_SSL / PLAIN，用户名 %s，TLS 跳过校验=%v"), p.SASLUsername, p.TLSInsecureSkipVerify))
				case kafka.SecuritySASLPlaintext:
					kvRow(tr("安全协议"), fmt.Sprintf(tr("SASL_PLAINTEXT / PLAIN，用户名 %s"), p.SASLUsername))
				default:
					kvRow(tr("安全协议"), tr("PLAINTEXT（无认证）"))
				}
			})

			// Effective config preview.
			ui.Column().Style(cardCol).Children(func() {
				ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
					ui.Text(tr("生效配置预览")).Style(cardTitle)
					ui.Text(tr("密码已脱敏")).Style(hintStyle).Tooltip(tr("优先级：默认基线 → 扩展属性 → 表单字段 → 显式 client.id"))
					ui.Spacer()
					ui.Button(tr("复制 JSON")).Style(secondaryBtn).OnClick(func() {
						ui.Current().WriteClipboard(eff.JSON())
						ui.Current().Toast(tr("已复制生效配置 JSON"))
					})
				})
				ui.Box().Style(insetBox).Children(func() {
					ui.Column().Style(s.Gap(space1)).Children(func() {
						for _, e := range eff.Entries {
							ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
								ui.Text(e.Key).Style(s.Width(210), s.NoShrink(true), small)
								val := e.Value
								if val == "" {
									val = tr("(空)")
								}
								ui.Text(val).Style(s.Grow(1), small, s.SingleLine(true), muted)
								pill(string(e.Source), sourceTone(e.Source))
							})
						}
					})
				})
				if len(eff.Unmapped) > 0 {
					ui.Text(tr("未映射到 franz-go 的扩展属性（仅保留在配置中）：") + strings.Join(eff.Unmapped, ", ")).Style(hintStyle)
				}
			})
		})
	})
}

// healthCard shows the protocol-derived cluster health summary and issues.
func healthCard(st *state.AppState, profileID string, focusBrokers func()) {
	ui.Column().Style(cardCol).Label("card:health").Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("集群健康")).Style(cardTitle).Tooltip(tr("来自 Kafka Metadata 与 DescribeLogDirs 实时采集"))
			ui.Spacer()
			ui.Dynamic(func() {
				h := profileHealthSignal(st, profileID).Get()
				if h == nil || h.Metrics.Configured {
					return
				}
				ui.Button(tr("配置指标源")).Style(ghostBtn).Tooltip(tr("在设置 → 集群监控中填写 Prometheus 指标源以启用资源监控")).OnClick(func() {
					openSettingsPage(st)
				})
			})
		})
		errorBanner(func() string { return profileHealthErrorSignal(st, profileID).Get() })
		ui.Dynamic(func() {
			h := profileHealthSignal(st, profileID).Get()
			if h == nil {
				if profileHealthLoadingSignal(st, profileID).Get() {
					ui.Row().Style(s.Gap(space2), s.Align(s.Center)).Children(func() {
						ui.Spinner().Style(s.Width(14), s.Height(14))
						ui.Text(tr("采集中…")).Style(hintStyle)
					})
				} else {
					ui.Text(tr("暂无数据")).Style(hintStyle)
				}
				return
			}

			ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				pill(h.StatusLabel, clusterHealthTone(h.Status))
				ui.Text(fmt.Sprintf(tr("健康评分 %d / 100"), h.Score)).
					Style(cardTitle, s.TextColor(toneColor(clusterHealthTone(h.Status))))
				ui.Text(tr("采集于 ")+h.CheckedAt.Local().Format("15:04:05")).Style(tiny, muted)
				if h.ClusterID != "" {
					ui.Text("Cluster "+h.ClusterID).Style(tiny, muted, s.SingleLine(true))
				}
			})

			offlineBrokers := len(h.OfflineBrokerIDs)
			ctrl := tr("在线")
			if !h.ControllerOnline {
				ctrl = tr("不可用")
			}
			brokerTone := "success"
			if offlineBrokers > 0 || !h.ControllerOnline {
				brokerTone = "danger"
			}
			underTone := "success"
			if h.UnderReplicated > 0 {
				underTone = "warning"
			}
			offTone := "success"
			if h.OfflinePartitions > 0 {
				offTone = "danger"
			}
			diskVal := "-"
			diskSub := fmt.Sprintf(tr("日志 %s"), formatBytes(h.Disk.LogBytes))
			diskTone := ""
			if h.Disk.CapacityKnown {
				diskVal = fmt.Sprintf("%.1f%%", h.Disk.Usage*100)
				diskSub = fmt.Sprintf(tr("已用 %s / %s"), formatBytes(h.Disk.UsedBytes), formatBytes(h.Disk.TotalBytes))
				diskTone = usageTone(h.Disk.Usage)
			}
			clearHealthFilter := func() {
				if f := st.TopicHealthFilterFor(profileID); f != nil {
					f.Set("")
				}
			}
			openHealthTopics := func(filter string) {
				if f := st.TopicHealthFilterFor(profileID); f != nil {
					f.Set(filter)
				}
				st.OpenTopicsListFor(ui.Current(), profileID)
			}
			ui.Row().Style(s.Gap(space2), s.Wrap(true)).Children(func() {
				statTileAction("Brokers", fmt.Sprintf("%d", h.Brokers),
					fmt.Sprintf(tr("期望 %d · Controller %s"), h.ExpectedBrokers, ctrl), brokerTone,
					tr("查看集群概览中的 Brokers 列表"), func() {
						if focusBrokers != nil {
							focusBrokers()
						}
					})
				statTileAction("Topics", fmt.Sprintf("%d", h.Topics),
					fmt.Sprintf(tr("内部 Topic %d"), h.InternalTopics), "",
					tr("查看全部 Topics 列表"), func() {
						clearHealthFilter()
						st.OpenTopicsListFor(ui.Current(), profileID)
					})
				statTileAction(tr("分区"), fmt.Sprintf("%d", h.Partitions),
					fmt.Sprintf(tr("有 Leader %d"), h.LeaderPartitions), "",
					tr("查看全部 Topics 及其分区数"), func() {
						clearHealthFilter()
						st.OpenTopicsListFor(ui.Current(), profileID)
					})
				statTileAction(tr("副本不足"), fmt.Sprintf("%d", h.UnderReplicated),
					fmt.Sprintf(tr("ISR 覆盖率 %.1f%%"), isrCoverage(h)), underTone,
					tr("查看副本不足的 Topic"), func() {
						openHealthTopics(kafka.TopicAnomalyUnderReplicated)
					})
				statTileAction(tr("离线分区"), fmt.Sprintf("%d", h.OfflinePartitions),
					fmt.Sprintf(tr("离线副本 %d"), h.OfflineReplicas), offTone,
					tr("查看存在离线分区的 Topic"), func() {
						openHealthTopics(kafka.TopicAnomalyOffline)
					})
				statTileAction(tr("磁盘使用率"), diskVal, diskSub, diskTone,
					tr("打开日志目录分析"), func() {
						st.OpenLogDirsTabFor(ui.Current(), profileID)
					})
			})

			if len(h.Issues) > 0 {
				ui.Column().Style(s.Width(s.Fill), s.Gap(space1)).Children(func() {
					for _, issue := range h.Issues {
						ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Start), s.Gap(space2), s.Padding(space1, 0)).Children(func() {
							toneDot(issueTone(issue.Severity))
							ui.Text(issue.Title).Style(small, s.FontWeight(s.Medium), s.NoShrink(true))
							ui.Text(issue.Detail).Style(hintStyle, s.Grow(1), s.BreakAll(true))
						})
					}
				})
			} else {
				ui.Text(tr("无异常")).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Success)).Tooltip(tr("所有分区均有 Leader 且 ISR 完整，未发现异常。"))
			}

			// Topic / partition health diagnostic strip: only rendered once a
			// health snapshot classified topics and at least one anomaly exists,
			// so healthy or sparse data keeps the card compact.
			if len(h.TopicHealth) > 0 && (h.AnomalyTopicCount() > 0 || h.AnomalyPartitionCount() > 0) {
				topicHealthStrip(st, profileID, h)
			}
		})
	})
}

// healthForProfile returns the health snapshot of one profile. The active
// profile falls back to the mirrored view signal so direct writes to the
// legacy signal (tests, restored state) stay visible.
func healthForProfile(st *state.AppState, profileID string) *kafka.ClusterHealth {
	if rt := st.Runtime(profileID); rt != nil {
		if h := profileHealthSignal(st, profileID).Get(); h != nil {
			return h
		}
	}
	if st.ActiveProfileID.Get() == profileID {
		return st.Health.Get()
	}
	return nil
}

// topicAnomalyKindLabel is the short localized label of one anomaly category.
func topicAnomalyKindLabel(kind string) string {
	switch kind {
	case kafka.TopicAnomalyOffline:
		return tr("离线")
	case kafka.TopicAnomalyUnderReplicated:
		return tr("副本不足")
	case kafka.TopicAnomalyLeaderSkew:
		return tr("Leader 倾斜")
	default:
		return kind
	}
}

// topicHealthTooltip summarizes the anomaly counters of one topic.
func topicHealthTooltip(th kafka.TopicHealth) string {
	parts := make([]string, 0, 3)
	if th.Offline > 0 {
		parts = append(parts, fmt.Sprintf(tr("Offline %d"), th.Offline))
	}
	if th.UnderReplicated > 0 {
		parts = append(parts, fmt.Sprintf(tr("Under-replicated %d"), th.UnderReplicated))
	}
	if th.LeaderSkew > 0 {
		parts = append(parts, fmt.Sprintf(tr("Leader skew %d"), th.LeaderSkew))
	}
	if len(parts) == 0 {
		return tr("无异常")
	}
	return strings.Join(parts, " · ")
}

// topicHealthTone picks the semantic tone of a topic's anomaly summary.
func topicHealthTone(th kafka.TopicHealth) string {
	switch {
	case th.Offline > 0:
		return "danger"
	case th.UnderReplicated > 0 || th.LeaderSkew > 0:
		return "warning"
	default:
		return ""
	}
}

// filteredTopicSummaries applies the shared health filter to the topic list.
// An empty filter keeps every topic; an active filter without a health
// snapshot fails closed instead of presenting unfiltered Topics as matches.
func filteredTopicSummaries(all []kafka.TopicSummary, h *kafka.ClusterHealth, filter string) []kafka.TopicSummary {
	if filter == "" {
		return all
	}
	if h == nil {
		return nil
	}
	out := make([]kafka.TopicSummary, 0, len(all))
	for _, t := range all {
		if th, ok := h.TopicHealthFor(t.Name); ok && th.MatchesFilter(filter) {
			out = append(out, t)
		}
	}
	return out
}

// topicHealthStrip renders the diagnostic strip inside the health card:
// clickable anomaly counters that drive the shared Topics filter plus the
// anomalous topic shortcuts that open the Topics list with that topic's
// primary anomaly filter applied.
func topicHealthStrip(st *state.AppState, profileID string, h *kafka.ClusterHealth) {
	filter := st.TopicHealthFilterFor(profileID)
	cur := filter.Get()
	ui.Column().Style(s.Width(s.Fill), s.Gap(space1), s.Padding(space1, 0)).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space1), s.Wrap(true)).Children(func() {
			ui.Text(tr("Topic 健康")).Style(small, s.FontWeight(s.Medium), s.NoShrink(true)).Tooltip(tr("统计 Offline / Under-replicated / Leader skew，点击筛选下方 Topics 列表"))
			for _, kind := range []string{kafka.TopicAnomalyOffline, kafka.TopicAnomalyUnderReplicated, kafka.TopicAnomalyLeaderSkew} {
				n := h.AnomalyCount(kind)
				label := fmt.Sprintf("%s %d", topicAnomalyKindLabel(kind), n)
				btnStyle := chipBtn
				if cur == kind {
					btnStyle = chipBtnActive
				}
				k := kind
				ui.Button(label).Label(label).Style(btnStyle).Tooltip(tr("点击按该异常筛选下方 Topics（再次点击清除）")).OnClick(func() {
					if filter.Peek() == k {
						filter.Set("")
					} else {
						filter.Set(k)
					}
				})
			}
			if cur != "" {
				ui.Button(tr("清除筛选")).Label(tr("清除异常筛选")).Style(chipBtn).OnClick(func() {
					filter.Set("")
				})
			}
		})
		topics := h.AnomalousTopics("")
		shown := topics
		if len(shown) > 6 {
			shown = shown[:6]
		}
		if len(shown) > 0 {
			ui.Row().Style(s.Align(s.Center), s.Gap(space1), s.Wrap(true)).Children(func() {
				ui.Text(tr("异常 Topic")).Style(tiny, muted, s.NoShrink(true))
				for _, th := range shown {
					th := th
					ui.Button(th.Topic).Label(tr("按该 Topic 的异常筛选查看：") + th.Topic).Style(chipBtn).
						Tooltip(topicHealthTooltip(th) + " · " + tr("点击在 Topics 列表按该 Topic 的主要异常筛选")).OnClick(func() {
						if kind := th.PrimaryAnomalyFilter(); kind != "" && filter != nil {
							filter.Set(kind)
						}
						st.OpenTopicsListFor(ui.Current(), profileID)
					})
				}
				if rest := len(topics) - len(shown); rest > 0 {
					ui.Text(anomalyTopicCountText(len(topics))).Style(tiny, muted)
				}
			})
		}
	})
}

// resourceCard shows CPU / memory / disk IO / network metrics from the
// optional Prometheus metrics source, plus per-broker rows when the source URL
// is a per-broker template. The card is hidden entirely when no metrics source
// is configured so it does not take up vertical space; the health card keeps a
// compact "配置指标源" shortcut instead.
func resourceCard(st *state.AppState, profileID string) {
	ui.Dynamic(func() {
		h := profileHealthSignal(st, profileID).Get()
		if h == nil || !h.Metrics.Configured {
			return
		}
		resourceCardBody(st, profileID)
	})
}

func resourceCardBody(st *state.AppState, profileID string) {
	ui.Column().Style(cardCol).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("资源监控")).Style(cardTitle).Tooltip(tr("CPU · 内存 · 磁盘 IO · 网络"))
			ui.Spacer()
			ui.Dynamic(func() {
				h := profileHealthSignal(st, profileID).Get()
				if h == nil {
					return
				}
				m := h.Metrics
				if !m.Configured {
					pill(tr("未配置指标源"), "")
					return
				}
				if m.Available {
					pill(tr("指标源在线"), "success")
					return
				}
				if m.Error != "" {
					pill(tr("指标源异常"), "danger")
					return
				}
				pill(tr("指标源等待数据"), "")
			})
		})
		ui.Dynamic(func() {
			h := profileHealthSignal(st, profileID).Get()
			if h == nil {
				ui.Text(tr("健康数据加载后显示主机资源指标。")).Style(hintStyle)
				return
			}
			m := h.Metrics
			if !m.Configured {
				ui.Box().Style(insetBox).Children(func() {
					ui.Column().Style(s.Gap(space2)).Children(func() {
						ui.Text(tr("未配置指标源")).Style(small, s.FontWeight(s.Medium)).Tooltip(tr("Kafka 协议不暴露 Broker 主机的 CPU、内存与磁盘 IO。可在设置中填写 Prometheus 文本格式的指标端点，例如 JMX Exporter（http://{host}:7071/metrics）或 node_exporter（http://{host}:9100/metrics）；URL 支持 {host} 与 {broker} 占位符，按 Broker 分别抓取。"))
						ui.Row().Style(s.Gap(space2), s.Wrap(true), s.Align(s.Center)).Children(func() {
							ui.Button(tr("配置指标源")).Style(secondaryBtn).OnClick(func() { openSettingsPage(st) })
						})
					})
				})
				return
			}
			if m.Error != "" {
				infoBanner(tr("指标源抓取失败：")+m.Error, "danger")
			}
			if m.Note != "" {
				ui.Text(m.Note).Style(hintStyle)
			}

			cpuVal, cpuSub, cpuTone := tr("采样中"), tr("未提供 CPU 指标"), ""
			if m.CPUAvailable {
				cpuVal = fmt.Sprintf("%.1f%%", m.CPUPercent)
				cpuSub = tr("集群平均")
				if m.CPUCores > 0 {
					cpuSub = fmt.Sprintf(tr("平均 · %.0f 核"), m.CPUCores)
				}
				if m.LoadAvailable {
					cpuSub += fmt.Sprintf(" · Load %.2f", m.Load1)
				}
				cpuTone = pressureTone(m.CPUPercent, 80, 90)
			}
			memVal, memSub, memTone := "-", tr("未提供内存指标"), ""
			if m.MemAvailable {
				if m.MemTotalBytes > 0 {
					memVal = fmt.Sprintf("%s / %s", formatBytes(m.MemUsedBytes), formatBytes(m.MemTotalBytes))
					memSub = fmt.Sprintf(tr("使用率 %.1f%%"), m.MemPercent)
					memTone = pressureTone(m.MemPercent, 80, 90)
				} else {
					memVal = formatBytes(m.MemUsedBytes)
					memSub = tr("仅已用（指标源未提供总量）")
				}
			}
			ioVal, ioSub, ioTone := tr("采样中"), tr("未提供磁盘 IO 指标"), ""
			if m.IOAvailable {
				ioVal = tr("读 ") + formatRate(m.DiskReadBps)
				ioSub = tr("写 ") + formatRate(m.DiskWriteBps)
				if m.DiskIOUtil >= 0 {
					ioSub += fmt.Sprintf(tr(" · 利用率 %.1f%%"), m.DiskIOUtil)
					ioTone = pressureTone(m.DiskIOUtil, 80, 95)
				}
			}
			diskVal, diskSub, diskTone := "-", fmt.Sprintf(tr("日志 %s"), formatBytes(h.Disk.LogBytes)), ""
			if h.Disk.CapacityKnown {
				diskVal = fmt.Sprintf("%.1f%%", h.Disk.Usage*100)
				diskSub = fmt.Sprintf(tr("已用 %s / %s"), formatBytes(h.Disk.UsedBytes), formatBytes(h.Disk.TotalBytes))
				diskTone = usageTone(h.Disk.Usage)
			}
			netVal, netSub := "-", tr("未提供网络指标")
			if m.NetAvailable {
				netVal = "↓ " + formatRate(m.NetRxBps)
				netSub = "↑ " + formatRate(m.NetTxBps)
			}
			ui.Row().Style(s.Gap(space2), s.Wrap(true)).Children(func() {
				statTile(tr("CPU 使用率"), cpuVal, cpuSub, cpuTone)
				statTile(tr("内存"), memVal, memSub, memTone)
				statTile(tr("磁盘 IO"), ioVal, ioSub, ioTone)
				statTile(tr("磁盘容量"), diskVal, diskSub, diskTone)
				statTile(tr("网络"), netVal, netSub, "")
			})

			if m.PerBroker && len(m.Brokers) > 0 {
				ui.Box().Style(insetBox).Children(func() {
					ui.Column().Style(s.Gap(space1)).Children(func() {
						ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
							gridCell("Broker", 56, true)
							gridCell("CPU", 90, true)
							gridCell(tr("内存"), 150, true)
							gridCell(tr("磁盘读"), 100, true)
							gridCell(tr("磁盘写"), 100, true)
							gridCell(tr("IO 利用率"), 90, true)
							gridCell(tr("状态"), 0, true)
						})
						for _, b := range m.Brokers {
							ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
								gridCell(fmt.Sprintf("%d", b.Broker), 56, false)
								gridCell(metricsCPU(b), 90, false)
								gridCell(metricsMem(b), 150, false)
								gridCell(metricsRead(b), 100, false)
								gridCell(metricsWrite(b), 100, false)
								gridCell(metricsUtil(b), 90, false)
								if b.Error != "" {
									ui.Text(tr("抓取失败")).Style(tiny, s.TextColor(s.Palette.Danger), s.NoWrap(true)).Tooltip(b.Error)
								} else {
									ui.Text(tr("正常")).Style(tiny, s.TextColor(s.Palette.Success), s.NoWrap(true))
								}
							})
						}
					})
				})
			} else if !m.PerBroker && m.Available {
				ui.Text(tr("集群级指标源 · 可用 {host}/{broker} 分 Broker 展示")).Style(hintStyle).Tooltip(tr("当前指标源为集群级端点；在 URL 中使用 {host} 或 {broker} 可查看每个 Broker 的 CPU / 内存 / IO。"))
			}
		})
	})
}

// overviewGrid lays out the disk/log-directory card and the Brokers table
// side by side on wide windows (1.35fr : 1fr) and stacks them when narrow.
func overviewGrid(st *state.AppState, profileID string, brokerCard *ui.Element) {
	ui.Dynamic(func() {
		width := ui.Current().Size().Get().Width
		if width < 1340 {
			ui.Column().Style(s.Width(s.Fill), s.Gap(space3), s.MinWidth(0)).Children(func() {
				diskCard(st, profileID, false)
				*brokerCard = brokerListCard(st, profileID, false)
			})
			return
		}
		ui.Box().Style(
			s.Width(s.Fill), s.MinWidth(0), s.Gap(space3),
			s.Columns(s.Tracks(s.Fr(1.35).Min(300), s.Fr(1).Min(240))),
		).Children(func() {
			diskCard(st, profileID, true)
			*brokerCard = brokerListCard(st, profileID, true)
		})
	})
}

// brokerListCard is the overview's Brokers table card. It fills its grid cell
// with numeric columns right-aligned and text columns kept at a readable
// minimum width.
func brokerListCard(st *state.AppState, profileID string, compact bool) ui.Element {
	brokers := profileBrokersSignal(st, profileID)
	style := cardCol
	if compact {
		style = s.Of(style, s.MinWidth(0), s.AlignSelf(s.Start))
	}
	card := ui.Column().Style(style).Label("card:brokers")
	card.Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
			ui.Text("Brokers").Style(cardTitle)
			ui.Text(func() string {
				return fmt.Sprintf("(%d)", len(brokers.Get()))
			}).Style(hintStyle)
		})
		errorBanner(func() string { return profileBrokersErrorSignal(st, profileID).Get() })
		ui.Show(func() bool { return len(brokers.Get()) == 0 }, func() {
			ui.Text(tr("暂无 Broker")).Style(hintStyle)
		})
		ui.Show(func() bool { return len(brokers.Get()) > 0 }, func() {
			ui.Dynamic(func() {
				height := fitTableHeight(len(brokers.Get()), 30, 1, fitCap(overviewCardMaxRows, overviewCardMaxRowsNarrow))
				ui.Box().Style(tableBox, s.Width(s.Fill), s.MinWidth(0), s.Height(height)).Children(func() {
					// Compact (two-column overview) keeps only the essential
					// columns so headers and values never truncate; the full
					// column set remains available when the card is stacked.
					cols := []ui.TableColumn{
						{Title: "Node ID", ID: "id", Width: 78, Align: s.End},
						{Title: "Host", ID: "host", Width: 0},
						{Title: "Controller", ID: "controller", Width: 92},
						{Title: tr("来源"), ID: "source", Width: 92},
					}
					if !compact {
						cols = []ui.TableColumn{
							{Title: "Node ID", ID: "id", Width: 70, Align: s.End},
							{Title: "Host", ID: "host", Width: 140},
							{Title: "Port", ID: "port", Width: 60, Align: s.End},
							{Title: "Rack", ID: "rack", Width: 72},
							{Title: "Controller", ID: "controller", Width: 92},
							{Title: tr("来源"), ID: "source", Width: 92},
							{Title: "chroot / Listener", ID: "detail", Width: 0},
						}
					}
					tbl := ui.Table(brokers, func(b kafka.BrokerInfo) int32 { return b.ID }, cols, func(b kafka.BrokerInfo, col int) {
						switch cols[col].ID {
						case "id":
							ui.Textf("%d", b.ID).Style(small, s.NoWrap(true))
						case "host":
							ui.Text(b.Host).Style(small, s.SingleLine(true)).Tooltip(b.Host)
						case "port":
							ui.Textf("%d", b.Port).Style(small, s.NoWrap(true))
						case "rack":
							if b.Rack == "" {
								ui.Text("-").Style(small, muted)
							} else {
								ui.Text(b.Rack).Style(small)
							}
						case "controller":
							if b.IsController {
								pill("Controller", "accent")
							} else {
								ui.Text("-").Style(small, muted)
							}
						case "source":
							label := "Bootstrap"
							detail := ""
							if b.Source == "zookeeper" {
								label = "ZooKeeper"
								detail = "chroot " + b.Chroot
								if b.Listener != "" {
									detail += " · " + b.Listener
								}
							}
							ui.Text(label).Style(small, s.SingleLine(true)).Tooltip(func() string {
								if detail != "" {
									return label + " · " + detail
								}
								return label
							})
						case "detail":
							detail := ""
							if b.Source == "zookeeper" {
								detail = "chroot " + b.Chroot
								if b.Listener != "" {
									detail += " · " + b.Listener
								}
							}
							ui.Text(detail).Style(small, muted, s.SingleLine(true), s.MinWidth(80))
						}
					}).RowHeight(30).Label(tr("Broker 列表")).Style(s.Grow(1), s.MinHeight(0))
					tbl.Rows.Selectable()
				})
			})
		})
	})
	return card
}

// diskCard shows log directory sizes and volume capacity per broker.
func diskCard(st *state.AppState, profileID string, compact bool) {
	style := cardCol
	if compact {
		style = s.Of(style, s.MinWidth(0), s.AlignSelf(s.Start))
	}
	ui.Column().Style(style).Label("card:disk").Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text(tr("磁盘与日志目录")).Style(cardTitle).Tooltip(tr("DescribeLogDirs · 卷容量需 Kafka 3.3+"))
			ui.Spacer()
			ui.Dynamic(func() {
				h := profileHealthSignal(st, profileID).Get()
				if h == nil || len(h.Dirs) == 0 {
					return
				}
				ui.Text(dirSummaryText(len(h.Dirs), h.Disk.LogBytes)).Style(hintStyle)
			})
			ui.Button(tr("查看全部目录")).Label(tr("打开日志目录分析")).Tooltip(tr("下钻查看全部日志目录，支持按 Broker 过滤、路径搜索与占用排序")).Style(ghostBtn).OnClick(func() {
				st.OpenLogDirsTabFor(ui.Current(), profileID)
			})
		})
		ui.Dynamic(func() {
			h := profileHealthSignal(st, profileID).Get()
			if h == nil {
				ui.Text(tr("暂无数据")).Style(hintStyle)
				return
			}
			if h.LogDirsPartial && len(h.FailedLogDirBrokers) > 0 {
				infoBanner(fmt.Sprintf(tr("部分 Broker 日志目录采集失败：%s（其余目录仍可查看）"), joinInts(h.FailedLogDirBrokers)), "warning")
			} else if h.LogDirsErr != "" {
				if h.LogDirsUnsupported {
					infoBanner(h.LogDirsErr, "info")
				} else {
					infoBanner(tr("日志目录信息不可用：")+h.LogDirsErr, "warning")
				}
			}
			if len(h.Dirs) == 0 {
				if h.LogDirsErr == "" {
					ui.Text(tr("暂无数据")).Style(hintStyle)
				}
				return
			}

			// Per-broker disk usage bars.
			ui.Column().Style(s.Width(s.Fill), s.Gap(space1)).Children(func() {
				for _, bh := range h.BrokersHealth {
					if bh.DiskDirs == 0 && bh.LogBytes == 0 {
						continue
					}
					ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Width(s.Fill)).Children(func() {
						ui.Text(fmt.Sprintf("Broker %d", bh.ID)).Style(small, s.FontWeight(s.Medium), s.Width(68), s.NoShrink(true))
						if bh.DiskUsage >= 0 {
							tone := usageTone(bh.DiskUsage)
							ui.Box().Style(s.Grow(1), s.MinWidth(80)).Children(func() {
								ui.ProgressBar(bh.DiskUsage).Style(s.Width(s.Fill), s.TextColor(toneColor(tone)))
							})
							ui.Text(fmt.Sprintf("%.1f%%", bh.DiskUsage*100)).
								Style(small, s.Width(54), s.NoShrink(true), s.TextColor(toneColor(tone)))
							ui.Text(fmt.Sprintf(tr("已用 %s / %s"), formatBytes(bh.DiskUsedBytes), formatBytes(bh.DiskTotalBytes))).Style(hintStyle, s.NoWrap(true))
							ui.Text(fmt.Sprintf(tr("日志 %s"), formatBytes(bh.LogBytes))).Style(hintStyle, s.NoWrap(true))
						} else {
							ui.Text(fmt.Sprintf(tr("日志 %s · 容量未知（Kafka < 3.3 或远程存储）"), formatBytes(bh.LogBytes))).Style(hintStyle)
						}
					})
				}
			})

			// Log directory detail grid. The compact (two-column) layout drops
			// the capacity columns already shown in the per-broker bars above
			// and keeps enough width for every header; the stacked layout keeps
			// the full set of columns.
			gap := space2
			brokerW, logW, totalW, availW, usageW, partsW, stateW := float32(48), float32(90), float32(104), float32(96), float32(72), float32(58), float32(56)
			dirMin := float32(120)
			if compact {
				gap = space1
				brokerW, logW, usageW, partsW, stateW = 40, 74, 62, 70, 56
				dirMin = 80
			}
			headerCell := func(text string, width float32) {
				if width == 0 {
					ui.Box().Style(s.Grow(1), s.MinWidth(dirMin)).Children(func() {
						ui.Text(text).Style(tiny, muted, s.FontWeight(s.Medium), s.NoWrap(true))
					})
					return
				}
				gridCell(text, width, true)
			}
			ui.Box().Style(insetBox).Children(func() {
				ui.Column().Style(s.Gap(space1)).Children(func() {
					ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(gap)).Children(func() {
						headerCell("Broker", brokerW)
						headerCell(tr("目录"), 0)
						headerCell(tr("日志大小"), logW)
						if !compact {
							headerCell(tr("卷容量"), totalW)
							headerCell(tr("可用"), availW)
						}
						headerCell(tr("使用率"), usageW)
						headerCell(tr("分区"), partsW)
						headerCell(tr("状态"), stateW)
					})
					// The overview card is a dynamic-height summary: long directory
					// lists are capped and the full table lives in the drill-down tab.
					dirs := h.Dirs
					if maxDirs := fitCap(overviewCardMaxRows, overviewCardMaxRowsNarrow); len(dirs) > maxDirs {
						dirs = dirs[:maxDirs]
					}
					for _, d := range dirs {
						ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(gap)).Children(func() {
							gridCell(fmt.Sprintf("%d", d.Broker), brokerW, false)
							ui.Text(d.Dir).Style(small, s.Grow(1), s.MinWidth(dirMin), s.SingleLine(true)).Tooltip(d.Dir)
							gridCell(formatBytes(d.LogBytes), logW, false)
							if !compact {
								gridCell(optBytes(d.TotalBytes), totalW, false)
								gridCell(optBytes(d.UsableBytes), availW, false)
							}
							usage := "-"
							tone := ""
							if d.Usage >= 0 {
								usage = fmt.Sprintf("%.1f%%", d.Usage*100)
								tone = usageTone(d.Usage)
							}
							ui.Text(usage).Style(tiny, s.Width(usageW), s.NoShrink(true), s.NoWrap(true), s.TextColor(toneColor(tone)))
							gridCell(fmt.Sprintf("%d", d.Partitions), partsW, false)
							switch {
							case d.Err != "":
								ui.Text(tr("错误")).Style(tiny, s.TextColor(s.Palette.Danger), s.Width(stateW), s.NoShrink(true)).Tooltip(d.Err)
							case d.IsCordoned:
								ui.Text(tr("已隔离")).Style(tiny, s.TextColor(s.Palette.Warning), s.Width(stateW), s.NoShrink(true))
							default:
								ui.Text(tr("正常")).Style(tiny, s.TextColor(s.Palette.Success), s.Width(stateW), s.NoShrink(true))
							}
						})
					}
					if len(h.Dirs) > len(dirs) {
						ui.Text(fmt.Sprintf(tr("仅显示前 %d 个目录，共 %d 个 · 点击“查看全部目录”下钻"), len(dirs), len(h.Dirs))).Style(hintStyle)
					}
				})
			})
		})
	})
}

// topicsCard is the cluster overview's Topics area. The create-topic entry
// lives right of the refresh button so it is discoverable in one place, while
// the dialog prefills the configured cluster default parameters.
func topicsCard(st *state.AppState, tab state.WorkspaceTab) {
	profileID := tab.ProfileID
	topics := profileTopicsSignal(st, profileID)
	filterSig := st.TopicHealthFilterFor(profileID)
	expandedTopic := ui.NewSignal("")
	ui.Column().Style(cardCol, s.MinWidth(0)).Label("card:topics").Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text("Topics").Style(cardTitle)
			ui.Text(func() string { return fmt.Sprintf("(%d)", len(topics.Get())) }).Style(hintStyle).
				Tooltip(tr("点击行可打开 Topic 详情"))
			ui.Spacer()
			ui.Button(tr("刷新 Topic")).Label(tr("刷新 Topic")).Style(secondaryBtn).
				Disabled(func() bool { return profileTopicsLoadingSignal(st, profileID).Get() }).
				OnClick(func() { st.RefreshTopicsFor(ui.Current(), profileID) })
			ui.Button(tr("新建 Topic")).Label(tr("新建 Topic")).Tooltip(tr("创建 Topic（带出集群默认参数）")).Style(secondaryBtn).
				Disabled(func() bool {
					p, ok := st.Profile(profileID)
					return !ok || p.ReadOnly
				}).OnClick(func() {
				// Bind the create dialog to this tab's connection before it
				// opens, so an overview tab for A can never create on B.
				st.ActivateProfile(ui.Current(), profileID)
				if st.CreateTopicOpen != nil {
					st.CreateTopicOpen.Set(true)
				}
			})
		})
		// Anomaly filter chips only appear when the health snapshot classified
		// topics, so healthy or sparse data keeps the card height unchanged.
		ui.Dynamic(func() {
			h := healthForProfile(st, profileID)
			filter := filterSig.Get()
			if h == nil || len(h.TopicHealth) == 0 {
				// Keep a way out if a stale filter survives after health data
				// became unavailable; the table below fails closed.
				if filter != "" {
					ui.Row().Style(s.Align(s.Center), s.Gap(space1), s.Wrap(true)).Children(func() {
						ui.Text(tr("暂无健康数据")).Style(hintStyle)
						ui.Button(tr("清除筛选")).Label(tr("清除 Topics 异常筛选")).Style(chipBtn).OnClick(func() {
							filterSig.Set("")
						})
					})
				}
				return
			}
			// Healthy clusters keep the card compact: the filter row appears
			// only with anomalies (or while clearing a stale active filter).
			if h.AnomalyTopicCount() == 0 && filter == "" {
				return
			}
			ui.Row().Style(s.Align(s.Center), s.Gap(space1), s.Wrap(true)).Children(func() {
				ui.Text(tr("健康筛选")).Style(tiny, muted, s.NoShrink(true))
				for _, kind := range []string{kafka.TopicAnomalyOffline, kafka.TopicAnomalyUnderReplicated, kafka.TopicAnomalyLeaderSkew} {
					label := fmt.Sprintf("%s %d", topicAnomalyKindLabel(kind), h.AnomalyCount(kind))
					btnStyle := chipBtn
					if filter == kind {
						btnStyle = chipBtnActive
					}
					k := kind
					ui.Button(label).Label(tr("按异常筛选 Topics：") + label).Style(btnStyle).
						Tooltip(tr("只显示该异常的 Topic（再次点击清除）")).OnClick(func() {
						if filterSig.Peek() == k {
							filterSig.Set("")
						} else {
							filterSig.Set(k)
						}
					})
				}
				if filter != "" {
					ui.Text(tr("已按 ")+topicAnomalyKindLabel(filter)+tr(" 过滤")).Style(tiny, muted)
					ui.Button(tr("清除筛选")).Label(tr("清除 Topics 异常筛选")).Style(chipBtn).OnClick(func() {
						filterSig.Set("")
					})
				}
			})
		})
		errorBanner(func() string { return profileTopicsErrorSignal(st, profileID).Get() })
		ui.Show(func() bool { return len(topics.Get()) == 0 }, func() {
			ui.Text(tr("暂无 Topic")).Style(hintStyle)
		})
		ui.Show(func() bool { return len(topics.Get()) > 0 }, func() {
			ui.Dynamic(func() {
				all := topics.Get()
				h := healthForProfile(st, profileID)
				filter := filterSig.Get()
				rows := filteredTopicSummaries(all, h, filter)
				if len(rows) == 0 {
					ui.Text(tr("没有匹配的 Topic")).Style(hintStyle).Tooltip(tr("清除异常筛选后可查看全部 Topic"))
					return
				}
				expanded := expandedTopic.Get()
				height := fitTableHeight(len(rows), 30, 1, fitCap(overviewCardMaxRows, overviewCardMaxRowsNarrow))
				ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(height)).Children(func() {
					cols := []ui.TableColumn{
						{Title: "Topic", Width: 0},
						{Title: tr("分区"), Width: 84, Align: s.End},
						{Title: tr("消息数"), Width: 104, Align: s.End},
						{Title: tr("类型"), Width: 84},
						{Title: tr("健康"), Width: 96},
					}
					tbl := ui.Table(func() []kafka.TopicSummary { return rows }, func(t kafka.TopicSummary) string { return t.Name }, cols, func(t kafka.TopicSummary, col int) {
						switch col {
						case 0:
							ui.Text(t.Name).Style(small, s.SingleLine(true))
						case 1:
							ui.Textf("%d", t.PartitionCount).Style(small, s.NoWrap(true))
						case 2:
							ui.Text(formatCount(t.MessageCount)).Style(small, s.NoWrap(true))
						case 3:
							if t.Internal {
								pill(tr("内部"), "")
							} else {
								ui.Text(tr("普通")).Style(small, muted, s.NoWrap(true))
							}
						case 4:
							var th kafka.TopicHealth
							var has bool
							if h != nil {
								th, has = h.TopicHealthFor(t.Name)
							}
							if !has || !th.HasAnomaly() {
								ui.Text("-").Style(small, muted)
								return
							}
							label := anomalyCountText(th.AnomalyCount())
							ui.Button(label).Label(tr("展开或收起异常分区 ") + t.Name).Style(ghostBtn).
								Tooltip(topicHealthTooltip(th) + " · " + tr("点击展开或收起异常分区")).OnClick(func() {
								if expandedTopic.Peek() == t.Name {
									expandedTopic.Set("")
								} else {
									expandedTopic.Set(t.Name)
								}
							})
						}
					}).RowHeight(30).Label(tr("Topic 列表")).Style(s.Grow(1), s.MinHeight(0))
					tbl.Rows.Selectable()
					tbl.OnActivate(func(t kafka.TopicSummary) {
						st.OpenTopicTabFor(ui.Current(), profileID, t.Name)
					})
				})
				// Inline anomaly detail of the expanded topic (only anomalies
				// matching the active health filter are listed).
				if expanded == "" || h == nil {
					return
				}
				th, ok := h.TopicHealthFor(expanded)
				if !ok || !th.HasAnomaly() {
					return
				}
				// Never keep an inline detail of a topic that the active
				// filter (or a refresh) hid from the table above.
				if !th.MatchesFilter(filter) {
					return
				}
				visible := false
				for _, t := range rows {
					if t.Name == expanded {
						visible = true
						break
					}
				}
				if !visible {
					return
				}
				list := th.AnomaliesFor(filter)
				if len(list) == 0 {
					list = th.AnomaliesFor("")
				}
				ui.Box().Style(insetBox, s.Width(s.Fill)).Children(func() {
					ui.Column().Style(s.Gap(space1)).Children(func() {
						ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
							ui.Text(fmt.Sprintf(tr("%s 异常分区（%d）"), expanded, len(list))).Style(small, s.FontWeight(s.Medium))
							ui.Spacer()
							ui.Button(tr("重分配副本…")).Label(tr("重分配副本")).Style(ghostBtn).Tooltip(tr("打开该 Topic 的副本重分配")).OnClick(func() {
								st.OpenReassignTabFor(ui.Current(), profileID, expanded)
							})
						})
						for _, a := range list {
							ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
								ui.Text(fmt.Sprintf("P%d", a.Partition)).Style(small, s.FontWeight(s.Medium), s.Width(44), s.NoShrink(true))
								ui.Text(fmt.Sprintf(tr("Leader %d · 副本 %s · ISR %s"), a.Leader, joinInts(a.Replicas), joinInts(a.ISR))).Style(hintStyle)
								if a.Offline {
									pill(tr("离线"), "danger")
								}
								if a.UnderReplicated {
									pill(tr("副本不足"), "warning")
								}
								if a.LeaderSkew {
									pill(tr("Leader 倾斜"), "warning")
								}
								ui.Text(a.Detail).Style(hintStyle, s.Grow(1), s.MinWidth(140))
							})
						}
					})
				})
			})
		})
	})
}

// ---- small UI helpers for the overview ----

func statTile(label, value, sub, tone string) {
	statTileBox(label, value, sub, tone, "", nil)
}

// statTileAction renders a stat tile that is an interactive button. It is used
// by the cluster health summary so each metric can open its result view.
func statTileAction(label, value, sub, tone, tooltip string, onClick func()) {
	statTileBox(label, value, sub, tone, tooltip, onClick)
}

func statTileBox(label, value, sub, tone, tooltip string, onClick func()) {
	valueColor := s.Palette.Text
	if tone != "" {
		valueColor = toneColor(tone)
	}
	style := []s.Attr{
		s.Grow(1), s.MinWidth(150), s.Padding(space2, space3), s.Gap(space0), s.Radius(radiusMd),
		s.Background(s.Palette.Background),
	}
	if onClick != nil {
		style = append(style,
			s.Cursor(s.CursorPointer),
			s.Background(s.Palette.Surface),
			s.Hover(s.Background(s.Palette.SurfaceHover), s.BorderColor(s.Palette.Accent.Alpha(0.55))),
			s.Pressed(s.Background(s.Palette.SurfacePressed), s.BorderColor(s.Palette.Accent)),
			s.FocusVisible(s.BorderColor(s.Palette.Accent), s.Shadow(s.BoxShadow{Blur: 6, Color: s.Palette.Focus})),
		)
	}
	tile := ui.Column().Style(style...)
	if onClick != nil {
		tile = tile.Role(ui.RoleButton).Focusable().Label(trf("查看 %s", label)).Tooltip(tooltip).OnClick(onClick)
	}
	tile.Children(func() {
		if onClick != nil {
			ui.Row().Style(s.Width(s.Fill), s.Align(s.Center), s.Gap(space1)).Children(func() {
				ui.Text(label).Style(tiny, muted, s.NoWrap(true), s.Grow(1))
				ui.Text("›").Style(small, s.FontWeight(s.Semibold), s.TextColor(s.Palette.Accent), s.NoWrap(true), s.NoShrink(true))
			})
		} else {
			ui.Text(label).Style(tiny, muted, s.NoWrap(true))
		}
		ui.Text(value).Style(pageTitle, s.TextColor(valueColor), s.NoWrap(true))
		if sub != "" {
			ui.Text(sub).Style(tiny, muted, s.LineHeight(1.35)).Tooltip(sub)
		}
	})
}

func gridCell(text string, width float32, header bool) {
	st := s.Of(small, s.NoWrap(true))
	if header {
		st = s.Of(tiny, muted, s.FontWeight(s.Medium), s.NoWrap(true))
	}
	if width > 0 {
		st = s.Of(st, s.Width(width), s.NoShrink(true))
	} else {
		st = s.Of(st, s.Grow(1), s.MinWidth(0))
	}
	ui.Text(text).Style(st)
}

func infoBanner(text, tone string) {
	color := toneColor(tone)
	ui.Box().Style(
		s.Width(s.Fill), s.Padding(space2, space3), s.Radius(radiusMd),
		s.Background(color.Alpha(0.10)), s.BorderWidth(1), s.BorderColor(color.Alpha(0.35)),
	).Children(func() {
		ui.Text(text).Style(s.FontSize(fs(fontBody)), s.TextColor(color), s.LineHeight(1.5), s.BreakAll(true))
	})
}

func clusterHealthTone(status string) string {
	switch status {
	case kafka.HealthHealthy:
		return "success"
	case kafka.HealthWarning:
		return "warning"
	case kafka.HealthCritical:
		return "danger"
	default:
		return ""
	}
}

func issueTone(severity string) string {
	switch severity {
	case "critical":
		return "danger"
	case "warning":
		return "warning"
	default:
		return "accent"
	}
}

func usageTone(ratio float64) string {
	switch {
	case ratio >= 0.9:
		return "danger"
	case ratio >= 0.8:
		return "warning"
	default:
		return "success"
	}
}

func pressureTone(value, warnAt, dangerAt float64) string {
	switch {
	case value >= dangerAt:
		return "danger"
	case value >= warnAt:
		return "warning"
	default:
		return ""
	}
}

func isrCoverage(h *kafka.ClusterHealth) float64 {
	if h.Partitions <= 0 {
		return 100
	}
	ok := h.Partitions - h.UnderReplicated
	if ok < 0 {
		ok = 0
	}
	return float64(ok) / float64(h.Partitions) * 100
}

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

func formatRate(bps float64) string {
	if bps <= 0 {
		return "0 B/s"
	}
	return formatBytes(int64(bps)) + "/s"
}

func optBytes(n int64) string {
	if n < 0 {
		return "-"
	}
	return formatBytes(n)
}

func metricsCPU(b kafka.BrokerMetrics) string {
	if b.Error != "" {
		return "-"
	}
	if !b.CPUAvailable {
		return "-"
	}
	return fmt.Sprintf("%.1f%%", b.CPUPercent)
}

func metricsMem(b kafka.BrokerMetrics) string {
	if b.Error != "" || !b.MemAvailable {
		return "-"
	}
	if b.MemTotalBytes > 0 {
		return fmt.Sprintf("%s / %s", formatBytes(b.MemUsedBytes), formatBytes(b.MemTotalBytes))
	}
	return formatBytes(b.MemUsedBytes)
}

func metricsRead(b kafka.BrokerMetrics) string {
	if b.Error != "" || !b.IOAvailable {
		return "-"
	}
	return formatRate(b.DiskReadBps)
}

func metricsWrite(b kafka.BrokerMetrics) string {
	if b.Error != "" || !b.IOAvailable {
		return "-"
	}
	return formatRate(b.DiskWriteBps)
}

func metricsUtil(b kafka.BrokerMetrics) string {
	if b.Error != "" || b.DiskIOUtil < 0 {
		return "-"
	}
	return fmt.Sprintf("%.1f%%", b.DiskIOUtil)
}
