package uiapp

import (
	"fmt"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// BrokersView renders the cluster overview tab: health summary, resource
// monitoring, disk / log directories, the broker list with provenance,
// connection details and the effective configuration preview.
func BrokersView(st *state.AppState, tab state.WorkspaceTab) {
	p, ok := st.Profile(tab.ProfileID)
	if !ok {
		ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
			ui.Text("连接配置已被删除").Style(hintStyle)
		})
		return
	}
	eff := p.Effective("")

	ui.Column().Style(fillCol).Children(func() {
		ui.Row().Style(topBar).Children(func() {
			ui.Text("集群概览").Style(s.FontSize(16), s.FontWeight(s.Bold))
			ui.Text(p.Name).Style(small, muted)
			ui.Dynamic(func() {
				h := st.Health.Get()
				if h == nil {
					if st.HealthLoading.Get() {
						pill("健康采集中", "")
					}
					return
				}
				pill(h.StatusLabel, clusterHealthTone(h.Status))
				ui.Text(fmt.Sprintf("健康评分 %d / 100", h.Score)).Style(hintStyle)
			})
			ui.Spacer()
			ui.Button("刷新健康").Style(smallBtn).OnClick(func() { st.RefreshHealth(ui.Current()) })
			ui.Button("刷新 Brokers").Style(smallBtn).OnClick(func() { st.RefreshBrokers(ui.Current()) })
			ui.Button("刷新 Topics").Style(smallBtn).OnClick(func() { st.RefreshTopics(ui.Current()) })
			ui.Button("重新连接").Style(smallBtn).OnClick(func() { st.ConnectProfile(ui.Current(), p.ID) })
		})

		ui.ScrollView().Style(s.Grow(1), s.Padding(space4), s.Gap(space3)).Children(func() {
			healthCard(st)
			resourceCard(st)
			diskCard(st)

			// Brokers table.
			ui.Column().Style(cardCol).Children(func() {
				ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
					ui.Text("Brokers").Style(s.FontSize(13), s.FontWeight(s.Bold))
					ui.Text(func() string {
						return fmt.Sprintf("(%d)", len(st.Brokers.Get()))
					}).Style(hintStyle)
				})
				errorBanner(func() string { return st.BrokersError.Get() })
				ui.Show(func() bool { return len(st.Brokers.Get()) == 0 }, func() {
					ui.Text("暂无 Broker 信息，点击右上角“刷新 Brokers”或“重新连接”。").Style(hintStyle)
				})
				ui.Show(func() bool { return len(st.Brokers.Get()) > 0 }, func() {
					ui.Box().Style(tableBox, s.Width(s.Fill), s.Height(190)).Children(func() {
						cols := []ui.TableColumn{
							{Title: "Node ID", Width: 76, Align: s.End},
							{Title: "Host", Width: 180},
							{Title: "Port", Width: 70, Align: s.End},
							{Title: "Rack", Width: 100},
							{Title: "Controller", Width: 86},
							{Title: "来源", Width: 96},
							{Title: "chroot / Listener", Width: 0},
						}
						ui.Table(st.Brokers, func(b kafka.BrokerInfo) int32 { return b.ID }, cols, func(b kafka.BrokerInfo, col int) {
							switch col {
							case 0:
								ui.Textf("%d", b.ID).Style(small, s.NoWrap(true))
							case 1:
								ui.Text(b.Host).Style(small, s.SingleLine(true))
							case 2:
								ui.Textf("%d", b.Port).Style(small, s.NoWrap(true))
							case 3:
								if b.Rack == "" {
									ui.Text("-").Style(small, muted)
								} else {
									ui.Text(b.Rack).Style(small)
								}
							case 4:
								if b.IsController {
									ui.Text("Controller").Style(small, s.FontWeight(s.Medium), s.TextColor(s.Palette.Accent))
								} else {
									ui.Text("-").Style(small, muted)
								}
							case 5:
								if b.Source == "zookeeper" {
									ui.Text("ZooKeeper").Style(small)
								} else {
									ui.Text("Bootstrap").Style(small)
								}
							case 6:
								detail := ""
								if b.Source == "zookeeper" {
									detail = "chroot " + b.Chroot
									if b.Listener != "" {
										detail += " · " + b.Listener
									}
								}
								ui.Text(detail).Style(small, muted, s.SingleLine(true))
							}
						}).RowHeight(30).Label("Broker 列表").Style(s.Grow(1), s.MinHeight(0))
					})
				})
			})

			// Connection summary.
			ui.Column().Style(cardCol).Children(func() {
				ui.Text("连接信息").Style(s.FontSize(13), s.FontWeight(s.Bold))
				kvRow("连接名称", p.Name)
				if p.GroupName != "" {
					kvRow("分组", p.GroupName)
				}
				kvRow("client.id", p.ClientID)
				if p.AllowExtraOverrideClientID {
					kvRow("覆盖规则", "允许已启用的扩展属性 client.id 覆盖显式 ClientID")
				} else {
					kvRow("覆盖规则", "显式 ClientID 强制兜底（默认）")
				}
				if p.DiscoveryMode == kafka.DiscoveryZooKeeper {
					kvRow("发现方式", fmt.Sprintf("ZooKeeper：%s", p.ZKHosts))
					kvRow("chroot", fmt.Sprintf("%s（规范化读取 %s/brokers/ids/*）", kafka.ChrootDisplay(p.ZKChroot), strings.TrimSuffix(kafka.ChrootDisplay(p.ZKChroot), "/")))
					kvRow("ZK 超时", fmt.Sprintf("%d ms", p.ZKTimeoutMs))
				} else {
					kvRow("发现方式", "Broker 直连（bootstrap.servers）")
					kvRow("bootstrap", p.BootstrapServers)
				}
				switch p.SecurityProtocol {
				case kafka.SecuritySASLSSL:
					kvRow("安全协议", fmt.Sprintf("SASL_SSL / PLAIN，用户名 %s，TLS 跳过校验=%v", p.SASLUsername, p.TLSInsecureSkipVerify))
				case kafka.SecuritySASLPlaintext:
					kvRow("安全协议", fmt.Sprintf("SASL_PLAINTEXT / PLAIN，用户名 %s", p.SASLUsername))
				default:
					kvRow("安全协议", "PLAINTEXT（无认证）")
				}
			})

			// Effective config preview.
			ui.Column().Style(cardCol).Children(func() {
				ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
					ui.Text("生效配置预览").Style(s.FontSize(13), s.FontWeight(s.Bold))
					ui.Text("密码自动脱敏；优先级：默认基线 → 扩展属性 → 表单字段 → 显式 client.id").Style(hintStyle)
					ui.Spacer()
					ui.Button("复制 JSON").Style(smallBtn).OnClick(func() {
						ui.Current().WriteClipboard(eff.JSON())
						ui.Current().Toast("已复制生效配置 JSON")
					})
				})
				ui.Box().Style(insetBox).Children(func() {
					ui.Column().Style(s.Gap(3)).Children(func() {
						for _, e := range eff.Entries {
							ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
								ui.Text(e.Key).Style(s.Width(210), s.NoShrink(true), small)
								val := e.Value
								if val == "" {
									val = "(空)"
								}
								ui.Text(val).Style(s.Grow(1), small, s.SingleLine(true), muted)
								pill(string(e.Source), sourceTone(e.Source))
							})
						}
					})
				})
				if len(eff.Unmapped) > 0 {
					ui.Text("未映射到 franz-go 的扩展属性（仅保留在配置中）：" + strings.Join(eff.Unmapped, ", ")).Style(hintStyle)
				}
			})
		})
	})
}

// healthCard shows the protocol-derived cluster health summary and issues.
func healthCard(st *state.AppState) {
	ui.Column().Style(cardCol).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text("集群健康").Style(s.FontSize(13), s.FontWeight(s.Bold))
			ui.Text("来自 Kafka Metadata 与 DescribeLogDirs 实时采集").Style(hintStyle)
			ui.Spacer()
			ui.Button("刷新健康").Style(ghostBtn).OnClick(func() { st.RefreshHealth(ui.Current()) })
		})
		errorBanner(func() string { return st.HealthError.Get() })
		ui.Dynamic(func() {
			h := st.Health.Get()
			if h == nil {
				if st.HealthLoading.Get() {
					ui.Row().Style(s.Gap(space2), s.Align(s.Center)).Children(func() {
						ui.Spinner().Style(s.Width(14), s.Height(14))
						ui.Text("正在采集集群健康、磁盘与资源指标…").Style(hintStyle)
					})
				} else {
					ui.Text("暂无健康数据，点击“刷新健康”采集。").Style(hintStyle)
				}
				return
			}

			ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				pill(h.StatusLabel, clusterHealthTone(h.Status))
				ui.Text(fmt.Sprintf("健康评分 %d / 100", h.Score)).
					Style(s.FontSize(13), s.FontWeight(s.Bold), s.TextColor(toneColor(clusterHealthTone(h.Status))))
				ui.Text("采集于 "+h.CheckedAt.Local().Format("15:04:05")).Style(tiny, muted)
				if h.ClusterID != "" {
					ui.Text("Cluster "+h.ClusterID).Style(tiny, muted, s.SingleLine(true))
				}
			})

			offlineBrokers := len(h.OfflineBrokerIDs)
			ctrl := "在线"
			if !h.ControllerOnline {
				ctrl = "不可用"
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
			diskSub := fmt.Sprintf("日志 %s", formatBytes(h.Disk.LogBytes))
			diskTone := ""
			if h.Disk.CapacityKnown {
				diskVal = fmt.Sprintf("%.1f%%", h.Disk.Usage*100)
				diskSub = fmt.Sprintf("已用 %s / %s", formatBytes(h.Disk.UsedBytes), formatBytes(h.Disk.TotalBytes))
				diskTone = usageTone(h.Disk.Usage)
			}
			ui.Row().Style(s.Gap(space2), s.Wrap(true)).Children(func() {
				statTile("Brokers", fmt.Sprintf("%d", h.Brokers),
					fmt.Sprintf("期望 %d · Controller %s", h.ExpectedBrokers, ctrl), brokerTone)
				statTile("Topics", fmt.Sprintf("%d", h.Topics),
					fmt.Sprintf("内部 Topic %d", h.InternalTopics), "")
				statTile("分区", fmt.Sprintf("%d", h.Partitions),
					fmt.Sprintf("有 Leader %d", h.LeaderPartitions), "")
				statTile("副本不足", fmt.Sprintf("%d", h.UnderReplicated),
					fmt.Sprintf("ISR 覆盖率 %.1f%%", isrCoverage(h)), underTone)
				statTile("离线分区", fmt.Sprintf("%d", h.OfflinePartitions),
					fmt.Sprintf("离线副本 %d", h.OfflineReplicas), offTone)
				statTile("磁盘使用率", diskVal, diskSub, diskTone)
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
				ui.Text("所有分区均有 Leader 且 ISR 完整，未发现异常。").Style(s.FontSize(12), s.TextColor(s.Palette.Success))
			}
		})
	})
}

// resourceCard shows CPU / memory / disk IO / network metrics from the
// optional Prometheus metrics source, plus per-broker rows when the source URL
// is a per-broker template.
func resourceCard(st *state.AppState) {
	ui.Column().Style(cardCol).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text("资源监控").Style(s.FontSize(13), s.FontWeight(s.Bold))
			ui.Text("CPU · 内存 · 磁盘 IO · 网络").Style(hintStyle)
			ui.Spacer()
			ui.Dynamic(func() {
				h := st.Health.Get()
				if h == nil {
					return
				}
				m := h.Metrics
				if !m.Configured {
					pill("未配置指标源", "")
					return
				}
				if m.Available {
					pill("指标源在线", "success")
					return
				}
				if m.Error != "" {
					pill("指标源异常", "danger")
					return
				}
				pill("指标源等待数据", "")
			})
		})
		ui.Dynamic(func() {
			h := st.Health.Get()
			if h == nil {
				ui.Text("健康数据加载后显示主机资源指标。").Style(hintStyle)
				return
			}
			m := h.Metrics
			if !m.Configured {
				ui.Box().Style(insetBox).Children(func() {
					ui.Column().Style(s.Gap(space2)).Children(func() {
						ui.Text("尚未配置监控指标源").Style(small, s.FontWeight(s.Medium))
						ui.Text("Kafka 协议不暴露 Broker 主机的 CPU、内存与磁盘 IO。可在设置中填写 Prometheus 文本格式的指标端点，例如 JMX Exporter（http://{host}:7071/metrics）或 node_exporter（http://{host}:9100/metrics）；URL 支持 {host} 与 {broker} 占位符，按 Broker 分别抓取。").Style(hintStyle, s.LineHeight(1.5), s.BreakAll(true))
						ui.Row().Style(s.Gap(space2), s.Wrap(true), s.Align(s.Center)).Children(func() {
							ui.Button("配置指标源").Style(smallBtn).OnClick(func() { st.SettingsOpen.Set(true) })
							ui.Button("刷新健康").Style(ghostBtn).OnClick(func() { st.RefreshHealth(ui.Current()) })
						})
					})
				})
				return
			}
			if m.Error != "" {
				infoBanner("指标源抓取失败："+m.Error, "danger")
			}
			if m.Note != "" {
				ui.Text(m.Note).Style(hintStyle)
			}

			cpuVal, cpuSub, cpuTone := "采样中", "未提供 CPU 指标", ""
			if m.CPUAvailable {
				cpuVal = fmt.Sprintf("%.1f%%", m.CPUPercent)
				cpuSub = "集群平均"
				if m.CPUCores > 0 {
					cpuSub = fmt.Sprintf("平均 · %.0f 核", m.CPUCores)
				}
				if m.LoadAvailable {
					cpuSub += fmt.Sprintf(" · Load %.2f", m.Load1)
				}
				cpuTone = pressureTone(m.CPUPercent, 80, 90)
			}
			memVal, memSub, memTone := "-", "未提供内存指标", ""
			if m.MemAvailable {
				if m.MemTotalBytes > 0 {
					memVal = fmt.Sprintf("%s / %s", formatBytes(m.MemUsedBytes), formatBytes(m.MemTotalBytes))
					memSub = fmt.Sprintf("使用率 %.1f%%", m.MemPercent)
					memTone = pressureTone(m.MemPercent, 80, 90)
				} else {
					memVal = formatBytes(m.MemUsedBytes)
					memSub = "仅已用（指标源未提供总量）"
				}
			}
			ioVal, ioSub, ioTone := "采样中", "未提供磁盘 IO 指标", ""
			if m.IOAvailable {
				ioVal = "读 " + formatRate(m.DiskReadBps)
				ioSub = "写 " + formatRate(m.DiskWriteBps)
				if m.DiskIOUtil >= 0 {
					ioSub += fmt.Sprintf(" · 利用率 %.1f%%", m.DiskIOUtil)
					ioTone = pressureTone(m.DiskIOUtil, 80, 95)
				}
			}
			diskVal, diskSub, diskTone := "-", fmt.Sprintf("日志 %s", formatBytes(h.Disk.LogBytes)), ""
			if h.Disk.CapacityKnown {
				diskVal = fmt.Sprintf("%.1f%%", h.Disk.Usage*100)
				diskSub = fmt.Sprintf("已用 %s / %s", formatBytes(h.Disk.UsedBytes), formatBytes(h.Disk.TotalBytes))
				diskTone = usageTone(h.Disk.Usage)
			}
			netVal, netSub := "-", "未提供网络指标"
			if m.NetAvailable {
				netVal = "↓ " + formatRate(m.NetRxBps)
				netSub = "↑ " + formatRate(m.NetTxBps)
			}
			ui.Row().Style(s.Gap(space2), s.Wrap(true)).Children(func() {
				statTile("CPU 使用率", cpuVal, cpuSub, cpuTone)
				statTile("内存", memVal, memSub, memTone)
				statTile("磁盘 IO", ioVal, ioSub, ioTone)
				statTile("磁盘容量", diskVal, diskSub, diskTone)
				statTile("网络", netVal, netSub, "")
			})

			if m.PerBroker && len(m.Brokers) > 0 {
				ui.Box().Style(insetBox).Children(func() {
					ui.Column().Style(s.Gap(3)).Children(func() {
						ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
							gridCell("Broker", 56, true)
							gridCell("CPU", 90, true)
							gridCell("内存", 150, true)
							gridCell("磁盘读", 100, true)
							gridCell("磁盘写", 100, true)
							gridCell("IO 利用率", 90, true)
							gridCell("状态", 0, true)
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
									ui.Text("抓取失败").Style(tiny, s.TextColor(s.Palette.Danger), s.NoWrap(true)).Tooltip(b.Error)
								} else {
									ui.Text("正常").Style(tiny, s.TextColor(s.Palette.Success), s.NoWrap(true))
								}
							})
						}
					})
				})
			} else if !m.PerBroker && m.Available {
				ui.Text("当前指标源为集群级端点；在 URL 中使用 {host} 或 {broker} 可查看每个 Broker 的 CPU / 内存 / IO。").Style(hintStyle)
			}
		})
	})
}

// diskCard shows log directory sizes and volume capacity per broker.
func diskCard(st *state.AppState) {
	ui.Column().Style(cardCol).Children(func() {
		ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
			ui.Text("磁盘与日志目录").Style(s.FontSize(13), s.FontWeight(s.Bold))
			ui.Text("DescribeLogDirs · 卷容量需 Kafka 3.3+").Style(hintStyle)
			ui.Spacer()
			ui.Dynamic(func() {
				h := st.Health.Get()
				if h == nil || len(h.Dirs) == 0 {
					return
				}
				ui.Text(fmt.Sprintf("%d 个目录 · 日志 %s", len(h.Dirs), formatBytes(h.Disk.LogBytes))).Style(hintStyle)
			})
		})
		ui.Dynamic(func() {
			h := st.Health.Get()
			if h == nil {
				ui.Text("健康数据加载后显示磁盘信息。").Style(hintStyle)
				return
			}
			if h.LogDirsErr != "" {
				infoBanner("日志目录信息不可用："+h.LogDirsErr, "warning")
			}
			if len(h.Dirs) == 0 {
				if h.LogDirsErr == "" {
					ui.Text("暂无日志目录信息。").Style(hintStyle)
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
							ui.Text(fmt.Sprintf("已用 %s / %s", formatBytes(bh.DiskUsedBytes), formatBytes(bh.DiskTotalBytes))).Style(hintStyle, s.NoWrap(true))
							ui.Text(fmt.Sprintf("日志 %s", formatBytes(bh.LogBytes))).Style(hintStyle, s.NoWrap(true))
						} else {
							ui.Text(fmt.Sprintf("日志 %s · 容量未知（Kafka < 3.3 或远程存储）", formatBytes(bh.LogBytes))).Style(hintStyle)
						}
					})
				}
			})

			// Log directory detail grid.
			ui.Box().Style(insetBox).Children(func() {
				ui.Column().Style(s.Gap(3)).Children(func() {
					ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
						gridCell("Broker", 48, true)
						gridCell("目录", 0, true)
						gridCell("日志大小", 90, true)
						gridCell("卷容量", 90, true)
						gridCell("可用", 90, true)
						gridCell("使用率", 76, true)
						gridCell("分区", 48, true)
						gridCell("状态", 60, true)
					})
					for _, d := range h.Dirs {
						ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
							gridCell(fmt.Sprintf("%d", d.Broker), 48, false)
							ui.Text(d.Dir).Style(small, s.Grow(1), s.MinWidth(120), s.SingleLine(true)).Tooltip(d.Dir)
							gridCell(formatBytes(d.LogBytes), 90, false)
							gridCell(optBytes(d.TotalBytes), 90, false)
							gridCell(optBytes(d.UsableBytes), 90, false)
							usage := "-"
							tone := ""
							if d.Usage >= 0 {
								usage = fmt.Sprintf("%.1f%%", d.Usage*100)
								tone = usageTone(d.Usage)
							}
							ui.Text(usage).Style(tiny, s.Width(76), s.NoShrink(true), s.NoWrap(true), s.TextColor(toneColor(tone)))
							gridCell(fmt.Sprintf("%d", d.Partitions), 48, false)
							switch {
							case d.Err != "":
								ui.Text("错误").Style(tiny, s.TextColor(s.Palette.Danger), s.Width(60), s.NoShrink(true)).Tooltip(d.Err)
							case d.IsCordoned:
								ui.Text("已隔离").Style(tiny, s.TextColor(s.Palette.Warning), s.Width(60), s.NoShrink(true))
							default:
								ui.Text("正常").Style(tiny, s.TextColor(s.Palette.Success), s.Width(60), s.NoShrink(true))
							}
						})
					}
				})
			})
		})
	})
}

// ---- small UI helpers for the overview ----

func statTile(label, value, sub, tone string) {
	valueColor := s.Palette.Text
	if tone != "" {
		valueColor = toneColor(tone)
	}
	ui.Column().Style(
		s.Grow(1), s.MinWidth(150), s.Padding(space2, space3), s.Gap(2), s.Radius(radiusMd),
		s.Background(s.Palette.Background), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
	).Children(func() {
		ui.Text(label).Style(tiny, muted, s.NoWrap(true))
		ui.Text(value).Style(s.FontSize(18), s.FontWeight(s.Bold), s.TextColor(valueColor), s.NoWrap(true))
		if sub != "" {
			ui.Text(sub).Style(tiny, muted, s.NoWrap(true))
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
		ui.Text(text).Style(s.FontSize(12), s.TextColor(color), s.LineHeight(1.5), s.BreakAll(true))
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
		return "accent"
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
