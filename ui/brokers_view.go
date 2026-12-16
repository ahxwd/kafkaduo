package uiapp

import (
	"fmt"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// BrokersView renders the cluster overview tab: broker list with provenance,
// discovery details and the effective configuration preview.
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
			pill(discoveryLabel(p), "accent")
			pill(securityShort(p.SecurityProtocol), "")
			ui.Spacer()
			ui.Button("刷新 Brokers").Style(smallBtn).OnClick(func() { st.RefreshBrokers(ui.Current()) })
			ui.Button("刷新 Topics").Style(smallBtn).OnClick(func() { st.RefreshTopics(ui.Current()) })
			ui.Button("重新连接").Style(smallBtn).OnClick(func() { st.ConnectProfile(ui.Current(), p.ID) })
		})

		ui.ScrollView().Style(s.Grow(1), s.Padding(14), s.Gap(12)).Children(func() {
			// Connection summary.
			ui.Column().Style(cardCol).Children(func() {
				ui.Text("连接信息").Style(s.FontWeight(s.Bold))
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

			// Brokers table.
			ui.Column().Style(cardCol).Children(func() {
				ui.Row().Style(s.Align(s.Center), s.Gap(8)).Children(func() {
					ui.Text("Brokers").Style(s.FontWeight(s.Bold))
					ui.Text(func() string {
						return fmt.Sprintf("(%d)", len(st.Brokers.Get()))
					}).Style(hintStyle)
				})
				errorBanner(func() string { return st.BrokersError.Get() })
				ui.Show(func() bool { return len(st.Brokers.Get()) == 0 }, func() {
					ui.Text("暂无 Broker 信息，点击右上角“刷新 Brokers”或“重新连接”。").Style(hintStyle)
				})
				ui.Show(func() bool { return len(st.Brokers.Get()) > 0 }, func() {
					ui.Box().Style(s.Width(s.Fill), s.Height(190), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
						s.Radius(6), s.Overflow(s.Clip)).Children(func() {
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
								ui.Textf("%d", b.ID).Style(small)
							case 1:
								ui.Text(b.Host).Style(small, s.SingleLine(true))
							case 2:
								ui.Textf("%d", b.Port).Style(small)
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
						}).RowHeight(28).Label("Broker 列表").Style(s.Grow(1), s.MinHeight(0))
					})
				})
			})

			// Effective config preview.
			ui.Column().Style(cardCol).Children(func() {
				ui.Row().Style(s.Align(s.Center), s.Gap(8)).Children(func() {
					ui.Text("生效配置预览").Style(s.FontWeight(s.Bold))
					ui.Text("密码自动脱敏；优先级：默认基线 → 扩展属性 → 表单字段 → 显式 client.id").Style(hintStyle)
					ui.Spacer()
					ui.Button("复制 JSON").Style(smallBtn).OnClick(func() {
						ui.Current().WriteClipboard(eff.JSON())
						ui.Current().Toast("已复制生效配置 JSON")
					})
				})
				for _, e := range eff.Entries {
					ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(8)).Children(func() {
						ui.Text(e.Key).Style(s.Width(210), s.NoShrink(true), small)
						val := e.Value
						if val == "" {
							val = "(空)"
						}
						ui.Text(val).Style(s.Grow(1), small, s.SingleLine(true), muted)
						pill(string(e.Source), sourceTone(e.Source))
					})
				}
				if len(eff.Unmapped) > 0 {
					ui.Text("未映射到 franz-go 的扩展属性（仅保留在配置中）：" + strings.Join(eff.Unmapped, ", ")).Style(hintStyle)
				}
			})
		})
	})
}
