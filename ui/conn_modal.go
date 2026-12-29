// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// extraRow is one editable row of ExtraProperties in the connection dialog.
type extraRow struct {
	ID      int
	Key     *ui.Signal[string]
	Value   *ui.Signal[string]
	Note    *ui.Signal[string]
	Enabled *ui.Signal[bool]
}

var securityProtocols = []string{kafka.SecurityPlaintext, kafka.SecuritySASLPlaintext, kafka.SecuritySASLSSL}

var saslMechanisms = kafka.SASLMechanisms()

func normalizeSecurity(proto string) string {
	for _, p := range securityProtocols {
		if p == proto {
			return p
		}
	}
	return kafka.SecurityPlaintext
}

func mechanismIndex(v string) int {
	for i, m := range saslMechanisms {
		if strings.EqualFold(m, strings.TrimSpace(v)) {
			return i
		}
	}
	return 0
}

func normalizeMechanism(v string) string {
	return saslMechanisms[mechanismIndex(v)]
}

func mechanismLabel(v string) string {
	switch strings.ToUpper(strings.TrimSpace(v)) {
	case kafka.SASLScramSHA256:
		return "SCRAM-SHA-256"
	case kafka.SASLScramSHA512:
		return "SCRAM-SHA-512"
	default:
		return "PLAIN"
	}
}

func securityLabel(v string) string {
	switch v {
	case kafka.SecuritySASLPlaintext:
		return "SASL_PLAINTEXT (PLAIN)"
	case kafka.SecuritySASLSSL:
		return "SASL_SSL (PLAIN)"
	default:
		return "PLAINTEXT"
	}
}

func blockingProblems(p kafka.ClusterProfile) []string {
	var out []string
	for _, pr := range p.Validate() {
		if strings.Contains(pr, "后者将覆盖前者") {
			continue
		}
		out = append(out, pr)
	}
	return out
}

// connEditor renders the create/edit connection dialog bound to editing.
// editing == nil means closed; a profile value opens the dialog for it.
func connEditor(st *state.AppState, editing *ui.Signal[*kafka.ClusterProfile], onReconnect func(id string)) {
	// The connection dialog keeps its draft: clicking the backdrop or
	// pressing Escape must not dismiss it and lose typed credentials. Only
	// the explicit 取消 / 保存 actions clear the editing payload.
	allowClose := false
	ui.Watch(func() *kafka.ClusterProfile { return editing.Get() }, func(v, prev *kafka.ClusterProfile) {
		if v != nil {
			allowClose = false
			return
		}
		if prev != nil && !allowClose {
			editing.Set(prev)
		}
	})
	appDialogFor(editing, st, func(orig *kafka.ClusterProfile, panel ui.Element) {
		panel.Label(tr("连接配置"))
		panel.Style(s.Width(820), s.MaxWidth(900), s.Height(720), s.MaxHeight(760), s.Padding(0), s.Overflow(s.Clip))
		c := ui.Current()
		existing := false
		if _, ok := st.Profile(orig.ID); ok {
			existing = true
		}

		// ---- form signals -------------------------------------------------
		name := ui.NewSignal(orig.Name)
		folder := ui.NewSignal(strings.TrimSpace(orig.Folder))
		env := ui.NewSignal(orig.EffectiveEnv())
		envColor := ui.NewSignal(kafka.NormalizeEnvColor(orig.EnvColor))
		readOnly := ui.NewSignal(orig.ReadOnly)
		zkEnabled := ui.NewSignal(orig.UsesZKDiscovery())
		kafkaVersion := ui.NewSignal(orig.EffectiveKafkaVersion())
		bootstrap := ui.NewSignal(orig.BootstrapServers)
		zkHosts := ui.NewSignal(orig.ZKHosts)
		// Root ("/", stored canonically as "") is shown as "/" so the field is
		// never blank on a new or root-scoped ZooKeeper connection.
		zkChroot := ui.NewSignal(kafka.ChrootDisplay(orig.ZKChroot))
		zkTimeout := ui.NewSignal(strconv.Itoa(orig.ZKTimeoutMs))
		clientID := ui.NewSignal(orig.ClientID)
		allowOverride := ui.NewSignal(orig.AllowExtraOverrideClientID)
		security := ui.NewSignal(normalizeSecurity(orig.SecurityProtocol))
		mechanism := ui.NewSignal(normalizeMechanism(orig.SASLMechanism))
		username := ui.NewSignal(orig.SASLUsername)
		password := ui.NewSignal(orig.SASLPassword)
		tlsSkip := ui.NewSignal(orig.TLSInsecureSkipVerify)
		ksqlURL := ui.NewSignal(orig.KSQLDBURL)
		ksqlUser := ui.NewSignal(orig.KSQLDBUsername)
		ksqlPass := ui.NewSignal(orig.KSQLDBPassword)
		ksqlSkip := ui.NewSignal(orig.KSQLDBInsecureSkipVerify)
		initialJAAS := ""
		for _, item := range orig.ExtraProperties {
			if strings.EqualFold(strings.TrimSpace(item.Key), "sasl.jaas.config") && strings.TrimSpace(item.Value) != "" {
				initialJAAS = item.Value
				break
			}
		}
		jaasText := ui.NewSignal(initialJAAS)
		jaasNotice := ui.NewSignal("")
		jaasErr := ui.NewSignal("")
		jaasOpen := ui.NewSignal(initialJAAS != "")

		rowSeq := 0
		initialRows := make([]*extraRow, 0, len(orig.ExtraProperties))
		for _, item := range orig.ExtraProperties {
			rowSeq++
			initialRows = append(initialRows, &extraRow{
				ID:      rowSeq,
				Key:     ui.NewSignal(item.Key),
				Value:   ui.NewSignal(item.Value),
				Note:    ui.NewSignal(item.Note),
				Enabled: ui.NewSignal(item.Enabled),
			})
		}
		rows := ui.NewSignalFunc(initialRows, nil)

		presetID := ui.NewSignal("low-latency")
		jsonMode := ui.NewSignal(false)
		jsonText := ui.NewSignal("")
		jsonErr := ui.NewSignal("")

		testing := ui.NewSignal(false)
		testRan := ui.NewSignal(false)
		testOK := ui.NewSignal(false)
		testSummary := ui.NewSignal("")
		testSteps := ui.NewSignalFunc([]kafka.TestStep{}, nil)
		connTesting := ui.NewSignal(false)
		storedReport, hasStoredReport := st.ConnectivityReportFor(orig.ID)
		connRan := ui.NewSignal(hasStoredReport)
		connReport := ui.NewSignalFunc(storedReport, nil)
		// Freshly tested results expand inline; a persisted summary from an
		// earlier session stays a one-line summary until the user asks for
		// the detailed address list.
		connDetailOpen := ui.NewSignal(!hasStoredReport)
		formErr := ui.NewSignal("")

		// ---- draft builder ------------------------------------------------
		buildProfile := func() kafka.ClusterProfile {
			zkOn := zkEnabled.Get()
			discoveryMode := kafka.DiscoveryBootstrap
			if zkOn {
				discoveryMode = kafka.DiscoveryZooKeeper
			}
			p := kafka.ClusterProfile{
				ID:   orig.ID,
				Name: name.Get(),
				// GroupName is no longer shown in the form; keep the stored
				// value of older profiles so it is not lost on save.
				GroupName:                  orig.GroupName,
				Folder:                     strings.TrimSpace(folder.Get()),
				Env:                        env.Get(),
				EnvColor:                   envColor.Get(),
				ReadOnly:                   readOnly.Get(),
				DiscoveryMode:              discoveryMode,
				ZKDiscoveryEnabled:         zkOn,
				KafkaVersion:               kafkaVersion.Get(),
				BootstrapServers:           bootstrap.Get(),
				ZKHosts:                    zkHosts.Get(),
				ZKChroot:                   kafka.NormalizeChroot(zkChroot.Get()),
				ZKTimeoutMs:                atoiDefault(zkTimeout.Get(), int(kafka.DefaultZKTimeout/time.Millisecond)),
				ClientID:                   clientID.Get(),
				AllowExtraOverrideClientID: allowOverride.Get(),
				SecurityProtocol:           normalizeSecurity(security.Get()),
				SASLMechanism:              normalizeMechanism(mechanism.Get()),
				SASLUsername:               username.Get(),
				SASLPassword:               password.Get(),
				TLSInsecureSkipVerify:      tlsSkip.Get(),
				KSQLDBURL:                  strings.TrimSpace(ksqlURL.Get()),
				KSQLDBUsername:             strings.TrimSpace(ksqlUser.Get()),
				KSQLDBPassword:             ksqlPass.Get(),
				KSQLDBInsecureSkipVerify:   ksqlSkip.Get(),
			}
			for _, r := range rows.Get() {
				k := strings.TrimSpace(r.Key.Get())
				v := r.Value.Get()
				if k == "" && strings.TrimSpace(v) == "" {
					continue
				}
				p.ExtraProperties = append(p.ExtraProperties, kafka.ExtraPropItem{
					Key: k, Value: v, Enabled: r.Enabled.Get(), Note: strings.TrimSpace(r.Note.Get()),
				})
			}
			p.Normalize()
			return p
		}

		type previewData struct {
			entries   []kafka.EffectiveEntry
			unmapped  []string
			problems  []string
			clientID  string
			fromExtra bool
		}
		preview := ui.NewMemoFunc(func() previewData {
			p := buildProfile()
			eff := p.Effective("")
			return previewData{
				entries: eff.Entries, unmapped: eff.Unmapped, problems: p.Validate(),
				clientID: eff.ClientID, fromExtra: eff.ClientIDFromExtra,
			}
		}, nil)

		// upsertJAASRow keeps the parsed JAAS config as an enabled
		// sasl.jaas.config extra property so it persists with the profile
		// (the password itself is isolated to credentials.json on save).
		upsertJAASRow := func(raw string) {
			raw = strings.TrimSpace(raw)
			if raw == "" {
				return
			}
			list := append([]*extraRow(nil), rows.Peek()...)
			found := false
			for _, r := range list {
				if strings.EqualFold(strings.TrimSpace(r.Key.Peek()), "sasl.jaas.config") {
					r.Value.Set(raw)
					r.Enabled.Set(true)
					if strings.TrimSpace(r.Note.Peek()) == "" {
						r.Note.Set(tr("JAAS 配置（密码保存于 0600 凭据文件）"))
					}
					found = true
					break
				}
			}
			if !found {
				rowSeq++
				list = append(list, &extraRow{
					ID:      rowSeq,
					Key:     ui.NewSignal("sasl.jaas.config"),
					Value:   ui.NewSignal(raw),
					Note:    ui.NewSignal(tr("JAAS 配置（密码保存于 0600 凭据文件）")),
					Enabled: ui.NewSignal(true),
				})
				rows.Set(list)
			}
			if jsonMode.Peek() {
				items := make([]kafka.ExtraPropItem, 0, len(rows.Peek()))
				for _, r := range rows.Peek() {
					items = append(items, kafka.ExtraPropItem{
						Key: r.Key.Peek(), Value: r.Value.Peek(), Enabled: r.Enabled.Peek(), Note: r.Note.Peek(),
					})
				}
				jsonText.Set(kafka.FormatExtraPropertiesJSON(items))
			}
		}

		applyJAAS := func(raw string) bool {
			cfg, err := kafka.ParseJAAS(raw)
			if err != nil {
				jaasErr.Set(tr("解析失败：") + err.Error())
				jaasNotice.Set("")
				return false
			}
			jaasErr.Set("")
			username.Set(cfg.Username)
			password.Set(cfg.Password)
			mechanism.Set(normalizeMechanism(cfg.Mechanism))
			proto := normalizeSecurity(security.Peek())
			if proto == kafka.SecurityPlaintext {
				proto = kafka.SecuritySASLPlaintext
				security.Set(proto)
			}
			upsertJAASRow(raw)
			jaasNotice.Set(fmt.Sprintf(tr("已解析：%s · 用户名 %s；当前安全协议 %s"), mechanismLabel(cfg.Mechanism), cfg.Username, securityLabel(proto)))
			return true
		}

		// Keep the JSON editor text in sync when it is switched on.
		ui.Watch(jsonMode.Get, func(on, _ bool) {
			if !on {
				return
			}
			items := make([]kafka.ExtraPropItem, 0)
			for _, r := range rows.Peek() {
				items = append(items, kafka.ExtraPropItem{
					Key: r.Key.Peek(), Value: r.Value.Peek(), Enabled: r.Enabled.Peek(), Note: r.Note.Peek(),
				})
			}
			jsonText.Set(kafka.FormatExtraPropertiesJSON(items))
			jsonErr.Set("")
		})

		rebuildRows := func(items []kafka.ExtraPropItem) {
			list := make([]*extraRow, 0, len(items))
			for _, it := range items {
				rowSeq++
				list = append(list, &extraRow{
					ID:      rowSeq,
					Key:     ui.NewSignal(it.Key),
					Value:   ui.NewSignal(it.Value),
					Note:    ui.NewSignal(it.Note),
					Enabled: ui.NewSignal(it.Enabled),
				})
			}
			rows.Set(list)
		}

		addRow := func() {
			rowSeq++
			r := &extraRow{
				ID:      rowSeq,
				Key:     ui.NewSignal(""),
				Value:   ui.NewSignal(""),
				Note:    ui.NewSignal(""),
				Enabled: ui.NewSignal(true),
			}
			rows.Update(func(list []*extraRow) []*extraRow { return append(list, r) })
		}

		mergePreset := func(pr kafka.PropertyPreset) {
			list := append([]*extraRow(nil), rows.Peek()...)
			for _, it := range pr.Items {
				merged := false
				for _, r := range list {
					if strings.EqualFold(strings.TrimSpace(r.Key.Peek()), it.Key) {
						r.Value.Set(it.Value)
						r.Enabled.Set(true)
						if r.Note.Peek() == "" {
							r.Note.Set(it.Note)
						}
						merged = true
						break
					}
				}
				if merged {
					continue
				}
				rowSeq++
				list = append(list, &extraRow{
					ID:      rowSeq,
					Key:     ui.NewSignal(it.Key),
					Value:   ui.NewSignal(it.Value),
					Note:    ui.NewSignal(it.Note),
					Enabled: ui.NewSignal(true),
				})
			}
			rows.Set(list)
		}

		// syncJAAS makes sure the JAAS textarea is consistent with the
		// credentials and persisted as a sasl.jaas.config extra property
		// before saving or testing.
		syncJAAS := func(action string) bool {
			raw := strings.TrimSpace(jaasText.Peek())
			if raw == "" {
				return true
			}
			if strings.TrimSpace(username.Peek()) == "" || password.Peek() == "" {
				if !applyJAAS(raw) {
					formErr.Set(tr("JAAS 配置解析失败，请修正后再") + action)
					return false
				}
				return true
			}
			if _, err := kafka.ParseJAAS(raw); err != nil {
				jaasErr.Set(tr("解析失败：") + err.Error())
				jaasNotice.Set("")
				formErr.Set(tr("JAAS 配置解析失败，请修正后再") + action)
				return false
			}
			upsertJAASRow(raw)
			return true
		}

		closeDialog := func() {
			allowClose = true
			editing.Set(nil)
		}

		save := func(reconnect bool) {
			if !syncJAAS(tr("保存")) {
				return
			}
			p := buildProfile()
			if probs := blockingProblems(p); len(probs) > 0 {
				msg := tr("请先修正：") + strings.Join(probs, "；")
				formErr.Set(msg)
				// The form body may be scrolled away from the banner, so also
				// surface the failure as a toast; otherwise Save looks like it
				// silently did nothing.
				c.AddToast(ui.Toast{Title: tr("保存失败"), Description: msg, Type: "error"})
				return
			}
			if st.ProfileBusy(orig.ID) {
				msg := tr("请先断开连接后再修改连接配置")
				formErr.Set(msg)
				c.AddToast(ui.Toast{Title: tr("保存失败"), Description: msg, Type: "error"})
				return
			}
			// Folder selection: reuse an existing folder (case-insensitively)
			// or create the typed name before saving the profile.
			if f := strings.TrimSpace(p.Folder); f != "" {
				existing := ""
				for _, name := range st.FolderList() {
					if strings.EqualFold(name, f) {
						existing = name
						break
					}
				}
				if existing != "" {
					p.Folder = existing
				} else {
					if err := st.CreateFolder(c, f); err != nil {
						msg := err.Error()
						formErr.Set(msg)
						c.AddToast(ui.Toast{Title: tr("保存失败"), Description: msg, Type: "error"})
						return
					}
					p.Folder = f
				}
			}
			if !st.UpsertProfile(ui.Current(), p) {
				msg := tr("请先断开连接后再修改连接配置")
				formErr.Set(msg)
				c.AddToast(ui.Toast{Title: tr("保存失败"), Description: msg, Type: "error"})
				return
			}
			closeDialog()
			c.Toast(tr("已保存连接 ") + p.Name)
			if reconnect && onReconnect != nil {
				onReconnect(p.ID)
			}
		}

		testConn := func() {
			if !syncJAAS(tr("测试")) {
				return
			}
			p := buildProfile()
			if probs := blockingProblems(p); len(probs) > 0 {
				formErr.Set(tr("请先修正：") + strings.Join(probs, "；"))
				return
			}
			formErr.Set("")
			testing.Set(true)
			testRan.Set(false)
			testSteps.Set(nil)
			testSummary.Set("")
			state.RunAsync(c, 45*time.Second, func(ctx context.Context) (*kafka.ConnectionTestResult, error) {
				return kafka.TestConnection(ctx, p), nil
			}, func(res *kafka.ConnectionTestResult, err error) {
				testing.Set(false)
				testRan.Set(true)
				if err != nil {
					testOK.Set(false)
					testSummary.Set(err.Error())
					return
				}
				testOK.Set(res.OK)
				testSteps.Set(res.Steps)
				if res.OK {
					testSummary.Set(fmt.Sprintf(tr("连接成功：%d 个 Broker，%d 个 Topic，耗时 %d ms"), res.Brokers, res.Topics, res.ElapsedMs))
				} else {
					testSummary.Set(tr("连接失败：") + res.Error)
				}
			})
		}

		testConnectivity := func() {
			p := buildProfile()
			connTesting.Set(true)
			connRan.Set(false)
			connReport.Set(kafka.ConnectivityReport{})
			state.RunAsync(c, 12*time.Second, func(ctx context.Context) (kafka.ConnectivityReport, error) {
				return kafka.TestConnectivity(ctx, p, 3*time.Second), nil
			}, func(rep kafka.ConnectivityReport, err error) {
				connTesting.Set(false)
				connRan.Set(true)
				connDetailOpen.Set(true)
				if err != nil {
					rep = kafka.ConnectivityReport{Error: err.Error()}
				}
				connReport.Set(rep)
				st.SaveConnectivityReport(c, orig.ID, rep)
			})
		}

		// ---- layout -------------------------------------------------------
		ui.Column().Style(fillCol).Children(func() {
			// Header.
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(space3, space4),
				s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border)).Children(func() {
				title := tr("新建连接")
				if existing {
					title = tr("编辑连接")
				}
				ui.Text(title).Style(pageTitle)
				ui.Spacer()
				ui.Button("×").Label(tr("关闭连接配置")).Tooltip(tr("关闭（不保存）")).Style(sidebarIconBtn).OnClick(closeDialog)
			})

			// Body.
			ui.ScrollView().Style(s.Grow(1), s.Padding(space4), s.Gap(space4)).Children(func() {
				errorBanner(func() string { return formErr.Get() })

				// -- Basic info.
				ui.Column().Style(cardCol).Children(func() {
					ui.Text(tr("基础信息")).Style(s.FontWeight(s.Bold))
					ui.Row().Style(s.Gap(space3), s.Align(s.Start)).Children(func() {
						ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
							ui.Text(tr("连接名称 *")).Style(fieldLabelStyle)
							ui.TextInput(name).Placeholder(tr("例如 生产集群")).Label(tr("连接名称"))
						})
						ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
							ui.Text("client.id *").Style(fieldLabelStyle)
							ui.TextInput(clientID).Placeholder("kafkaduo-prod-ops-01").Label("client.id")
						})
						ui.Column().Style(s.Width(210), s.Gap(space1)).Children(func() {
							ui.Text(tr("Kafka 集群版本")).Style(fieldLabelStyle)
							ui.SelectNamed(kafkaVersion, kafka.KafkaVersionOptions(), func(v string) string { return v }).
								Label(tr("Kafka 集群版本"))
						})
					})
					ui.Row().Style(s.Gap(space3), s.Align(s.End), s.Wrap(true)).Children(func() {
						ui.Column().Style(s.Width(170), s.Gap(space1)).Children(func() {
							ui.Text(tr("环境标识")).Style(fieldLabelStyle).Tooltip(tr("prod 连接的高危写操作需要输入资源名二次确认；只读模式在界面与状态层同时拦截写操作；顶部警戒边框按环境着色。"))
							ui.SelectNamed(env, kafka.EnvOptions(), envLabel).Label(tr("环境标识"))
						})
						ui.Column().Style(s.Width(200), s.Gap(space1)).Children(func() {
							ui.Text(tr("顶部警戒边框")).Style(fieldLabelStyle)
							ui.SelectNamed(envColor, kafka.EnvColorOptions(), envColorLabel).Label(tr("顶部警戒边框颜色"))
						})
						ui.Column().Style(s.Grow(1), s.MinWidth(240), s.Gap(space1)).Children(func() {
							ui.Text(tr("写权限")).Style(fieldLabelStyle)
							ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
								ui.Switch(readOnly, tr("只读模式（拦截所有写操作）"))
								ui.Show(func() bool { return readOnly.Get() }, func() { pill(tr("只读"), "warning") })
								ui.Show(func() bool { return !readOnly.Get() }, func() { pill(tr("可写"), "") })
								ui.Show(func() bool { return env.Get() == kafka.EnvProd }, func() {
									pill(tr("生产环境：高危操作需输入资源名确认"), "danger")
								})
							})
						})
					})
					ui.Column().Style(s.Gap(space1)).Children(func() {
						ui.Text(tr("分组（可选）")).Style(fieldLabelStyle)
						ui.TextInput(folder).Placeholder(tr("留空表示不分组，可输入新分组名或选择已有分组")).Label(tr("分组")).Tooltip(tr("分组仅用于侧边栏归类，不影响连接配置；填写不存在的分组名会在保存时自动创建，留空则显示在顶层。")).Style(s.Width(s.Fill))
						ui.Dynamic(func() {
							_ = st.Prefs.Get()
							_ = st.Profiles.Get()
							folders := st.FolderList()
							if len(folders) == 0 {
								return
							}
							ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
								ui.Text(tr("已有分组：")).Style(hintStyle)
								for _, f := range folders {
									groupName := f
									ui.Button(groupName).Label(tr("选择已有分组 ") + groupName).Tooltip(tr("使用已有分组：") + groupName).
										Style(s.Of(compactActionBtn, s.Padding(space0, space2))).
										OnClick(func() { folder.Set(groupName) })
								}
							})
						})
					})
					ui.Switch(allowOverride, tr("扩展属性 client.id 覆盖显式 ClientID（默认关闭）"))
					ui.Text(tr("关闭：显式优先 · 开启：扩展属性优先")).Style(hintStyle).Tooltip(tr("默认由显式 ClientID 兜底生效；开启后，已启用的扩展属性 client.id 优先。"))
				})

				// -- Discovery.
				ui.Column().Style(cardCol).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
						ui.Text(tr("接入发现方式")).Style(s.FontWeight(s.Bold))
						ui.Spacer()
						ui.Show(connTesting, func() {
							ui.Row().Style(s.Gap(space2), s.Align(s.Center)).Children(func() {
								ui.Spinner().Style(s.Width(14), s.Height(14))
								ui.Text(tr("探测中…")).Style(hintStyle)
							})
						})
						ui.Show(connRan, func() {
							ui.Dynamic(func() {
								rep := connReport.Get()
								tone := s.Palette.Success
								if rep.Error != "" || !rep.OK {
									tone = s.Palette.Danger
								}
								ui.Text(connectivitySummaryText(rep)).Style(
									s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.TextColor(tone), s.NoWrap(true),
								).Tooltip(connectivitySummaryTooltip(rep))
								ui.Button(func() string {
									if connDetailOpen.Get() {
										return tr("收起详情")
									}
									return tr("查看详情")
								}).Style(ghostBtn).Tooltip(tr("展开或收起上次连通性测试的地址明细")).OnClick(func() {
									connDetailOpen.Set(!connDetailOpen.Peek())
								})
							})
						})
						ui.Button(tr("测试连通性")).Label(tr("测试连通性")).Tooltip(tr("逐个探测发现地址的 TCP 端口连通性")).Style(secondaryBtn).Disabled(connTesting).OnClick(testConnectivity)
					})
					ui.Column().Style(s.Gap(space1)).Children(func() {
						ui.Text(tr("bootstrap.servers（Broker 直连）")).Style(fieldLabelStyle)
						ui.TextInput(bootstrap).Placeholder("10.0.0.1:9092,10.0.0.2:9092").Label("bootstrap.servers")
					})
					ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
						ui.Switch(zkEnabled, tr("ZooKeeper 发现"))
						ui.Text(tr("可与直连并用")).Style(hintStyle)
					})
					ui.Show(zkEnabled, func() {
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.Text("ZooKeeper hosts *").Style(fieldLabelStyle)
							ui.TextInput(zkHosts).Placeholder("zk1:2181,zk2:2181,zk3:2181").Label("ZooKeeper hosts")
						})
						ui.Row().Style(s.Gap(space3), s.Align(s.Start)).Children(func() {
							ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
								ui.Text(tr("chroot 路径")).Style(fieldLabelStyle)
								ui.TextInput(zkChroot).Placeholder(tr("/（根路径，默认），或 /kafka")).Label(tr("chroot 路径")).Tooltip(tr("读取 <chroot>/brokers/ids/* 的 endpoints/host:port，按安全协议匹配 listener 后拼出 bootstrap.servers。"))
							})
							ui.Column().Style(s.Width(150), s.Gap(space1)).Children(func() {
								ui.Text(tr("会话超时（毫秒）")).Style(fieldLabelStyle)
								ui.TextInput(zkTimeout).Placeholder("10000").Label(tr("ZooKeeper 超时"))
							})
						})
						ui.Text(func() string {
							c := kafka.NormalizeChroot(zkChroot.Get())
							if c == "" {
								return tr("规范化 chroot：/（根路径）→ 读取 /brokers/ids/*")
							}
							return tr("规范化 chroot：") + c + tr(" → 读取 ") + c + "/brokers/ids/*"
						}).Style(hintStyle)
					})
					ui.Show(func() bool { return connRan.Get() && connDetailOpen.Get() }, func() {
						ui.Dynamic(func() {
							rep := connReport.Get()
							ui.Column().Style(
								s.Gap(space1), s.Padding(space2), s.Radius(radiusMd),
								s.Background(s.Palette.Background), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
							).Children(func() {
								if rep.Error != "" {
									ui.Text(tr("✗ 连通性测试失败：")+rep.Error).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.TextColor(s.Palette.Danger))
									return
								}
								reachable := 0
								for _, r := range rep.Results {
									if r.OK {
										reachable++
									}
								}
								targetLabel := tr("Bootstrap 地址")
								switch rep.Mode {
								case kafka.DiscoveryZooKeeper:
									targetLabel = tr("ZooKeeper 节点")
								case kafka.ConnectivityModeBoth:
									targetLabel = tr("发现地址（Bootstrap + ZooKeeper）")
								}
								tone := s.Palette.Success
								mark := "✓ "
								summary := fmt.Sprintf(tr("%s：%d/%d 个可连通，耗时 %d ms"), targetLabel, reachable, len(rep.Results), rep.ElapsedMs)
								if !rep.OK {
									tone = s.Palette.Danger
									mark = "✗ "
									if reachable > 0 {
										summary = fmt.Sprintf(tr("%s：仅 %d/%d 个可连通（其余不可达），耗时 %d ms"), targetLabel, reachable, len(rep.Results), rep.ElapsedMs)
									} else {
										summary = fmt.Sprintf(tr("%s：全部不可达（0/%d），耗时 %d ms"), targetLabel, len(rep.Results), rep.ElapsedMs)
									}
								}
								ui.Text(mark+summary).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.TextColor(tone))
								for _, r := range rep.Results {
									rTone := s.Palette.Success
									rMark := "✓"
									detail := fmt.Sprintf("%d ms", r.LatencyMs)
									if !r.OK {
										rTone = s.Palette.Danger
										rMark = "✗"
										detail = r.Error
									}
									ui.Row().Style(s.Gap(space2), s.Align(s.Center)).Children(func() {
										ui.Text(rMark).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.TextColor(rTone))
										ui.Text(r.Address).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.NoWrap(true))
										ui.Spacer()
										ui.Text(detail).Style(s.FontSize(fs(fontBody)), s.TextColor(rTone), s.SingleLine(true)).Tooltip(detail)
									})
								}
								ui.Text(tr("仅 TCP 端口探测")).Style(hintStyle).Tooltip(tr("仅探测 TCP 端口连通性（网络 / 端口 / 防火墙），不校验 SASL、TLS 或 Kafka 协议握手。"))
							})
						})
					})
				})

				// -- Security.
				ui.Column().Style(cardCol).Children(func() {
					ui.Text(tr("传输与认证")).Style(s.FontWeight(s.Bold))
					field(tr("安全协议"), tr("支持 PLAINTEXT、SASL_PLAINTEXT、SASL_SSL（PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512）。"), func() {
						ui.SelectNamed(security, securityProtocols, securityLabel).Label(tr("安全协议")).Style(s.Width(320))
					})
					ui.Show(func() bool { return security.Get() != kafka.SecurityPlaintext }, func() {
						ui.Row().Style(s.Gap(space3), s.Align(s.Start)).Children(func() {
							ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
								ui.Text(tr("SASL 用户名 *")).Style(fieldLabelStyle)
								ui.TextInput(username).Label(tr("SASL 用户名"))
							})
							ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
								ui.Text(tr("SASL 密码 *")).Style(fieldLabelStyle)
								ui.TextInput(password).Password(true).Label(tr("SASL 密码"))
							})
						})
						ui.Row().Style(s.Gap(space3), s.Align(s.End), s.Wrap(true)).Children(func() {
							ui.Column().Style(s.Gap(space1)).Children(func() {
								ui.Text(tr("SASL 机制")).Style(fieldLabelStyle)
								ui.SelectNamed(mechanism, saslMechanisms, mechanismLabel).Label(tr("SASL 机制")).Style(s.Width(220))
							})
							ui.Text(tr("PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512")).Style(hintStyle).Tooltip(tr("支持 PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512；JAAS LoginModule 会自动映射机制。"))
						})
						ui.Show(func() bool { return security.Get() == kafka.SecuritySASLSSL }, func() {
							ui.Switch(tlsSkip, tr("跳过 TLS 证书校验（仅用于自签名/测试集群）"))
						})
					})
					// JAAS config (jaas.conf) helper, collapsed by default
					// to keep the form compact. It stays available under
					// PLAINTEXT too: Kafka's PLAINTEXT does no SASL, so
					// applying a JAAS config switches the protocol to
					// SASL_PLAINTEXT.
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						ui.Button(func() string {
							if jaasOpen.Get() {
								return tr("▾ JAAS 配置（jaas.conf）")
							}
							return tr("▸ JAAS 配置（jaas.conf）")
						}).Style(secondaryBtn).OnClick(func() { jaasOpen.Set(!jaasOpen.Peek()) })
						ui.Text(func() string {
							if security.Get() == kafka.SecurityPlaintext {
								return tr("PLAINTEXT 不进行 SASL 认证")
							}
							return tr("可选 · 自动识别机制与凭据")
						}).Style(hintStyle).Tooltip(func() string {
							if security.Get() == kafka.SecurityPlaintext {
								return tr("粘贴或导入 jaas.conf 后会自动切换为 SASL_PLAINTEXT")
							}
							return tr("粘贴或导入 jaas.conf，自动识别机制与用户名/密码")
						})
					})
					ui.Show(jaasOpen, func() {
						ui.Column().Style(s.Gap(space1)).Children(func() {
							ui.TextArea(jaasText).Placeholder("KafkaClient {\n  org.apache.kafka.common.security.plain.PlainLoginModule required\n  username=\"admin\"\n  password=\"secret\";\n};").Lines(4, 10).Label(tr("JAAS 配置")).Style(s.Width(s.Fill))
							ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
								ui.Button(tr("解析并填充")).Style(secondaryBtn).OnClick(func() { applyJAAS(jaasText.Peek()) })
								ui.Button(tr("从文件导入…")).Style(secondaryBtn).OnClick(func() {
									go func() {
										paths, err := mygo.Dialog.Open(mygo.OpenDialogOptions{
											Title:   tr("选择 jaas.conf 文件"),
											Filters: []mygo.FileFilter{{Name: tr("JAAS 配置"), Extensions: []string{"conf", "jaas", "txt"}}, {Name: tr("所有文件"), Extensions: []string{"*"}}},
										})
										if err != nil || len(paths) == 0 {
											return
										}
										data, rerr := readFileLimited(paths[0], 1<<20)
										c.Post(func() {
											if rerr != nil {
												jaasErr.Set(tr("读取文件失败：") + rerr.Error())
												jaasNotice.Set("")
												return
											}
											jaasText.Set(string(data))
											applyJAAS(string(data))
										})
									}()
								})
								ui.Text(jaasNotice).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Success))
							})
							errorBanner(func() string { return jaasErr.Get() })
						})
					})
				})

				// -- ksqlDB integration (optional).
				ui.Column().Style(cardCol).Children(func() {
					ui.Text(tr("ksqlDB 集成（可选）")).Style(s.FontWeight(s.Bold)).Tooltip(tr("配置 ksqlDB REST 端点后，可在左侧连接树的 ksqlDB 节点中浏览 Streams / Tables / Queries / Topics、查看详情、执行 SQL 并查看实时结果与历史日志。留空则不启用。"))
					field("ksqlDB URL", tr("例如 http://localhost:8088 或 https://ksqldb.example.com:8088；支持 HTTP Basic 认证与自签名 TLS。"), func() {
						ui.TextInput(ksqlURL).Placeholder("http://localhost:8088").Label("ksqlDB URL").Style(s.Width(s.Fill))
					})
					ui.Row().Style(s.Gap(space3), s.Align(s.Start), s.Wrap(true)).Children(func() {
						ui.Column().Style(s.Grow(1), s.MinWidth(160), s.Gap(space1)).Children(func() {
							ui.Text(tr("ksqlDB 用户名（可选）")).Style(fieldLabelStyle)
							ui.TextInput(ksqlUser).Label(tr("ksqlDB 用户名"))
						})
						ui.Column().Style(s.Grow(1), s.MinWidth(160), s.Gap(space1)).Children(func() {
							ui.Text(tr("ksqlDB 密码（可选）")).Style(fieldLabelStyle)
							ui.TextInput(ksqlPass).Password(true).Label(tr("ksqlDB 密码"))
						})
					})
					ui.Switch(ksqlSkip, tr("跳过 ksqlDB TLS 证书校验（仅用于自签名 / 测试环境）"))
				})

				// -- ExtraProperties.
				ui.Column().Style(cardCol).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
						ui.Text(tr("扩展属性（ExtraProperties）")).Style(s.FontWeight(s.Bold))
						ui.Spacer()
						ui.Switch(jsonMode, tr("JSON 批量编辑"))
					})
					ui.Text(tr("按顺序应用 · 每行可单独启用")).Style(hintStyle).Tooltip(tr("合并优先级（低→高）：默认基线 → 扩展属性 → 表单字段 → 显式 client.id。"))

					ui.Show(func() bool { return !jsonMode.Get() }, func() {
						ui.Show(func() bool { return len(rows.Get()) == 0 }, func() {
							ui.Text(tr("还没有扩展属性。点击“＋ 新增属性”或从预设模板插入。")).Style(hintStyle)
						})
						ui.For(rows, func(r *extraRow) int { return r.ID }, func(r *extraRow) {
							ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
								ui.Switch(r.Enabled, "").Label(tr("启用该属性"))
								ui.TextInput(r.Key).Placeholder(tr("Key，如 fetch.max.bytes")).Label(tr("属性 Key")).Style(s.Width(210))
								ui.TextInput(r.Value).Placeholder("Value").Label(tr("属性 Value")).Style(s.Grow(1))
								ui.TextInput(r.Note).Placeholder(tr("备注（可选）")).Label(tr("属性备注")).Style(s.Width(120))
								ui.Button("↑").Label(tr("上移属性")).Tooltip(tr("上移")).Style(iconBtn).
									Disabled(func() bool { return firstRowID(rows.Get()) == r.ID }).
									OnClick(func() { moveRow(rows, r.ID, -1) })
								ui.Button("↓").Label(tr("下移属性")).Tooltip(tr("下移")).Style(iconBtn).
									Disabled(func() bool { return lastRowID(rows.Get()) == r.ID }).
									OnClick(func() { moveRow(rows, r.ID, 1) })
								ui.Button(tr("删除")).Label(tr("删除属性")).Style(dangerBtn).OnClick(func() { deleteRow(rows, r.ID) })
							})
						})
						ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
							ui.Button(tr("＋ 新增属性")).Style(secondaryBtn).OnClick(addRow)
							ui.Text(tr("预设：")).Style(hintStyle)
							ui.SelectNamed(presetID, func() []string {
								out := make([]string, 0)
								for _, pr := range kafka.Presets() {
									out = append(out, pr.ID)
								}
								return out
							}, func(id string) string {
								for _, pr := range kafka.Presets() {
									if pr.ID == id {
										return pr.Name
									}
								}
								return id
							}).Label(tr("属性预设")).Style(s.Width(190))
							ui.Button(tr("插入预设")).Style(secondaryBtn).OnClick(func() {
								for _, pr := range kafka.Presets() {
									if pr.ID == presetID.Peek() {
										mergePreset(pr)
										break
									}
								}
							})
						})
						ui.Dynamic(func() {
							for _, pr := range kafka.Presets() {
								if pr.ID == presetID.Get() {
									ui.Text(pr.Description).Style(hintStyle)
								}
							}
						})
					})

					ui.Show(jsonMode, func() {
						ui.TextArea(jsonText).Placeholder(`{"request.timeout.ms":"30000","fetch.max.bytes":"10485760"}`).
							Lines(5, 12).Label(tr("扩展属性 JSON")).Style(s.Width(s.Fill))
						ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
							ui.Button(tr("应用 JSON 到列表")).Style(secondaryBtn).OnClick(func() {
								items, err := kafka.ParseExtraPropertiesJSON(jsonText.Peek())
								if err != nil {
									jsonErr.Set(err.Error())
									return
								}
								jsonErr.Set("")
								rebuildRows(items)
								c.Toast(fmt.Sprintf(tr("已应用 %d 条扩展属性"), len(items)))
							})
							ui.Button(tr("从列表重新生成")).Style(secondaryBtn).OnClick(func() {
								items := make([]kafka.ExtraPropItem, 0)
								for _, r := range rows.Peek() {
									items = append(items, kafka.ExtraPropItem{
										Key: r.Key.Peek(), Value: r.Value.Peek(), Enabled: r.Enabled.Peek(), Note: r.Note.Peek(),
									})
								}
								jsonText.Set(kafka.FormatExtraPropertiesJSON(items))
								jsonErr.Set("")
							})
							ui.Text(tr("JSON 对象或 ExtraPropItem 数组")).Style(hintStyle).Tooltip(tr("支持 JSON 对象（{\"key\":\"value\"}）或 ExtraPropItem 数组。"))
						})
						errorBanner(func() string { return jsonErr.Get() })
					})
				})

				// -- Effective config preview.
				ui.Column().Style(cardCol).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
						ui.Text(tr("生效配置预览（Effective Config Preview）")).Style(s.FontWeight(s.Bold))
						ui.Spacer()
						ui.Text(tr("密码自动脱敏")).Style(hintStyle)
						ui.Button(tr("复制 JSON")).Style(secondaryBtn).OnClick(func() {
							c.WriteClipboard(buildProfile().Effective("").JSON())
							c.Toast(tr("已复制生效配置 JSON（密码已脱敏）"))
						})
					})
					ui.Dynamic(func() {
						pv := preview.Get()
						ui.Column().Style(s.Gap(space1)).Children(func() {
							for _, e := range pv.entries {
								ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
									ui.Text(e.Key).Style(s.Width(210), s.NoShrink(true), s.FontSize(fs(fontBody)))
									val := e.Value
									if val == "" {
										val = tr("(空)")
									}
									ui.Text(val).Style(s.Grow(1), s.FontSize(fs(fontBody)), s.SingleLine(true), muted)
									pill(string(e.Source), sourceTone(e.Source))
								})
							}
							if pv.fromExtra {
								ui.Text(tr("client.id 当前由扩展属性覆盖（") + pv.clientID + "）。").Style(hintStyle)
							}
							if len(pv.unmapped) > 0 {
								ui.Text(tr("未映射：") + strings.Join(pv.unmapped, ", ")).Style(hintStyle).Tooltip(tr("以下扩展属性当前客户端没有直接映射，会保留在配置与导出中但不会传递给 franz-go。"))
							}
							for _, pr := range pv.problems {
								tone := s.Palette.Danger
								if strings.Contains(pr, "后者将覆盖前者") {
									tone = s.Palette.Warning
								}
								ui.Text("• "+pr).Style(s.FontSize(fs(fontBody)), s.TextColor(tone))
							}
						})
					})
				})

				// -- Test connection.
				ui.Column().Style(cardCol).Children(func() {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
						ui.Text(tr("连接测试")).Style(s.FontWeight(s.Bold))
						ui.Spacer()
						ui.Show(testing, func() {
							ui.Row().Style(s.Gap(space2), s.Align(s.Center)).Children(func() {
								ui.Spinner().Style(s.Width(16), s.Height(16))
								ui.Text(tr("测试中…")).Style(hintStyle)
							})
						})
						ui.Button(tr("测试连接")).Style(secondaryBtn).Disabled(testing).OnClick(testConn)
					})
					ui.Show(testRan, func() {
						ui.Dynamic(func() {
							ok := testOK.Get()
							summary := testSummary.Get()
							steps := testSteps.Get()
							ui.Column().Style(s.Gap(space2)).Children(func() {
								tone := s.Palette.Danger
								mark := "✗ "
								if ok {
									tone = s.Palette.Success
									mark = "✓ "
								}
								ui.Text(mark+summary).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.TextColor(tone))
								for _, step := range steps {
									stepTone := s.Palette.Success
									stepMark := "✓"
									if step.Status == "warning" {
										stepTone = s.Palette.Warning
										stepMark = "!"
									} else if step.Status != "ok" {
										stepTone = s.Palette.Danger
										stepMark = "✗"
									}
									ui.Column().Style(s.Gap(space0), s.Padding(space2, space2), s.Radius(radiusMd), s.Background(s.Palette.Background)).Children(func() {
										ui.Row().Style(s.Gap(space2), s.Align(s.Center)).Children(func() {
											ui.Text(stepMark).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.TextColor(stepTone))
											ui.Text(step.Name).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium))
											ui.Spacer()
											ui.Text(fmt.Sprintf("%d ms", step.DurationMs)).Style(hintStyle)
										})
										ui.Text(step.Detail).Style(s.FontSize(fs(fontBody)), muted)
									})
								}
							})
						})
					})
				})
			})

			// Footer.
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(space3, space4),
				s.BorderWidth(1, 0, 0, 0), s.BorderColor(s.Palette.Border)).Children(func() {
				ui.Dynamic(func() {
					if msg := formErr.Get(); msg != "" {
						ui.Text(msg).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Danger), s.SingleLine(true)).Tooltip(msg)
						return
					}
					if testing.Get() || connTesting.Get() {
						ui.Text(tr("正在测试连接…")).Style(hintStyle, s.SingleLine(true))
						return
					}
					if testRan.Get() {
						summary := testSummary.Get()
						tone := s.Palette.Success
						if !testOK.Get() {
							tone = s.Palette.Danger
						}
						ui.Text(summary).Style(hintStyle, s.TextColor(tone), s.SingleLine(true), s.MaxWidth(520)).Tooltip(summary)
						return
					}
					if connRan.Get() {
						rep := connReport.Get()
						tone := s.Palette.Success
						if rep.Error != "" || !rep.OK {
							tone = s.Palette.Danger
						}
						ui.Text(connectivitySummaryText(rep)).Style(hintStyle, s.TextColor(tone), s.SingleLine(true)).Tooltip(connectivitySummaryTooltip(rep))
						return
					}
					ui.Text(tr("保存后配置写入本地；密码单独存入凭据文件")).Style(hintStyle, s.SingleLine(true)).Tooltip(tr("保存后可在左侧双击连接行或通过 ⋯ / 右键菜单连接；密码将单独保存到 0600 权限的凭据文件。"))
				})
				ui.Spacer()
				ui.Button(tr("取消")).Style(secondaryBtn).OnClick(closeDialog)
				if existing {
					ui.Button(tr("保存并重连")).Label(tr("保存并重连")).Style(secondaryBtn).Disabled(testing).OnClick(func() { save(true) })
				}
				ui.PrimaryButton(tr("保存连接")).Style(smallBtn).Disabled(testing).OnClick(func() { save(false) })
			})
		})
	})
}

// connectivityReachable counts reachable and total probed endpoints.
func connectivityReachable(rep kafka.ConnectivityReport) (ok, total int) {
	total = len(rep.Results)
	for _, r := range rep.Results {
		if r.OK {
			ok++
		}
	}
	return ok, total
}

// connectivitySummaryText renders the compact one-line result shown beside
// the test button and in the footer, for example "TCP OK · 12ms".
func connectivitySummaryText(rep kafka.ConnectivityReport) string {
	if rep.Error != "" {
		return tr("TCP 失败")
	}
	ok, total := connectivityReachable(rep)
	switch {
	case rep.OK:
		return fmt.Sprintf(tr("TCP OK · %dms"), rep.ElapsedMs)
	case total > 0 && ok > 0:
		return fmt.Sprintf(tr("TCP %d/%d · %dms"), ok, total, rep.ElapsedMs)
	case total > 0:
		return fmt.Sprintf(tr("TCP FAIL · %dms"), rep.ElapsedMs)
	default:
		return tr("TCP 失败")
	}
}

// connectivitySummaryTooltip explains a persisted connectivity summary and
// lists each probed address's outcome.
func connectivitySummaryTooltip(rep kafka.ConnectivityReport) string {
	if rep.Error != "" {
		return tr("连通性测试失败：") + rep.Error
	}
	ok, total := connectivityReachable(rep)
	lines := []string{fmt.Sprintf(tr("TCP 端口探测：%d/%d 个地址可达，耗时 %d ms"), ok, total, rep.ElapsedMs)}
	for _, r := range rep.Results {
		if r.OK {
			lines = append(lines, fmt.Sprintf("✓ %s · %d ms", r.Address, r.LatencyMs))
		} else {
			lines = append(lines, fmt.Sprintf("✗ %s · %s", r.Address, r.Error))
		}
	}
	lines = append(lines, tr("仅 TCP 端口连通性测试，不校验 SASL、TLS 或 Kafka 协议握手；密码单独保存到 0600 权限的凭据文件。"))
	return strings.Join(lines, "\n")
}

func sourceTone(src kafka.EffectiveSource) string {
	switch src {
	case kafka.SourceExtra:
		return "accent"
	case kafka.SourceForm:
		return "success"
	case kafka.SourceClientID:
		return "warning"
	default:
		return ""
	}
}

func firstRowID(list []*extraRow) int {
	if len(list) == 0 {
		return 0
	}
	return list[0].ID
}

func lastRowID(list []*extraRow) int {
	if len(list) == 0 {
		return 0
	}
	return list[len(list)-1].ID
}

func rowIndex(list []*extraRow, id int) int {
	for i, r := range list {
		if r.ID == id {
			return i
		}
	}
	return -1
}

func moveRow(rows *ui.Signal[[]*extraRow], id, delta int) {
	list := append([]*extraRow(nil), rows.Peek()...)
	i := rowIndex(list, id)
	j := i + delta
	if i < 0 || j < 0 || j >= len(list) {
		return
	}
	list[i], list[j] = list[j], list[i]
	rows.Set(list)
}

func deleteRow(rows *ui.Signal[[]*extraRow], id int) {
	list := rows.Peek()
	out := make([]*extraRow, 0, len(list))
	for _, r := range list {
		if r.ID != id {
			out = append(out, r)
		}
	}
	rows.Set(out)
}
