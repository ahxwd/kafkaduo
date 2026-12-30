// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"errors"
	"fmt"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

var (
	aclResourceTypes = []string{kafka.ACLResourceTopic, kafka.ACLResourceGroup, kafka.ACLResourceCluster}
	aclPatterns      = []string{kafka.ACLPatternLiteral, kafka.ACLPatternPrefixed}
)

func aclResourceTypeLabel(v string) string {
	switch v {
	case kafka.ACLResourceTopic:
		return "Topic"
	case kafka.ACLResourceGroup:
		return "Group"
	case kafka.ACLResourceCluster:
		return "Cluster"
	case kafka.ACLResourceTxnID:
		return "Transactional ID"
	case kafka.ACLResourceDelegation:
		return "Delegation Token"
	default:
		return v
	}
}

func aclPatternLabel(v string) string {
	if v == kafka.ACLPatternPrefixed {
		return tr("Prefixed（前缀匹配）")
	}
	return tr("Literal（精确匹配）")
}

func aclOperationHeader(op string) string {
	switch op {
	case "read":
		return tr("读")
	case "write":
		return tr("写")
	case "describe":
		return tr("描述")
	case "create":
		return tr("创建")
	case "delete":
		return tr("删除")
	case "alter":
		return tr("修改")
	case "describe_configs":
		return tr("读配置")
	case "alter_configs":
		return tr("改配置")
	case "all":
		return tr("全部")
	default:
		return op
	}
}

// aclPending is the payload of the production typed-confirmation dialog for
// granting or revoking read/write ACLs.
type aclPending struct {
	req       kafka.ACLRequest
	revoke    bool
	typedName string
}

func aclConfirmTarget(req kafka.ACLRequest) string {
	if req.ResourceType == kafka.ACLResourceCluster {
		return kafka.ACLClusterResourceName
	}
	if name := strings.TrimSpace(req.ResourceName); name != "" {
		return name
	}
	return req.Principal
}

// ACLView renders the visual ACL permission manager: a quick grant/revoke
// read-write form, a permission matrix (Principal / Host / Resource ×
// operations) and per-row one-click revocation. Writes go through the
// read-only guard and, on production profiles, typed confirmation.
func ACLView(st *state.AppState, tab state.WorkspaceTab) {
	c := ui.Current()
	profileID := tab.ProfileID
	var (
		acl *state.ACLData
		p   kafka.ClusterProfile
	)
	if profileID != "" {
		prof, ok := st.Profile(profileID)
		if !ok {
			ui.Box().Style(s.Grow(1), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
				ui.Text(tr("连接配置已被删除")).Style(hintStyle)
			})
			return
		}
		p = prof
		acl = st.Runtime(profileID).ACL
	} else {
		acl = st.ACLs()
		p, _ = st.ActiveProfileSnapshot()
	}
	readOnly := p.ReadOnly
	needTyped := p.RequiresTypedConfirm(kafka.WriteModifyACL)

	filter := ui.NewSignal("")
	principal := ui.NewSignal("")
	host := ui.NewSignal("*")
	resType := ui.NewSignal(kafka.ACLResourceTopic)
	resName := ui.NewSignal("")
	pattern := ui.NewSignal(kafka.ACLPatternLiteral)
	formErr := ui.NewSignal("")
	confirmACL := ui.NewSignal[*aclPending](nil)
	typed := ui.NewSignal("")
	ui.Watch(confirmACL.Get, func(pend, _ *aclPending) {
		if pend != nil {
			typed.Set("")
		}
	})

	matrix := ui.NewMemoFunc(func() []kafka.ACLMatrixRow {
		rows := kafka.BuildACLMatrix(acl.Bindings.Get())
		q := strings.ToLower(strings.TrimSpace(filter.Get()))
		if q == "" {
			return rows
		}
		terms := strings.Fields(q)
		out := make([]kafka.ACLMatrixRow, 0, len(rows))
		for _, row := range rows {
			hay := strings.ToLower(strings.Join([]string{
				row.Principal, row.Host, row.ResourceType, row.ResourceName, row.Pattern,
			}, "\n"))
			ok := true
			for _, term := range terms {
				if !strings.Contains(hay, term) {
					ok = false
					break
				}
			}
			if ok {
				out = append(out, row)
			}
		}
		return out
	}, nil)

	// buildFormRequest reads the quick grant form and validates it.
	buildFormRequest := func() (kafka.ACLRequest, error) {
		req := kafka.ACLRequest{
			Principal:    strings.TrimSpace(principal.Peek()),
			Host:         strings.TrimSpace(host.Peek()),
			ResourceType: resType.Peek(),
			ResourceName: strings.TrimSpace(resName.Peek()),
			Pattern:      pattern.Peek(),
			Permission:   kafka.ACLPermissionAllow,
			Operations:   append([]string(nil), state.ACLReadWriteOperations...),
		}
		if req.Principal == "" {
			return req, errors.New(tr("请填写 Principal（例如 alice 或 User:alice）"))
		}
		if req.ResourceType != kafka.ACLResourceCluster && req.ResourceName == "" {
			return req, errors.New(tr("请填写资源名称（Topic 或 Group 名称）"))
		}
		if req.ResourceType == kafka.ACLResourceCluster {
			req.ResourceName = kafka.ACLClusterResourceName
		}
		return req, nil
	}

	submit := func(req kafka.ACLRequest, revoke bool) {
		if readOnly {
			c.AddToast(ui.Toast{Title: tr("只读模式已开启"), Description: tr("只读连接禁止修改 ACL 权限"), Type: "error"})
			return
		}
		if needTyped {
			typed.Set("")
			confirmACL.Set(&aclPending{req: req, revoke: revoke, typedName: aclConfirmTarget(req)})
			return
		}
		if profileID != "" {
			if revoke {
				st.RevokeACLReadWriteFor(c, profileID, req.Principal, req.Host, req.ResourceType, req.ResourceName, req.Pattern)
			} else {
				st.GrantACLReadWriteFor(c, profileID, req.Principal, req.Host, req.ResourceType, req.ResourceName, req.Pattern)
			}
			return
		}
		if revoke {
			st.RevokeACLReadWrite(c, req.Principal, req.Host, req.ResourceType, req.ResourceName, req.Pattern)
		} else {
			st.GrantACLReadWrite(c, req.Principal, req.Host, req.ResourceType, req.ResourceName, req.Pattern)
		}
	}

	ui.Column().Style(fillCol).Children(func() {
		// Header bar.
		ui.Row().Style(topBar).Children(func() {
			ui.Icon(iconShield).Style(s.Width(16), s.Height(16), s.NoShrink(true))
			ui.Text(tr("ACL 权限管理")).Style(pageTitle, s.NoShrink(true))
			ui.Text(tr("权限矩阵")).Style(hintStyle, s.SingleLine(true)).Tooltip(tr("把 Kafka 的 Principal / Operation / Host 规则转成直观的权限矩阵，支持一键授予或撤销读写权限"))
			ui.Spacer()
			if readOnly {
				readOnlyBadge()
			}
			ui.TextInput(filter).Placeholder(tr("过滤 Principal / Host / 资源…")).Label(tr("过滤 ACL 权限")).Style(s.Width(230))
			ui.Button(tr("刷新")).Style(secondaryBtn).Disabled(func() bool { return acl.Loading.Get() }).OnClick(func() {
				if profileID != "" {
					st.LoadACLsFor(ui.Current(), profileID)
				} else {
					st.LoadACLs(ui.Current())
				}
			})
		})
		ui.Box().Style(s.Padding(0, space4, space3, space4), s.Gap(space3), s.Grow(1), s.MinHeight(0)).Children(func() {
			errorBanner(func() string { return acl.Err.Get() })
			ui.Dynamic(func() {
				notice := acl.Notice.Get()
				if notice == "" {
					return
				}
				ui.Box().Style(s.Width(s.Fill), s.Padding(space2, space3), s.Radius(radiusMd),
					s.Background(s.Palette.Success.Alpha(0.10)), s.BorderWidth(1), s.BorderColor(s.Palette.Success.Alpha(0.35))).Children(func() {
					ui.Text(notice).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Success))
				})
			})

			// Quick grant / revoke read-write card.
			ui.Column().Style(cardCol).Children(func() {
				ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
					ui.Text(tr("一键读写授权")).Style(cardTitle).Tooltip(tr("为指定 Principal 授予或撤销某个资源的读 / 写 / 描述权限"))
				})
				ui.Row().Style(s.Align(s.End), s.Gap(space2), s.Wrap(true)).Children(func() {
					ui.Column().Style(s.Width(190), s.Gap(space1)).Children(func() {
						ui.Text("Principal *").Style(fieldLabelStyle)
						ui.TextInput(principal).Placeholder(tr("alice 或 User:alice")).Label(tr("ACL Principal")).Style(s.Width(s.Fill))
					})
					ui.Column().Style(s.Width(120), s.Gap(space1)).Children(func() {
						ui.Text("Host").Style(fieldLabelStyle)
						ui.TextInput(host).Placeholder("*").Label(tr("ACL Host")).Style(s.Width(s.Fill))
					})
					ui.Column().Style(s.Width(120), s.Gap(space1)).Children(func() {
						ui.Text(tr("资源类型")).Style(fieldLabelStyle)
						ui.SelectNamed(resType, aclResourceTypes, aclResourceTypeLabel).Label(tr("ACL 资源类型")).Style(s.Width(s.Fill))
					})
					ui.Column().Style(s.Grow(1), s.MinWidth(170), s.Gap(space1)).Children(func() {
						ui.Text(tr("资源名称")).Style(fieldLabelStyle)
						ui.TextInput(resName).Placeholder(tr("Topic / Group 名称；Cluster 可留空")).Label(tr("ACL 资源名称")).Style(s.Width(s.Fill))
					})
					ui.Column().Style(s.Width(170), s.Gap(space1)).Children(func() {
						ui.Text(tr("匹配模式")).Style(fieldLabelStyle)
						ui.SelectNamed(pattern, aclPatterns, aclPatternLabel).Label(tr("ACL 匹配模式")).Style(s.Width(s.Fill))
					})
					ui.PrimaryButton(tr("授予读写权限")).Label(tr("授予读写权限")).Style(smallBtn).Disabled(func() bool {
						return readOnly || acl.Submitting.Get()
					}).Tooltip(tr("添加 Allow 的 read / write / describe 三条 ACL 规则")).OnClick(func() {
						req, err := buildFormRequest()
						if err != nil {
							formErr.Set(err.Error())
							return
						}
						formErr.Set("")
						submit(req, false)
					})
					ui.Button(tr("撤销读写权限")).Label(tr("撤销读写权限")).Style(dangerBtn).Disabled(func() bool {
						return readOnly || acl.Submitting.Get()
					}).Tooltip(tr("删除该 Principal 在该资源上 Allow 的 read / write / describe 规则")).OnClick(func() {
						req, err := buildFormRequest()
						if err != nil {
							formErr.Set(err.Error())
							return
						}
						formErr.Set("")
						submit(req, true)
					})
				})
				errorBanner(func() string { return formErr.Get() })
				ui.Text(tr("Principal 自动补全 User: · Host 空 = * · 撤销仅删 Allow")).Style(hintStyle).Tooltip(tr("Principal 未带前缀时会自动补全为 User:<name>；Host 留空按 * 处理；Cluster 资源固定使用 kafka-cluster。撤销仅删除 Allow 的读 / 写 / 描述规则，不影响 Deny 或其他操作。"))
			})

			// Permission matrix card.
			ui.Column().Style(s.Of(cardCol, s.Grow(1), s.MinHeight(0))).Children(func() {
				ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
					ui.Text(tr("权限矩阵")).Style(cardTitle)
					ui.Text(func() string {
						return fmt.Sprintf(tr("共 %d 行"), len(matrix.Get()))
					}).Style(hintStyle).Tooltip(tr("每行代表一个 Principal / Host / 资源组合，列表示 Kafka Operation"))
					ui.Spacer()
					ui.Row().Style(s.Align(s.Center), s.Gap(space1)).Children(func() {
						ui.Text("✓").Style(s.FontSize(fs(fontCaption)), s.FontWeight(s.Bold), s.TextColor(s.Palette.Success))
						ui.Text(tr("允许")).Style(tiny, muted)
						ui.Text("✗").Style(s.FontSize(fs(fontCaption)), s.FontWeight(s.Bold), s.TextColor(s.Palette.Danger))
						ui.Text(tr("拒绝")).Style(tiny, muted)
						ui.Text("·").Style(s.FontSize(fs(fontCaption)), s.TextColor(s.Palette.TextMuted))
						ui.Text(tr("未设置")).Style(tiny, muted)
					})
				})
				ui.Show(acl.Loading, func() {
					ui.Row().Style(s.Gap(space2), s.Align(s.Center), s.Padding(space2)).Children(func() {
						ui.Spinner().Style(s.Width(14), s.Height(14))
						ui.Text(tr("加载中…")).Style(hintStyle)
					})
				})
				ui.Show(func() bool { return !acl.Loading.Get() && len(acl.Bindings.Get()) == 0 }, func() {
					ui.Box().Style(s.Width(s.Fill), s.Padding(space4), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
						ui.Text(tr("暂无 ACL 规则")).Style(hintStyle).Tooltip(tr("可在上方一键授予读写权限，或确认集群已启用 Authorizer。"))
					})
				})
				ui.Dynamic(func() {
					rows := matrix.Get()
					submitting := acl.Submitting.Get()
					if len(rows) == 0 {
						return
					}
					cols := []ui.TableColumn{
						{Title: "Principal", Width: 150},
						{Title: "Host", Width: 96},
						{Title: tr("资源类型"), Width: 84},
						{Title: tr("资源名称"), Width: 0},
						{Title: tr("模式"), Width: 66},
					}
					for _, op := range kafka.ACLMatrixOperations {
						cols = append(cols, ui.TableColumn{Title: aclOperationHeader(op), Width: 42, Align: s.Center})
					}
					cols = append(cols, ui.TableColumn{Title: tr("操作"), Width: 92, Align: s.Center})
					ui.Box().Style(tableBox, s.Width(s.Fill), s.Grow(1), s.MinHeight(0)).Children(func() {
						tbl := ui.Table(func() []kafka.ACLMatrixRow { return rows }, func(row kafka.ACLMatrixRow) string {
							return row.Principal + "|" + row.Host + "|" + row.ResourceType + "|" + row.ResourceName + "|" + row.Pattern
						}, cols, func(row kafka.ACLMatrixRow, col int) {
							switch {
							case col < len(cols)-1-len(kafka.ACLMatrixOperations):
								switch col {
								case 0:
									ui.Text(row.Principal).Style(small, s.SingleLine(true)).Tooltip(row.Principal)
								case 1:
									ui.Text(row.Host).Style(small, s.NoWrap(true))
								case 2:
									ui.Text(aclResourceTypeLabel(row.ResourceType)).Style(small, s.NoWrap(true))
								case 3:
									ui.Text(row.ResourceName).Style(small, s.SingleLine(true)).Tooltip(row.ResourceName)
								case 4:
									ui.Text(row.Pattern).Style(tiny, muted, s.NoWrap(true))
								}
							case col == len(cols)-1:
								hasRW := row.Allow["read"] || row.Allow["write"] || row.Allow["describe"]
								ui.Button(tr("撤销读写")).Label(tr("撤销读写权限")).Style(ghostBtn).Disabled(readOnly || !hasRW || submitting).
									Tooltip(tr("删除该行 Principal 在资源上 Allow 的 read / write / describe 规则")).OnClick(func() {
									req := kafka.ACLRequest{
										Principal:    row.Principal,
										Host:         row.Host,
										ResourceType: row.ResourceType,
										ResourceName: row.ResourceName,
										Pattern:      row.Pattern,
										Permission:   kafka.ACLPermissionAllow,
										Operations:   append([]string(nil), state.ACLReadWriteOperations...),
									}
									submit(req, true)
								})
							default:
								op := kafka.ACLMatrixOperations[col-5]
								switch {
								case row.Allow[op]:
									ui.Text("✓").Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.TextColor(s.Palette.Success))
								case row.Deny[op]:
									ui.Text("✗").Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold), s.TextColor(s.Palette.Danger))
								default:
									ui.Text("·").Style(small, muted)
								}
							}
						}).RowHeight(30).Label(tr("ACL 权限矩阵")).Style(s.Grow(1), s.MinHeight(0))
						tbl.Rows.Selectable()
					})
				})
			})
		})
	})

	// Production typed-confirmation dialog for ACL writes.
	appDialogFor(confirmACL, st, func(pend *aclPending, panel ui.Element) {
		title := tr("确认添加 ACL 权限")
		if pend.revoke {
			title = tr("确认撤销 ACL 权限")
		}
		panel.Label(title)
		panel.Style(s.Width(520), s.Padding(space4), s.Gap(space3))
		ui.Text(title).Style(pageTitle)
		ui.Text(tr("写入 Broker · 请确认")).Style(hintStyle).Tooltip(tr("以下变更会立即写入 Broker；请确认 Principal、资源与操作后再继续。"))
		kvRow("Principal", kafka.NormalizePrincipal(pend.req.Principal))
		kvRow("Host", kafka.NormalizeACLHost(pend.req.Host))
		kvRow(tr("资源"), aclResourceTypeLabel(pend.req.ResourceType)+" · "+pend.req.ResourceName)
		kvRow(tr("匹配模式"), pend.req.Pattern)
		kvRow(tr("操作"), strings.Join(state.ACLReadWriteOperations, ", "))
		if needTyped {
			prodConfirmField(typed, tr("资源名"), pend.typedName)
		}
		ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
			ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { confirmACL.Set(nil) })
			btnLabel := tr("确认授予")
			btnStyle := s.Of(secondaryBtn)
			if pend.revoke {
				btnLabel = tr("确认撤销")
				btnStyle = primaryDanger
			}
			ui.Button(btnLabel).Label(btnLabel).Style(btnStyle).Disabled(func() bool {
				return needTyped && !typedConfirmOK(typed, pend.typedName)
			}).OnClick(func() {
				if needTyped && !typedConfirmOK(typed, pend.typedName) {
					return
				}
				req := pend.req
				revoke := pend.revoke
				confirmACL.Set(nil)
				if profileID != "" {
					if revoke {
						st.RevokeACLReadWriteFor(c, profileID, req.Principal, req.Host, req.ResourceType, req.ResourceName, req.Pattern)
					} else {
						st.GrantACLReadWriteFor(c, profileID, req.Principal, req.Host, req.ResourceType, req.ResourceName, req.Pattern)
					}
					return
				}
				if revoke {
					st.RevokeACLReadWrite(c, req.Principal, req.Host, req.ResourceType, req.ResourceName, req.Pattern)
				} else {
					st.GrantACLReadWrite(c, req.Principal, req.Host, req.ResourceType, req.ResourceName, req.Pattern)
				}
			})
		})
	})
}
