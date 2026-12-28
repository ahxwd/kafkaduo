// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	mygo "github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

// Batch connection governance lives in the right-hand workspace as a
// full-height page (not a modal dialog). It has six tabs: bulk property
// edits, batch rename, controlled-concurrency connectivity checks, read-only
// cross-connection topic config comparison, invalid connection cleanup and
// credential-free template export/import. All reactive values follow the
// MyGo Signal rules: bindings only read through Get, event handlers read with
// Peek, and background work posts its results back to the UI thread.

// governanceRequest opens the governance page on a given tab with a
// preselected set of connections.
type governanceRequest struct {
	Tab        string // "edit" | "rename" | "check" | "compare" | "cleanup" | "template"
	IDs        []string
	BaseFolder string
	Baseline   string
	Target     string
}

// templateImportRequest is a parsed template file waiting for a conflict
// strategy in the template tab's inline import preview.
type templateImportRequest struct {
	FileName   string
	Raw        []byte
	BaseFolder string
}

type governanceTabDef struct {
	Key   string
	Label string
	Desc  string
}

var governanceTabDefs = []governanceTabDef{
	{"edit", "属性修改", "批量调整环境标签、只读开关与 ZooKeeper 超时；高风险变更需二次确认。"},
	{"rename", "批量重命名", "按查找替换、前后缀或序号模板批量重命名连接，实时预览重名冲突。"},
	{"check", "连通性检测", "受控并发探测所选连接，可随时取消；完成摘要与失败明细回写通知中心。"},
	{"compare", "Topic 配置对比", "只读对比两个连接的 Topic 参数漂移，高亮差异项与单侧 Topic。"},
	{"cleanup", "无效连接清理", "扫描配置校验失败、文件夹非法或同文件夹重名的连接并批量清理。"},
	{"template", "模板导入导出", "按连接或文件夹导出/导入不含凭据的连接模板，支持冲突策略。"},
}

func governanceTabKnown(key string) bool {
	for _, def := range governanceTabDefs {
		if def.Key == key {
			return true
		}
	}
	return false
}

func governanceTabDesc(key string) string {
	for _, def := range governanceTabDefs {
		if def.Key == key {
			return tr(def.Desc)
		}
	}
	return ""
}

func openGovernance(st *state.AppState, req *governanceRequest) {
	if st == nil {
		return
	}
	if req == nil {
		req = &governanceRequest{}
	}
	if req.Tab == "" || !governanceTabKnown(req.Tab) {
		req.Tab = "edit"
	}
	if st.SettingsOpen != nil {
		st.SettingsOpen.Set(false)
	}
	shellFor(st).governance.Set(req)
	if st.GovernanceOpen != nil {
		st.GovernanceOpen.Set(true)
	}
}

func profileIDs(profiles []kafka.ClusterProfile) []string {
	out := make([]string, 0, len(profiles))
	for _, p := range profiles {
		out = append(out, p.ID)
	}
	return out
}

func profileMatchesQuery(p kafka.ClusterProfile, q string) bool {
	if q == "" {
		return true
	}
	hay := strings.ToLower(strings.Join([]string{
		p.Name, p.Folder, p.BootstrapServers, p.ZKHosts, p.ClientID, p.KSQLDBURL,
	}, "\n"))
	return strings.Contains(hay, q)
}

func summarizeProfileNames(profiles []kafka.ClusterProfile, max int) string {
	names := make([]string, 0, len(profiles))
	for _, p := range profiles {
		names = append(names, p.Name)
	}
	if max > 0 && len(names) > max {
		return strings.Join(names[:max], "、") + fmt.Sprintf(tr("… 等共 %d 个"), len(names))
	}
	return strings.Join(names, "、")
}

func selectedIDsFor(st *state.AppState, selection *ui.Signal[map[string]bool]) []string {
	sel := selection.Peek()
	var ids []string
	for _, p := range st.Profiles.Peek() {
		if sel[p.ID] {
			ids = append(ids, p.ID)
		}
	}
	return ids
}

// batchCheckNotice formats the notification-center entry written when a
// batch connectivity sweep completes: summary plus up to five failure
// details with reasons.
func batchCheckNotice(p state.ConnCheckProgress, results []state.ConnCheckResult) (title, detail, kind string) {
	title = tr("批量连通性检测完成")
	kind = "success"
	if p.Canceled {
		title = tr("批量连通性检测已取消")
		kind = "warning"
	}
	if p.Failed > 0 {
		title = tr("批量连通性检测完成（有失败）")
		kind = "error"
	}
	parts := []string{fmt.Sprintf(tr("共 %d 个，正常 %d，失败 %d"), p.Total, p.OKCount, p.Failed)}
	var fails []string
	for _, r := range results {
		if r.OK {
			continue
		}
		name := r.Name
		if name == "" {
			name = r.ProfileID
		}
		msg := r.Error
		if msg == "" {
			msg = tr("未知错误")
		}
		if rs := []rune(msg); len(rs) > 80 {
			msg = string(rs[:79]) + "…"
		}
		fails = append(fails, name+"："+msg)
	}
	if len(fails) > 0 {
		if len(fails) > 5 {
			parts = append(parts, tr("失败明细：")+strings.Join(fails[:5], "；")+fmt.Sprintf(tr("；… 另有 %d 个失败"), len(fails)-5))
		} else {
			parts = append(parts, tr("失败明细：")+strings.Join(fails, "；"))
		}
	} else if p.Canceled {
		parts = append(parts, tr("已取消未完成部分"))
	}
	return title, strings.Join(parts, "。"), kind
}

// readTemplateFile loads a template file with the same size cap the storage
// layer enforces, so a huge selection cannot spike memory.
func readTemplateFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, storage.MaxTemplateBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > storage.MaxTemplateBytes {
		return nil, fmt.Errorf(tr("模板文件超过大小上限（%d MiB）"), storage.MaxTemplateBytes/(1<<20))
	}
	return data, nil
}

// exportTemplates writes the given connections as a credential-free template
// document through the native save dialog. Export runs off the UI thread and
// reports its outcome with a toast and the debug log.
func exportTemplates(st *state.AppState, c *ui.Context, ids []string, defaultBase string) {
	if st == nil || c == nil {
		return
	}
	idSet := make(map[string]bool, len(ids))
	for _, id := range ids {
		idSet[id] = true
	}
	var profiles []kafka.ClusterProfile
	for _, p := range st.Profiles.Peek() {
		if idSet[p.ID] {
			profiles = append(profiles, p)
		}
	}
	if len(profiles) == 0 {
		c.Toast(tr("请先选择要导出的连接"))
		return
	}
	raw, err := st.ExportTemplateBundle(profiles)
	if err != nil {
		c.AddToast(ui.Toast{Title: tr("导出连接模板失败"), Description: err.Error(), Type: "error"})
		return
	}
	if defaultBase == "" {
		defaultBase = "kafkaduo-template"
	}
	defaultPath := fmt.Sprintf("%s-%s.json", defaultBase, time.Now().Format("20060102-150405"))
	count := len(profiles)
	go func() {
		path, derr := mygo.Dialog.Save(mygo.SaveDialogOptions{
			Title:       tr("导出连接模板"),
			DefaultPath: defaultPath,
			Filters: []mygo.FileFilter{
				{Name: tr("JSON 模板"), Extensions: []string{"json"}},
				{Name: tr("所有文件"), Extensions: []string{"*"}},
			},
		})
		if derr != nil || path == "" {
			return
		}
		if werr := writePrivateFile(path, raw); werr != nil {
			c.Post(func() {
				c.AddToast(ui.Toast{Title: tr("写入模板文件失败"), Description: werr.Error(), Type: "error"})
			})
			return
		}
		st.Debugf("template", tr("已导出连接模板：%d 个连接 → %s"), count, path)
		c.Post(func() {
			c.Toast(fmt.Sprintf(tr("已导出 %d 个连接模板（不含凭据）到 %s"), count, path))
		})
	}()
}

// pickTemplateImport opens a template file and hands it to the governance
// page's inline template preview. Validation (including corrupt templates)
// happens inside the preview so errors stay in the page instead of blocking
// the UI.
func pickTemplateImport(st *state.AppState, c *ui.Context, baseFolder string) {
	if st == nil || c == nil {
		return
	}
	go func() {
		paths, derr := mygo.Dialog.Open(mygo.OpenDialogOptions{
			Title: tr("导入连接模板"),
			Filters: []mygo.FileFilter{
				{Name: tr("JSON 模板"), Extensions: []string{"json"}},
				{Name: tr("所有文件"), Extensions: []string{"*"}},
			},
		})
		if derr != nil || len(paths) == 0 {
			return
		}
		path := paths[0]
		raw, rerr := readTemplateFile(path)
		if rerr != nil {
			c.Post(func() {
				c.AddToast(ui.Toast{Title: tr("读取模板文件失败"), Description: rerr.Error(), Type: "error"})
			})
			return
		}
		name := filepath.Base(path)
		c.Post(func() {
			shellFor(st).importTpl.Set(&templateImportRequest{FileName: name, Raw: raw, BaseFolder: baseFolder})
			openGovernance(st, &governanceRequest{Tab: "template", BaseFolder: baseFolder})
		})
	}()
}

// governancePage is the full-height right-hand workspace page.
func governancePage(st *state.AppState) {
	if st == nil {
		return
	}
	sh := shellFor(st)
	req := sh.governance.Peek()
	if req == nil {
		req = &governanceRequest{}
	}
	initialTab := req.Tab
	if !governanceTabKnown(initialTab) {
		initialTab = "edit"
	}
	tab := ui.NewSignal(initialTab)
	selInit := map[string]bool{}
	for _, id := range req.IDs {
		selInit[id] = true
	}
	selection := ui.NewSignalFunc(selInit, maps.Equal)
	selFilter := ui.NewSignal("")
	baseFolder := ui.NewSignal(req.BaseFolder)
	baselineInit := req.Baseline
	targetInit := req.Target
	profilesInit := st.Profiles.Peek()
	if baselineInit == "" && len(profilesInit) > 0 {
		baselineInit = profilesInit[0].ID
	}
	if (targetInit == "" || targetInit == baselineInit) && len(profilesInit) > 0 {
		targetInit = ""
		for _, p := range profilesInit {
			if p.ID != baselineInit {
				targetInit = p.ID
				break
			}
		}
	}
	compareBaseline := ui.NewSignal(baselineInit)
	compareTarget := ui.NewSignal(targetInit)
	ui.Watch(sh.governance.Get, func(next, prev *governanceRequest) {
		if next == nil || next == prev {
			return
		}
		if governanceTabKnown(next.Tab) {
			tab.Set(next.Tab)
		}
		sel := map[string]bool{}
		for _, id := range next.IDs {
			sel[id] = true
		}
		selection.Set(sel)
		baseFolder.Set(next.BaseFolder)
		if next.Baseline != "" {
			compareBaseline.Set(next.Baseline)
		}
		compareTarget.Set(next.Target)
	})

	c := ui.Current()
	selectedIDs := func() []string { return selectedIDsFor(st, selection) }
	closePage := func() { st.GovernanceOpen.Set(false) }

	ui.Column().Style(fillCol, s.Background(s.Palette.Background)).Label(tr("批量连接治理页")).Children(func() {
		// ---- Header ----
		ui.Row().Style(
			s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(space3, space4),
			s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border), s.NoShrink(true),
		).Children(func() {
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Grow(1), s.MinWidth(0)).Children(func() {
				ui.Text(tr("批量连接治理")).Style(pageTitle)
				ui.Dynamic(func() {
					ui.Text(fmt.Sprintf(tr("已选 %d / %d"), len(selection.Get()), len(st.Profiles.Get()))).Style(hintStyle, s.NoWrap(true))
				})
			})
			ui.Button(tr("关闭")).Label(tr("关闭批量连接治理")).Tooltip(tr("关闭批量连接治理")).Style(ghostBtn).OnClick(closePage)
		})

		// ---- Tabs ----
		ui.Row().Style(
			s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1), s.Padding(space2, space4),
			s.Background(s.Palette.Surface), s.BorderWidth(0, 0, 1, 0), s.BorderColor(s.Palette.Border),
			s.NoShrink(true),
		).Children(func() {
			for _, def := range governanceTabDefs {
				key, label := def.Key, def.Label
				ui.Row().Style(
					s.Padding(space1, space3), s.Radius(radiusMd), s.Cursor(s.CursorPointer),
					s.Hover(s.Background(s.Palette.SurfaceHover)),
					s.When(func() bool { return tab.Get() == key }, s.Of(
						s.Background(s.Palette.Accent.Alpha(0.12)), s.TextColor(s.Palette.Accent),
					)),
				).Label(tr(label)).OnClick(func() { tab.Set(key) }).Children(func() {
					ui.Text(tr(label)).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium))
				})
			}
		})

		// ---- Body ----
		ui.Box().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill)).Children(func() {
			ui.DynamicOn(tab.Get, func(key string) {
				if !governanceTabKnown(key) {
					key = "edit"
				}
				switch key {
				case "compare":
					governanceComparePanel(st, c, compareBaseline, compareTarget)
				case "cleanup":
					governanceCleanupPanel(st, c)
				default:
					ui.Row().Style(
						s.Direction(s.Horizontal), s.Align(s.Stretch), s.Width(s.Fill), s.Height(s.Fill),
						s.Grow(1), s.MinHeight(0),
					).Children(func() {
						governanceSelectionPane(st, selection, selFilter)
						ui.Column().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Height(s.Fill)).Children(func() {
							switch key {
							case "rename":
								governanceRenamePanel(st, c, selection, selectedIDs)
							case "check":
								governanceCheckPanel(st, selection, selectedIDs)
							case "template":
								governanceTemplatePanel(st, c, selection, selectedIDs, baseFolder)
							default:
								governanceEditPanel(st, c, selection, selectedIDs)
							}
						})
					})
				}
			})
		})
	})
}

// governanceSelectRow renders one selectable connection row in the left
// selection pane.
func governanceSelectRow(p kafka.ClusterProfile, selection *ui.Signal[map[string]bool]) {
	ui.Row().Style(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(space1, space2), s.Radius(radiusSm),
		s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)),
	).Label(tr("选择连接 ") + p.Name).Tooltip(p.Name).OnClick(func() {
		selection.Update(func(m map[string]bool) map[string]bool {
			cp := maps.Clone(m)
			if cp == nil {
				cp = map[string]bool{}
			}
			if cp[p.ID] {
				delete(cp, p.ID)
			} else {
				cp[p.ID] = true
			}
			return cp
		})
	}).Children(func() {
		checked := func() bool { return selection.Get()[p.ID] }
		ui.Box().Style(
			s.Width(14), s.Height(14), s.NoShrink(true), s.Radius(radiusSm), s.BorderWidth(1),
			s.BorderColor(s.Palette.BorderStrong), s.Align(s.Center), s.Justify(s.Center),
			s.When(checked, s.Of(s.Background(s.Palette.Accent), s.BorderColor(s.Palette.Accent))),
		).Children(func() {
			ui.Show(checked, func() {
				ui.Text("✓").Style(s.FontSize(fs(fontCaption)), s.FontWeight(s.Bold), s.TextColor(s.Palette.Background))
			})
		})
		ui.Column().Style(s.Grow(1), s.MinWidth(0), s.Gap(space0)).Children(func() {
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1)).Children(func() {
				ui.Text(p.Name).Style(small, s.FontWeight(s.Medium), s.SingleLine(true)).Tooltip(p.Name)
				envBadge(p)
				if p.ReadOnly {
					pill(tr("只读"), "warning")
				}
			})
			ui.Text(func() string {
				if strings.TrimSpace(p.Folder) == "" {
					return p.BootstrapServers
				}
				return p.Folder + " · " + p.BootstrapServers
			}).Style(tiny, muted, s.SingleLine(true))
		})
	})
}

// governanceSelectionPane is the full-height searchable multi-select checklist
// shared by the edit / rename / check / template tabs.
func governanceSelectionPane(st *state.AppState, selection *ui.Signal[map[string]bool], selFilter *ui.Signal[string]) {
	ui.Column().Style(
		s.Width(300), s.MinWidth(250), s.MaxWidth(360), s.NoShrink(true), s.Height(s.Fill),
		s.Background(s.Palette.Surface), s.Padding(space3), s.Gap(space2),
		s.BorderWidth(0, 1, 0, 0), s.BorderColor(s.Palette.Border),
	).Children(func() {
		ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
			ui.Text(tr("连接列表")).Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Bold))
			ui.Spacer()
			ui.Text(func() string {
				return fmt.Sprintf(tr("已选 %d / %d"), len(selection.Get()), len(st.Profiles.Get()))
			}).Style(tiny, muted, s.NoShrink(true))
		})
		ui.TextInput(selFilter).Placeholder(tr("过滤连接名称 / 文件夹 / 地址")).Label(tr("过滤待选连接")).
			Style(s.Width(s.Fill), s.MinHeight(26))
		ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
			ui.Button(tr("全选")).Style(secondaryBtn).Label(tr("全选当前过滤结果")).OnClick(func() {
				q := strings.ToLower(strings.TrimSpace(selFilter.Peek()))
				selection.Update(func(m map[string]bool) map[string]bool {
					cp := maps.Clone(m)
					if cp == nil {
						cp = map[string]bool{}
					}
					for _, p := range st.Profiles.Peek() {
						if profileMatchesQuery(p, q) {
							cp[p.ID] = true
						}
					}
					return cp
				})
			})
			ui.Button(tr("清空")).Style(secondaryBtn).Label(tr("清空已选连接")).OnClick(func() {
				selection.Set(map[string]bool{})
			})
			ui.Spacer()
			ui.Text(tr("点击行可勾选/取消")).Style(tiny, muted, s.NoShrink(true))
		})
		ui.Box().Style(
			s.Grow(1), s.MinHeight(0), s.Width(s.Fill),
			s.BorderWidth(1), s.BorderColor(s.Palette.Border),
			s.Radius(radiusMd), s.Background(s.Palette.Background), s.Overflow(s.Clip),
		).Children(func() {
			ui.ScrollView().Style(s.Width(s.Fill), s.Height(s.Fill), s.Gap(space0), s.Padding(space1)).Children(func() {
				ui.Dynamic(func() {
					q := strings.ToLower(strings.TrimSpace(selFilter.Get()))
					profiles := st.Profiles.Get()
					matched := 0
					for i := range profiles {
						p := profiles[i]
						if !profileMatchesQuery(p, q) {
							continue
						}
						matched++
						governanceSelectRow(p, selection)
					}
					if matched == 0 {
						ui.Text(tr("没有匹配的连接")).Style(hintStyle, s.Padding(space1, space2))
					}
				})
			})
		})
	})
}

// governanceConfirm is the pending batch-edit confirmation: the exact IDs,
// the change set, and the affected profiles shown to the user.
type governanceConfirm struct {
	IDs      []string
	Changes  state.BatchProfileChanges
	Affected []kafka.ClusterProfile
	Risky    bool
	Reasons  []string
}

// topicCompareJob holds the cancel handle of one in-flight comparison.
type topicCompareJob struct {
	cancel context.CancelFunc
}

// governanceEditPanel renders bulk property edits with a two-step preview /
// confirmation. Changes that unlock read-only or touch prod require the
// highlighted second confirmation.
func governanceEditPanel(st *state.AppState, c *ui.Context, selection *ui.Signal[map[string]bool], selectedIDs func() []string) {
	envChoice := ui.NewSignal("keep")
	roChoice := ui.NewSignal("keep")
	zkText := ui.NewSignal("")
	editErr := ui.NewSignal("")
	pending := ui.NewSignal[*governanceConfirm](nil)

	envOpts := append([]string{"keep"}, kafka.EnvOptions()...)
	buildChanges := func() (state.BatchProfileChanges, bool, error) {
		var ch state.BatchProfileChanges
		if v := envChoice.Peek(); v != "keep" {
			ch.Env = v
		}
		switch roChoice.Peek() {
		case "ro":
			v := true
			ch.ReadOnly = &v
		case "rw":
			v := false
			ch.ReadOnly = &v
		}
		if raw := strings.TrimSpace(zkText.Peek()); raw != "" {
			v, err := strconv.Atoi(raw)
			if err != nil {
				return ch, false, errors.New(tr("ZooKeeper 超时必须为整数（毫秒）"))
			}
			if v < state.MinBatchZKTimeoutMs || v > state.MaxBatchZKTimeoutMs {
				return ch, false, fmt.Errorf(tr("ZooKeeper 超时需在 %d–%d 毫秒之间"), state.MinBatchZKTimeoutMs, state.MaxBatchZKTimeoutMs)
			}
			ch.ZKTimeoutMs = &v
		}
		touched := ch.Env != "" || ch.ReadOnly != nil || ch.ZKTimeoutMs != nil
		return ch, touched, nil
	}

	preview := func() {
		editErr.Set("")
		ids := selectedIDs()
		if len(ids) == 0 {
			editErr.Set(tr("请先勾选要修改的连接"))
			return
		}
		ch, touched, err := buildChanges()
		if err != nil {
			editErr.Set(err.Error())
			return
		}
		if !touched {
			editErr.Set(tr("请至少选择一项要修改的属性"))
			return
		}
		affected := st.BatchPreview(ids, ch)
		if len(affected) == 0 {
			editErr.Set(tr("所选连接的这些属性已是目标值，无需修改"))
			return
		}
		var reasons []string
		if ch.ReadOnly != nil && !*ch.ReadOnly {
			reasons = append(reasons, tr("将关闭只读保护"))
		}
		involvesProd := ch.Env != "" && kafka.NormalizeEnv(ch.Env) == kafka.EnvProd
		for _, p := range affected {
			if p.EffectiveEnv() == kafka.EnvProd {
				involvesProd = true
				break
			}
		}
		if involvesProd {
			reasons = append(reasons, tr("涉及生产环境（prod）"))
		}
		pending.Set(&governanceConfirm{
			IDs:      ids,
			Changes:  ch,
			Affected: affected,
			Risky:    len(reasons) > 0,
			Reasons:  reasons,
		})
	}

	ui.Column().Style(
		s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Height(s.Fill),
		s.Padding(space4), s.Gap(space3),
	).Children(func() {
		ui.Column().Style(s.Width(s.Fill), s.Gap(space1)).Children(func() {
			ui.Text(tr("批量修改属性")).Style(cardTitle).
				Tooltip(tr("环境标签支持 开发 / 测试 / 预发 / 生产；强制设为“生产”或切换为“可写”会要求二次确认。ZooKeeper 超时 1000–600000 毫秒。"))
		})
		ui.Column().Style(cardCol, s.Gap(space3)).Children(func() {
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.End), s.Gap(space3)).Children(func() {
				ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
					ui.Text(tr("环境标签")).Style(fieldLabelStyle)
					ui.SelectNamed(envChoice, envOpts, func(v string) string {
						if v == "keep" {
							return tr("保持不变")
						}
						return fmt.Sprintf(tr("设为%s"), envLabel(v))
					}).Label(tr("批量设置环境标签")).Style(s.Width(s.Fill))
				})
				ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
					ui.Text(tr("只读开关")).Style(fieldLabelStyle)
					ui.SelectNamed(roChoice, []string{"keep", "ro", "rw"}, func(v string) string {
						switch v {
						case "ro":
							return tr("设为只读")
						case "rw":
							return tr("设为可写")
						default:
							return tr("保持不变")
						}
					}).Label(tr("批量设置只读开关")).Style(s.Width(s.Fill))
				})
				ui.Column().Style(s.Grow(1), s.Gap(space1)).Children(func() {
					ui.Text(tr("ZooKeeper 超时（毫秒）")).Style(fieldLabelStyle)
					ui.TextInput(zkText).Placeholder(tr("保持不变（1000–600000）")).Label(tr("批量设置 ZooKeeper 超时")).Style(s.Width(s.Fill))
				})
			})
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
				ui.Button(tr("预览受影响连接…")).Style(secondaryBtn).Label(tr("预览受影响连接")).OnClick(preview)
				ui.Text(func() string {
					return fmt.Sprintf(tr("当前已选 %d 个连接"), len(selection.Get()))
				}).Style(hintStyle).Tooltip(tr("仅修改并持久化连接配置，不会建立、断开或重连任何连接。"))
			})
			errorBanner(func() string { return editErr.Get() })
			ui.Show(func() bool { return pending.Get() != nil }, func() {
				ui.Dynamic(func() {
					cur := pending.Get()
					if cur == nil {
						return
					}
					ui.Column().Style(
						s.Width(s.Fill), s.Padding(space2, space3), s.Gap(space2), s.Radius(radiusMd), s.BorderWidth(1),
						s.Background(s.Palette.Surface),
						s.When(cur.Risky, s.Of(s.BorderColor(s.Palette.Warning), s.Background(s.Palette.Warning.Alpha(0.08)))),
					).Children(func() {
						ui.Text(fmt.Sprintf(tr("将修改 %d 个连接："), len(cur.Affected))).Style(small, s.FontWeight(s.Semibold))
						ui.Text(summarizeProfileNames(cur.Affected, 12)).Style(hintStyle, s.LineHeight(1.45), s.Wrap(true))
						if cur.Risky {
							ui.Text(tr("高风险变更：")+strings.Join(cur.Reasons, tr("、"))+tr("。请核对后再次点击下方确认按钮。")).
								Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.TextColor(s.Palette.Warning), s.Wrap(true))
						}
						ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
							ui.Button(tr("取消")).Style(secondaryBtn).OnClick(func() { pending.Set(nil) })
							apply := func() {
								cur := pending.Peek()
								if cur == nil {
									return
								}
								n, err := st.BatchUpdateProfiles(c, cur.IDs, cur.Changes)
								if err != nil {
									editErr.Set(err.Error())
									pending.Set(nil)
									return
								}
								pending.Set(nil)
								editErr.Set("")
								c.Toast(fmt.Sprintf(tr("已更新 %d 个连接配置（未触发重连）"), n))
							}
							if cur.Risky {
								ui.Button(tr("确认高风险修改")).Style(primaryDanger).Label(tr("确认高风险修改")).OnClick(apply)
							} else {
								ui.PrimaryButton(tr("确认应用修改")).Style(smallBtn).Label(tr("确认应用修改")).OnClick(apply)
							}
						})
					})
				})
			})
		})
		// Content-hugging overview card: it never stretches to the page
		// height, so a short selection leaves canvas instead of a large
		// bordered empty box.
		ui.Column().Style(
			s.Width(s.Fill), s.Padding(space2, space3), s.Gap(space1),
			s.BorderWidth(1), s.BorderColor(s.Palette.Border), s.Radius(radiusLg), s.Background(s.Palette.Surface),
			s.Overflow(s.Clip),
		).Label("card:governance-overview").Children(func() {
			ui.Text(tr("已选连接概览")).Style(sectionTitle)
			ui.Dynamic(func() {
				sel := selection.Get()
				profiles := st.Profiles.Get()
				var chosen []kafka.ClusterProfile
				for _, p := range profiles {
					if sel[p.ID] {
						chosen = append(chosen, p)
					}
				}
				if len(chosen) == 0 {
					ui.Column().Style(
						s.Width(s.Fill), s.Padding(space3, space2), s.Align(s.Center), s.Justify(s.Center), s.Gap(space1),
					).Children(func() {
						ui.Text(tr("未选择连接")).Style(small, s.FontWeight(s.Medium)).
							Tooltip(tr("在左侧勾选连接后，这里会列出其当前环境、只读状态与 ZooKeeper 超时。"))
					})
					return
				}
				ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(space0, space1)).Children(func() {
					ui.Text(tr("名称")).Style(tiny, s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted), s.Grow(1), s.MinWidth(120), s.NoWrap(true))
					ui.Text(tr("环境")).Style(tiny, s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted), s.Width(88), s.NoShrink(true), s.NoWrap(true))
					ui.Text(tr("只读")).Style(tiny, s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted), s.Width(86), s.NoShrink(true), s.NoWrap(true))
					ui.Text(tr("ZooKeeper 超时")).Style(tiny, s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted), s.Width(140), s.NoShrink(true), s.NoWrap(true))
					ui.Text(tr("文件夹")).Style(tiny, s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted), s.Width(150), s.NoShrink(true), s.NoWrap(true))
				})
				ui.Box().Style(
					s.Width(s.Fill), s.Height(fitRowsHeight(len(chosen), 1, 8, 26, 34, 60)),
					s.BorderWidth(1), s.BorderColor(s.Palette.Border), s.Radius(radiusMd),
					s.Background(s.Palette.Background), s.Overflow(s.Clip),
				).Children(func() {
					ui.ScrollView().Style(s.Width(s.Fill), s.Height(s.Fill), s.Padding(space1), s.Gap(space0)).Children(func() {
						for _, p := range chosen {
							p := p
							ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Padding(space0, space1)).Children(func() {
								ui.Text(p.Name).Style(small, s.Grow(1), s.MinWidth(120), s.SingleLine(true)).Tooltip(p.Name)
								ui.Row().Style(s.Width(88), s.NoShrink(true)).Children(func() { envBadge(p) })
								ui.Row().Style(s.Width(86), s.NoShrink(true)).Children(func() {
									if p.ReadOnly {
										pill(tr("只读"), "warning")
									} else {
										pill(tr("可写"), "")
									}
								})
								ui.Text(fmt.Sprintf("%d ms", p.ZKTimeoutMs)).Style(tiny, muted, s.Width(140), s.NoShrink(true), s.NoWrap(true))
								ui.Text(p.Folder).Style(tiny, muted, s.Width(150), s.SingleLine(true), s.NoShrink(true)).Tooltip(p.Folder)
							})
						}
					})
				})
			})
		})
	})
}

// governanceRenamePanel renders batch renaming with a live preview table.
func governanceRenamePanel(st *state.AppState, c *ui.Context, selection *ui.Signal[map[string]bool], selectedIDs func() []string) {
	mode := ui.NewSignal(state.RenameModeReplace)
	findText := ui.NewSignal("")
	replaceText := ui.NewSignal("")
	caseSensitive := ui.NewSignal(true)
	prefix := ui.NewSignal("")
	suffix := ui.NewSignal("")
	pattern := ui.NewSignal("集群-{n}")
	start := ui.NewSignal("1")
	digits := ui.NewSignal("2")
	renameErr := ui.NewSignal("")

	ruleFromSignals := func() (state.BatchRenameRule, error) {
		rule := state.BatchRenameRule{
			Mode:          mode.Peek(),
			Find:          findText.Peek(),
			Replace:       replaceText.Peek(),
			CaseSensitive: caseSensitive.Peek(),
			Prefix:        prefix.Peek(),
			Suffix:        suffix.Peek(),
			Pattern:       pattern.Peek(),
		}
		switch rule.Mode {
		case state.RenameModeSequence:
			v, err := strconv.Atoi(strings.TrimSpace(start.Peek()))
			if err != nil {
				return rule, errors.New(tr("起始序号必须为整数"))
			}
			d, err := strconv.Atoi(strings.TrimSpace(digits.Peek()))
			if err != nil {
				return rule, errors.New(tr("序号位数必须为整数"))
			}
			rule.Start = v
			rule.Digits = d
		}
		return rule, nil
	}

	previewRows := func() ([]state.RenamePreviewRow, error) {
		rule, err := ruleFromSignals()
		if err != nil {
			return nil, err
		}
		ids := selectedIDsFor(st, selection)
		if len(ids) == 0 {
			return nil, nil
		}
		return st.PreviewBatchRename(ids, rule)
	}

	ui.Column().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Height(s.Fill), s.Padding(space4), s.Gap(space3)).Children(func() {
		ui.Column().Style(s.Width(s.Fill), s.Gap(space1)).Children(func() {
			ui.Text(tr("批量重命名连接")).Style(cardTitle).
				Tooltip(tr("设置命名规则后实时预览；存在重名或非法名称时会阻止整批应用。"))
		})

		ui.Column().Style(cardCol, s.Gap(space3)).Children(func() {
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.End), s.Gap(space3), s.Wrap(true)).Children(func() {
				ui.Column().Style(s.Width(180), s.Gap(space1)).Children(func() {
					ui.Text(tr("重命名方式")).Style(fieldLabelStyle)
					ui.SelectNamed(mode, []string{
						state.RenameModeReplace, state.RenameModePrefix, state.RenameModeSuffix, state.RenameModeSequence,
					}, func(v string) string {
						switch v {
						case state.RenameModePrefix:
							return tr("添加前缀")
						case state.RenameModeSuffix:
							return tr("添加后缀")
						case state.RenameModeSequence:
							return tr("序号重命名")
						default:
							return tr("查找替换")
						}
					}).Label(tr("选择重命名方式")).Style(s.Width(s.Fill))
				})
				ui.Dynamic(func() {
					switch mode.Get() {
					case state.RenameModePrefix:
						ui.Column().Style(s.Grow(1), s.MinWidth(220), s.Gap(space1)).Children(func() {
							ui.Text(tr("前缀")).Style(fieldLabelStyle)
							ui.TextInput(prefix).Placeholder(tr("例如 cn-")).Label(tr("前缀输入框")).Style(s.Width(s.Fill))
						})
					case state.RenameModeSuffix:
						ui.Column().Style(s.Grow(1), s.MinWidth(220), s.Gap(space1)).Children(func() {
							ui.Text(tr("后缀")).Style(fieldLabelStyle)
							ui.TextInput(suffix).Placeholder(tr("例如 -dev")).Label(tr("后缀输入框")).Style(s.Width(s.Fill))
						})
					case state.RenameModeSequence:
						ui.Column().Style(s.Grow(1), s.MinWidth(220), s.Gap(space1)).Children(func() {
							ui.Text(tr("名称模板")).Style(fieldLabelStyle)
							ui.TextInput(pattern).Placeholder(tr("使用 {n} 表示序号，例如 集群-{n}")).Label(tr("名称模板输入框")).Style(s.Width(s.Fill))
						})
						ui.Column().Style(s.Width(110), s.Gap(space1)).Children(func() {
							ui.Text(tr("起始序号")).Style(fieldLabelStyle)
							ui.TextInput(start).Label(tr("起始序号输入框")).Style(s.Width(s.Fill))
						})
						ui.Column().Style(s.Width(110), s.Gap(space1)).Children(func() {
							ui.Text(tr("序号位数")).Style(fieldLabelStyle)
							ui.TextInput(digits).Label(tr("序号位数输入框")).Style(s.Width(s.Fill))
						})
					default:
						ui.Column().Style(s.Grow(1), s.MinWidth(200), s.Gap(space1)).Children(func() {
							ui.Text(tr("查找内容")).Style(fieldLabelStyle)
							ui.TextInput(findText).Placeholder(tr("要替换的文本片段")).Label(tr("查找内容输入框")).Style(s.Width(s.Fill))
						})
						ui.Column().Style(s.Grow(1), s.MinWidth(200), s.Gap(space1)).Children(func() {
							ui.Text(tr("替换为")).Style(fieldLabelStyle)
							ui.TextInput(replaceText).Placeholder(tr("留空表示删除匹配文本")).Label(tr("替换内容输入框")).Style(s.Width(s.Fill))
						})
						ui.Column().Style(s.Width(120), s.Gap(space1)).Children(func() {
							ui.Text(tr("大小写")).Style(fieldLabelStyle)
							ui.Switch(caseSensitive, tr("区分大小写"))
						})
					}
				})
			})
		})

		errorBanner(func() string { return renameErr.Get() })

		ui.Dynamic(func() {
			_ = st.Profiles.Get()
			sel := selection.Get()
			_ = findText.Get()
			_ = replaceText.Get()
			_ = caseSensitive.Get()
			_ = prefix.Get()
			_ = suffix.Get()
			_ = pattern.Get()
			_ = start.Get()
			_ = digits.Get()
			_ = mode.Get()
			ids := idsForSelection(st, sel)
			if len(ids) == 0 {
				ui.Text(tr("请先在左侧勾选要重命名的连接")).Style(hintStyle)
				return
			}
			rows, err := previewRows()
			if err != nil {
				ui.Text(err.Error()).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Danger))
				return
			}
			changed, conflicts := 0, 0
			for _, r := range rows {
				if r.Changed {
					changed++
				}
				if r.Conflict != "" {
					conflicts++
				}
			}
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				pill(fmt.Sprintf(tr("已选 %d 个连接"), len(ids)), "accent")
				pill(fmt.Sprintf(tr("将重命名 %d 个"), changed), toneForRename(changed))
				if conflicts > 0 {
					pill(fmt.Sprintf(tr("%d 个冲突"), conflicts), "danger")
				}

				ui.Spacer()
				canApply := changed > 0 && conflicts == 0
				btn := ui.PrimaryButton(tr("应用重命名")).Style(smallBtn).Label(tr("应用批量重命名")).Disabled(!canApply)
				btn.OnClick(func() {
					rule, err := ruleFromSignals()
					if err != nil {
						renameErr.Set(err.Error())
						return
					}
					ids := selectedIDs()
					n, err := st.BatchRenameProfiles(c, ids, rule)
					if err != nil {
						renameErr.Set(err.Error())
						return
					}
					renameErr.Set("")
					c.Toast(fmt.Sprintf(tr("已重命名 %d 个连接"), n))
				})
				if conflicts > 0 {
					ui.Text(tr("存在重名或无效名称，请调整规则后重试。")).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Danger))
				}
			})
		})

		ui.Box().Style(
			s.Grow(1), s.MinHeight(0), s.Width(s.Fill),
			s.BorderWidth(1), s.BorderColor(s.Palette.Border),
			s.Radius(radiusMd), s.Background(s.Palette.Surface), s.Overflow(s.Clip),
		).Children(func() {
			ui.ScrollView().Style(s.Width(s.Fill), s.Height(s.Fill), s.Padding(space1), s.Gap(space0)).Children(func() {
				ui.Dynamic(func() {
					_ = st.Profiles.Get()
					sel := selection.Get()
					_ = findText.Get()
					_ = replaceText.Get()
					_ = caseSensitive.Get()
					_ = prefix.Get()
					_ = suffix.Get()
					_ = pattern.Get()
					_ = start.Get()
					_ = digits.Get()
					_ = mode.Get()
					ids := idsForSelection(st, sel)
					if len(ids) == 0 {
						ui.Text(tr("选择左侧连接")).Style(hintStyle, s.Padding(space2, space3)).Tooltip(tr("勾选左侧连接后，这里会实时列出原名称与重命名结果。"))
						return
					}
					rows, err := previewRows()
					if err != nil {
						ui.Text(err.Error()).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Danger), s.Padding(space2, space3))
						return
					}
					if len(rows) == 0 {
						ui.Text(tr("没有可重命名的连接")).Style(hintStyle, s.Padding(space2, space3))
						return
					}
					for _, r := range rows {
						r := r
						ui.Row().Style(
							s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space3), s.Padding(space2, space2), s.Radius(radiusSm),
							s.Width(s.Fill),
							s.When(r.Conflict != "", s.Of(s.Background(s.Palette.Danger.Alpha(0.06)))),
						).Children(func() {
							ui.Text(r.OldName).Style(small, s.SingleLine(true), s.Width(200), s.NoShrink(true), muted).Tooltip(r.OldName)
							ui.Text("→").Style(tiny, muted, s.NoShrink(true))
							ui.Column().Style(s.Grow(1), s.MinWidth(140), s.Gap(space0)).Children(func() {
								nameStyle := s.Of(small, s.FontWeight(s.Medium), s.SingleLine(true))
								if r.Changed && r.Conflict == "" {
									nameStyle = s.Of(nameStyle, s.TextColor(s.Palette.Accent))
								}
								if r.Conflict != "" {
									nameStyle = s.Of(nameStyle, s.TextColor(s.Palette.Danger))
								}
								ui.Text(dashValue(r.NewName)).Style(nameStyle).Tooltip(r.NewName)
								if r.Conflict != "" {
									ui.Text(r.Conflict).Style(tiny, s.TextColor(s.Palette.Danger), s.Wrap(true))
								}
							})
							ui.Text(r.Folder).Style(tiny, muted, s.Width(130), s.SingleLine(true), s.NoShrink(true)).Tooltip(r.Folder)
							switch {
							case r.Conflict != "":
								pill(tr("冲突"), "danger")
							case r.Changed:
								pill(tr("重命名"), "accent")
							default:
								pill(tr("不变"), "")
							}
						})
					}
				})
			})
		})
	})
}

func idsForSelection(st *state.AppState, sel map[string]bool) []string {
	var ids []string
	for _, p := range st.Profiles.Peek() {
		if sel[p.ID] {
			ids = append(ids, p.ID)
		}
	}
	return ids
}

func toneForRename(changed int) string {
	if changed > 0 {
		return "accent"
	}
	return ""
}

// governanceCheckPanel renders the controlled-concurrency connectivity check
// with live progress, cancellation and a failure-detail list. Completion
// notices also go to the notification center (wired in shellState.init).
func governanceCheckPanel(st *state.AppState, selection *ui.Signal[map[string]bool], selectedIDs func() []string) {
	checkErr := ui.NewSignal("")
	ui.Column().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Padding(space4), s.Gap(space3)).Children(func() {
		ui.Column().Style(s.Width(s.Fill), s.Gap(space1)).Children(func() {
			ui.Text(tr("批量连通性检测")).Style(cardTitle).
				Tooltip(tr("受控并发 6 · 单个超时 20 秒 · 可随时取消"))
		})
		ui.Column().Style(cardCol, s.Gap(space3)).Children(func() {
			ui.Dynamic(func() {
				p := st.BatchCheck.Progress.Get()
				idsCount := len(selection.Get())
				ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
					if p.Running {
						ui.Spinner().Style(s.Width(iconMd), s.Height(iconMd))
						ui.Text(fmt.Sprintf(tr("检测中：已完成 %d / %d · 正常 %d · 失败 %d"), p.Completed, p.Total, p.OKCount, p.Failed)).Style(small)
						ui.Button(tr("取消检测")).Style(secondaryBtn).Label(tr("取消批量连通性检测")).OnClick(func() {
							st.CancelBatchConnectionCheck()
						})
					} else {
						ui.Button(fmt.Sprintf(tr("开始检测已选连接（%d 个）"), idsCount)).Style(secondaryBtn).
							Label(tr("开始批量连通性检测")).
							Disabled(func() bool { return len(selection.Get()) == 0 }).
							OnClick(func() {
								ids := selectedIDs()
								if len(ids) == 0 {
									checkErr.Set(tr("请先勾选要检测的连接"))
									return
								}
								checkErr.Set("")
								if !st.StartBatchConnectionCheck(ui.Current(), ids) {
									checkErr.Set(tr("无法开始检测：未选择有效连接"))
								}
							})
						if p.Total > 0 {
							if p.Canceled {
								ui.Text(fmt.Sprintf(tr("已取消：完成 %d / %d · 正常 %d · 失败 %d"), p.Completed, p.Total, p.OKCount, p.Failed)).
									Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Warning))
							} else {
								ui.Text(fmt.Sprintf(tr("检测完成：共 %d 个 · 正常 %d · 失败 %d"), p.Total, p.OKCount, p.Failed)).
									Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium),
										s.When(p.Failed > 0, s.TextColor(s.Palette.Danger)),
										s.When(p.Failed == 0, s.TextColor(s.Palette.Success)))
							}
						}
					}
				})
			})
			ui.Text(tr("并发 6 · 超时 20s · 仅元数据握手")).Style(hintStyle).Tooltip(tr("完成摘要与失败明细会写入通知中心和调试日志；检测不修改任何配置。"))
			errorBanner(func() string { return checkErr.Get() })
		})
		ui.Column().Style(
			s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Height(s.Fill), s.Padding(space3), s.Gap(space2),
			s.BorderWidth(1), s.BorderColor(s.Palette.Border), s.Radius(radiusLg), s.Background(s.Palette.Surface),
			s.Overflow(s.Clip),
		).Children(func() {
			ui.Dynamic(func() {
				results := st.BatchCheck.Results.Get()
				p := st.BatchCheck.Progress.Get()
				if len(results) == 0 {
					ui.Column().Style(
						s.Grow(1), s.Width(s.Fill), s.Height(s.Fill), s.Align(s.Center), s.Justify(s.Center), s.Gap(space2),
					).Children(func() {
						if p.Running {
							ui.Spinner().Style(s.Width(16), s.Height(16))
							ui.Text(tr("检测中…")).Style(hintStyle)
						} else {
							ui.Text(tr("等待检测")).Style(s.FontSize(fs(fontSection)), s.FontWeight(s.Medium)).Tooltip(tr("选择连接并点击“开始检测”后，这里会显示结果与失败明细。"))
						}
					})
					return
				}
				failed := 0
				for _, r := range results {
					if !r.OK {
						failed++
					}
				}
				if failed == 0 {
					ui.Column().Style(
						s.Grow(1), s.Width(s.Fill), s.Height(s.Fill), s.Align(s.Center), s.Justify(s.Center), s.Gap(space2),
					).Children(func() {
						ui.Text(fmt.Sprintf(tr("全部 %d 个连接检测通过"), len(results))).
							Style(s.FontSize(fs(fontSection)), s.FontWeight(s.Medium), s.TextColor(s.Palette.Success))
						ui.Text(tr("所有选中连接均已完成元数据握手，无需处理。")).Style(hintStyle)
					})
					return
				}
				ui.Column().Style(s.Grow(1), s.Width(s.Fill), s.Height(s.Fill), s.Gap(space2)).Children(func() {
					ui.Text(fmt.Sprintf(tr("失败明细（%d）"), failed)).Style(sectionTitle)
					ui.Box().Style(
						s.Grow(1), s.MinHeight(0), s.Width(s.Fill),
						s.BorderWidth(1), s.BorderColor(s.Palette.Border),
						s.Radius(radiusMd), s.Background(s.Palette.Background), s.Overflow(s.Clip),
					).Children(func() {
						ui.ScrollView().Style(s.Width(s.Fill), s.Height(s.Fill), s.Gap(space0), s.Padding(space2)).Children(func() {
							for _, r := range results {
								if r.OK {
									continue
								}
								r := r
								ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Start), s.Gap(space2), s.Padding(space1, space1)).Children(func() {
									toneDot("danger")
									ui.Text(r.Name).Style(small, s.FontWeight(s.Medium), s.NoShrink(true))
									ui.Text(r.Error).Style(tiny, s.TextColor(s.Palette.Danger), s.Grow(1), s.Wrap(true))
									ui.Text(fmt.Sprintf("%d ms", r.ElapsedMs)).Style(tiny, muted, s.NoShrink(true))
								})
							}
						})
					})
				})
			})
		})
	})
}

// governanceTemplatePanel renders template export/import inside the page. The
// import preview is inline: choosing a template file lands here with its
// conflict preview and strategy selector.
func governanceTemplatePanel(st *state.AppState, c *ui.Context, selection *ui.Signal[map[string]bool], selectedIDs func() []string, baseFolder *ui.Signal[string]) {
	tplErr := ui.NewSignal("")
	importErr := ui.NewSignal("")
	strategy := ui.NewSignal(string(state.TemplateSkip))
	sh := shellFor(st)
	ui.Watch(sh.importTpl.Get, func(next, prev *templateImportRequest) {
		if next != prev {
			importErr.Set("")
		}
	})

	ui.Column().Style(
		s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Height(s.Fill),
		s.Padding(space4), s.Gap(space3),
	).Children(func() {
		ui.Column().Style(s.Width(s.Fill), s.Gap(space1)).Children(func() {
			ui.Text(tr("连接模板导入导出")).Style(cardTitle).
				Tooltip(tr("导出严格剔除密码、Token、认证头与 JAAS 等凭据；导入时再次清洗并校验 3 层文件夹深度、2000 连接/200 文件夹上限与循环引用。"))
		})

		ui.Column().Style(cardCol, s.Gap(space2)).Children(func() {
			ui.Text(tr("导出所选连接模板（严格剔除密码、Token 与认证头）")).Style(small, s.FontWeight(s.Medium))
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.Button(tr("导出所选连接模板…")).Style(secondaryBtn).Label(tr("导出所选连接模板")).
					Disabled(func() bool { return len(selection.Get()) == 0 }).
					OnClick(func() {
						tplErr.Set("")
						ids := selectedIDs()
						if len(ids) == 0 {
							tplErr.Set(tr("请先勾选要导出的连接"))
							return
						}
						exportTemplates(st, ui.Current(), ids, "kafkaduo-template")
					})
				ui.Button(tr("导出全部连接模板…")).Style(secondaryBtn).Label(tr("导出全部连接模板")).OnClick(func() {
					tplErr.Set("")
					exportTemplates(st, ui.Current(), profileIDs(st.Profiles.Peek()), "kafkaduo-all-templates")
				})
				ui.Text(func() string {
					return fmt.Sprintf(tr("当前已选 %d 个连接"), len(selection.Get()))
				}).Style(hintStyle)
			})
			errorBanner(func() string { return tplErr.Get() })
			ui.Text(tr("不含凭据 · 可按连接 / 文件夹导出")).Style(hintStyle, s.Wrap(true))
		})

		ui.Column().Style(cardCol, s.Gap(space2), s.Grow(1), s.MinHeight(0)).Children(func() {
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				ui.Text(tr("导入连接模板")).Style(small, s.FontWeight(s.Medium))
				ui.Button(tr("导入连接模板…")).Style(secondaryBtn).Label(tr("导入连接模板文件")).OnClick(func() {
					tplErr.Set("")
					pickTemplateImport(st, ui.Current(), baseFolder.Peek())
				})
				ui.Dynamic(func() {
					bf := baseFolder.Get()
					if bf == "" {
						return
					}
					ui.Text(fmt.Sprintf(tr("导入到文件夹：%s"), bf)).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Accent))
				})
			})
			errorBanner(func() string { return tplErr.Get() })
			ui.Dynamic(func() {
				_ = st.Profiles.Get()
				req := sh.importTpl.Get()
				if req == nil {
					ui.Column().Style(
						s.Grow(1), s.Width(s.Fill), s.Height(s.Fill), s.Align(s.Center), s.Justify(s.Center), s.Gap(space1), s.Padding(space3),
					).Children(func() {
						ui.Text(tr("未选择模板文件")).Style(small, s.FontWeight(s.Medium)).
							Tooltip(tr("选择 JSON 模板文件后，会在此处显示导入预览、同名冲突与处理策略。"))
					})
					return
				}
				ui.Text(tr("待导入模板")).Style(sectionTitle)
				ui.Text(req.FileName).Style(hintStyle, s.SingleLine(true)).Tooltip(req.FileName)
				bundle, perr := state.ParseTemplateBundle(req.Raw)
				if perr != nil {
					ui.Column().Style(
						s.Width(s.Fill), s.Padding(space2, space3), s.Gap(space2), s.Radius(radiusMd),
						s.Background(s.Palette.Danger.Alpha(0.08)), s.BorderWidth(1), s.BorderColor(s.Palette.Danger.Alpha(0.35)),
					).Children(func() {
						ui.Text(tr("连接模板无效")).Style(s.FontWeight(s.Bold), s.TextColor(s.Palette.Danger))
						ui.Text(perr.Error()).Style(small, s.TextColor(s.Palette.Danger), s.Wrap(true))
					})
					ui.Row().Style(s.Justify(s.End)).Children(func() {
						ui.Button(tr("清除待导入模板")).Style(secondaryBtn).Label(tr("清除待导入模板")).OnClick(func() {
							sh.importTpl.Set(nil)
						})
					})
					return
				}
				preview, pverr := st.PreviewTemplateImport(bundle, req.BaseFolder)
				if req.BaseFolder != "" {
					ui.Text(fmt.Sprintf(tr("导入到文件夹：%s"), req.BaseFolder)).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Accent))
				}
				if preview != nil {
					ui.Row().Style(s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
						pill(fmt.Sprintf(tr("共 %d 个连接"), preview.Total), "accent")
						if preview.Conflicts > 0 {
							pill(fmt.Sprintf(tr("%d 个同名冲突"), preview.Conflicts), "warning")
						}
						if len(preview.FoldersToCreate) > 0 {
							pill(fmt.Sprintf(tr("将新建 %d 个文件夹"), len(preview.FoldersToCreate)), "")
						}
						if preview.HasProd {
							pill(tr("含生产环境连接"), "danger")
						}
					})
					if preview.Conflicts > 0 {
						ui.Text(tr("冲突连接：")+strings.Join(preview.ConflictNames, "、")).Style(hintStyle, s.Wrap(true))
					}
				}
				field(tr("同名冲突处理策略"), tr("跳过：保留现有连接；重命名：以“名称 (2)”等新名称导入；合并：用模板覆盖现有连接配置，保留其 ID、名称、文件夹、环境/只读标记与已保存凭据。"), func() {
					ui.SelectNamed(strategy, []string{string(state.TemplateSkip), string(state.TemplateRename), string(state.TemplateMerge)}, func(v string) string {
						switch state.TemplateConflict(v) {
						case state.TemplateRename:
							return tr("重命名")
						case state.TemplateMerge:
							return tr("合并")
						default:
							return tr("跳过")
						}
					}).Label(tr("同名冲突处理策略")).Style(s.Width(s.Fill))
				})
				if pverr != nil {
					errorBanner(func() string { return pverr.Error() })
				}
				errorBanner(func() string { return importErr.Get() })
				ui.Box().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill))
				ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
					ui.Button(tr("清除待导入模板")).Style(secondaryBtn).Label(tr("清除待导入模板")).OnClick(func() {
						sh.importTpl.Set(nil)
					})
					ui.PrimaryButton(tr("确认导入")).Style(smallBtn).Label(tr("确认导入")).Disabled(func() bool {
						return pverr != nil
					}).OnClick(func() {
						cur := sh.importTpl.Peek()
						if cur == nil {
							return
						}
						res, err := st.ApplyTemplateBundleAt(c, cur.Raw, state.EffectiveTemplateConflict(strategy.Peek()), cur.BaseFolder)
						if err != nil {
							importErr.Set(err.Error())
							return
						}
						importErr.Set("")
						st.Debugf("template", tr("导入连接模板完成：新增 %d，合并 %d，跳过 %d"), res.Added, res.Merged, res.Skipped)
						c.Toast(fmt.Sprintf(tr("已导入连接模板：新增 %d，合并 %d，跳过 %d"), res.Added, res.Merged, res.Skipped))
						sh.importTpl.Set(nil)
					})
				})
			})
			ui.Text(tr("模板不含密码 / Token / 认证头")).Style(hintStyle, s.Wrap(true)).
				Tooltip(tr("导入时会再次剔除任何凭据字段，并校验 3 层文件夹深度、2000 连接 / 200 文件夹上限与循环引用。"))
		})
	})
}

// cleanupConfirm is the pending invalid-connection cleanup confirmation.
type cleanupConfirm struct {
	IDs     []string
	Targets []state.InvalidProfile
	Risky   bool
	Reasons []string
}

// governanceCleanupPanel scans broken configurations and lets the user remove
// selected invalid connections after an explicit preview / confirmation.
// Valid connections and connected sessions are never deleted.
func governanceCleanupPanel(st *state.AppState, c *ui.Context) {
	cleanupSel := ui.NewSignalFunc(map[string]bool{}, maps.Equal)
	cleanupErr := ui.NewSignal("")
	pending := ui.NewSignal[*cleanupConfirm](nil)

	selectedInvalid := func() []state.InvalidProfile {
		sel := cleanupSel.Peek()
		var out []state.InvalidProfile
		for _, item := range st.ScanInvalidProfiles() {
			if item.Busy || !sel[item.ProfileID] {
				continue
			}
			out = append(out, item)
		}
		return out
	}

	ui.Column().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Padding(space4), s.Gap(space3)).Children(func() {
		ui.Column().Style(s.Width(s.Fill), s.Gap(space1)).Children(func() {
			ui.Text(tr("无效连接清理")).Style(cardTitle).
				Tooltip(tr("扫描配置校验失败、文件夹路径非法或同文件夹重名的连接；清理会一并删除其隔离凭据、快照与标签页，在线连接需先断开。"))
		})

		ui.Dynamic(func() {
			_ = st.Profiles.Get()
			_ = st.ConnStates.Get()
			_ = cleanupSel.Get()
			invalid := st.ScanInvalidProfiles()
			selectable := 0
			busy := 0
			for _, item := range invalid {
				if item.Busy {
					busy++
				} else {
					selectable++
				}
			}
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				pill(fmt.Sprintf(tr("共 %d 个连接"), len(st.Profiles.Peek())), "")
				if len(invalid) == 0 {
					pill(tr("未发现无效连接"), "success")
				} else {
					pill(fmt.Sprintf(tr("无效连接 %d 个"), len(invalid)), "danger")
					pill(fmt.Sprintf(tr("可清理 %d 个"), selectable), "warning")
					if busy > 0 {
						pill(fmt.Sprintf(tr("在线跳过 %d 个"), busy), "")
					}
				}
				ui.Text(tr("仅扫描本地配置 · 不连接集群")).Style(hintStyle)
			})
		})
		errorBanner(func() string { return cleanupErr.Get() })

		ui.Dynamic(func() {
			_ = st.Profiles.Get()
			_ = st.ConnStates.Get()
			_ = cleanupSel.Get()
			invalid := st.ScanInvalidProfiles()
			if len(invalid) == 0 {
				ui.Column().Style(
					s.Width(s.Fill), s.Padding(space3, space4), s.Gap(space2), s.Radius(radiusLg),
					s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
				).Children(func() {
					ui.Text(tr("未发现无效连接")).Style(s.FontSize(fs(fontSection)), s.FontWeight(s.Medium), s.TextColor(s.Palette.Success)).
						Tooltip(tr("扫描范围：连接名称 / 地址 / 发现方式 / 安全协议与 SASL 配置 / 扩展属性 / ksqlDB URL / 文件夹路径 / 同文件夹重名。"))
				})
				return
			}
			ui.Row().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Direction(s.Horizontal), s.Align(s.Stretch), s.Gap(space3)).Children(func() {
				ui.Box().Style(
					s.Grow(1), s.MinHeight(0), s.Width(s.Fill),
					s.BorderWidth(1), s.BorderColor(s.Palette.Border),
					s.Radius(radiusMd), s.Background(s.Palette.Background), s.Overflow(s.Clip),
				).Children(func() {
					ui.ScrollView().Style(s.Width(s.Fill), s.Height(s.Fill), s.Padding(space2), s.Gap(space1)).Children(func() {
						for _, item := range invalid {
							item := item
							selected := func() bool { return !item.Busy && cleanupSel.Get()[item.ProfileID] }
							rowStyle := make([]s.Attr, 0, 8)
							rowStyle = append(rowStyle,
								s.Direction(s.Horizontal), s.Align(s.Start), s.Gap(space2), s.Padding(space2, space2), s.Radius(radiusSm),
								s.Width(s.Fill), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
								s.Background(s.Palette.Surface),
							)
							if item.Busy {
								rowStyle = append(rowStyle, s.Cursor(s.CursorPointer))
							} else {
								rowStyle = append(rowStyle, s.Cursor(s.CursorPointer), s.Hover(s.Background(s.Palette.SurfaceHover)))
							}
							if !item.Busy {
								rowStyle = append(rowStyle, s.When(selected, s.Of(s.BorderColor(s.Palette.Accent), s.Background(s.Palette.Accent.Alpha(0.06)))))
							}
							ui.Row().Style(rowStyle...).Label(tr("选择无效连接 ") + item.Name).OnClick(func() {
								if item.Busy {
									cleanupErr.Set(fmt.Sprintf(tr("连接“%s”处于在线状态，请先断开后再清理"), item.Name))
									return
								}
								cleanupSel.Update(func(m map[string]bool) map[string]bool {
									cp := maps.Clone(m)
									if cp == nil {
										cp = map[string]bool{}
									}
									if cp[item.ProfileID] {
										delete(cp, item.ProfileID)
									} else {
										cp[item.ProfileID] = true
									}
									return cp
								})
							}).Children(func() {
								ui.Box().Style(
									s.Width(14), s.Height(14), s.MinHeight(14), s.NoShrink(true), s.Margin(2, 0, 0, 0), s.Radius(radiusSm),
									s.BorderWidth(1), s.BorderColor(s.Palette.BorderStrong), s.Align(s.Center), s.Justify(s.Center),
									s.When(selected, s.Of(s.Background(s.Palette.Accent), s.BorderColor(s.Palette.Accent))),
									s.When(item.Busy, s.Of(s.Background(s.Palette.SurfaceHover), s.BorderColor(s.Palette.Border))),
								).Children(func() {
									ui.Show(func() bool { return selected() }, func() {
										ui.Text("✓").Style(s.FontSize(fs(fontCaption)), s.FontWeight(s.Bold), s.TextColor(s.Palette.Background))
									})
								})
								ui.Column().Style(s.Grow(1), s.MinWidth(0), s.Gap(space0)).Children(func() {
									ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
										ui.Text(item.Name).Style(small, s.FontWeight(s.Medium), s.SingleLine(true))
										if item.Env != "" {
											pill(envLabel(item.Env), envTone(item.Env))
										}
										if item.ReadOnly {
											pill(tr("只读"), "warning")
										}
										if item.Folder != "" {
											ui.Text(item.Folder).Style(tiny, muted, s.SingleLine(true))
										}
										if item.Busy {
											pill(tr("在线"), "accent")
										}
									})
									for _, issue := range item.Issues {
										ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Start), s.Gap(space1)).Children(func() {
											toneDot("danger")
											ui.Text(issue.Message).Style(tiny, s.TextColor(s.Palette.Danger), s.Grow(1), s.Wrap(true))
										})
									}
									if item.Busy {
										ui.Text(tr("在线连接需先断开后才能清理")).Style(tiny, s.TextColor(s.Palette.Warning))
									}
								})
							})
						}
					})
				})

				ui.Column().Style(s.Width(310), s.NoShrink(true), s.Gap(space2)).Children(func() {
					ui.Column().Style(cardCol, s.Gap(space2)).Children(func() {
						ui.Text(tr("清理操作")).Style(cardTitle)
						ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
							ui.Button(tr("全选可清理连接")).Style(secondaryBtn).Label(tr("全选可清理连接")).OnClick(func() {
								cleanupErr.Set("")
								cleanupSel.Set(func() map[string]bool {
									next := map[string]bool{}
									for _, item := range st.ScanInvalidProfiles() {
										if !item.Busy {
											next[item.ProfileID] = true
										}
									}
									return next
								}())
							})
							ui.Button(tr("清空已选")).Style(secondaryBtn).Label(tr("清空已选无效连接")).OnClick(func() {
								cleanupSel.Set(map[string]bool{})
								pending.Set(nil)
							})
						})
						ui.Text(func() string {
							return fmt.Sprintf(tr("已选 %d 个可清理连接"), len(selectedInvalid()))
						}).Style(hintStyle)
						ui.Button(tr("预览清理影响")).Style(primaryDanger).Label(tr("预览清理影响")).OnClick(func() {
							cleanupErr.Set("")
							targets := selectedInvalid()
							if len(targets) == 0 {
								pending.Set(nil)
								cleanupErr.Set(tr("请先勾选要清理的无效连接"))
								return
							}
							var reasons []string
							hasProd, hasRO := false, false
							for _, t := range targets {
								if t.Env == kafka.EnvProd {
									hasProd = true
								}
								if t.ReadOnly {
									hasRO = true
								}
							}
							if hasProd {
								reasons = append(reasons, tr("包含生产环境（prod）连接"))
							}
							if hasRO {
								reasons = append(reasons, tr("包含只读保护连接"))
							}
							ids := make([]string, 0, len(targets))
							for _, t := range targets {
								ids = append(ids, t.ProfileID)
							}
							pending.Set(&cleanupConfirm{
								IDs:     ids,
								Targets: targets,
								Risky:   len(reasons) > 0,
								Reasons: reasons,
							})
						})
						ui.Text(tr("清理会同步移除标签页、快照与隔离凭据")).Style(hintStyle, s.Wrap(true)).Tooltip(tr("仅可清理配置无效的连接；清理结果一次性持久化。"))
					})
					ui.Show(func() bool { return pending.Get() != nil }, func() {
						ui.Dynamic(func() {
							cur := pending.Get()
							if cur == nil {
								return
							}
							ui.Column().Style(
								s.Width(s.Fill), s.Padding(space3), s.Gap(space2), s.Radius(radiusMd), s.BorderWidth(1),
								s.Background(s.Palette.Surface),
								s.When(cur.Risky, s.Of(s.BorderColor(s.Palette.Warning), s.Background(s.Palette.Warning.Alpha(0.08)))),
							).Children(func() {
								ui.Text(fmt.Sprintf(tr("将删除 %d 个无效连接："), len(cur.Targets))).Style(small, s.FontWeight(s.Semibold))
								names := make([]string, 0, len(cur.Targets))
								for _, t := range cur.Targets {
									names = append(names, t.Name)
								}
								if len(names) > 10 {
									ui.Text(strings.Join(names[:10], "、")+fmt.Sprintf(tr("… 等共 %d 个"), len(names))).Style(hintStyle, s.Wrap(true))
								} else {
									ui.Text(strings.Join(names, "、")).Style(hintStyle, s.Wrap(true))
								}
								if cur.Risky {
									ui.Text(tr("高风险清理：")+strings.Join(cur.Reasons, tr("、"))+tr("。请核对后再次点击下方确认按钮。")).
										Style(s.FontSize(fs(fontBody)), s.FontWeight(s.Medium), s.TextColor(s.Palette.Warning), s.Wrap(true))
								}
								ui.Row().Style(s.Justify(s.End), s.Gap(space2)).Children(func() {
									ui.Button(tr("取消清理")).Style(secondaryBtn).Label(tr("取消清理")).OnClick(func() { pending.Set(nil) })
									apply := func() {
										cur := pending.Peek()
										if cur == nil {
											return
										}
										res, err := st.CleanupInvalidProfiles(c, cur.IDs)
										if err != nil {
											cleanupErr.Set(err.Error())
											pending.Set(nil)
											return
										}
										pending.Set(nil)
										cleanupErr.Set("")
										if res.Deleted > 0 {
											// Drop deleted IDs from the selection map.
											deleted := map[string]bool{}
											for _, id := range res.DeletedIDs {
												deleted[id] = true
											}
											cleanupSel.Update(func(m map[string]bool) map[string]bool {
												next := map[string]bool{}
												for id, on := range m {
													if on && !deleted[id] {
														next[id] = true
													}
												}
												return next
											})
										}
										if res.Deleted == 0 && len(res.Skipped) > 0 {
											cleanupErr.Set(tr("所选无效连接均处于连接状态，请先断开后再清理"))
											return
										}
										if len(res.Skipped) > 0 {
											c.Toast(fmt.Sprintf(tr("已清理 %d 个无效连接，另有 %d 个在线连接已跳过"), res.Deleted, len(res.Skipped)))
										} else {
											c.Toast(fmt.Sprintf(tr("已清理 %d 个无效连接"), res.Deleted))
										}
									}
									if cur.Risky {
										ui.Button(tr("确认高风险清理")).Style(primaryDanger).Label(tr("确认高风险清理")).OnClick(apply)
									} else {
										ui.Button(tr("确认清理")).Style(primaryDanger).Label(tr("确认清理")).OnClick(apply)
									}
								})
							})
						})
					})
				})
			})
		})
	})
}

// topicSideValues returns the seven compared field values in display order.
func topicSideValues(side state.TopicSide) []string {
	return []string{
		strconv.Itoa(side.Partitions),
		strconv.Itoa(side.Replication),
		side.ISR,
		side.MinISR,
		side.Compression,
		side.Cleanup,
		side.RetentionMs,
	}
}

func dashValue(v string) string {
	if strings.TrimSpace(v) == "" {
		return "—"
	}
	return v
}

// governanceComparePanel renders the read-only baseline vs target topic
// configuration comparison. Diffing cells are highlighted with the semantic
// warning color; single-side topics show a "仅基线"/"仅目标" pill.
func governanceComparePanel(st *state.AppState, c *ui.Context, baselineID, targetID *ui.Signal[string]) {
	profiles := st.Profiles.Peek()
	if len(profiles) < 2 {
		ui.Column().Style(s.Grow(1), s.Width(s.Fill), s.Padding(space4)).Children(func() {
			ui.Text(tr("至少需要两个连接才能进行 Topic 配置对比。")).Style(hintStyle, s.Padding(space2, space1))
		})
		return
	}
	opts := profileIDs(profiles)
	labelOf := func(id string) string {
		for _, p := range st.Profiles.Peek() {
			if p.ID == id {
				return fmt.Sprintf("%s（%s）", p.Name, envLabel(p.Env))
			}
		}
		return id
	}
	filter := ui.NewSignal("")
	running := ui.NewSignal(false)
	errSig := ui.NewSignal("")
	result := ui.NewSignal[*state.TopicCompareResult](nil)
	jobSig := ui.NewSignal[*topicCompareJob](nil)
	ui.OnCleanup(func() {
		if job := jobSig.Peek(); job != nil {
			job.cancel()
		}
	})

	runCompare := func() {
		if running.Peek() {
			return
		}
		b, t := baselineID.Peek(), targetID.Peek()
		if b == "" || t == "" {
			errSig.Set(tr("请选择基准连接和目标连接"))
			return
		}
		if b == t {
			errSig.Set(tr("基准连接和目标连接不能相同"))
			return
		}
		errSig.Set("")
		result.Set(nil)
		ctx, cancel := context.WithCancel(context.Background())
		job := &topicCompareJob{cancel: cancel}
		jobSig.Set(job)
		running.Set(true)
		q := filter.Peek()
		go func() {
			res, err := st.CompareTopicConfigs(ctx, b, t, q)
			c.Post(func() {
				if jobSig.Peek() != job {
					return
				}
				jobSig.Set(nil)
				running.Set(false)
				if err != nil {
					if ctx.Err() != nil || strings.Contains(err.Error(), "context canceled") {
						errSig.Set(tr("对比已取消"))
					} else {
						errSig.Set(err.Error())
					}
					return
				}
				result.Set(res)
			})
		}()
	}

	ui.Column().Style(s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Height(s.Fill), s.Padding(space4), s.Gap(space3)).Children(func() {
		ui.Column().Style(s.Width(s.Fill), s.Gap(space1)).Children(func() {
			ui.Text(tr("Topic 配置对比")).Style(cardTitle).
				Tooltip(tr("只读对比两个连接的 Topic 元数据与配置描述，不修改任何集群配置；单元格上方为基线值、下方为目标值，差异项以警示色高亮。"))
		})

		ui.Column().Style(cardCol, s.Gap(space3)).Children(func() {
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.End), s.Gap(space3), s.Wrap(true)).Children(func() {
				ui.Column().Style(s.Grow(1), s.MinWidth(200), s.Gap(space1)).Children(func() {
					ui.Text(tr("基准连接")).Style(fieldLabelStyle)
					ui.SelectNamed(baselineID, opts, labelOf).Label(tr("基准连接")).Style(s.Width(s.Fill))
				})
				ui.Column().Style(s.Grow(1), s.MinWidth(200), s.Gap(space1)).Children(func() {
					ui.Text(tr("目标连接")).Style(fieldLabelStyle)
					ui.SelectNamed(targetID, opts, labelOf).Label(tr("目标连接")).Style(s.Width(s.Fill))
				})
				ui.Column().Style(s.Grow(1), s.MinWidth(200), s.Gap(space1)).Children(func() {
					ui.Text(tr("Topic 过滤（可选）")).Style(fieldLabelStyle)
					ui.TextInput(filter).Placeholder(tr("包含的关键词，留空对比全部")).Label(tr("Topic 过滤")).Style(s.Width(s.Fill))
				})
			})
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
				ui.Dynamic(func() {
					busy := running.Get()
					if busy {
						ui.Spinner().Style(s.Width(iconMd), s.Height(iconMd))
					}
					btn := ui.PrimaryButton(func() string {
						if busy {
							return tr("对比中…")
						}
						return tr("开始对比")
					}).Style(smallBtn).Label(tr("开始 Topic 配置对比")).Disabled(func() bool { return running.Get() })
					btn.OnClick(runCompare)
					if busy {
						ui.Button(tr("取消对比")).Style(secondaryBtn).Label(tr("取消 Topic 配置对比")).OnClick(func() {
							if job := jobSig.Peek(); job != nil {
								job.cancel()
							}
						})
					}
				})
				ui.Text(tr("只读对比 · 单侧 Topic 标记为仅基线 / 仅目标")).Style(hintStyle, s.Grow(1), s.Wrap(true))
			})
			errorBanner(func() string { return errSig.Get() })
		})

		ui.Dynamic(func() {
			res := result.Get()
			if res == nil {
				return
			}
			ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Wrap(true)).Children(func() {
				pill(fmt.Sprintf(tr("共同 %d"), res.Common), "accent")
				if res.Diffs > 0 {
					pill(fmt.Sprintf(tr("差异 %d"), res.Diffs), "warning")
				} else {
					pill(fmt.Sprintf(tr("差异 %d"), res.Diffs), "success")
				}
				pill(fmt.Sprintf(tr("仅基准 %d"), res.OnlyBaseline), "")
				pill(fmt.Sprintf(tr("仅目标 %d"), res.OnlyTarget), "")
				ui.Text(fmt.Sprintf(tr("耗时 %d ms"), res.ElapsedMs)).Style(tiny, muted)
			})
			for _, w := range res.Warnings {
				ui.Text(w).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Warning))
			}
			if res.Diffs == 0 && res.OnlyBaseline == 0 && res.OnlyTarget == 0 {
				ui.Text(tr("无差异")).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Success)).Tooltip(tr("两侧 Topic 配置完全一致，未发现参数漂移。"))
			}
		})

		ui.Column().Style(
			s.Grow(1), s.MinHeight(0), s.Width(s.Fill), s.Height(s.Fill), s.Padding(space3), s.Gap(space2),
			s.BorderWidth(1), s.BorderColor(s.Palette.Border), s.Radius(radiusLg), s.Background(s.Palette.Surface),
			s.Overflow(s.Clip),
		).Children(func() {
			ui.Dynamic(func() {
				res := result.Get()
				if res == nil || len(res.Rows) == 0 {
					ui.Column().Style(
						s.Grow(1), s.Width(s.Fill), s.Height(s.Fill), s.Align(s.Center), s.Justify(s.Center), s.Gap(space2), s.Padding(space4),
					).Children(func() {
						ui.Text(tr("选择基准与目标连接后开始对比")).Style(hintStyle, s.Wrap(true))
						ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2), s.Wrap(true), s.Justify(s.Center)).Children(func() {
							for _, label := range []string{
								tr("分区数"), tr("副本数"), "ISR", "min.insync.replicas",
								"compression.type", "cleanup.policy", "retention.ms",
							} {
								pill(label, "")
							}
						})
					})
					return
				}
				// Table header: Topic + seven field columns.
				fieldLabels := []string{
					tr("分区数"), tr("副本数"), "ISR", "min.insync.replicas",
					"compression.type", "cleanup.policy", "retention.ms",
				}
				fieldWidths := []float32{44, 40, 34, 78, 76, 94, 92}
				ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space0), s.Padding(space0, space1)).Children(func() {
					ui.Text(tr("Topic")).Style(small, s.FontWeight(s.Semibold), s.Grow(1), s.MinWidth(140))
					for i, label := range fieldLabels {
						ui.Text(label).Style(tiny, s.FontWeight(s.Semibold), s.TextColor(s.Palette.TextMuted), s.Width(fieldWidths[i]), s.NoShrink(true), s.SingleLine(true)).Tooltip(label)
					}
				})
				ui.Box().Style(
					s.Grow(1), s.MinHeight(0), s.Width(s.Fill),
					s.BorderWidth(1), s.BorderColor(s.Palette.Border),
					s.Radius(radiusMd), s.Background(s.Palette.Background), s.Overflow(s.Clip),
				).Children(func() {
					ui.ScrollView().Style(s.Width(s.Fill), s.Height(s.Fill), s.Gap(space0), s.Padding(space1)).Children(func() {
						ui.For(func() []state.TopicDiffRow {
							r := result.Get()
							if r == nil {
								return nil
							}
							return r.Rows
						}, func(r state.TopicDiffRow) string { return r.Topic }, func(r state.TopicDiffRow) {
							diffSet := map[string]bool{}
							for _, f := range r.Fields {
								diffSet[f] = true
							}
							baseVals := topicSideValues(r.Baseline)
							targetVals := topicSideValues(r.Target)
							if r.OnlyIn == "baseline" {
								targetVals = make([]string, len(fieldLabels))
							} else if r.OnlyIn == "target" {
								baseVals = make([]string, len(fieldLabels))
							}
							ui.Column().Style(s.Width(s.Fill), s.Gap(space0)).Children(func() {
								ui.Row().Style(
									s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space0), s.Padding(space0, space1), s.Radius(radiusSm),
									s.When(r.Diff || r.OnlyIn != "", s.Background(s.Palette.SurfaceHover)),
								).Children(func() {
									ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1), s.Grow(1), s.MinWidth(140)).Children(func() {
										ui.Text(r.Topic).Style(small, s.FontWeight(s.Medium), s.SingleLine(true), s.Grow(1)).Tooltip(r.Topic)
									})
									if r.OnlyIn == "baseline" {
										pill(tr("仅基线"), "warning")
									} else if r.OnlyIn == "target" {
										pill(tr("仅目标"), "accent")
									}
									for i, label := range fieldLabels {
										differs := diffSet[label]
										cellAttr := s.Of(s.Padding(space0, space1), s.Radius(radiusSm), s.Gap(space0), s.Width(fieldWidths[i]), s.NoShrink(true))
										if differs {
											cellAttr = s.Of(cellAttr, s.Background(s.Palette.Warning.Alpha(0.14)))
										}
										ui.Column().Style(cellAttr).Children(func() {
											baseStyle := s.Of(tiny, s.SingleLine(true))
											targetStyle := s.Of(tiny, s.SingleLine(true))
											if differs {
												baseStyle = s.Of(baseStyle, s.TextColor(s.Palette.Warning), s.FontWeight(s.Semibold))
												targetStyle = s.Of(targetStyle, s.TextColor(s.Palette.Warning), s.FontWeight(s.Semibold))
											} else {
												baseStyle = s.Of(baseStyle, muted)
												targetStyle = s.Of(targetStyle, muted)
											}
											ui.Text(dashValue(baseVals[i])).Style(baseStyle)
											ui.Text(dashValue(targetVals[i])).Style(targetStyle)
										})
									}
								})
								if len(r.Errors) > 0 {
									ui.Text(strings.Join(r.Errors, "；")).Style(tiny, s.TextColor(s.Palette.Danger), s.Wrap(true), s.Padding(0, space2))
								}
							})
						})
					})
				})
			})
		})
	})
}
