// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
	"mygo-kafkatool/update"
)

// notificationItem is one entry in the in-memory UI notification center. It is
// pure presentation state derived from existing signals and toasts; nothing is
// persisted or sent anywhere.
type notificationItem struct {
	ID     int
	Title  string
	Detail string
	Kind   string // "info" | "success" | "warning" | "error"
	At     string
	Read   bool
}

// notificationCenter aggregates recent UI events (update available, memory
// release, connection failures, load errors) into a small in-memory list.
type notificationCenter struct {
	entries *ui.Signal[[]notificationItem]
	open    *ui.Signal[bool]
	seq     int
	lastVer string
}

func newNotificationCenter() *notificationCenter {
	return &notificationCenter{
		entries: ui.NewSignalFunc[[]notificationItem](nil, slices.Equal),
		open:    ui.NewSignal(false),
	}
}

func (n *notificationCenter) add(title, detail, kind string) {
	if n == nil || (title == "" && detail == "") {
		return
	}
	n.seq++
	item := notificationItem{
		ID:     n.seq,
		Title:  title,
		Detail: detail,
		Kind:   kind,
		At:     time.Now().Format("15:04:05"),
	}
	// De-duplicate consecutive identical notifications (for example the same
	// release signal firing twice).
	cur := n.entries.Peek()
	if len(cur) > 0 {
		last := cur[len(cur)-1]
		if last.Title == title && last.Detail == detail && !last.Read {
			return
		}
	}
	n.entries.Update(func(list []notificationItem) []notificationItem {
		next := append([]notificationItem(nil), list...)
		next = append(next, item)
		if len(next) > 50 {
			next = next[len(next)-50:]
		}
		return next
	})
}

func (n *notificationCenter) unread() int {
	if n == nil {
		return 0
	}
	count := 0
	for _, it := range n.entries.Peek() {
		if !it.Read {
			count++
		}
	}
	return count
}

func (n *notificationCenter) markAllRead() {
	if n == nil {
		return
	}
	n.entries.Update(func(list []notificationItem) []notificationItem {
		changed := false
		next := make([]notificationItem, len(list))
		for i, it := range list {
			if !it.Read {
				it.Read = true
				changed = true
			}
			next[i] = it
		}
		if !changed {
			return list
		}
		return next
	})
}

func (n *notificationCenter) clear() {
	if n == nil {
		return
	}
	n.entries.Set(nil)
}

// Sidebar locate kinds beyond workspace tab kinds: quick jumps to a section
// requested from the scrollbar shortcut menu.
const (
	sidebarLocateCluster = "sidebar-cluster"
	sidebarLocateLogDirs = "sidebar-logdirs"
	sidebarLocateTopics  = "sidebar-topics"
	sidebarLocateGroups  = "sidebar-groups"
)

// sidebarLocate is a one-shot request to reveal a workspace tab's target in
// the sidebar tree. Seq makes repeated clicks on the same tab re-trigger the
// scroll even when the target did not change.
type sidebarLocate struct {
	Seq       int
	ProfileID string
	Kind      string
	Name      string
}

// shellState holds UI-only state shared by the root chrome, sidebar and status
// bar (and by the status-bar copies pinned inside dialogs). It is keyed by the
// AppState pointer so separate test states or windows never share UI state.
type shellState struct {
	once sync.Once
	st   *state.AppState

	editing      *ui.Signal[*kafka.ClusterProfile]
	folderEditor *ui.Signal[*folderEdit]
	notif        *notificationCenter

	allTabsOpen  *ui.Signal[bool]
	allTabsQuery *ui.Signal[string]
	paletteOpen  *ui.Signal[bool]
	paletteQuery *ui.Signal[string]
	paletteIndex *ui.Signal[int]
	locate       *ui.Signal[sidebarLocate]
	locateSeq    int
	// locateRootSeq / locateTreeSeq remember which locate request each mounted
	// component already consumed, so a stale request never replays after a
	// sidebar or connection-tree rebuild.
	locateRootSeq int
	locateTreeSeq map[string]int

	// Batch governance dialogs: the modal request (which tab, preselected
	// connections/folder) and a parsed template awaiting import strategy.
	governance *ui.Signal[*governanceRequest]
	importTpl  *ui.Signal[*templateImportRequest]
}

func (sh *shellState) locateTreeHandled(profileID string, seq int) bool {
	return sh.locateTreeSeq[profileID] >= seq
}

func (sh *shellState) markLocateTree(profileID string, seq int) {
	if sh.locateTreeSeq == nil {
		sh.locateTreeSeq = map[string]int{}
	}
	if seq > sh.locateTreeSeq[profileID] {
		sh.locateTreeSeq[profileID] = seq
	}
}

var shellStates sync.Map

// shellFor returns the persistent UI shell state of one AppState.
func shellFor(st *state.AppState) *shellState {
	if st == nil {
		return &shellState{
			editing:      ui.NewSignal[*kafka.ClusterProfile](nil),
			folderEditor: ui.NewSignal[*folderEdit](nil),
			notif:        newNotificationCenter(),
			allTabsOpen:  ui.NewSignal(false),
			allTabsQuery: ui.NewSignal(""),
			paletteOpen:  ui.NewSignal(false),
			paletteQuery: ui.NewSignal(""),
			paletteIndex: ui.NewSignal(0),
			locate:       ui.NewSignal(sidebarLocate{}),
			governance:   ui.NewSignal[*governanceRequest](nil),
			importTpl:    ui.NewSignal[*templateImportRequest](nil),
		}
	}
	if v, ok := shellStates.Load(st); ok {
		return v.(*shellState)
	}
	sh := &shellState{
		st:           st,
		editing:      ui.NewSignal[*kafka.ClusterProfile](nil),
		folderEditor: ui.NewSignal[*folderEdit](nil),
		notif:        newNotificationCenter(),
		allTabsOpen:  ui.NewSignal(false),
		allTabsQuery: ui.NewSignal(""),
		paletteOpen:  ui.NewSignal(false),
		paletteQuery: ui.NewSignal(""),
		paletteIndex: ui.NewSignal(0),
		locate:       ui.NewSignal(sidebarLocate{}),
		governance:   ui.NewSignal[*governanceRequest](nil),
		importTpl:    ui.NewSignal[*templateImportRequest](nil),
	}
	actual, _ := shellStates.LoadOrStore(st, sh)
	return actual.(*shellState)
}

// init wires the UI notification center to existing state signals exactly
// once per AppState. All callbacks run on the UI thread.
func (sh *shellState) init(st *state.AppState) {
	if sh == nil || st == nil {
		return
	}
	sh.once.Do(func() {
		nc := sh.notif
		ui.Watch(st.MemoryReleaseNote.Get, func(note, prev string) {
			if note == "" || note == prev || note == tr("正在释放内存…") {
				return
			}
			nc.add(tr("已释放内存"), note, "success")
		})
		ui.Watch(st.Update.Release.Get, func(rel, prev *update.Release) {
			if rel == nil || rel.Version == "" || rel.Version == nc.lastVer {
				return
			}
			if prev != nil && prev.Version == rel.Version {
				return
			}
			nc.lastVer = rel.Version
			detail := tr("在设置 → 关于中查看更新详情并立即更新")
			if rel.Notes != "" {
				detail = rel.Notes
				if rs := []rune(detail); len(rs) > 120 {
					detail = string(rs[:119]) + "…"
				}
			}
			nc.add(tr("发现新版本 v")+rel.Version, detail, "info")
		})
		ui.Watch(st.LoadErr.Get, func(msg, prev string) {
			if msg == "" || msg == prev {
				return
			}
			nc.add(tr("读取本地配置失败"), msg, "error")
		})
		// Batch connectivity check finished: write the summary and failure
		// details into the notification center so the result is kept even
		// after the governance dialog is closed.
		ui.WatchFunc(st.BatchCheck.Progress.Get, func(p, prev state.ConnCheckProgress) {
			if p.Total == 0 || !prev.Running || p.Running {
				return
			}
			title, detail, kind := batchCheckNotice(p, st.BatchCheck.Results.Peek())
			nc.add(title, detail, kind)
		}, func(a, b state.ConnCheckProgress) bool { return a == b })
		ui.WatchFunc(st.ConnStates.Get, func(states map[string]state.ConnState, prev map[string]state.ConnState) {
			for id, cs := range states {
				if cs.Status != state.StatusError {
					continue
				}
				if pcs, ok := prev[id]; ok && pcs.Status == state.StatusError && pcs.Message == cs.Message {
					continue
				}
				name := id
				if p, ok := st.Profile(id); ok {
					name = p.Name
				}
				detail := cs.Message
				if detail == "" {
					detail = tr("请检查地址与认证配置后重试")
				}
				nc.add(tr("连接失败：")+name, detail, "error")
			}
		}, maps.Equal)
		// Controller change detected by a broker/health refresh: keep a short
		// notice in the notification center so the switch is not missed when
		// the overview is not visible.
		ui.WatchFunc(st.ControllerChange.Get, func(ev, prev state.ControllerChange) {
			if ev.Seq == 0 || ev.Seq == prev.Seq {
				return
			}
			nc.add(tr("Controller 已切换"), fmt.Sprintf(tr("%s：Broker %d → Broker %d"), ev.ProfileName, ev.Old, ev.New), "info")
		}, func(a, b state.ControllerChange) bool { return a.Seq == b.Seq })
	})
}

// notificationCenterOverlay renders the notification list as a compact panel
// anchored above the bottom-right status bar.
func notificationCenterOverlay(st *state.AppState) {
	sh := shellFor(st)
	if sh == nil || sh.notif == nil {
		return
	}
	ui.Show(sh.notif.open, func() {
		ui.Overlay(func() {
			ui.Box().Style(
				s.Position(s.Absolute), s.Left(0), s.Right(0), s.Top(0), s.Bottom(statusBarHeight),
				s.Background(s.Transparent),
			).OnPointer(func(ev ui.PointerEvent) {
				if ev.Kind == ui.PointerPress {
					sh.notif.open.Set(false)
				}
			})
			ui.Column().Style(
				s.Position(s.Absolute), s.Right(12), s.Bottom(statusBarHeight+8),
				s.Width(360), s.MaxWidth(360), s.Padding(space3), s.Gap(space2), s.Radius(radiusLg),
				s.Background(s.Palette.Background), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
				s.Shadow(s.BoxShadow{Y: 8, Blur: 24, Color: s.RGBA(0, 0, 0, 0.24)}),
			).OnClick(func() {}).Children(func() {
				ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1)).Children(func() {
					ui.Text(tr("通知中心")).Style(cardTitle)
					ui.Text(func() string {
						return itoa(len(sh.notif.entries.Get()))
					}).Style(tiny, muted)
					ui.Spacer()
					ui.Button(tr("清空")).Label(tr("清空通知")).Style(ghostBtn).OnClick(func() {
						sh.notif.clear()
					})
					ui.Button("×").Label(tr("关闭通知中心")).Tooltip(tr("关闭")).Style(sidebarIconBtn).OnClick(func() {
						sh.notif.open.Set(false)
					})
				})
				ui.Show(func() bool { return len(sh.notif.entries.Get()) == 0 }, func() {
					ui.Text(tr("暂无通知")).Style(hintStyle, s.Padding(space2, space0))
				})
				ui.Column().Style(s.MaxHeight(340), s.Gap(space1)).Children(func() {
					ui.For(func() []notificationItem {
						list := sh.notif.entries.Get()
						out := make([]notificationItem, len(list))
						for i := range list {
							out[i] = list[len(list)-1-i]
						}
						return out
					}, func(it notificationItem) int { return it.ID }, func(it notificationItem) {
						tone := ""
						switch it.Kind {
						case "error":
							tone = "danger"
						case "warning":
							tone = "warning"
						case "success":
							tone = "success"
						case "info":
							tone = "accent"
						}
						ui.Column().Style(
							s.Width(s.Fill), s.Padding(space2, space2), s.Gap(space0), s.Radius(radiusSm),
							s.Background(s.Palette.Surface), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
						).Children(func() {
							ui.Row().Style(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space2)).Children(func() {
								toneDot(tone)
								ui.Text(it.Title).Style(small, s.FontWeight(s.Medium), s.Grow(1), s.SingleLine(true)).Tooltip(it.Title)
								ui.Text(it.At).Style(tiny, muted, s.NoWrap(true))
							})
							if it.Detail != "" {
								ui.Text(it.Detail).Style(tiny, muted, s.Wrap(true))
							}
						})
					})
				})
			})
		})
	})
}
