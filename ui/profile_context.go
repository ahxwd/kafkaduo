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

// profileFirstAddress returns the first reachable endpoint of a connection
// (bootstrap brokers first, then ZooKeeper) for compact labels.
func profileFirstAddress(p kafka.ClusterProfile) string {
	raw := strings.TrimSpace(p.BootstrapServers)
	if raw == "" || !p.UsesBootstrap() {
		raw = strings.TrimSpace(p.ZKHosts)
	}
	if raw == "" {
		return ""
	}
	first := strings.TrimSpace(strings.Split(raw, ",")[0])
	if rs := []rune(first); len(rs) > 28 {
		first = string(rs[:27]) + "…"
	}
	return first
}

// profileAddressFull renders the complete configured address(es) for tooltips.
func profileAddressFull(p kafka.ClusterProfile) string {
	var parts []string
	if boot := strings.TrimSpace(p.BootstrapServers); boot != "" {
		parts = append(parts, "Bootstrap: "+boot)
	}
	if zk := strings.TrimSpace(p.ZKHosts); zk != "" && (p.ZKDiscoveryEnabled || p.DiscoveryMode == "zookeeper" || bootstrapEmpty(p)) {
		addr := "ZooKeeper: " + zk
		if chroot := kafka.ChrootDisplay(p.ZKChroot); chroot != "" && chroot != "/" {
			addr += " chroot " + chroot
		}
		parts = append(parts, addr)
	}
	if len(parts) == 0 {
		return "—"
	}
	return strings.Join(parts, " · ")
}

func bootstrapEmpty(p kafka.ClusterProfile) bool {
	return strings.TrimSpace(p.BootstrapServers) == ""
}

// profileTooltipText is the full hover tooltip for a connection shown in the
// workspace top bar and Topic / consumer-group headers: name, environment,
// complete address and client.id.
func profileTooltipText(p kafka.ClusterProfile) string {
	lines := []string{
		fmt.Sprintf("%s（%s）", strings.TrimSpace(p.Name), envLabel(p.Env)),
		tr("地址：") + profileAddressFull(p),
		"client.id: " + p.ClientID,
	}
	if folder := state.NormalizeFolderPathLenient(p.Folder); folder != "" {
		lines = append(lines, tr("文件夹：")+folder)
	}
	if url := strings.TrimSpace(p.KSQLDBURL); url != "" {
		lines = append(lines, "ksqlDB: "+url)
	}
	return strings.Join(lines, "\n")
}

// profileDisambiguationSuffix returns a compact suffix that tells apart
// connections sharing the same display name: first the distinct address, or a
// short tail of the id when even the address collides.
func profileDisambiguationSuffix(st *state.AppState, p kafka.ClusterProfile) string {
	name := strings.TrimSpace(p.Name)
	var peers []kafka.ClusterProfile
	for _, q := range st.Profiles.Peek() {
		if strings.EqualFold(strings.TrimSpace(q.Name), name) {
			peers = append(peers, q)
		}
	}
	if len(peers) <= 1 {
		return ""
	}
	if addr := profileFirstAddress(p); addr != "" {
		unique := true
		for _, q := range peers {
			if q.ID != p.ID && profileFirstAddress(q) == addr {
				unique = false
				break
			}
		}
		if unique {
			return addr
		}
	}
	id := strings.TrimSpace(p.ID)
	if len(id) > 6 {
		id = id[len(id)-6:]
	}
	if id != "" {
		return "#" + id
	}
	return ""
}

// profileTopTitle is the disambiguated display name used in the workspace
// headers: connection name plus the suffix only when another connection uses
// the same name.
func profileTopTitle(st *state.AppState, p kafka.ClusterProfile) string {
	name := strings.TrimSpace(p.Name)
	if name == "" {
		name = tr("未命名连接")
	}
	if suffix := profileDisambiguationSuffix(st, p); suffix != "" {
		return name + " · " + suffix
	}
	return name
}

// connStatusLabel renders a compact connection status label for tooltips.
func connStatusLabel(status string) string {
	switch status {
	case state.StatusConnected:
		return tr("已连接")
	case state.StatusConnecting:
		return tr("连接中…")
	case state.StatusError:
		return tr("连接失败")
	default:
		return tr("未连接")
	}
}

// workspaceTabTooltip is the hover description of a top tab strip chip: the
// tab type/title plus the cluster and connection it belongs to. It always
// resolves the tab's own ProfileID so same-named tabs of different clusters
// stay distinguishable.
func workspaceTabTooltip(st *state.AppState, tab state.WorkspaceTab) string {
	lines := []string{
		tr("标签类型：") + tabKindLabel(tab.Kind),
		tr("标签标题：") + tab.Title,
	}
	p, ok := st.Profile(tab.ProfileID)
	if !ok {
		return strings.Join(lines, "\n")
	}
	lines = append(lines,
		tr("所属连接：")+profileTopTitle(st, p),
		profileTooltipText(p),
		tr("连接状态：")+connStatusLabel(st.ConnStateOf(p.ID).Status),
		tr("连接 ID：")+p.ID,
	)
	return strings.Join(lines, "\n")
}

// connectionContext renders the inline connection identifier shown beside a
// Topic or consumer-group title: disambiguated connection name, environment
// badge and a tooltip with the full address and client.id.
func connectionContext(st *state.AppState, p kafka.ClusterProfile) {
	if strings.TrimSpace(p.ID) == "" && strings.TrimSpace(p.Name) == "" {
		return
	}
	title := profileTopTitle(st, p)
	ui.Row().Style(
		s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(space1),
		s.Padding(space0, space2), s.Radius(radiusSm),
		s.Background(s.Palette.SurfaceHover), s.NoShrink(true),
	).Tooltip(profileTooltipText(p)).Children(func() {
		ui.Text(title).Style(tiny, muted, s.SingleLine(true), s.MaxWidth(220))
		envBadge(p)
		if p.ReadOnly {
			readOnlyBadge()
		}
	})
}
