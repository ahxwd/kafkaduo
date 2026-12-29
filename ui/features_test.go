// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"net"
	"strings"
	"testing"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// TestBlackBoxRightClickConnectionMenu drives connect, expand/collapse and
// disconnect from the right-click context menu of a sidebar connection row.
func TestBlackBoxRightClickConnectionMenu(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "bb-ctx"
	p.Name = "右键黑盒"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-bb-ctx"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	hasMenu := func(want string) bool {
		for _, label := range testMenu(tt) {
			if label == want {
				return true
			}
		}
		return false
	}
	requireMenu := func(step string, wants ...string) {
		t.Helper()
		menu := testMenu(tt)
		for _, want := range wants {
			if !hasMenu(want) {
				t.Fatalf("%s: context menu missing %q; menu=%q", step, want, menu)
			}
		}
	}

	row := "展开或收起 " + p.Name
	// Idle row: right-click offers connect, expand and edit/duplicate/delete.
	if err := tt.RightClick(row); err != nil {
		t.Fatalf("right-click idle row: %v (texts=%q)", err, tt.Texts())
	}
	requireMenu("idle", "连接", "展开", "编辑连接", "复制连接", "删除连接")
	if err := chooseTestMenu(t, tt, "连接"); err != nil {
		t.Fatalf("connect from context menu: %v (menu=%q)", err, testMenu(tt))
	}
	waitFor(t, tt, "connected", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected && len(st.Runtime(p.ID).Topics.Peek()) == 1
	})

	// Connected row: right-click offers reconnect, disconnect and collapse.
	if err := tt.RightClick(row); err != nil {
		t.Fatalf("right-click connected row: %v (texts=%q)", err, tt.Texts())
	}
	requireMenu("connected", "收起", "重新连接", "断开连接")
	if err := chooseTestMenu(t, tt, "收起"); err != nil {
		t.Fatalf("collapse from context menu: %v (menu=%q)", err, testMenu(tt))
	}
	tt.Frame()
	if tt.HasText("刷新 Topic 列表") {
		t.Errorf("tree not collapsed via context menu; texts=%q", tt.Texts())
	}

	// Right-click again: collapsed row offers expand.
	if err := tt.RightClick(row); err != nil {
		t.Fatalf("right-click collapsed row: %v (texts=%q)", err, tt.Texts())
	}
	requireMenu("collapsed", "展开")
	if err := chooseTestMenu(t, tt, "展开"); err != nil {
		t.Fatalf("expand from context menu: %v (menu=%q)", err, testMenu(tt))
	}
	tt.Frame()
	if !tt.HasText("刷新 Topic 列表") || !tt.HasText("orders") {
		t.Errorf("tree not expanded via context menu; texts=%q", tt.Texts())
	}

	// Disconnect from the context menu.
	if err := tt.RightClick(row); err != nil {
		t.Fatalf("right-click for disconnect: %v (texts=%q)", err, tt.Texts())
	}
	requireMenu("disconnect", "断开连接")
	if err := chooseTestMenu(t, tt, "断开连接"); err != nil {
		t.Fatalf("disconnect from context menu: %v (menu=%q)", err, testMenu(tt))
	}
	waitFor(t, tt, "disconnected", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusIdle
	})
	if tt.HasText("刷新 Topic 列表") {
		t.Errorf("tree still expanded after disconnect; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestBlackBoxMultiConnectionSidebarTopics keeps two kfake clusters online at
// the same time: both connected sidebar trees show their own topics and
// consumer-group state, and clicking a topic switches the workspace to that
// cluster.
func TestBlackBoxMultiConnectionSidebarTopics(t *testing.T) {
	clusterA := kfake.MustCluster(kfake.SeedTopics(1, "orders-a"))
	defer clusterA.Close()
	clusterB := kfake.MustCluster(kfake.SeedTopics(1, "payments-b"))
	defer clusterB.Close()

	a := kafka.NewProfile()
	a.ID = "multi-a"
	a.Name = "集群A"
	a.BootstrapServers = strings.Join(clusterA.ListenAddrs(), ",")
	a.ClientID = "kafkaduo-multi-a"
	b := kafka.NewProfile()
	b.ID = "multi-b"
	b.Name = "集群B"
	b.BootstrapServers = strings.Join(clusterB.ListenAddrs(), ",")
	b.ClientID = "kafkaduo-multi-b"

	st := newTestState(t, a, b)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	connectProfile(t, tt, a.Name)
	waitFor(t, tt, "A connected", func() bool {
		return st.ConnStateOf(a.ID).Status == state.StatusConnected && len(st.Runtime(a.ID).Topics.Peek()) == 1
	})
	connectProfile(t, tt, b.Name)
	waitFor(t, tt, "B connected", func() bool {
		return st.ConnStateOf(b.ID).Status == state.StatusConnected && len(st.Runtime(b.ID).Topics.Peek()) == 1
	})
	waitFor(t, tt, "both group lists loaded", func() bool {
		return st.Runtime(a.ID).Groups.Loaded.Peek() && st.Runtime(b.ID).Groups.Loaded.Peek()
	})

	// Both connected profiles are expanded and show their own topic.
	if !tt.HasText("orders-a") || !tt.HasText("payments-b") {
		t.Fatalf("both sidebar trees should show their topics; texts=%q", tt.Texts())
	}
	if got := st.Runtime(a.ID).Topics.Peek(); len(got) != 1 || got[0].Name != "orders-a" {
		t.Errorf("A runtime topics = %+v", got)
	}
	if got := st.Runtime(b.ID).Topics.Peek(); len(got) != 1 || got[0].Name != "payments-b" {
		t.Errorf("B runtime topics = %+v", got)
	}
	if st.ActiveProfileID.Peek() != b.ID {
		t.Errorf("active after connecting B = %q, want B", st.ActiveProfileID.Peek())
	}
	if st.Runtime(a.ID).Groups.GroupsProfile.Peek() != a.ID || st.Runtime(b.ID).Groups.GroupsProfile.Peek() != b.ID {
		t.Errorf("groups profile mismatch: A=%q B=%q",
			st.Runtime(a.ID).Groups.GroupsProfile.Peek(), st.Runtime(b.ID).Groups.GroupsProfile.Peek())
	}

	// Clicking A's topic switches the workspace to A and opens its topic tab.
	if err := tt.Click("orders-a"); err != nil {
		t.Fatalf("open A topic: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "A topic tab", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		if !ok || tab.Kind != state.TabTopic || tab.ProfileID != a.ID || tab.Topic != "orders-a" {
			return false
		}
		d := st.TopicDataFor(tab.ID, tab.Topic)
		return d.Fetched.Peek() && !d.Loading.Peek()
	})
	if st.ActiveProfileID.Peek() != a.ID {
		t.Errorf("active after opening A topic = %q, want A", st.ActiveProfileID.Peek())
	}
	if got := st.Topics.Peek(); len(got) != 1 || got[0].Name != "orders-a" {
		t.Errorf("active view topics after switching to A = %+v", got)
	}
	if !tt.HasText("payments-b") {
		t.Errorf("B topic row disappeared after switching to A; texts=%q", tt.Texts())
	}

	// Clicking B's topic switches back to B.
	if err := tt.Click("payments-b"); err != nil {
		t.Fatalf("open B topic: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "B topic tab", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		if !ok || tab.Kind != state.TabTopic || tab.ProfileID != b.ID || tab.Topic != "payments-b" {
			return false
		}
		d := st.TopicDataFor(tab.ID, tab.Topic)
		return d.Fetched.Peek() && !d.Loading.Peek()
	})
	if st.ActiveProfileID.Peek() != b.ID {
		t.Errorf("active after opening B topic = %q, want B", st.ActiveProfileID.Peek())
	}
	if got := st.Topics.Peek(); len(got) != 1 || got[0].Name != "payments-b" {
		t.Errorf("active view topics after switching to B = %+v", got)
	}
	checkClean(t, tt)
}

// TestBlackBoxConnectionDialogConnectivity checks the discovery connectivity
// test button for both reachable and unreachable endpoints, and that the
// connection dialog exposes the optional folder field.
func TestBlackBoxConnectionDialogConnectivity(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("new connection: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("分组（可选）") {
		t.Errorf("folder field missing in connection dialog; texts=%q", tt.Texts())
	}

	if err := tt.Click("bootstrap.servers"); err != nil {
		t.Fatalf("focus bootstrap: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type(ln.Addr().String())
	if err := tt.Click("测试连通性"); err != nil {
		t.Fatalf("click connectivity test: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "reachable connectivity result", func() bool {
		return tt.HasText("1/1 个可连通")
	})
	if !tt.HasText("Bootstrap 地址") || !tt.HasText(ln.Addr().String()) {
		t.Errorf("connectivity result missing target; texts=%q", tt.Texts())
	}

	// Replace with an unreachable endpoint and test again.
	if err := tt.Click("bootstrap.servers"); err != nil {
		t.Fatalf("focus bootstrap again: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("127.0.0.1:1")
	if err := tt.Click("测试连通性"); err != nil {
		t.Fatalf("click connectivity test (fail): %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "unreachable connectivity result", func() bool {
		return tt.HasText("全部不可达")
	})
	if !tt.HasText("连接被拒绝") && !tt.HasText("超时") {
		t.Errorf("unreachable detail missing; texts=%q", tt.Texts())
	}

	// ZooKeeper discovery probes the ZooKeeper hosts instead.
	if err := tt.Click("ZooKeeper 发现"); err != nil {
		t.Fatalf("switch discovery: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("ZooKeeper hosts"); err != nil {
		t.Fatalf("focus zk hosts: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type(ln.Addr().String())
	if err := tt.Click("测试连通性"); err != nil {
		t.Fatalf("click connectivity test (zk): %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "zk connectivity result", func() bool {
		return tt.HasText("发现地址（Bootstrap + ZooKeeper）：仅 1/2 个可连通（其余不可达）")
	})
	if !tt.HasText(ln.Addr().String()) || !tt.HasText("127.0.0.1:1") {
		t.Errorf("combined connectivity targets missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}
