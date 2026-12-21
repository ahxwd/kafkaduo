// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// TestReadOnlyBlocksKSQLWriteStatements verifies the state layer rejects
// mutating ksqlDB statements on read-only profiles before creating history or
// starting a background request.
func TestReadOnlyBlocksKSQLWriteStatements(t *testing.T) {
	p := kafka.NewProfile()
	p.ID = "ro-ksql"
	p.Name = "只读 ksql"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-ro-ksql"
	p.ReadOnly = true
	p.KSQLDBURL = "http://127.0.0.1:1"
	st := newV014State(t, p)
	krt := st.KSQLDBFor(p.ID)

	for _, sql := range []string{
		"CREATE STREAM FOO (ID BIGINT) WITH (KAFKA_TOPIC='foo', VALUE_FORMAT='JSON');",
		"DROP STREAM ORDERS;",
		"INSERT INTO ORDERS VALUES (1);",
		"TERMINATE CTAS_1;",
		"SELECT 1; DROP STREAM ORDERS;",
	} {
		krt.ResultErr.Set("")
		krt.ResultStatus.Set("")
		st.RunKSQL(nil, p.ID, sql)
		if krt.Running.Peek() {
			t.Fatalf("ksqlDB write started on read-only profile: %q", sql)
		}
		if got := krt.ResultErr.Peek(); !strings.Contains(got, "只读模式已开启") {
			t.Errorf("ResultErr for %q = %q, want read-only message", sql, got)
		}
		if got := krt.ResultStatus.Peek(); got != "执行失败" {
			t.Errorf("ResultStatus for %q = %q, want 执行失败", sql, got)
		}
	}
	if hist := st.KSQLHistory.Peek(); len(hist) != 0 {
		t.Errorf("blocked ksqlDB writes recorded history: %+v", hist)
	}
}

// TestReconnectResetsInFlightFlags verifies that reconnecting a connected
// profile clears every in-flight loading/saving/scanning flag of its tabs and
// modules; canceled callbacks are discarded, so stale true flags would leave
// the UI stuck until the tab is closed.
func TestReconnectResetsInFlightFlags(t *testing.T) {
	p := kafka.NewProfile()
	p.ID = "reconnect"
	p.Name = "重连"
	p.BootstrapServers = "127.0.0.1:1"
	p.ClientID = "kafkaduo-reconnect"
	st := newV014State(t, p)
	tab := v014TopicTab(p)
	st.Tabs.Set([]WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.Loading.Set(true)
	d.Sending.Set(true)
	d.ConfigLoading.Set(true)
	d.ConfigSaving.Set(true)
	d.ScanRunning.Set(true)
	d.SkewLoading.Set(true)
	tailCanceled, scanCanceled := false, false
	d.tailCancel = func() { tailCanceled = true }
	d.scanCancel = func() { scanCanceled = true }

	rt := st.Runtime(p.ID)
	rt.ACL.Loading.Set(true)
	rt.ACL.Submitting.Set(true)
	rt.Groups.Loading.Set(true)
	rt.Groups.Resetting.Set(true)
	rt.KSQL.Loading.Set(true)
	rt.KSQL.Running.Set(true)
	rt.TopicsLoading.Set(true)
	rt.HealthLoading.Set(true)
	st.TopicsLoading.Set(true)
	st.HealthLoading.Set(true)

	tt := ui.NewTester(func() {
		ui.Button("reconnect").OnClick(func() { st.ReconnectCluster(ui.Current(), p.ID) })
	}, 400, 200)
	t.Cleanup(tt.Close)
	if err := tt.Click("reconnect"); err != nil {
		t.Fatalf("click reconnect: %v", err)
	}

	if !tailCanceled || !scanCanceled {
		t.Errorf("in-flight tails/scans not canceled: tail=%v scan=%v", tailCanceled, scanCanceled)
	}
	flags := map[string]bool{
		"topic.Loading":         d.Loading.Peek(),
		"topic.Sending":         d.Sending.Peek(),
		"topic.ConfigLoading":   d.ConfigLoading.Peek(),
		"topic.ConfigSaving":    d.ConfigSaving.Peek(),
		"topic.ScanRunning":     d.ScanRunning.Peek(),
		"topic.SkewLoading":     d.SkewLoading.Peek(),
		"topic.TailRunning":     d.TailRunning.Peek(),
		"acl.Loading":           rt.ACL.Loading.Peek(),
		"acl.Submitting":        rt.ACL.Submitting.Peek(),
		"groups.Loading":        rt.Groups.Loading.Peek(),
		"groups.Resetting":      rt.Groups.Resetting.Peek(),
		"ksql.Loading":          rt.KSQL.Loading.Peek(),
		"ksql.Running":          rt.KSQL.Running.Peek(),
		"runtime.TopicsLoading": rt.TopicsLoading.Peek(),
		"runtime.HealthLoading": rt.HealthLoading.Peek(),
		"view.TopicsLoading":    st.TopicsLoading.Peek(),
		"view.HealthLoading":    st.HealthLoading.Peek(),
	}
	for name, still := range flags {
		if still {
			t.Errorf("%s still true after reconnect", name)
		}
	}

	// Wait for the failing connection attempt to settle so no background
	// goroutine outlives the tester.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		tt.Frame()
		if st.ConnStateOf(p.ID).Status == StatusError {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := st.ConnStateOf(p.ID).Status; got != StatusError {
		t.Fatalf("connection status after failed reconnect = %v, want StatusError", got)
	}
}
