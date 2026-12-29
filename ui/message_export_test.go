// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

func setTestSaveDialog(t *testing.T, paths ...string) {
	t.Helper()
	var mu sync.Mutex
	queue := append([]string(nil), paths...)
	saveExportDialogMu.Lock()
	prev := saveExportDialog
	saveExportDialog = func(opts mygo.SaveDialogOptions) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(queue) == 0 {
			return "", nil
		}
		p := queue[0]
		queue = queue[1:]
		return p, nil
	}
	saveExportDialogMu.Unlock()
	t.Cleanup(func() {
		saveExportDialogMu.Lock()
		saveExportDialog = prev
		saveExportDialogMu.Unlock()
	})
}

func messageExportTestState(t *testing.T) (*state.AppState, *state.TopicData, []kafka.MessageRecord) {
	t.Helper()
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{
		Name: "orders", PartitionCount: 1, ReplicationFactor: 1, MessageCount: 3,
		Partitions: []kafka.PartitionWatermark{{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, End: 3, Count: 3}},
	}})
	st.TopicsProfile.Set(p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.Partitions.Set(st.Topics.Peek()[0].Partitions)
	msgs := []kafka.MessageRecord{
		{Topic: "orders", Partition: 0, Offset: 0, Timestamp: 1700000000000, Key: []byte("key-a"), Value: []byte("first-msg"), KeySize: 5, ValueSize: 9, KeyPreview: "key-a", ValPreview: "first-msg", PartitionStart: 0, PartitionEnd: 3},
		{Topic: "orders", Partition: 0, Offset: 1, Timestamp: 1700000001000, Key: []byte("key-b"), Value: []byte(`{"n":2}`), KeySize: 5, ValueSize: 7, KeyPreview: "key-b", ValPreview: `{"n":2}`, PartitionStart: 0, PartitionEnd: 3},
		{Topic: "orders", Partition: 0, Offset: 2, Timestamp: 1700000002000, Key: []byte("key-c"), Value: []byte("third-msg"), KeySize: 5, ValueSize: 9, KeyPreview: "key-c", ValPreview: "third-msg", PartitionStart: 0, PartitionEnd: 3},
	}
	d.Messages.Set(msgs)
	d.Fetched.Set(true)
	d.SelectedKey.Set(state.MessageKey(msgs[0]))
	return st, d, msgs
}

func waitExportFile(t *testing.T, tt *ui.Tester, path string, check func(string) bool) string {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	var got string
	for time.Now().Before(deadline) {
		tt.Frame()
		if b, err := os.ReadFile(path); err == nil {
			got = string(b)
			if check == nil || check(got) {
				// Wait for the posted completion toast so the background export
				// goroutine has fully finished before the test returns.
				waitFor(t, tt, "export toast "+filepath.Base(path), func() bool {
					return strings.Contains(strings.Join(tt.Texts(), "\n"), path)
				})
				return got
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("export file %s not written as expected; got=%q texts=%q", path, got, tt.Texts())
	return ""
}

func TestMessageMultiSelectAndContextExport(t *testing.T) {
	st, d, msgs := messageExportTestState(t)
	dir := t.TempDir()
	txtPath := filepath.Join(dir, "selected.txt")
	jsonPath := filepath.Join(dir, "selected.json")
	valuePath := filepath.Join(dir, "single-value.json")
	keyPath := filepath.Join(dir, "single-key.txt")
	setTestSaveDialog(t, txtPath, jsonPath, valuePath, keyPath)

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("open browse messages: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	// Click a row then Shift-click another to select a contiguous range.
	if err := tt.Click("key-a"); err != nil {
		t.Fatalf("click first row: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !d.SelectedMessages.PeekHas(state.MessageKey(msgs[0])) {
		t.Fatalf("first row not selected after click: %v", d.SelectedMessages.PeekKeys())
	}
	tt.HoldModifiers(ui.Shift)
	if err := tt.Click("key-b"); err != nil {
		tt.HoldModifiers(0)
		t.Fatalf("shift-click second row: %v (texts=%q)", err, tt.Texts())
	}
	tt.HoldModifiers(0)
	tt.Frame()
	if d.SelectedMessages.PeekLen() != 2 ||
		!d.SelectedMessages.PeekHas(state.MessageKey(msgs[0])) ||
		!d.SelectedMessages.PeekHas(state.MessageKey(msgs[1])) ||
		d.SelectedMessages.PeekHas(state.MessageKey(msgs[2])) {
		t.Fatalf("shift multi-select = %v, want first two rows", d.SelectedMessages.PeekKeys())
	}

	// Ctrl/Cmd+A selects every visible row.
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Frame()
	if d.SelectedMessages.PeekLen() != len(msgs) {
		t.Fatalf("select-all count = %d, want %d (%v)", d.SelectedMessages.PeekLen(), len(msgs), d.SelectedMessages.PeekKeys())
	}

	// Select just the first two rows again for the right-click exports.
	if err := tt.Click("key-a"); err != nil {
		t.Fatalf("re-select first row: %v", err)
	}
	tt.HoldModifiers(ui.Shift)
	if err := tt.Click("key-b"); err != nil {
		tt.HoldModifiers(0)
		t.Fatalf("re-select range: %v", err)
	}
	tt.HoldModifiers(0)
	tt.Frame()

	if err := tt.RightClick("key-b"); err != nil {
		t.Fatalf("right-click selected row: %v (texts=%q)", err, tt.Texts())
	}
	if menu := testMenu(tt); !hasMenuItem(menu, "保存选中消息") || !hasMenuItem(menu, "保存单条消息") {
		t.Fatalf("message context menu = %q, want save selected and single items", menu)
	}
	if err := chooseTestMenu(t, tt, "保存选中消息", "导出为文本…"); err != nil {
		t.Fatalf("choose selected text export: %v", err)
	}
	txt := waitExportFile(t, tt, txtPath, func(s string) bool {
		return strings.Contains(s, "first-msg") && strings.Contains(s, `{"n":2}`) && !strings.Contains(s, "third-msg")
	})
	if txt != "first-msg\n{\"n\":2}\n" {
		t.Errorf("selected text export = %q, want value-only lines", txt)
	}
	if strings.Contains(txt, "Topic:") || strings.Contains(txt, "key-a") {
		t.Errorf("selected text export should omit metadata/key: %q", txt)
	}

	if err := tt.RightClick("key-b"); err != nil {
		t.Fatalf("right-click for JSON: %v", err)
	}
	if err := chooseTestMenu(t, tt, "保存选中消息", "导出为 JSON…"); err != nil {
		t.Fatalf("choose selected JSON export: %v", err)
	}
	raw := waitExportFile(t, tt, jsonPath, func(s string) bool { return strings.Contains(s, "first-msg") })
	if raw != "first-msg\n{\"n\":2}\n" {
		t.Errorf("selected JSON export = %q, want value-only lines", raw)
	}
	if strings.Contains(raw, `"count"`) || strings.Contains(raw, `"messages"`) || strings.Contains(raw, `"offset"`) {
		t.Errorf("selected JSON export should not wrap records in an app JSON report: %s", raw)
	}

	// Right-clicking an unselected row keeps the existing selection but Save
	// single message targets the clicked record.
	if err := tt.RightClick("key-c"); err != nil {
		t.Fatalf("right-click unselected row: %v", err)
	}
	if d.SelectedMessages.PeekLen() != 2 {
		t.Fatalf("right-click changed selection to %v", d.SelectedMessages.PeekKeys())
	}
	if err := chooseTestMenu(t, tt, "保存单条消息", "Value"); err != nil {
		t.Fatalf("choose single value: %v", err)
	}
	if got := waitExportFile(t, tt, valuePath, func(s string) bool { return strings.Contains(s, "third-msg") }); got != "third-msg" {
		t.Errorf("single value export = %q, want third-msg", got)
	}
	if err := tt.RightClick("key-c"); err != nil {
		t.Fatalf("right-click for key: %v", err)
	}
	if err := chooseTestMenu(t, tt, "保存单条消息", "Key"); err != nil {
		t.Fatalf("choose single key: %v", err)
	}
	if got := waitExportFile(t, tt, keyPath, func(s string) bool { return s == "key-c" }); got != "key-c" {
		t.Errorf("single key export = %q, want key-c", got)
	}
	checkClean(t, tt)
}

func TestTopicMessageToolbarExportsValuesOnly(t *testing.T) {
	st, _, _ := messageExportTestState(t)
	dir := t.TempDir()
	jsonPath := filepath.Join(dir, "topic.json")
	csvPath := filepath.Join(dir, "topic.csv")
	setTestSaveDialog(t, jsonPath, csvPath)

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("open browse messages: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("导出 JSON"); err != nil {
		t.Fatalf("click export JSON: %v (texts=%q)", err, tt.Texts())
	}
	rawJSON := waitExportFile(t, tt, jsonPath, func(s string) bool { return strings.Contains(s, "third-msg") })
	want := "first-msg\n{\"n\":2}\nthird-msg\n"
	if rawJSON != want {
		t.Errorf("toolbar JSON export = %q, want %q", rawJSON, want)
	}
	if err := tt.Click("导出 CSV"); err != nil {
		t.Fatalf("click export CSV: %v (texts=%q)", err, tt.Texts())
	}
	rawCSV := waitExportFile(t, tt, csvPath, func(s string) bool { return strings.Contains(s, "third-msg") })
	if rawCSV != want {
		t.Errorf("toolbar CSV export = %q, want %q", rawCSV, want)
	}
	checkClean(t, tt)
}

func TestSelectedMessageRecordsFiltersHiddenAndStale(t *testing.T) {
	visible := []kafka.MessageRecord{
		{Partition: 0, Offset: 1},
		{Partition: 0, Offset: 2},
		{Partition: 0, Offset: 3},
	}
	sel := ui.NewSet("0-1", "0-3", "9-9")
	got := selectedMessageRecords(visible, sel)
	if len(got) != 2 || got[0].Offset != 1 || got[1].Offset != 3 {
		t.Fatalf("selectedMessageRecords = %+v", got)
	}
}
