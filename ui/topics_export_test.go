// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"archive/zip"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

func waitXLSXSheetHeader(t *testing.T, tt *ui.Tester, path, header string) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		tt.Frame()
		if data, err := os.ReadFile(path); err == nil {
			zr, zerr := zip.NewReader(bytes.NewReader(data), int64(len(data)))
			if zerr == nil {
				for _, f := range zr.File {
					if f.Name != "xl/worksheets/sheet1.xml" {
						continue
					}
					rc, oerr := f.Open()
					if oerr != nil {
						break
					}
					b, rerr := io.ReadAll(rc)
					_ = rc.Close()
					if rerr == nil && bytes.Contains(b, []byte(header)) {
						waitFor(t, tt, "export toast", func() bool {
							return strings.Contains(strings.Join(tt.Texts(), "\n"), path)
						})
						return string(b)
					}
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("XLSX export %s not written; texts=%q", path, tt.Texts())
	return ""
}

func waitXLSXSheet(t *testing.T, tt *ui.Tester, path string) string {
	t.Helper()
	return waitXLSXSheetHeader(t, tt, path, "Topic 名称")
}

func TestTopicsListSelectionAndXLSXExport(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders", "payments"))
	t.Cleanup(cluster.Close)
	p := isolationProfile(t, "topic-xlsx", "导出测试", cluster, kafka.EnvDev)
	st := newTestState(t, p)
	dir := t.TempDir()
	selectedPath := filepath.Join(dir, "selected.xlsx")
	allPath := filepath.Join(dir, "all.xlsx")
	setTestSaveDialog(t, selectedPath, allPath)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	connectProfile(t, tt, p.Name)
	waitFor(t, tt, "connected topics", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected &&
			len(st.Runtime(p.ID).Topics.Peek()) == 2 &&
			st.Runtime(p.ID).TopicsLoaded.Peek()
	})
	if err := tt.Click("打开全部 Topics · " + p.Name); err != nil {
		t.Fatalf("open all Topics list: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "Topics list active", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopicsList && tab.ProfileID == p.ID
	})
	tt.Frame()
	if !tt.HasText("共 2 个 Topic") || !tt.HasText("已选 0 个") {
		t.Fatalf("Topics list counts missing; texts=%q", tt.Texts())
	}

	// Checking a Topic marks only the selection and does not navigate away.
	if err := tt.Click("选择 Topic orders"); err != nil {
		t.Fatalf("check orders: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.Runtime(p.ID).SelectedTopics.PeekHas("orders") {
		t.Fatalf("orders not checked: %v", st.Runtime(p.ID).SelectedTopics.PeekKeys())
	}
	if tab, ok := st.TabByID(st.ActiveTabID.Peek()); !ok || tab.Kind != state.TabTopicsList {
		t.Fatalf("checkbox click navigated away: %+v ok=%v", tab, ok)
	}
	if !tt.HasText("已选 1 个") || !tt.Checked("选择 Topic orders") {
		t.Fatalf("selection UI not updated; texts=%q", tt.Texts())
	}

	// Export > Export selected data to XLSX exports only the checked Topic.
	if err := tt.Click("导出"); err != nil {
		t.Fatalf("open export menu: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("导出已选中数据到XLSX") || !tt.HasText("导出全部数据到XLSX") {
		t.Fatalf("export menu entries missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("导出已选中数据到XLSX"); err != nil {
		t.Fatalf("click selected export: %v", err)
	}
	sheet := waitXLSXSheet(t, tt, selectedPath)
	for _, want := range []string{
		"Topic 名称", "分区数", "副本数", "老化时间", "是否同步复制或同步落盘",
		"消息时间戳类型", "批处理消息最大值", "描述信息", "orders",
	} {
		if !strings.Contains(sheet, want) {
			t.Errorf("selected XLSX missing %q: %s", want, sheet)
		}
	}
	if strings.Contains(sheet, "payments") {
		t.Errorf("selected XLSX contains unchecked Topic payments: %s", sheet)
	}

	// Export > Export all data to XLSX includes every Topic regardless of
	// which rows are checked.
	if err := tt.Click("导出"); err != nil {
		t.Fatalf("reopen export menu: %v", err)
	}
	tt.Frame()
	if err := tt.Click("导出全部数据到XLSX"); err != nil {
		t.Fatalf("click all export: %v", err)
	}
	allSheet := waitXLSXSheet(t, tt, allPath)
	for _, want := range []string{"orders", "payments"} {
		if !strings.Contains(allSheet, want) {
			t.Errorf("all XLSX missing %q: %s", want, allSheet)
		}
	}

	// Multi-cluster isolation: the selection belongs to this profile's
	// runtime and is cleared on disconnect/reset.
	pB := sampleProfile()
	pB.ID = "topic-xlsx-other"
	rtB := st.Runtime(pB.ID)
	if rtB.SelectedTopics.PeekLen() != 0 {
		t.Errorf("other profile inherited selection: %v", rtB.SelectedTopics.PeekKeys())
	}
	checkClean(t, tt)
}
