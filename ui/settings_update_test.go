// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/update"
)

// TestUpdateCardOffersInAppInstall verifies the about/update section presents
// the in-app "update now" action with the mirror field instead of a browser
// download link once a release is found.
func TestUpdateCardOffersInAppInstall(t *testing.T) {
	st := newTestState(t)
	rel := &update.Release{
		Version: "0.9.9",
		Notes:   "test release notes",
		PageURL: "https://github.com/ahxwd/kafkaduo/releases/tag/v0.9.9",
		Assets: []update.Asset{
			{Name: "kafkaduo-0.9.9-macos-arm64.dmg", URL: "https://github.com/ahxwd/kafkaduo/releases/download/v0.9.9/kafkaduo-0.9.9-macos-arm64.dmg", Size: 1024},
			{Name: "kafkaduo-0.9.9-macos-arm64-portable.zip", URL: "https://github.com/ahxwd/kafkaduo/releases/download/v0.9.9/kafkaduo-0.9.9-macos-arm64-portable.zip", Size: 1024},
			{Name: "kafkaduo-0.9.9-windows-amd64-setup.exe", URL: "https://github.com/ahxwd/kafkaduo/releases/download/v0.9.9/kafkaduo-0.9.9-windows-amd64-setup.exe", Size: 1024},
			{Name: "kafkaduo-0.9.9-linux-amd64-portable.tar.gz", URL: "https://github.com/ahxwd/kafkaduo/releases/download/v0.9.9/kafkaduo-0.9.9-linux-amd64-portable.tar.gz", Size: 1024},
		},
	}
	st.Update.Checking.Set(false)
	st.Update.Checked.Set(true)
	st.Update.Err.Set("")
	st.Update.Release.Set(rel)
	st.Update.Installing.Set(false)

	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v", err)
	}
	tt.Frame()
	if err := tt.Click("关于"); err != nil {
		t.Fatalf("open about: %v", err)
	}
	tt.Frame()
	// The update card sits below the project links; scroll it into view.
	scrollSettingsTo(t, tt, "立即更新")
	tt.Frame()

	for _, want := range []string{
		"发现新版本 v0.9.9", "test release notes",
		"下载镜像（可选）", "立即更新", "打开发布页面",
	} {
		if !tt.HasText(want) {
			t.Errorf("update card missing %q; texts=%q", want, tt.Texts())
		}
	}
	// The old browser download button label must be gone.
	for _, text := range tt.Texts() {
		if text == "下载安装包" {
			t.Errorf("update card still offers browser installer download")
		}
	}
	checkClean(t, tt)
}
