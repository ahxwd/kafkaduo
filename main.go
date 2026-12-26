// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package main

import (
	"log"
	"runtime"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/i18n"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
	uiapp "mygo-kafkatool/ui"
	"mygo-kafkatool/update"
)

func main() {
	// Tune the Go runtime before any large buffers are allocated (see
	// state.ApplyMemoryTuning).
	state.ApplyMemoryTuning()
	store, err := storage.DefaultStore()
	if err != nil {
		log.Fatalf("初始化配置目录失败：%v", err)
	}
	st := state.New(store)

	// Restore appearance, language and update channel before the window opens.
	prefs := st.Prefs.Peek()
	i18n.Set(prefs.EffectiveLanguage())
	// Pin the native appearance (title bar, window buttons, menus) to the
	// saved theme's light/dark family; Root installs the window palette.
	mygo.Theme.SetSource(uiapp.ThemeSourceFor(prefs.Theme))
	mygo.Updater.SetPrereleases(prefs.EffectiveUpdateChannel() == update.ChannelPrerelease)

	mygo.App.OnQuit(st.CloseMessageCaches)
	mygo.App.WhenReady(func() {
		if runtime.GOOS == "darwin" {
			// Inject settings into the macOS system menu bar (KafkaDuo ▸ 设置…).
			mygo.App.SetMenu(appMenu(st))
		}
		w := mygo.NewWindow(windowOptions(prefs, st))
		// Clear every per-tab message cache when the window closes as well as
		// on application quit; both handlers are idempotent.
		w.OnClosed(st.CloseMessageCaches)
	})
	if err := mygo.App.Run(); err != nil {
		log.Fatal(err)
	}
}

// windowOptions adapts the window chrome to the host OS: macOS uses the app's
// own traffic-light buttons at the top left, while Windows and Linux keep the
// native caption buttons at the top right and the title bar reserves room for
// them through ui.Context.TitleBar.
func windowOptions(prefs storage.Preferences, st *state.AppState) mygo.WindowOptions {
	opts := mygo.WindowOptions{
		Title:          "KafkaDuo",
		Width:          1380,
		Height:         880,
		MinWidth:       1040,
		MinHeight:      680,
		TitleBarStyle:  mygo.TitleBarHidden,
		TitleBarHeight: 38,
		Opacity:        prefs.EffectiveWindowOpacity(),
		// Remember where the user left the window.
		StateKey: "main",
		Content:  ui.View(func() { uiapp.Root(st) }),
	}
	if runtime.GOOS == "darwin" {
		// The title bar draws the close / minimize / maximize dots itself.
		opts.HideWindowButtons = true
	}
	return opts
}

// appMenu builds the macOS menu bar: the standard app, edit, view and window
// menus with a Settings item wired to the in-app settings dialog.
func appMenu(st *state.AppState) *mygo.Menu {
	openSettings := func(*mygo.MenuItem, *mygo.Window) {
		if !st.Locked.Peek() {
			st.SettingsOpen.Set(true)
		}
	}
	return mygo.NewMenu([]*mygo.MenuItem{
		{Role: mygo.RoleAppMenu, Submenu: []*mygo.MenuItem{
			{Role: mygo.RoleAbout},
			mygo.Separator(),
			{ID: "settings", Label: i18n.T("设置…"), Accelerator: "CmdOrCtrl+,", Click: openSettings},
			mygo.Separator(),
			{Role: mygo.RoleServices},
			mygo.Separator(),
			{Role: mygo.RoleHide},
			{Role: mygo.RoleHideOthers},
			{Role: mygo.RoleUnhide},
			mygo.Separator(),
			{Role: mygo.RoleQuit},
		}},
		{Role: mygo.RoleEditMenu},
		{Role: mygo.RoleViewMenu},
		{Role: mygo.RoleWindowMenu},
	})
}
