// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package main

import (
	"runtime"
	"testing"

	"github.com/egoist/mygo"

	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

func TestWindowOptionsAdaptToPlatform(t *testing.T) {
	store, err := storage.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	st := state.New(store)
	opts := windowOptions(storage.Preferences{WindowOpacity: 0.9}, st)
	if opts.TitleBarStyle != mygo.TitleBarHidden {
		t.Errorf("TitleBarStyle = %q, want hidden", opts.TitleBarStyle)
	}
	if opts.TitleBarHeight != 38 {
		t.Errorf("TitleBarHeight = %d, want 38", opts.TitleBarHeight)
	}
	if opts.Width != 1380 || opts.Height != 880 || opts.MinWidth != 1040 || opts.MinHeight != 680 {
		t.Errorf("unexpected window size defaults: %+v", opts)
	}
	if opts.Opacity != 0.9 {
		t.Errorf("Opacity = %v, want 0.9", opts.Opacity)
	}
	if opts.StateKey != "main" || opts.Content == nil {
		t.Errorf("missing state key or content: %+v", opts)
	}
	// macOS draws its own traffic lights in the title bar; the other
	// systems keep the native caption buttons.
	if got, want := opts.HideWindowButtons, runtime.GOOS == "darwin"; got != want {
		t.Errorf("HideWindowButtons = %v, want %v on %s", got, want, runtime.GOOS)
	}
}

func TestAppMenuHasSettingsItem(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS menu bar")
	}
	store, err := storage.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	st := state.New(store)
	menu := appMenu(st)
	items := menu.Items()
	if len(items) < 2 || items[0].Role != mygo.RoleAppMenu {
		t.Fatalf("first menu should be the application menu: %+v", items)
	}
	found := false
	for _, it := range items[0].Submenu {
		if it.ID == "settings" {
			found = true
			if it.Accelerator == "" || it.Click == nil {
				t.Errorf("settings menu item incomplete: %+v", it)
			}
			break
		}
	}
	if !found {
		t.Errorf("app menu missing settings item: %+v", items[0].Submenu)
	}
	st.Locked.Set(true)
	st.SettingsOpen.Set(false)
	for _, it := range items[0].Submenu {
		if it.ID == "settings" && it.Click != nil {
			it.Click(it, nil)
		}
	}
	if st.SettingsOpen.Peek() {
		t.Error("settings menu item should not open settings while locked")
	}
	st.Locked.Set(false)
	for _, it := range items[0].Submenu {
		if it.ID == "settings" && it.Click != nil {
			it.Click(it, nil)
		}
	}
	if !st.SettingsOpen.Peek() {
		t.Error("settings menu item should open the settings dialog")
	}
}
