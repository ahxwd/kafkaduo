// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"image/color"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/biometric"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

// lockTestState builds a state with a stored app lock password and one
// connected profile with a workspace tab open.
func lockTestState(t *testing.T, password string, autoLockMinutes int) (*state.AppState, state.WorkspaceTab) {
	t.Helper()
	p := sampleProfile()
	st := newTestState(t, p)
	if password != "" {
		if err := st.SetAppLockPassword(nil, "", password); err != nil {
			t.Fatalf("set app lock password: %v", err)
		}
	}
	prefs := st.Prefs.Peek()
	prefs.AutoLockMinutes = autoLockMinutes
	prefs.LastTopic = map[string]string{}
	st.UpdatePrefs(nil, prefs)
	// Keep the lock screen deterministic: the biometric prompt depends on
	// the machine running the tests.
	st.BiometricAvailable.Set(false)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{
		ID:        "topic:" + p.ID + ":orders",
		Kind:      state.TabTopic,
		Title:     "orders",
		Topic:     "orders",
		ProfileID: p.ID,
	}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	return st, tab
}

func TestStatusBarLockButtonLocksAndUnlocks(t *testing.T) {
	st, tab := lockTestState(t, "abcd", 0)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if !tt.HasText("搜索连接") {
		t.Fatalf("workspace should render before locking; texts=%q", tt.Texts())
	}
	// With a password configured the bottom-right status bar exposes the
	// one-click lock action.
	if _, ok := tt.Find("锁定"); !ok {
		t.Fatalf("status bar lock button missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("锁定"); err != nil {
		t.Fatalf("click lock button: %v", err)
	}
	tt.Frame()

	if !st.Locked.Peek() {
		t.Fatal("Locked signal should be true after clicking the lock button")
	}
	if len(st.Tabs.Peek()) != 0 || st.ActiveTabID.Peek() != "" {
		t.Fatalf("workspace tabs should be cleared on lock: tabs=%v active=%q", st.Tabs.Peek(), st.ActiveTabID.Peek())
	}
	if cs := st.ConnStateOf(sampleProfile().ID); cs.Status != state.StatusIdle {
		t.Errorf("connection status after lock = %v, want StatusIdle", cs.Status)
	}
	// Only the lock screen is rendered: workspace and sidebar are gone.
	for _, gone := range []string{"搜索连接", "新建连接", "打开设置"} {
		if tt.HasText(gone) {
			t.Errorf("workspace text %q still visible while locked; texts=%q", gone, tt.Texts())
		}
	}
	for _, want := range []string{"KafkaDuo已锁定", "所有连接已断开。输入密码解锁以继续使用。", "输入密码解锁", "解锁"} {
		if !tt.HasText(want) {
			t.Errorf("lock screen missing %q; texts=%q", want, tt.Texts())
		}
	}

	// Wrong password keeps the app locked and shows the inline error.
	if err := tt.Click("输入密码解锁"); err != nil {
		t.Fatalf("focus password input: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("wrong")
	if err := tt.Click("解锁"); err != nil {
		t.Fatalf("click unlock with wrong password: %v", err)
	}
	tt.Frame()
	if !st.Locked.Peek() {
		t.Fatal("wrong password must keep the app locked")
	}
	if !tt.HasText("密码错误，请重试") {
		t.Errorf("missing wrong-password error; texts=%q", tt.Texts())
	}
	if !tt.HasText("KafkaDuo已锁定") {
		t.Errorf("lock screen disappeared after wrong password; texts=%q", tt.Texts())
	}

	// Correct password (submitted with Enter) unlocks and restores the workspace.
	if err := tt.Click("输入密码解锁"); err != nil {
		t.Fatalf("focus password input again: %v", err)
	}
	tt.Type("abcd")
	tt.Key(0, ui.KeyEnter)
	tt.Frame()
	if st.Locked.Peek() {
		t.Fatalf("correct password should unlock; texts=%q", tt.Texts())
	}
	if !tt.HasText("搜索连接") || !tt.HasText("KafkaDuo") {
		t.Errorf("workspace not restored after unlock; texts=%q", tt.Texts())
	}
	if _, ok := tt.Find("解锁"); ok {
		t.Errorf("lock screen still visible after unlock; texts=%q", tt.Texts())
	}
	if tt.HasText("所有连接已断开。输入密码解锁以继续使用。") {
		t.Errorf("lock screen hint still visible after unlock; texts=%q", tt.Texts())
	}
	// The locked tab was discarded; the workspace shows the empty state.
	_ = tab
	checkClean(t, tt)
}

func TestStatusBarLockButtonAndAutoLockLabel(t *testing.T) {
	st, _ := lockTestState(t, "abcd", 5)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if !tt.HasText("自动锁定 5 分钟") {
		t.Errorf("status bar missing auto-lock interval; texts=%q", tt.Texts())
	}
	if err := tt.Click("锁定"); err != nil {
		t.Fatalf("click status bar lock button: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !st.Locked.Peek() || !tt.HasText("KafkaDuo已锁定") {
		t.Fatalf("status bar lock button should lock the app; locked=%v texts=%q", st.Locked.Peek(), tt.Texts())
	}
}

func TestNoLockAffordanceWithoutPassword(t *testing.T) {
	st, _ := lockTestState(t, "", 0)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if tt.HasText("自动锁定已关闭") || tt.HasText("自动锁定") {
		t.Errorf("status bar should not show auto-lock controls without a password; texts=%q", tt.Texts())
	}
	if _, ok := tt.Find("锁定"); ok {
		t.Error("status bar lock button should be hidden without a configured password")
	}
	checkClean(t, tt)
}

func TestAutoLockAfterIdleAndActivityResetsTimer(t *testing.T) {
	st, _ := lockTestState(t, "abcd", 1)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	if !tt.HasText("自动锁定 1 分钟") {
		t.Fatalf("status bar missing auto-lock interval; texts=%q", tt.Texts())
	}

	// 40s without activity: still unlocked.
	tt.Advance(40 * time.Second)
	if st.Locked.Peek() {
		t.Fatal("app locked before the idle timeout elapsed")
	}
	// Pointer activity re-arms the timer.
	tt.MoveTo(ui.Point{X: 600, Y: 500})
	tt.Advance(40 * time.Second)
	if st.Locked.Peek() {
		t.Fatal("pointer activity should have reset the idle timer")
	}
	// Another 30s (70s since the last activity) crosses the 1 minute limit.
	tt.Advance(30 * time.Second)
	if !st.Locked.Peek() {
		t.Fatalf("app should lock after 1 minute of inactivity; texts=%q", tt.Texts())
	}
	if !tt.HasText("KafkaDuo已锁定") {
		t.Errorf("lock screen not shown after idle auto-lock; texts=%q", tt.Texts())
	}
	if cs := st.ConnStateOf(sampleProfile().ID); cs.Status != state.StatusIdle {
		t.Errorf("connection status after auto-lock = %v, want StatusIdle", cs.Status)
	}
}

func TestSettingsAppLockCategory(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("通用"); err != nil {
		t.Fatalf("open general category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "新应用锁密码")
	if !tt.HasText("未设置应用锁密码") {
		t.Fatalf("missing unset app lock pill; texts=%q", tt.Texts())
	}

	// Mismatched confirmation is rejected.
	if err := tt.Click("新应用锁密码"); err != nil {
		t.Fatalf("focus new password: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("abcd")
	scrollSettingsTo(t, tt, "确认新应用锁密码")
	if err := tt.Click("确认新应用锁密码"); err != nil {
		t.Fatalf("focus confirm password: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("abce")
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save with mismatch: %v", err)
	}
	tt.Frame()
	if st.AppLockSet.Peek() {
		t.Fatal("mismatched password must not be saved")
	}
	if !tt.HasText("两次输入的应用锁密码不一致") {
		t.Errorf("missing mismatch error; texts=%q", tt.Texts())
	}

	// Fix the confirmation and save.
	scrollSettingsTo(t, tt, "确认新应用锁密码")
	if err := tt.Click("确认新应用锁密码"); err != nil {
		t.Fatalf("focus confirm password: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("abcd")
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v", err)
	}
	tt.Frame()
	if !st.AppLockSet.Peek() {
		t.Fatalf("app lock password should be saved; texts=%q", tt.Texts())
	}
	if ok, err := st.Store.VerifyAppLockPassword("abcd"); err != nil || !ok {
		t.Fatalf("stored app lock password verify = (%v, %v), want (true, nil)", ok, err)
	}
	// Saving closes the settings dialog and enables the bottom-right lock action.
	if _, ok := tt.Find("锁定"); !ok {
		t.Errorf("status bar lock button should appear after saving a password; texts=%q", tt.Texts())
	}

	// Reopening shows the configured state; clearing requires the current
	// password and turns auto-lock off.
	prefs := st.Prefs.Peek()
	prefs.AutoLockMinutes = 15
	st.UpdatePrefs(nil, prefs)
	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("reopen settings: %v", err)
	}
	tt.Frame()
	if err := tt.Click("通用"); err != nil {
		t.Fatalf("reopen general category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	scrollSettingsTo(t, tt, "清除应用锁密码")
	if !tt.HasText("已设置应用锁密码") {
		t.Errorf("settings should reflect the configured app lock; texts=%q", tt.Texts())
	}
	// Clearing no longer reads the change-password "current password" field:
	// the clear button opens a confirmation dialog with its own password
	// input.
	if err := tt.Click("清除应用锁密码"); err != nil {
		t.Fatalf("open clear password dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("清除后将关闭应用锁与无操作自动锁定，下次打开应用无需输入密码。请输入当前应用锁密码以确认清除。") {
		t.Fatalf("clear password dialog hint missing; texts=%q", tt.Texts())
	}
	if !st.AppLockSet.Peek() {
		t.Fatal("opening the clear dialog must not clear the password before confirming")
	}
	// Cancelling leaves the password untouched.
	if err := tt.Click("取消"); err != nil {
		t.Fatalf("cancel clear password dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("确认清除") {
		t.Fatalf("clear password dialog should close on cancel; texts=%q", tt.Texts())
	}
	if !st.AppLockSet.Peek() {
		t.Fatal("cancelling the clear dialog must keep the password")
	}

	// Reopen: empty password is rejected inline.
	if err := tt.Click("清除应用锁密码"); err != nil {
		t.Fatalf("reopen clear password dialog: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("确认清除"); err != nil {
		t.Fatalf("confirm with empty password: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("请输入当前应用锁密码") {
		t.Errorf("missing empty password error; texts=%q", tt.Texts())
	}
	if !st.AppLockSet.Peek() || !tt.HasText("确认清除") {
		t.Fatalf("empty password must keep the dialog open and the password set; texts=%q", tt.Texts())
	}

	// Wrong password keeps the dialog open with the inline error.
	if err := tt.Click("当前应用锁密码"); err != nil {
		t.Fatalf("focus dialog password: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("wrong")
	if err := tt.Click("确认清除"); err != nil {
		t.Fatalf("confirm with wrong password: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("当前应用锁密码不正确") {
		t.Errorf("missing wrong-password error; texts=%q", tt.Texts())
	}
	if !st.AppLockSet.Peek() || !tt.HasText("确认清除") {
		t.Fatalf("wrong password must keep the dialog open and the password set; texts=%q", tt.Texts())
	}

	// Correct password in the dialog clears the password and closes it.
	if err := tt.Click("当前应用锁密码"); err != nil {
		t.Fatalf("refocus dialog password: %v (texts=%q)", err, tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("abcd")
	if err := tt.Click("确认清除"); err != nil {
		t.Fatalf("confirm with correct password: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("确认清除") {
		t.Errorf("clear password dialog should close after clearing; texts=%q", tt.Texts())
	}
	if st.AppLockSet.Peek() {
		t.Fatal("app lock password should be cleared")
	}
	if st.Prefs.Peek().AutoLockMinutes != 0 {
		t.Errorf("AutoLockMinutes = %d after clearing, want 0", st.Prefs.Peek().AutoLockMinutes)
	}
	if !tt.HasText("已清除应用锁密码，自动锁定已关闭") {
		t.Errorf("missing clear notice; texts=%q", tt.Texts())
	}
	if !tt.HasText("未设置应用锁密码") {
		t.Errorf("settings should reflect the cleared app lock; texts=%q", tt.Texts())
	}
	// A stale status bar string must not linger after clearing.
	if strings.Contains(strings.Join(tt.Texts(), "|"), "自动锁定 15 分钟") {
		t.Errorf("status bar still shows the old auto-lock interval; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestPreferencesAutoLockEffective verifies that the effective auto-lock
// minutes treats unset, negative and out-of-range values as disabled.
func TestPreferencesAutoLockEffective(t *testing.T) {
	var p storage.Preferences
	if got := p.EffectiveAutoLockMinutes(); got != 0 {
		t.Errorf("zero prefs = %d, want 0", got)
	}
	p.AutoLockMinutes = -5
	if got := p.EffectiveAutoLockMinutes(); got != 0 {
		t.Errorf("negative = %d, want 0", got)
	}
	p.AutoLockMinutes = storage.MaxAutoLockMinutes + 100
	if got := p.EffectiveAutoLockMinutes(); got != 0 {
		t.Errorf("over max = %d, want 0 (disabled)", got)
	}
	p.AutoLockMinutes = 30
	if got := p.EffectiveAutoLockMinutes(); got != 30 {
		t.Errorf("30 = %d, want 30", got)
	}
}

// TestLockScreenBiometricButtonAndUnlock verifies that the lock screen shows
// the biometric action when the device supports it and the preference is on,
// hides it when disabled, and unlocks after a passing check.
func TestLockScreenBiometricButtonAndUnlock(t *testing.T) {
	old := state.BiometricAuthenticator
	t.Cleanup(func() { state.BiometricAuthenticator = old })
	calls := make(chan string, 4)
	var result error
	state.BiometricAuthenticator = func(reason string) error {
		calls <- reason
		return result
	}
	label := biometricUnlockLabel()

	st, _ := lockTestState(t, "abcd", 0)
	st.BiometricAvailable.Set(true)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()

	if err := tt.Click("锁定"); err != nil {
		t.Fatalf("lock via status bar: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText(label) {
		t.Fatalf("lock screen missing biometric action %q; texts=%q", label, tt.Texts())
	}

	// The lock screen must not open the system prompt on its own; only an
	// explicit click on the biometric action may call the authenticator.
	tt.Advance(600 * time.Millisecond)
	select {
	case <-calls:
		t.Fatal("biometric authenticator must not be invoked automatically")
	default:
	}
	if r, ok := tt.Find("KafkaDuo"); !ok {
		t.Errorf("lock screen missing the app icon; texts=%q", tt.Texts())
	} else {
		// The bundled app icon is painted, not just labelled: its blue and
		// green logo strokes must show inside the image bounds.
		img := tt.Image()
		colored := 0
		for y := int(r.Y); y < int(r.Y+r.H); y += 2 {
			for x := int(r.X); x < int(r.X+r.W); x += 2 {
				if x < 0 || y < 0 || x >= img.Bounds().Dx() || y >= img.Bounds().Dy() {
					continue
				}
				c := img.RGBAAt(x, y)
				hi, lo := c.R, c.R
				if c.G > hi {
					hi = c.G
				}
				if c.B > hi {
					hi = c.B
				}
				if c.G < lo {
					lo = c.G
				}
				if c.B < lo {
					lo = c.B
				}
				if int(hi)-int(lo) > 40 {
					colored++
				}
			}
		}
		if colored < 20 {
			t.Errorf("lock screen app icon not rendered (colored pixels=%d, rect=%+v)", colored, r)
		}
	}
	if tt.HasText("KafkaDuo v") {
		t.Errorf("lock screen should not show the version footer; texts=%q", tt.Texts())
	}

	// A failed check keeps the lock screen and reports inline.
	result = biometric.ErrFailed
	if err := tt.Click(label); err != nil {
		t.Fatalf("click biometric action: %v (texts=%q)", err, tt.Texts())
	}
	waitUnlock := func() {
		deadline := time.Now().Add(2 * time.Second)
		for st.Locked.Peek() && time.Now().Before(deadline) {
			time.Sleep(2 * time.Millisecond)
			tt.Frame()
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for st.BiometricBusy.Peek() && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
		tt.Frame()
	}
	if !st.Locked.Peek() {
		t.Fatal("failed biometric check must keep the app locked")
	}
	if !tt.HasText("生物识别验证未通过，请重试或输入密码解锁") {
		t.Errorf("missing biometric failure message; texts=%q", tt.Texts())
	}
	select {
	case reason := <-calls:
		if reason == "" {
			t.Error("biometric prompt was called without a reason")
		}
	default:
		t.Error("biometric authenticator was not called")
	}

	// A passing check unlocks and restores the workspace.
	result = nil
	if err := tt.Click(label); err != nil {
		t.Fatalf("click biometric action again: %v (texts=%q)", err, tt.Texts())
	}
	waitUnlock()
	if st.Locked.Peek() {
		t.Fatalf("passing biometric check should unlock; texts=%q", tt.Texts())
	}
	if !tt.HasText("搜索连接") {
		t.Errorf("workspace not restored after biometric unlock; texts=%q", tt.Texts())
	}

	// Turning the preference off hides the biometric action on the lock screen.
	off := false
	prefs := st.Prefs.Peek()
	prefs.BiometricUnlock = &off
	st.UpdatePrefs(nil, prefs)
	if err := tt.Click("锁定"); err != nil {
		t.Fatalf("lock again: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText(label) {
		t.Errorf("disabled biometric action should not show; texts=%q", tt.Texts())
	}
}

// TestLockScreenAnimationStyles verifies the lock screen drives motion through
// the view: it has an Enter/Exit transition and animated badge/pulse values.
func TestLockScreenAnimationStyles(t *testing.T) {
	st, _ := lockTestState(t, "abcd", 0)
	st.BiometricAvailable.Set(false)
	st.LockApp(nil)
	tt := ui.NewTester(func() { Root(st) }, 1380, 900)
	t.Cleanup(tt.Close)
	tt.Frame()
	// The lock screen is visible and remaining frames animate without panic.
	tt.Advance(500 * time.Millisecond)
	if !tt.HasText("KafkaDuo已锁定") {
		t.Fatalf("lock screen missing after advancing animation; texts=%q", tt.Texts())
	}
	if tt.HasText(biometricUnlockLabel()) {
		t.Errorf("unsupported device must hide the biometric action; texts=%q", tt.Texts())
	}
	if tt.HasText("KafkaDuo v") {
		t.Errorf("lock screen should not show the version footer; texts=%q", tt.Texts())
	}
	iconRect, ok := tt.Find("KafkaDuo")
	if !ok {
		t.Errorf("lock screen missing the app icon; texts=%q", tt.Texts())
	} else {
		// After the one-shot badge pop-in settles, the icon area must stay
		// still: no pulsing transparent ring or blinking box around it.
		crop := func() []color.RGBA {
			img := tt.Image()
			x0 := max(0, int(iconRect.X)-28)
			y0 := max(0, int(iconRect.Y)-28)
			x1 := min(img.Bounds().Dx(), int(iconRect.X+iconRect.W)+28)
			y1 := min(img.Bounds().Dy(), int(iconRect.Y+iconRect.H)+28)
			out := make([]color.RGBA, 0, (x1-x0)*(y1-y0))
			for y := y0; y < y1; y++ {
				for x := x0; x < x1; x++ {
					out = append(out, img.RGBAAt(x, y))
				}
			}
			return out
		}
		before := crop()
		tt.Advance(320 * time.Millisecond)
		after := crop()
		changed := 0
		for i := range before {
			if before[i] != after[i] {
				changed++
			}
		}
		if changed > 0 {
			t.Errorf("lock screen icon area still animating/blinking after settle: %d pixels changed", changed)
		}
	}
	if err := tt.Click("输入密码解锁"); err != nil {
		t.Fatalf("focus password: %v", err)
	}
	tt.Type("abcd")
	tt.Key(0, ui.KeyEnter)
	tt.Frame()
	tt.Advance(400 * time.Millisecond)
	if st.Locked.Peek() {
		t.Fatal("correct password should unlock")
	}
	if !tt.HasText("搜索连接") {
		t.Fatalf("workspace not restored after animated unlock; texts=%q", tt.Texts())
	}
	if tt.HasText("KafkaDuo已锁定") {
		t.Fatalf("lock screen lingering after unlock animation; texts=%q", tt.Texts())
	}
}
