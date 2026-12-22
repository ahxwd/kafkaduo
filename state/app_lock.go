// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/biometric"
)

// MinAppLockPasswordLength is the minimum length of an app lock password.
const MinAppLockPasswordLength = 4

// BiometricAuthenticator performs the OS biometric check. Tests may replace
// it to simulate a successful, canceled or failed check.
var BiometricAuthenticator = biometric.Authenticate

// LockApp locks the app immediately: every connection is disconnected, all
// workspace tabs and cached cluster data are discarded, open dialogs are
// closed and the lock screen replaces the workspace. Unlocking requires the
// configured app lock password.
func (s *AppState) LockApp(c *ui.Context) {
	if s.Locked.Peek() {
		return
	}
	s.SettingsOpen.Set(false)
	if s.GovernanceOpen != nil {
		s.GovernanceOpen.Set(false)
	}
	closed := s.disconnectAllForLock()
	s.Locked.Set(true)
	s.Debugf("lock", tr("KafkaDuo已锁定：已断开全部连接，关闭 %d 个标签"), closed)
	if c != nil {
		c.AddToast(ui.Toast{
			Title:       tr("KafkaDuo已锁定"),
			Description: tr("已断开全部连接，输入密码解锁"),
		})
	}
}

// disconnectAllForLock tears down every online session without the per-profile
// guards of DisconnectCluster (a connecting profile is cancelled too) and
// clears the workspace tabs. It returns how many tabs were closed.
func (s *AppState) disconnectAllForLock() int {
	now := time.Now()
	for _, p := range s.Profiles.Peek() {
		s.stopTailsFor(p.ID)
		s.stopKSQLFor(p.ID)
		s.resetRuntime(p.ID)
		s.setConnState(p.ID, ConnState{Status: StatusIdle, Message: tr("已锁定并断开"), CheckedAt: now})
	}
	closed := 0
	for _, t := range s.Tabs.Peek() {
		s.DropTopicData(t.ID)
		closed++
	}
	s.Tabs.Set(nil)
	s.ActiveTabID.Set("")
	s.clearActiveView()
	return closed
}

// UnlockApp verifies the app lock password and restores the workspace.
func (s *AppState) UnlockApp(c *ui.Context, password string) bool {
	if !s.Locked.Peek() {
		return true
	}
	if !s.AppLockSet.Peek() {
		s.Locked.Set(false)
		return true
	}
	if s.Store == nil {
		return false
	}
	ok, err := s.Store.VerifyAppLockPassword(password)
	if err != nil {
		s.Debugf("lock", tr("校验应用锁密码失败：%s"), err.Error())
		return false
	}
	if !ok {
		s.Debugf("lock", "%s", tr("应用锁解锁失败：密码错误"))
		return false
	}
	s.Locked.Set(false)
	s.Debugf("lock", "%s", tr("应用已解锁"))
	return true
}

// BiometricUnlockEnabled reports whether the lock screen should offer
// biometric unlock: the device supports it and the preference is on.
func (s *AppState) BiometricUnlockEnabled() bool {
	return s.BiometricAvailable.Peek() && s.Prefs.Peek().EffectiveBiometricUnlock()
}

// UnlockAppWithBiometrics shows the OS biometric prompt off the UI goroutine
// and unlocks the app once the user passes it. onResult reports the outcome;
// a canceled prompt reports ok=false with biometric.ErrCanceled. With a nil
// context (tests, headless use) the check runs synchronously.
func (s *AppState) UnlockAppWithBiometrics(c *ui.Context, onResult func(ok bool, err error)) {
	report := func(ok bool, err error) {
		if onResult != nil {
			onResult(ok, err)
		}
	}
	if !s.Locked.Peek() {
		report(true, nil)
		return
	}
	if !s.AppLockSet.Peek() {
		s.Locked.Set(false)
		report(true, nil)
		return
	}
	if !s.BiometricUnlockEnabled() {
		report(false, biometric.ErrUnsupported)
		return
	}
	if s.BiometricBusy.Peek() {
		return
	}
	finish := func(err error) {
		s.BiometricBusy.Set(false)
		if err != nil {
			s.Debugf("lock", tr("生物识别解锁失败：%s"), err.Error())
			report(false, err)
			return
		}
		if s.Locked.Peek() {
			s.Locked.Set(false)
			s.Debugf("lock", "%s", tr("已通过生物识别解锁"))
		}
		report(true, nil)
	}
	s.BiometricBusy.Set(true)
	if c == nil {
		finish(BiometricAuthenticator(tr("解锁 KafkaDuo")))
		return
	}
	go func() {
		err := BiometricAuthenticator(tr("解锁 KafkaDuo"))
		c.Post(func() { finish(err) })
	}()
}

// SetAppLockPassword configures or changes the app lock password. When a
// password is already set, current must match it first.
func (s *AppState) SetAppLockPassword(c *ui.Context, current, next string) error {
	if s.Store == nil {
		return errors.New(tr("本地存储不可用，无法设置应用锁密码"))
	}
	if s.AppLockSet.Peek() {
		if err := s.verifyAppLock(current); err != nil {
			return err
		}
	}
	if strings.TrimSpace(next) == "" {
		return errors.New(tr("应用锁密码不能为空"))
	}
	if len([]rune(next)) < MinAppLockPasswordLength {
		return fmt.Errorf(tr("应用锁密码至少需要 %d 个字符"), MinAppLockPasswordLength)
	}
	if err := s.Store.SetAppLockPassword(next); err != nil {
		return err
	}
	s.AppLockSet.Set(true)
	s.Debugf("lock", "%s", tr("已设置应用锁密码"))
	return nil
}

// ClearAppLockPassword removes the app lock password. When a password is set,
// current must match it first. Automatic locking is disabled as well because
// it requires a password.
func (s *AppState) ClearAppLockPassword(c *ui.Context, current string) error {
	if s.Store == nil {
		return errors.New(tr("本地存储不可用，无法清除应用锁密码"))
	}
	if s.AppLockSet.Peek() {
		if err := s.verifyAppLock(current); err != nil {
			return err
		}
	}
	if err := s.Store.ClearAppLockPassword(); err != nil {
		return err
	}
	s.AppLockSet.Set(false)
	prefs := s.Prefs.Peek()
	if prefs.AutoLockMinutes != 0 {
		prefs.AutoLockMinutes = 0
		s.UpdatePrefs(c, prefs)
	}
	s.Debugf("lock", "%s", tr("已清除应用锁密码"))
	return nil
}

func (s *AppState) verifyAppLock(password string) error {
	if s.Store == nil {
		return errors.New(tr("本地存储不可用"))
	}
	ok, err := s.Store.VerifyAppLockPassword(password)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New(tr("当前应用锁密码不正确"))
	}
	return nil
}
