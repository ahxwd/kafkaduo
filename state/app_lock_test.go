// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"strings"
	"testing"

	"mygo-kafkatool/biometric"
	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

func TestAppLockPasswordManagement(t *testing.T) {
	st := newStateWithStore(t)
	if st.Locked.Peek() {
		t.Fatal("new state should not be locked")
	}
	if st.AppLockSet.Peek() {
		t.Fatal("new state should not have an app lock password")
	}

	// Validation: empty and too short passwords are rejected.
	if err := st.SetAppLockPassword(nil, "", "   "); err == nil || !strings.Contains(err.Error(), "不能为空") {
		t.Fatalf("empty password error = %v", err)
	}
	if err := st.SetAppLockPassword(nil, "", "abc"); err == nil || !strings.Contains(err.Error(), "至少需要 4 个字符") {
		t.Fatalf("short password error = %v", err)
	}
	if st.AppLockSet.Peek() {
		t.Fatal("rejected password should not mark the app lock as set")
	}

	// Setting a valid password updates the state and persists a verifiable hash.
	if err := st.SetAppLockPassword(nil, "", "abcd"); err != nil {
		t.Fatalf("set password: %v", err)
	}
	if !st.AppLockSet.Peek() {
		t.Fatal("AppLockSet should be true after setting a password")
	}
	if ok, err := st.Store.VerifyAppLockPassword("abcd"); err != nil || !ok {
		t.Fatalf("stored password verify = (%v, %v), want (true, nil)", ok, err)
	}

	// Changing the password requires the current one.
	if err := st.SetAppLockPassword(nil, "wrong", "efgh"); err == nil || !strings.Contains(err.Error(), "当前应用锁密码不正确") {
		t.Fatalf("change with wrong current error = %v", err)
	}
	if err := st.SetAppLockPassword(nil, "abcd", "efgh"); err != nil {
		t.Fatalf("change with correct current: %v", err)
	}
	if ok, _ := st.Store.VerifyAppLockPassword("abcd"); ok {
		t.Error("old password still verifies after change")
	}
	if ok, err := st.Store.VerifyAppLockPassword("efgh"); err != nil || !ok {
		t.Fatalf("new password verify = (%v, %v), want (true, nil)", ok, err)
	}

	// Clearing requires the current password and also turns off auto-lock.
	st.UpdatePrefs(nil, storage.Preferences{AutoLockMinutes: 15})
	if err := st.ClearAppLockPassword(nil, "bad"); err == nil || !strings.Contains(err.Error(), "当前应用锁密码不正确") {
		t.Fatalf("clear with wrong current error = %v", err)
	}
	if !st.AppLockSet.Peek() || st.Prefs.Peek().AutoLockMinutes != 15 {
		t.Fatal("failed clear must keep the password and auto-lock preference")
	}
	if err := st.ClearAppLockPassword(nil, "efgh"); err != nil {
		t.Fatalf("clear with correct current: %v", err)
	}
	if st.AppLockSet.Peek() {
		t.Error("AppLockSet should be false after clearing")
	}
	if st.Prefs.Peek().AutoLockMinutes != 0 {
		t.Errorf("AutoLockMinutes = %d after clear, want 0", st.Prefs.Peek().AutoLockMinutes)
	}
	if ok, _ := st.Store.VerifyAppLockPassword("efgh"); ok {
		t.Error("cleared password still verifies")
	}
}

func TestAppLockPasswordWithoutStore(t *testing.T) {
	st := New(nil)
	if err := st.SetAppLockPassword(nil, "", "abcd"); err == nil {
		t.Fatal("expected error without a store")
	}
	if err := st.ClearAppLockPassword(nil, "abcd"); err == nil {
		t.Fatal("expected error without a store")
	}
}

func TestNewInitializesAppLockSetFromStore(t *testing.T) {
	store, err := storage.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetAppLockPassword("secret-pass"); err != nil {
		t.Fatal(err)
	}
	st := New(store)
	if !st.AppLockSet.Peek() {
		t.Fatal("New should detect a stored app lock password")
	}
	if st.Locked.Peek() {
		t.Fatal("New should start unlocked even when a password is stored")
	}
	if err := store.ClearAppLockPassword(); err != nil {
		t.Fatal(err)
	}
	if New(store).AppLockSet.Peek() {
		t.Fatal("New should report no password after it was cleared")
	}
}

func TestLockAppDisconnectsAllAndClearsWorkspace(t *testing.T) {
	st := newStateWithStore(t)
	p1 := kafka.NewProfile()
	p1.ID, p1.Name, p1.ClientID = "p1", "集群A", "a"
	p2 := kafka.NewProfile()
	p2.ID, p2.Name, p2.ClientID = "p2", "集群B", "b"
	st.Profiles.Set([]kafka.ClusterProfile{p1, p2})
	st.ActiveProfileID.Set(p1.ID)
	st.setConnState(p1.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 2, Topics: 3})
	st.setConnState(p2.ID, ConnState{Status: StatusConnected, Message: "已连接"})

	// Populate both profiles' runtimes and the mirrored active view.
	r1 := st.Runtime(p1.ID)
	r1.Brokers.Set([]kafka.BrokerInfo{{ID: 1, Host: "127.0.0.1", Port: 9092}})
	r1.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 3}})
	r1.TopicsLoaded.Set(true)
	r2 := st.Runtime(p2.ID)
	r2.Brokers.Set([]kafka.BrokerInfo{{ID: 2, Host: "127.0.0.1", Port: 9092}})
	r2.Topics.Set([]kafka.TopicSummary{{Name: "payments", PartitionCount: 1}})
	st.syncActiveView(p1.ID)

	// Consumer group data with a saved lag snapshot and open snapshot dialog.
	gd := st.Groups()
	gd.Groups.Set([]kafka.GroupSummary{{Group: "g1", TotalLag: 10}})
	gd.SelectedGroup.Set("g1")
	gd.LagSnapshots.Set(map[string]*kafka.GroupLagSnapshot{
		"g1": {Group: "g1", SavedAt: 1700000000000, TotalLag: 10},
	})
	gd.SnapshotOpen.Set(true)

	// Workspace tabs and cached topic data.
	t1 := v014TopicTab(p1)
	t2 := WorkspaceTab{ID: "groups:" + p2.ID, Kind: TabGroups, Title: "消费组", ProfileID: p2.ID}
	st.Tabs.Set([]WorkspaceTab{t1, t2})
	st.ActiveTabID.Set(t1.ID)
	d := st.TopicDataFor(t1.ID, "orders")
	d.Messages.Set([]kafka.MessageRecord{{Topic: "orders", Value: []byte("x")}})
	d.Fetched.Set(true)
	st.SettingsOpen.Set(true)

	st.LockApp(nil)

	if !st.Locked.Peek() {
		t.Fatal("LockApp should set Locked")
	}
	if st.SettingsOpen.Peek() {
		t.Error("LockApp should close the settings dialog")
	}
	for _, id := range []string{p1.ID, p2.ID} {
		cs := st.ConnStateOf(id)
		if cs.Status != StatusIdle {
			t.Errorf("profile %s status = %v, want StatusIdle", id, cs.Status)
		}
		if cs.Message != "已锁定并断开" {
			t.Errorf("profile %s message = %q, want 已锁定并断开", id, cs.Message)
		}
	}
	if tabs := st.Tabs.Peek(); len(tabs) != 0 {
		t.Errorf("tabs after lock = %d, want 0", len(tabs))
	}
	if st.ActiveTabID.Peek() != "" {
		t.Errorf("ActiveTabID = %q after lock, want empty", st.ActiveTabID.Peek())
	}
	if len(st.Brokers.Peek()) != 0 || len(st.Topics.Peek()) != 0 || st.TopicsProfile.Peek() != "" {
		t.Errorf("active view not cleared: brokers=%v topics=%v profile=%q",
			st.Brokers.Peek(), st.Topics.Peek(), st.TopicsProfile.Peek())
	}
	if len(r1.Brokers.Peek()) != 0 || len(r1.Topics.Peek()) != 0 || r1.TopicsLoaded.Peek() {
		t.Errorf("runtime p1 not cleared: brokers=%v topics=%v loaded=%v",
			r1.Brokers.Peek(), r1.Topics.Peek(), r1.TopicsLoaded.Peek())
	}
	if len(r2.Brokers.Peek()) != 0 || len(r2.Topics.Peek()) != 0 {
		t.Errorf("runtime p2 not cleared: brokers=%v topics=%v", r2.Brokers.Peek(), r2.Topics.Peek())
	}
	if len(gd.Groups.Peek()) != 0 || gd.SelectedGroup.Peek() != "" {
		t.Errorf("group list not cleared: groups=%v selected=%q", gd.Groups.Peek(), gd.SelectedGroup.Peek())
	}
	if gd.LagSnapshots.Peek() != nil || gd.SnapshotOpen.Peek() {
		t.Errorf("lag snapshots not cleared: %v open=%v", gd.LagSnapshots.Peek(), gd.SnapshotOpen.Peek())
	}
	if _, ok := st.topicData[t1.ID]; ok {
		t.Error("cached topic data should be dropped on lock")
	}

	// Locking again while locked is a no-op.
	st.LockApp(nil)
	if !st.Locked.Peek() {
		t.Fatal("LockApp should stay locked")
	}
}

func TestUnlockAppVerifiesPassword(t *testing.T) {
	st := newStateWithStore(t)
	if err := st.SetAppLockPassword(nil, "", "abcd"); err != nil {
		t.Fatal(err)
	}
	// Unlocking while already unlocked is a no-op.
	if !st.UnlockApp(nil, "whatever") || st.Locked.Peek() {
		t.Fatal("UnlockApp on an unlocked app should succeed without changing state")
	}

	st.LockApp(nil)
	if !st.Locked.Peek() {
		t.Fatal("expected locked state")
	}
	if st.UnlockApp(nil, "wrong") {
		t.Fatal("wrong password should not unlock")
	}
	if !st.Locked.Peek() {
		t.Fatal("app should stay locked after a wrong password")
	}
	if st.UnlockApp(nil, "") {
		t.Fatal("empty password should not unlock")
	}
	if !st.UnlockApp(nil, "abcd") {
		t.Fatal("correct password should unlock")
	}
	if st.Locked.Peek() {
		t.Fatal("app should be unlocked after the correct password")
	}

	// Locked without a configured password (e.g. externally forced) unlocks
	// without requiring a password.
	st.ClearAppLockPassword(nil, "abcd")
	st.Locked.Set(true)
	if !st.UnlockApp(nil, "") || st.Locked.Peek() {
		t.Fatal("locked state without a password should unlock directly")
	}

	// Locked with a configured password but no store fails closed.
	st2 := New(nil)
	st2.AppLockSet.Set(true)
	st2.Locked.Set(true)
	if st2.UnlockApp(nil, "abcd") {
		t.Fatal("UnlockApp without a store should fail closed")
	}
	if !st2.Locked.Peek() {
		t.Fatal("failed unlock must keep the app locked")
	}
}

func TestUnlockAppWithBiometrics(t *testing.T) {
	st := newStateWithStore(t)
	if err := st.SetAppLockPassword(nil, "", "abcd"); err != nil {
		t.Fatal(err)
	}
	old := BiometricAuthenticator
	t.Cleanup(func() { BiometricAuthenticator = old })
	var calls []string
	var result error
	BiometricAuthenticator = func(reason string) error {
		calls = append(calls, reason)
		return result
	}

	// Without biometric support the helper reports unsupported and stays locked.
	st.BiometricAvailable.Set(false)
	st.LockApp(nil)
	if st.BiometricUnlockEnabled() {
		t.Fatal("biometric unlock should be off without device support")
	}
	var gotOK bool
	var gotErr error
	st.UnlockAppWithBiometrics(nil, func(ok bool, err error) { gotOK, gotErr = ok, err })
	if gotOK || !st.Locked.Peek() || len(calls) != 0 {
		t.Fatalf("unsupported device: ok=%v locked=%v calls=%v err=%v", gotOK, st.Locked.Peek(), calls, gotErr)
	}

	// Supported device: a failed check keeps the app locked.
	st.BiometricAvailable.Set(true)
	result = biometric.ErrFailed
	st.UnlockAppWithBiometrics(nil, func(ok bool, err error) { gotOK, gotErr = ok, err })
	if gotOK || !st.Locked.Peek() || len(calls) != 1 || calls[0] == "" {
		t.Fatalf("failed biometric check: ok=%v locked=%v calls=%v err=%v", gotOK, st.Locked.Peek(), calls, gotErr)
	}
	if gotErr != biometric.ErrFailed {
		t.Fatalf("failed biometric error = %v, want ErrFailed", gotErr)
	}
	if st.BiometricBusy.Peek() {
		t.Error("BiometricBusy should clear after the check finishes")
	}

	// Disabling the preference skips the OS prompt entirely.
	off := false
	prefs := st.Prefs.Peek()
	prefs.BiometricUnlock = &off
	st.UpdatePrefs(nil, prefs)
	st.UnlockAppWithBiometrics(nil, func(ok bool, err error) { gotOK, gotErr = ok, err })
	if gotOK || !st.Locked.Peek() || len(calls) != 1 || gotErr != biometric.ErrUnsupported {
		t.Fatalf("disabled biometric: ok=%v locked=%v calls=%d err=%v", gotOK, st.Locked.Peek(), len(calls), gotErr)
	}
	prefs = st.Prefs.Peek()
	prefs.BiometricUnlock = nil
	st.UpdatePrefs(nil, prefs)

	// A canceled prompt keeps the app locked and reports ErrCanceled.
	result = biometric.ErrCanceled
	st.UnlockAppWithBiometrics(nil, func(ok bool, err error) { gotOK, gotErr = ok, err })
	if gotOK || !st.Locked.Peek() || gotErr != biometric.ErrCanceled {
		t.Fatalf("canceled biometric: ok=%v locked=%v err=%v", gotOK, st.Locked.Peek(), gotErr)
	}

	// A passing check unlocks the app.
	result = nil
	st.UnlockAppWithBiometrics(nil, func(ok bool, err error) { gotOK, gotErr = ok, err })
	if !gotOK || gotErr != nil || st.Locked.Peek() {
		t.Fatalf("passing biometric: ok=%v locked=%v err=%v", gotOK, st.Locked.Peek(), gotErr)
	}
}
