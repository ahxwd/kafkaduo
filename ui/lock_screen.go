// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"errors"
	"runtime"
	"time"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/biometric"
	"mygo-kafkatool/state"
)

// lockScreenMotion animates the lock screen as it takes over the window when
// the app locks and as it leaves when the app unlocks.
var lockScreenMotion = &ui.Transition{
	Animation: ui.Animation{Duration: 280 * time.Millisecond, Ease: ui.EaseOut},
	Opacity:   true,
	Pose:      true,
}

// biometricUnlockLabel names the biometric action of the current platform.
func biometricUnlockLabel() string {
	if biometric.Available() == biometric.KindWindowsHello || runtime.GOOS == "windows" {
		return tr("使用 Windows Hello 解锁")
	}
	return tr("使用 Touch ID 解锁")
}

// biometricName is the short platform name of the biometric check, used in
// settings descriptions.
func biometricName() string {
	if biometric.Available() == biometric.KindWindowsHello || runtime.GOOS == "windows" {
		return "Windows Hello"
	}
	return "Touch ID"
}

// lockScreen replaces the whole workspace while the app is locked. It only
// offers password and biometric entry; no connection data or controls are
// rendered. A draggable strip at the top keeps the borderless window movable.
//
// The lock screen enters and leaves through its transition (fade + scale),
// the badge pops in with a spring and a soft ring pulses while locked.
func lockScreen(st *state.AppState) {
	c := ui.Current()
	password := ui.NewSignal("")
	errMsg := ui.NewSignal("")
	bioMsg := ui.NewSignal("")

	tryBio := func() {
		if !st.BiometricUnlockEnabled() || st.BiometricBusy.Peek() {
			return
		}
		bioMsg.Set("")
		errMsg.Set("")
		st.UnlockAppWithBiometrics(c, func(ok bool, err error) {
			if ok || err == nil {
				return
			}
			switch {
			case errors.Is(err, biometric.ErrCanceled):
				// The user dismissed the system prompt; stay quiet.
			case errors.Is(err, biometric.ErrUnavailable), errors.Is(err, biometric.ErrUnsupported):
				bioMsg.Set(tr("当前设备无法使用") + biometricName() + tr("，请输入密码解锁"))
			default:
				bioMsg.Set(tr("生物识别验证未通过，请重试或输入密码解锁"))
			}
		})
	}
	attempt := func() {
		if st.UnlockApp(c, password.Peek()) {
			return
		}
		errMsg.Set(tr("密码错误，请重试"))
		password.Set("")
	}

	pulse := ui.Loop(1900*time.Millisecond, ui.EaseInOut)
	badgeIn := ui.Keyframes([]ui.Keyframe{
		{At: 0, Value: 0.72},
		{At: 460 * time.Millisecond, Value: 1, Ease: ui.Bounce(ui.EaseOut)},
	})
	cardIn := ui.Keyframes([]ui.Keyframe{
		{At: 0, Value: 16},
		{At: 360 * time.Millisecond, Value: 0, Ease: ui.EaseOut},
	})

	ui.Column().Style(
		s.Width(s.Fill), s.Height(s.Fill), s.Direction(s.Vertical),
		s.Background(s.Palette.Background),
		ui.Animate(lockScreenMotion),
		s.Enter(s.Opacity(0)),
		s.Exit(s.Opacity(0), s.Scale(0.97)),
	).Children(func() {
		ui.Row().DragWindow().Style(
			s.Width(s.Fill), s.Height(windowTitleBarHeight), s.NoShrink(true),
			s.Align(s.Center), s.Padding(0, 0, 0, space2),
		).Children(func() {
			if runtime.GOOS == "darwin" {
				macWindowControls()
			}
		})
		ui.Box().Style(s.Grow(1), s.MinHeight(0), s.Align(s.Center), s.Justify(s.Center), s.Padding(space4)).Children(func() {
			ui.Column().Style(
				s.Width(480), s.MaxWidth(560), s.Gap(space5), s.Padding(40, 36),
				s.Radius(20), s.Background(s.Palette.Surface),
				s.BorderWidth(1), s.BorderColor(s.Palette.Border),
				s.Shadow(s.BoxShadow{Y: 22, Blur: 56, Color: s.RGBA(0, 0, 0, 0.26)}),
				ui.LivePose(func() s.Transform {
					return s.Transform{Y: cardIn.Get()}
				}),
			).Children(func() {
				// App icon with a pulsing rounded ring: the ring expands and
				// fades like a heartbeat while the app stays locked.
				ui.Box().Style(
					s.Width(s.Fill), s.Height(112), s.Align(s.Center), s.Justify(s.Center),
				).Children(func() {
					ui.Box().Style(
						s.Position(s.Absolute), s.Width(98), s.Height(98), s.Radius(26),
						s.BorderWidth(2), s.BorderColor(s.Palette.Accent),
						ui.LivePose(func() s.Transform {
							return s.Transform{Scale: 1 + pulse.Get()*0.32}
						}),
						ui.LiveOpacity(func() float32 { return 0.42 * (1 - pulse.Get()) }),
					)
					ui.Box().Style(
						s.Width(88), s.Height(88), s.Align(s.Center), s.Justify(s.Center),
						ui.LivePose(func() s.Transform {
							return s.Transform{Scale: badgeIn.Get()}
						}),
					).Children(func() {
						if icon := appIconBitmap(st.Prefs.Peek().EffectiveAppIcon(), st.Store.Dir); icon != nil {
							ui.Image(icon).Fit(ui.Contain).Style(
								s.Width(88), s.Height(88), s.Radius(22),
								s.Shadow(s.BoxShadow{Y: 10, Blur: 22, Color: s.RGBA(0, 0, 0, 0.20)}),
							).Label("KafkaDuo")
						} else {
							ui.Box().Style(
								s.Width(88), s.Height(88), s.Radius(22), s.Align(s.Center), s.Justify(s.Center),
								s.Background(s.Palette.Accent.Alpha(0.14)),
								s.BorderWidth(1), s.BorderColor(s.Palette.Accent.Alpha(0.35)),
							).Children(func() {
								ui.Icon(iconLock).Style(s.Width(36), s.Height(36), s.TextColor(s.Palette.Accent))
							})
						}
					})
				})
				ui.Column().Style(s.Gap(space2), s.Align(s.Center), s.Width(s.Fill)).Children(func() {
					ui.Text(tr("KafkaDuo已锁定")).Style(heroTitle, s.Align(s.Center))
					ui.Text(tr("所有连接已断开。输入密码解锁以继续使用。")).Style(hintStyle, s.Align(s.Center))
				})
				ui.TextInput(password).Password(true).AutoFocus().Placeholder(tr("输入密码解锁")).
					Label(tr("输入密码解锁")).Style(s.Width(s.Fill), s.Height(42)).OnKey(func(k ui.KeyEvent) bool {
					if k.Key == ui.KeyEnter {
						attempt()
						return true
					}
					return false
				})
				ui.Show(func() bool { return errMsg.Get() != "" }, func() {
					ui.Text(func() string { return errMsg.Get() }).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Danger))
				})
				ui.PrimaryButton(tr("解锁")).Style(s.Width(s.Fill), s.Height(40)).OnClick(attempt)

				ui.Show(func() bool { return st.BiometricUnlockEnabled() }, func() {
					ui.Button("").Label(biometricUnlockLabel()).Style(s.Width(s.Fill), s.Height(40)).
						Disabled(func() bool { return st.BiometricBusy.Get() }).OnClick(tryBio).Children(func() {
						ui.Row().Style(s.Gap(space2), s.Align(s.Center), s.Justify(s.Center)).Children(func() {
							ui.Show(st.BiometricBusy, func() {
								ui.Spinner().Style(s.Width(16), s.Height(16))
							})
							ui.Show(func() bool { return !st.BiometricBusy.Get() }, func() {
								ui.Icon(iconFingerprint).Style(s.Width(iconLg), s.Height(iconLg))
							})
							ui.Text(func() string {
								if st.BiometricBusy.Get() {
									return tr("等待生物识别验证…")
								}
								return biometricUnlockLabel()
							}).Style(s.FontSize(fs(fontSection)), s.FontWeight(s.Medium))
						})
					})
				})
				ui.Show(func() bool { return bioMsg.Get() != "" }, func() {
					ui.Text(func() string { return bioMsg.Get() }).Style(s.FontSize(fs(fontBody)), s.TextColor(s.Palette.Danger))
				})
			})
		})
	})
}
