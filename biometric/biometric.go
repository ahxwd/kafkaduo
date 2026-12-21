// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

// Package biometric confirms that the device's owner is present using the
// platform's biometric check: Touch ID on macOS and Windows Hello on
// Windows. On platforms without a biometric check Available reports KindNone
// and Authenticate returns ErrUnsupported, so callers can fall back to a
// password.
package biometric

import "errors"

// Kind is the biometric check a device offers.
type Kind string

const (
	// KindNone means the device cannot confirm its owner biometrically.
	KindNone Kind = ""
	// KindTouchID is Touch ID on macOS.
	KindTouchID Kind = "touch-id"
	// KindWindowsHello is Windows Hello on Windows.
	KindWindowsHello Kind = "windows-hello"
)

var (
	// ErrUnsupported is returned where the platform has no biometric check.
	ErrUnsupported = errors.New("biometric: not supported on this device")
	// ErrUnavailable is returned when biometrics cannot be used right now,
	// for example when no fingerprint is enrolled or the sensor is locked out.
	ErrUnavailable = errors.New("biometric: unavailable")
	// ErrCanceled is returned when the user dismissed the system prompt.
	ErrCanceled = errors.New("biometric: canceled")
	// ErrFailed is returned when the user was not recognized or the check
	// failed for another reason.
	ErrFailed = errors.New("biometric: not recognized")
)

// Available reports which biometric check this device offers right now.
// The answer is cached after the first call.
func Available() Kind { return available() }

// Authenticate asks the user to confirm that they are the device's owner and
// returns nil once they did. It shows the system prompt and blocks until the
// user answers, so call it off the main goroutine. reason is shown in the
// prompt (for example "Unlock KafkaDuo").
func Authenticate(reason string) error { return authenticate(reason) }
