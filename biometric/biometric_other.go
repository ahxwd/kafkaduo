// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

//go:build (!darwin && !windows) || ios

package biometric

// available reports no biometric capability on platforms without a supported
// implementation.
func available() Kind { return KindNone }

// authenticate reports that biometric authentication is unsupported.
func authenticate(string) error { return ErrUnsupported }
