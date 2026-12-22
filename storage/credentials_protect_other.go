// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

//go:build !windows

package storage

// protectCredentials is a no-op on Unix, where credentials.json is written
// with 0600 permissions and the configuration directory with 0700.
func protectCredentials(data []byte) ([]byte, error) { return data, nil }

// unprotectCredentials is a no-op on Unix.
func unprotectCredentials(data []byte) ([]byte, error) { return data, nil }
