// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import "errors"

// Hard bounds that keep pathological input from taking the app down. They are
// deliberately generous — real users keep dozens of connections, enterprises
// a few hundred — but they cap the blast radius of a malicious or accidental
// import so a multi-megabyte connection list cannot freeze the sidebar or
// flood the config directory with unbounded writes.

const (
	// MaxConnections caps saved cluster connections. Both manual adds and
	// backup / export restores refuse beyond it.
	MaxConnections = 2000
	// MaxFolders caps sidebar connection folders (including nested paths).
	MaxFolders = 2000
	// MaxFolderDepth caps how many levels sidebar folders may nest.
	MaxFolderDepth = 3
	// MaxBackupBytes caps the raw size of a backup / export document handed
	// to restore, before it is parsed.
	MaxBackupBytes = 64 << 20 // 64 MiB
)

var (
	// ErrTooManyConnections is returned or toasted when a new connection
	// would exceed MaxConnections.
	ErrTooManyConnections = errors.New(tr("连接数已达上限，无法再添加连接"))
	// ErrTooManyFolders is returned when a new folder would exceed
	// MaxFolders.
	ErrTooManyFolders = errors.New(tr("文件夹数量已达上限，无法再创建"))
	// ErrFolderDepth is returned when a folder path nests deeper than
	// MaxFolderDepth.
	ErrFolderDepth = errors.New(tr("文件夹嵌套最多支持 3 层"))
)
