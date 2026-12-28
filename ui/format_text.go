// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import "fmt"

// dirSummaryText formats a log-directory count and size with correct English
// singular/plural wording: "1 dir · log 4.0 GiB" vs "6 dirs · log 24.0 GiB".
func dirSummaryText(n int, logBytes int64) string {
	if n == 1 {
		return fmt.Sprintf(tr("1 个目录 · 日志 %s"), formatBytes(logBytes))
	}
	return fmt.Sprintf(tr("%d 个目录 · 日志 %s"), n, formatBytes(logBytes))
}

// dirSummaryCompact is the shorter sidebar form of dirSummaryText: "6 dirs ·
// 24.0 GiB" instead of "6 dirs · log 24.0 GiB".
func dirSummaryCompact(n int, logBytes int64) string {
	if n == 1 {
		return fmt.Sprintf(tr("1 个目录 · %s"), formatBytes(logBytes))
	}
	return fmt.Sprintf(tr("%d 个目录 · %s"), n, formatBytes(logBytes))
}

// dirCountCompact is the shortest sidebar form: "6 dirs" / "6 个目录".
func dirCountCompact(n int) string {
	if n == 1 {
		return tr("1 个目录")
	}
	return fmt.Sprintf(tr("%d 个目录"), n)
}

// anomalyCountText formats a Topic anomaly count with proper pluralization.
func anomalyCountText(n int) string {
	if n == 1 {
		return tr("1 异常")
	}
	return fmt.Sprintf(tr("%d 异常"), n)
}

// anomalyTopicCountText formats the total anomalous Topic count with proper
// English pluralization.
func anomalyTopicCountText(n int) string {
	if n == 1 {
		return tr("共 1 个异常 Topic")
	}
	return fmt.Sprintf(tr("共 %d 个异常 Topic"), n)
}
