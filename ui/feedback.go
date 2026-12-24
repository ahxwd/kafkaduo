// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"archive/zip"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	feedbackIssueBase = "https://github.com/ahxwd/kafkaduo/issues/new"
	feedbackRepoURL   = "https://github.com/ahxwd/kafkaduo"
)

// writeFeedbackBundle writes a zip holding the debug log and a system-info
// file, ready to be attached to a GitHub issue.
func writeFeedbackBundle(path, debugLog, systemInfo string) error {
	f, err := openPrivateFile(path)
	if err != nil {
		return err
	}
	zw := zip.NewWriter(f)
	write := func(name, body string) error {
		w, err := zw.Create(name)
		if err != nil {
			return err
		}
		_, err = w.Write([]byte(body))
		return err
	}
	if err := write("debug.log", debugLog); err != nil {
		zw.Close()
		f.Close()
		os.Remove(path)
		return err
	}
	if err := write("system-info.txt", systemInfo); err != nil {
		zw.Close()
		f.Close()
		os.Remove(path)
		return err
	}
	if err := zw.Close(); err != nil {
		f.Close()
		os.Remove(path)
		return err
	}
	return f.Close()
}

// createFeedbackZip creates a timestamped feedback bundle under the system
// temporary directory and returns its path.
func createFeedbackZip(debugLog, systemInfo string) (string, error) {
	// Use a fresh private directory instead of a fixed name under the shared
	// temp directory so a pre-created symlink cannot redirect the archive.
	dir, err := os.MkdirTemp("", "kafkaduo-feedback-*")
	if err != nil {
		return "", err
	}
	name := fmt.Sprintf("kafkaduo-debug-%s.zip", time.Now().Format("20060102-150405"))
	path := filepath.Join(dir, name)
	if err := writeFeedbackBundle(path, debugLog, systemInfo); err != nil {
		_ = os.RemoveAll(dir)
		return "", err
	}
	return path, nil
}

// feedbackIssueURL builds the prefilled "new issue" URL. The compressed log
// cannot be attached from a browser link, so the body explains where the zip
// is and that its path was copied to the clipboard.
func feedbackIssueURL(version, zipPath, systemInfo string) string {
	title := fmt.Sprintf("[Bug] v%s: ", version)
	body := "### 问题描述\n\n\n### 复现步骤\n\n1. \n\n### 环境信息\n\n```\n" +
		strings.TrimSpace(systemInfo) + "\n```\n\n调试日志已压缩为 `" + filepath.Base(zipPath) +
		"`（本地路径：`" + zipPath + "`，已复制到剪贴板），请将该 zip 拖入下方附件区域。\n"
	q := url.Values{}
	q.Set("title", title)
	q.Set("body", body)
	return feedbackIssueBase + "?" + q.Encode()
}
