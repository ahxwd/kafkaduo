// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

// readCredentialsFile loads credentials.json, decrypting it via the
// platform protection layer (DPAPI on Windows) before parsing. Legacy
// plaintext files remain readable.
func readCredentialsFile(path string) (credentialsFile, error) {
	var creds credentialsFile
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return creds, err
	}
	if err != nil {
		return creds, fmt.Errorf("读取 %s 失败：%w", credentialsName, err)
	}
	plain, err := unprotectCredentials(raw)
	if err != nil {
		return creds, fmt.Errorf("解密 %s 失败：%w", credentialsName, err)
	}
	if err := json.Unmarshal(plain, &creds); err != nil {
		return creds, fmt.Errorf("解析 %s 失败：%w", credentialsName, err)
	}
	return creds, nil
}

// encodeCredentialsFile serializes credentials and applies platform
// protection (DPAPI on Windows) before the bytes are written atomically.
func encodeCredentialsFile(creds credentialsFile) ([]byte, error) {
	raw, err := json.MarshalIndent(creds, "", "  ")
	if err != nil {
		return nil, err
	}
	return protectCredentials(raw)
}
