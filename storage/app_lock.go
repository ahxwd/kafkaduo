// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package storage

import (
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
)

const (
	appLockSaltBytes  = 16
	appLockKeyBytes   = 32
	appLockIterations = 100_000
)

// deriveAppLockKey derives a 32-byte key from the password and salt with
// PBKDF2-HMAC-SHA256 from the standard library (Go 1.24+).
func deriveAppLockKey(password string, salt []byte, iterations int) ([]byte, error) {
	return pbkdf2.Key(sha256.New, password, salt, iterations, appLockKeyBytes)
}

// SetAppLockPassword stores a new app lock password hash in credentials.json
// (0600). An empty password clears the configured app lock.
func (s *Store) SetAppLockPassword(password string) error {
	if password == "" {
		return s.ClearAppLockPassword()
	}
	salt := make([]byte, appLockSaltBytes)
	if _, err := rand.Read(salt); err != nil {
		return fmt.Errorf("生成应用锁盐值失败：%w", err)
	}
	key, err := deriveAppLockKey(password, salt, appLockIterations)
	if err != nil {
		return fmt.Errorf("派生应用锁密钥失败：%w", err)
	}
	creds, err := s.readCredentials()
	if err != nil {
		return fmt.Errorf("读取 %s 失败，已中止保存以保护现有凭据：%w", credentialsName, err)
	}
	creds.AppLockSalt = hex.EncodeToString(salt)
	creds.AppLockHash = hex.EncodeToString(key)
	return s.writeCredentials(creds)
}

// ClearAppLockPassword removes the stored app lock password.
func (s *Store) ClearAppLockPassword() error {
	creds, err := s.readCredentials()
	if err != nil {
		return fmt.Errorf("读取 %s 失败，已中止保存以保护现有凭据：%w", credentialsName, err)
	}
	creds.AppLockSalt = ""
	creds.AppLockHash = ""
	return s.writeCredentials(creds)
}

// readCredentialsStrict loads credentials.json, reporting read and parse
// errors instead of treating them as empty credentials.
func readCredentialsStrict(path string) (credentialsFile, error) {
	creds, err := readCredentialsFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return credentialsFile{}, nil
	}
	if err != nil {
		return credentialsFile{}, err
	}
	return creds, nil
}

// VerifyAppLockPassword reports whether password matches the stored app lock
// password. It returns false without error when no password is configured.
func (s *Store) VerifyAppLockPassword(password string) (bool, error) {
	raw, err := readCredentialsStrict(s.path(credentialsName))
	if err != nil {
		return false, err
	}
	if raw.AppLockHash == "" || raw.AppLockSalt == "" {
		return false, nil
	}
	salt, err := hex.DecodeString(raw.AppLockSalt)
	if err != nil {
		return false, errors.New("应用锁盐值已损坏，请重新设置应用锁密码")
	}
	want, err := hex.DecodeString(raw.AppLockHash)
	if err != nil {
		return false, errors.New("应用锁密码哈希已损坏，请重新设置应用锁密码")
	}
	got, err := deriveAppLockKey(password, salt, appLockIterations)
	if err != nil {
		return false, fmt.Errorf("派生应用锁密钥失败：%w", err)
	}
	if len(got) != len(want) {
		return false, nil
	}
	return subtle.ConstantTimeCompare(got, want) == 1, nil
}
