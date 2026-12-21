// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package storage

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

const (
	appLockSaltBytes  = 16
	appLockKeyBytes   = 32
	appLockIterations = 100_000
)

// deriveAppLockKey derives a 32-byte key from the password and salt using
// PBKDF2-HMAC-SHA256 (single output block). The standard library has no
// PBKDF2 package, and the single-block loop is small enough to keep here.
func deriveAppLockKey(password string, salt []byte, iterations int) []byte {
	mac := hmac.New(sha256.New, []byte(password))
	mac.Write(salt)
	mac.Write([]byte{0, 0, 0, 1})
	u := mac.Sum(nil)
	out := make([]byte, len(u))
	copy(out, u)
	for i := 1; i < iterations; i++ {
		mac.Reset()
		mac.Write(u)
		u = mac.Sum(u[:0])
		for j := range out {
			out[j] ^= u[j]
		}
	}
	return out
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
	key := deriveAppLockKey(password, salt, appLockIterations)
	creds := s.readCredentials()
	creds.AppLockSalt = hex.EncodeToString(salt)
	creds.AppLockHash = hex.EncodeToString(key)
	return s.writeCredentials(creds)
}

// ClearAppLockPassword removes the stored app lock password.
func (s *Store) ClearAppLockPassword() error {
	creds := s.readCredentials()
	creds.AppLockSalt = ""
	creds.AppLockHash = ""
	return s.writeCredentials(creds)
}

// readCredentialsStrict loads credentials.json, reporting read and parse
// errors instead of treating them as empty credentials.
func readCredentialsStrict(path string) (credentialsFile, error) {
	var creds credentialsFile
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return creds, nil
	}
	if err != nil {
		return creds, fmt.Errorf("读取 %s 失败：%w", credentialsName, err)
	}
	if err := json.Unmarshal(raw, &creds); err != nil {
		return creds, fmt.Errorf("解析 %s 失败：%w", credentialsName, err)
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
	got := deriveAppLockKey(password, salt, appLockIterations)
	if len(got) != len(want) {
		return false, nil
	}
	return subtle.ConstantTimeCompare(got, want) == 1, nil
}
