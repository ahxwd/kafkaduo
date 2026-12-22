// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package storage

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/mlkem"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// legacyEncryptedBackup builds an encrypted backup in the pre-Argon2id format
// (iterated SHAKE256 seed + ML-KEM-768 + AES-256-GCM) to lock in backward
// compatibility of the recovery path.
func legacyEncryptedBackup(t *testing.T, data BackupData, pass string) []byte {
	t.Helper()
	plaintext, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	salt, err := randomBytes(32)
	if err != nil {
		t.Fatal(err)
	}
	seed := deriveBackupSeed(pass, salt, backupSeedIterations)
	dk, err := mlkem.NewDecapsulationKey768(seed)
	if err != nil {
		t.Fatal(err)
	}
	shared, kemCT := dk.EncapsulationKey().Encapsulate()
	aesKey, err := backupAEADKey(shared, salt)
	if err != nil {
		t.Fatal(err)
	}
	block, err := aes.NewCipher(aesKey)
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	nonce, err := randomBytes(gcm.NonceSize())
	if err != nil {
		t.Fatal(err)
	}
	sealed := gcm.Seal(nil, nonce, plaintext, []byte(backupAAD))
	bf := BackupFile{
		Format:     BackupFormat,
		Version:    BackupVersion,
		CreatedAt:  time.Now().Format(time.RFC3339),
		AppVersion: "0.1.4",
		Encrypted:  true,
		Encryption: &BackupEncryption{
			Algorithm:     BackupEncryptionAlgorithm,
			KDF:           LegacyBackupKDF,
			Iterations:    backupSeedIterations,
			Salt:          base64.StdEncoding.EncodeToString(salt),
			KEMCiphertext: base64.StdEncoding.EncodeToString(kemCT),
			Nonce:         base64.StdEncoding.EncodeToString(nonce),
		},
		Payload: base64.StdEncoding.EncodeToString(sealed),
	}
	raw, err := json.Marshal(bf)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestLegacySHAKEBackupStillDecrypts(t *testing.T) {
	const pass = "legacy backup pass"
	data := backupTestData()
	raw := legacyEncryptedBackup(t, data, pass)
	bf, got, err := ParseBackup(raw, pass)
	if err != nil {
		t.Fatalf("legacy decrypt: %v", err)
	}
	if !bf.Encrypted || bf.Encryption == nil || bf.Encryption.KDF != LegacyBackupKDF {
		t.Fatalf("legacy header = %+v", bf.Encryption)
	}
	if len(got.Profiles) != 1 || got.Profiles[0].SASLPassword != "s3cret" || got.UpdateToken != "ghp_backup_token" {
		t.Errorf("legacy data = %+v", got)
	}
}

func TestNewBackupsUseArgon2id(t *testing.T) {
	raw, err := CreateBackup(backupTestData(), "pass", "0.1.5", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	var shape BackupFile
	if err := json.Unmarshal(raw, &shape); err != nil {
		t.Fatal(err)
	}
	enc := shape.Encryption
	if enc == nil || enc.KDF != "argon2id" {
		t.Fatalf("kdf = %+v", enc)
	}
	if enc.MemoryKiB != backupArgonMemory || enc.Threads != backupArgonThreads || enc.Iterations != backupArgonTime {
		t.Errorf("argon params = %+v", enc)
	}
	if strings.Contains(string(raw), "s3cret") {
		t.Error("encrypted backup leaked plaintext")
	}
	if _, _, err := ParseBackup(raw, "pass"); err != nil {
		t.Fatalf("argon backup decrypt: %v", err)
	}
}
