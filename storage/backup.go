// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package storage

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/mlkem"
	"crypto/rand"
	"crypto/sha3"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"mygo-kafkatool/kafka"
)

const (
	// BackupFormat identifies a KafkaDuo backup JSON document.
	BackupFormat = "kafkaduo-backup"
	// BackupVersion is the current backup schema version.
	BackupVersion = 1
	// BackupDirName is the subdirectory under the config dir holding
	// automatic backups.
	BackupDirName = "backups"
	// BackupFilePrefix prefixes every backup file name.
	BackupFilePrefix = "kafkaduo-backup-"
	// BackupEncryptionAlgorithm names the post-quantum hybrid used for
	// encrypted backups: ML-KEM-768 key encapsulation (FIPS 203) with an
	// AES-256-GCM data encryption key.
	BackupEncryptionAlgorithm = "ML-KEM-768+AES-256-GCM"
	// BackupKDF names the passphrase-to-seed derivation function.
	BackupKDF = "SHAKE256"

	backupSeedIterations = 10000
	// maxBackupKDFIterations bounds the iteration count accepted from a backup
	// file so a tampered file cannot force an unbounded SHAKE256 loop (CPU DoS).
	maxBackupKDFIterations = 1_000_000
	backupAAD              = "kafkaduo-backup-v1"
)

// BackupData is the plaintext payload stored inside a backup file.
type BackupData struct {
	Profiles    []kafka.ClusterProfile `json:"profiles"`
	Preferences Preferences            `json:"preferences"`
	UpdateToken string                 `json:"update_token,omitempty"`
}

// BackupEncryption describes the post-quantum envelope of an encrypted
// backup. All binary fields are standard base64.
type BackupEncryption struct {
	Algorithm     string `json:"algorithm"`
	KDF           string `json:"kdf"`
	Iterations    int    `json:"iterations"`
	Salt          string `json:"salt"`
	KEMCiphertext string `json:"kem_ciphertext"`
	Nonce         string `json:"nonce"`
}

// BackupFile is the on-disk JSON shape of a backup. When Encrypted is false
// the payload lives in Data as plaintext; otherwise Payload holds the
// base64 AES-256-GCM ciphertext and Data stays empty.
type BackupFile struct {
	Format     string            `json:"format"`
	Version    int               `json:"version"`
	CreatedAt  string            `json:"created_at"`
	AppVersion string            `json:"app_version,omitempty"`
	Encrypted  bool              `json:"encrypted"`
	Encryption *BackupEncryption `json:"encryption,omitempty"`
	Data       *BackupData       `json:"data,omitempty"`
	Payload    string            `json:"payload,omitempty"`
}

// BackupFileInfo is the metadata of one backup file on disk.
type BackupFileInfo struct {
	Path      string
	Name      string
	Size      int64
	ModTime   time.Time
	Encrypted bool
	CreatedAt string
}

// deriveBackupSeed derives the 64-byte ML-KEM-768 decapsulation key seed from
// a user passphrase and random salt with iterated SHAKE256 (a post-quantum
// hash function).
func deriveBackupSeed(passphrase string, salt []byte, iterations int) []byte {
	if iterations < 1 {
		iterations = backupSeedIterations
	}
	h := sha3.NewSHAKE256()
	_, _ = h.Write([]byte("KafkaDuo-Backup-Seed-v1"))
	_, _ = h.Write(salt)
	_, _ = h.Write([]byte(passphrase))
	seed := make([]byte, 64)
	_, _ = h.Read(seed)
	for i := 1; i < iterations; i++ {
		seed = sha3.SumSHAKE256(seed, 64)
	}
	return seed
}

func backupAEADKey(sharedKey, salt []byte) ([]byte, error) {
	return hkdf.Key(sha3.New256, sharedKey, salt, "KafkaDuo-Backup-AES-256-GCM-v1", 32)
}

func randomBytes(n int) ([]byte, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return nil, fmt.Errorf("生成随机数失败：%w", err)
	}
	return b, nil
}

// CreateBackup serializes data into a backup JSON document. When passphrase
// is non-empty the payload is encrypted with a post-quantum hybrid envelope
// (ML-KEM-768 + AES-256-GCM) keyed by the passphrase; otherwise the payload
// is stored as plaintext JSON.
func CreateBackup(data BackupData, passphrase, appVersion string, now time.Time) ([]byte, error) {
	if now.IsZero() {
		now = time.Now()
	}
	if data.Profiles == nil {
		data.Profiles = []kafka.ClusterProfile{}
	}
	if data.Preferences.LastTopic == nil {
		data.Preferences.LastTopic = map[string]string{}
	}
	if data.Preferences.DefaultFetchLimit > MaxFetchLimit {
		data.Preferences.DefaultFetchLimit = MaxFetchLimit
	}
	profiles := make([]kafka.ClusterProfile, len(data.Profiles))
	for i, p := range data.Profiles {
		profiles[i] = p.Clone()
	}
	data.Profiles = profiles

	bf := BackupFile{
		Format:     BackupFormat,
		Version:    BackupVersion,
		CreatedAt:  now.Format(time.RFC3339),
		AppVersion: strings.TrimSpace(appVersion),
	}
	passphrase = strings.TrimSpace(passphrase)
	if passphrase == "" {
		bf.Data = &data
		return json.MarshalIndent(bf, "", "  ")
	}

	plaintext, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("序列化备份内容失败：%w", err)
	}
	salt, err := randomBytes(32)
	if err != nil {
		return nil, err
	}
	seed := deriveBackupSeed(passphrase, salt, backupSeedIterations)
	dk, err := mlkem.NewDecapsulationKey768(seed)
	if err != nil {
		return nil, fmt.Errorf("初始化 ML-KEM-768 密钥失败：%w", err)
	}
	sharedKey, kemCiphertext := dk.EncapsulationKey().Encapsulate()
	aesKey, err := backupAEADKey(sharedKey, salt)
	if err != nil {
		return nil, fmt.Errorf("派生加密密钥失败：%w", err)
	}
	block, err := aes.NewCipher(aesKey)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce, err := randomBytes(gcm.NonceSize())
	if err != nil {
		return nil, err
	}
	sealed := gcm.Seal(nil, nonce, plaintext, []byte(backupAAD))
	bf.Encrypted = true
	bf.Encryption = &BackupEncryption{
		Algorithm:     BackupEncryptionAlgorithm,
		KDF:           BackupKDF,
		Iterations:    backupSeedIterations,
		Salt:          base64.StdEncoding.EncodeToString(salt),
		KEMCiphertext: base64.StdEncoding.EncodeToString(kemCiphertext),
		Nonce:         base64.StdEncoding.EncodeToString(nonce),
	}
	bf.Payload = base64.StdEncoding.EncodeToString(sealed)
	return json.MarshalIndent(bf, "", "  ")
}

// BackupMetadata parses the backup envelope without decrypting its payload.
func BackupMetadata(raw []byte) (*BackupFile, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, errors.New("备份内容为空")
	}
	var bf BackupFile
	if err := json.Unmarshal([]byte(trimmed), &bf); err != nil {
		return nil, fmt.Errorf("解析备份文件失败：%w", err)
	}
	if bf.Format != BackupFormat {
		if bf.Format == "" && strings.Contains(trimmed, "\"connections\"") {
			bf.Format = "kafkaduo-export"
			return &bf, nil
		}
		return nil, errors.New("不是有效的 KafkaDuo 备份文件")
	}
	if bf.Version > BackupVersion {
		return nil, fmt.Errorf("备份文件版本 %d 高于当前支持的版本 %d", bf.Version, BackupVersion)
	}
	return &bf, nil
}

// ParseBackup validates and decodes a backup document. Encrypted backups
// require the same passphrase used when creating them; legacy plain export
// bundles (connections array) are accepted as plaintext backups.
func ParseBackup(raw []byte, passphrase string) (*BackupFile, *BackupData, error) {
	bf, err := BackupMetadata(raw)
	if err != nil {
		return nil, nil, err
	}
	if bf.Format == "kafkaduo-export" {
		profiles, ierr := Import(raw)
		if ierr != nil {
			return nil, nil, ierr
		}
		data := &BackupData{Profiles: profiles, Preferences: Preferences{LastTopic: map[string]string{}}}
		return bf, data, nil
	}
	var data *BackupData
	if bf.Encrypted {
		data, err = decryptBackupData(bf, passphrase)
		if err != nil {
			return nil, nil, err
		}
	} else {
		if bf.Data == nil {
			return nil, nil, errors.New("备份文件缺少数据内容")
		}
		data = bf.Data
	}
	if data.Profiles == nil {
		data.Profiles = []kafka.ClusterProfile{}
	}
	for i := range data.Profiles {
		data.Profiles[i].Normalize()
	}
	if data.Preferences.LastTopic == nil {
		data.Preferences.LastTopic = map[string]string{}
	}
	// Backups created by older versions may carry a fetch limit above the
	// current cap; clamp it silently on restore.
	if data.Preferences.DefaultFetchLimit > MaxFetchLimit {
		data.Preferences.DefaultFetchLimit = MaxFetchLimit
	}
	return bf, data, nil
}

func decryptBackupData(bf *BackupFile, passphrase string) (*BackupData, error) {
	enc := bf.Encryption
	if enc == nil || strings.TrimSpace(bf.Payload) == "" {
		return nil, errors.New("备份文件缺少加密信息")
	}
	if enc.Algorithm != BackupEncryptionAlgorithm {
		return nil, fmt.Errorf("不支持的备份加密算法 %q", enc.Algorithm)
	}
	passphrase = strings.TrimSpace(passphrase)
	if passphrase == "" {
		return nil, errors.New("该备份已使用后量子加密，请输入备份密钥（或在设置中配置相同的备份密钥）")
	}
	if enc.Iterations < 1 || enc.Iterations > maxBackupKDFIterations {
		return nil, fmt.Errorf("备份加密参数无效（iterations=%d）", enc.Iterations)
	}
	salt, err := base64.StdEncoding.DecodeString(enc.Salt)
	if err != nil {
		return nil, errors.New("备份加密信息已损坏（salt）")
	}
	kemCiphertext, err := base64.StdEncoding.DecodeString(enc.KEMCiphertext)
	if err != nil {
		return nil, errors.New("备份加密信息已损坏（kem_ciphertext）")
	}
	nonce, err := base64.StdEncoding.DecodeString(enc.Nonce)
	if err != nil {
		return nil, errors.New("备份加密信息已损坏（nonce）")
	}
	sealed, err := base64.StdEncoding.DecodeString(bf.Payload)
	if err != nil {
		return nil, errors.New("备份密文已损坏")
	}
	seed := deriveBackupSeed(passphrase, salt, enc.Iterations)
	dk, err := mlkem.NewDecapsulationKey768(seed)
	if err != nil {
		return nil, errors.New("备份密钥无效")
	}
	sharedKey, err := dk.Decapsulate(kemCiphertext)
	if err != nil {
		return nil, errors.New("备份密钥错误，或备份文件已损坏")
	}
	aesKey, err := backupAEADKey(sharedKey, salt)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(aesKey)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if len(nonce) != gcm.NonceSize() {
		return nil, errors.New("备份加密信息已损坏（nonce 长度）")
	}
	plaintext, err := gcm.Open(nil, nonce, sealed, []byte(backupAAD))
	if err != nil {
		return nil, errors.New("备份密钥错误，或备份文件已损坏")
	}
	var data BackupData
	if err := json.Unmarshal(plaintext, &data); err != nil {
		return nil, fmt.Errorf("解析备份数据失败：%w", err)
	}
	return &data, nil
}

// BackupsDir returns the directory holding automatic backups.
func (s *Store) BackupsDir() string {
	return filepath.Join(s.Dir, BackupDirName)
}

// SaveBackup writes raw into the backups directory with a timestamped name
// and prunes the directory down to keep newest files. It returns the path of
// the new backup file.
func (s *Store) SaveBackup(raw []byte, keep int, now time.Time) (string, error) {
	if now.IsZero() {
		now = time.Now()
	}
	dir := s.BackupsDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("创建备份目录 %s 失败：%w", dir, err)
	}
	base := BackupFilePrefix + now.Format("20060102-150405")
	name := base + ".json"
	for i := 1; ; i++ {
		path := filepath.Join(dir, name)
		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			if err := writeFileAtomic(path, raw, 0o600); err != nil {
				return "", fmt.Errorf("写入备份文件失败：%w", err)
			}
			break
		}
		name = fmt.Sprintf("%s-%02d.json", base, i)
	}
	if _, err := s.PruneBackups(keep); err != nil {
		return "", err
	}
	return filepath.Join(dir, name), nil
}

// ListBackups returns the backup files in the backups directory, newest first.
func (s *Store) ListBackups() ([]BackupFileInfo, error) {
	dir := s.BackupsDir()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []BackupFileInfo{}, nil
		}
		return nil, fmt.Errorf("读取备份目录失败：%w", err)
	}
	out := make([]BackupFileInfo, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), BackupFilePrefix) || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		path := filepath.Join(dir, e.Name())
		bf := BackupFileInfo{Path: path, Name: e.Name(), Size: info.Size(), ModTime: info.ModTime()}
		if raw, err := os.ReadFile(path); err == nil {
			if meta, err := BackupMetadata(raw); err == nil {
				bf.Encrypted = meta.Encrypted
				bf.CreatedAt = meta.CreatedAt
			}
		}
		out = append(out, bf)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ModTime.Equal(out[j].ModTime) {
			return out[i].Name > out[j].Name
		}
		return out[i].ModTime.After(out[j].ModTime)
	})
	return out, nil
}

// PruneBackups deletes the oldest backup files beyond keep and returns the
// removed paths.
func (s *Store) PruneBackups(keep int) ([]string, error) {
	if keep < 1 {
		keep = DefaultBackupKeep
	}
	files, err := s.ListBackups()
	if err != nil {
		return nil, err
	}
	if len(files) <= keep {
		return nil, nil
	}
	var removed []string
	for _, f := range files[keep:] {
		if err := os.Remove(f.Path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return removed, fmt.Errorf("清理旧备份 %s 失败：%w", f.Name, err)
		}
		removed = append(removed, f.Path)
	}
	return removed, nil
}

// LatestBackup returns the newest backup file, if any.
func (s *Store) LatestBackup() (BackupFileInfo, bool) {
	files, err := s.ListBackups()
	if err != nil || len(files) == 0 {
		return BackupFileInfo{}, false
	}
	return files[0], true
}
