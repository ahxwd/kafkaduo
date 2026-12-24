// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package update

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strings"
	"time"
)

// ChecksumAssetName is the release asset holding the SHA-256 checksums of
// every published package (sha256sum output format).
const ChecksumAssetName = "SHA256SUMS.txt"

// NormalizeSHA256 validates a SHA-256 value and returns its lowercase hex
// form. It accepts a bare hex digest or the GitHub "sha256:<hex>" prefix.
func NormalizeSHA256(raw string) (string, bool) {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimPrefix(s, "sha256:")
	s = strings.TrimSpace(s)
	if len(s) != sha256.Size*2 {
		return "", false
	}
	if _, err := hex.DecodeString(s); err != nil {
		return "", false
	}
	return s, true
}

// FileSHA256 returns the lowercase hex SHA-256 digest of the file at path.
func FileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// VerifySHA256File checks that the file at path matches expected (hex or
// "sha256:<hex>").
func VerifySHA256File(path, expected string) error {
	want, ok := NormalizeSHA256(expected)
	if !ok {
		return errors.New("更新包校验值格式无效")
	}
	got, err := FileSHA256(path)
	if err != nil {
		return fmt.Errorf("计算更新包校验值失败：%w", err)
	}
	if subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
		return fmt.Errorf("更新包校验失败（SHA-256 不匹配：期望 %s，实际 %s）", want, got)
	}
	return nil
}

// ParseChecksumFile extracts the digest for assetName from a sha256sum-style
// file ("<hex>  <name>" or "<hex> *<name>", optional ./ prefix).
func ParseChecksumFile(data []byte, assetName string) (string, bool) {
	want := strings.TrimSpace(assetName)
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		sum, ok := NormalizeSHA256(fields[0])
		if !ok {
			continue
		}
		name := strings.TrimPrefix(strings.TrimPrefix(fields[1], "*"), "./")
		name = path.Base(strings.ReplaceAll(name, "\\", "/"))
		if name == want {
			return sum, true
		}
	}
	return "", false
}

// ExpectedSHA256 resolves the expected SHA-256 digest of asset. It prefers
// the digest published in the release metadata and otherwise downloads the
// release's SHA256SUMS.txt directly from the release source (never through a
// user-configured mirror) and looks up the asset name.
func ExpectedSHA256(ctx context.Context, rel *Release, asset Asset, token string, client *http.Client) (string, error) {
	if sum, ok := NormalizeSHA256(asset.Digest); ok {
		return sum, nil
	}
	if strings.TrimSpace(asset.Digest) != "" {
		return "", fmt.Errorf("更新源提供的校验值格式无效：%q", asset.Digest)
	}
	if rel == nil {
		return "", errors.New("缺少发布信息，无法获取校验值")
	}
	var sums *Asset
	for i := range rel.Assets {
		if strings.EqualFold(strings.TrimSpace(rel.Assets[i].Name), ChecksumAssetName) {
			sums = &rel.Assets[i]
			break
		}
	}
	if sums == nil {
		return "", fmt.Errorf("发布资源中缺少 %s，无法校验更新包完整性", ChecksumAssetName)
	}
	raw, err := fetchChecksumAsset(ctx, *sums, token, client)
	if err != nil {
		return "", err
	}
	sum, ok := ParseChecksumFile(raw, asset.Name)
	if !ok {
		return "", fmt.Errorf("%s 中未找到 %s 的校验值", ChecksumAssetName, asset.Name)
	}
	return sum, nil
}

func fetchChecksumAsset(ctx context.Context, asset Asset, token string, client *http.Client) ([]byte, error) {
	urls := AssetDownloadURLs(asset, "", token)
	if len(urls) == 0 {
		return nil, errors.New("校验文件下载地址为空")
	}
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second, CheckRedirect: secureRedirectPolicy}
	}
	var lastErr error
	for _, target := range urls {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			lastErr = err
			continue
		}
		if scheme := strings.ToLower(req.URL.Scheme); scheme != "http" && scheme != "https" {
			lastErr = fmt.Errorf("不支持的校验文件下载协议 %q", req.URL.Scheme)
			continue
		}
		req.Header.Set("User-Agent", "KafkaDuo-Updater")
		if isGitHubAPIURL(req.URL) && strings.TrimSpace(token) != "" {
			if !strings.EqualFold(req.URL.Scheme, "https") && !isLoopbackURL(req.URL) {
				lastErr = errors.New("更新 Token 只能发送到 HTTPS 更新源")
				continue
			}
			req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(token))
		}
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		body, rerr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		if rerr != nil {
			lastErr = rerr
			continue
		}
		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
			continue
		}
		return body, nil
	}
	return nil, fmt.Errorf("下载 %s 失败：%v", ChecksumAssetName, lastErr)
}
