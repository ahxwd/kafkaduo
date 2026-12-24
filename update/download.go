// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package update

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ValidateMirror checks a user-supplied download mirror. An empty mirror
// means "download directly from GitHub" and is valid. Mirrors are either a
// URL prefix such as "https://gh-proxy.com/" (the release URL is appended) or
// a template containing "{url}" (for example
// "https://mirror.example.com/?url={url}").
func ValidateMirror(mirror string) error {
	m := strings.TrimSpace(mirror)
	if m == "" {
		return nil
	}
	sample := strings.ReplaceAll(m, "{url}", "https://github.com/ahxwd/kafkaduo/releases/download/v0.0.0/app.zip")
	u, err := url.Parse(sample)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return errors.New("镜像地址无效：仅支持 https:// 镜像地址（已禁用明文 http:// 镜像），例如 https://gh-proxy.com/ 或 https://mirror.example.com/{url}")
	}
	return nil
}

// ApplyMirror rewrites rawURL to go through mirror. It returns rawURL
// unchanged when mirror is empty.
func ApplyMirror(mirror, rawURL string) string {
	m := strings.TrimSpace(mirror)
	raw := strings.TrimSpace(rawURL)
	if m == "" || raw == "" {
		return raw
	}
	if strings.Contains(m, "{url}") {
		return strings.ReplaceAll(m, "{url}", raw)
	}
	return strings.TrimRight(m, "/") + "/" + raw
}

// AssetDownloadURLs lists the URLs to try for asset in order: the mirror
// URL when configured, the direct browser download URL, and finally the
// GitHub API asset URL (used by private repositories with a token).
func AssetDownloadURLs(asset Asset, mirror, token string) []string {
	var out []string
	seen := map[string]bool{}
	add := func(u string) {
		u = strings.TrimSpace(u)
		if u == "" || seen[u] {
			return
		}
		seen[u] = true
		out = append(out, u)
	}
	if strings.TrimSpace(mirror) != "" && asset.URL != "" {
		add(ApplyMirror(mirror, asset.URL))
	}
	add(asset.URL)
	if strings.TrimSpace(token) != "" {
		add(asset.APIURL)
	}
	return out
}

// DownloadOptions configures Download.
type DownloadOptions struct {
	// URLs are tried in order until one succeeds.
	URLs      []string
	Dest      string
	Token     string
	AssetSize int64
	Client    *http.Client
	Progress  func(downloaded, total int64)
	Logf      func(format string, args ...any)
	// ExpectedSHA256 is the required lowercase hex SHA-256 of the downloaded
	// archive. A mismatch discards the .part file and fails this URL so the
	// next source can be tried.
	ExpectedSHA256 string
}

// Download fetches the first working URL into Dest atomically (through a
// .part file) and reports progress. It returns the URL that succeeded.
func Download(ctx context.Context, opts DownloadOptions) (string, error) {
	if len(opts.URLs) == 0 {
		return "", errors.New("没有可用的更新下载地址")
	}
	var failures []string
	for _, raw := range opts.URLs {
		target := strings.TrimSpace(raw)
		if target == "" {
			continue
		}
		if opts.Logf != nil {
			opts.Logf("update: downloading %s", target)
		}
		if err := downloadOne(ctx, opts, target); err != nil {
			if ctx.Err() != nil {
				return "", errors.New("下载更新超时或已取消")
			}
			label := target
			if u, perr := url.Parse(target); perr == nil && u.Host != "" {
				label = u.Host
			}
			failures = append(failures, fmt.Sprintf("%s: %v", label, err))
			if opts.Logf != nil {
				opts.Logf("update: download from %s failed: %v", target, err)
			}
			continue
		}
		return target, nil
	}
	return "", fmt.Errorf("下载更新失败：%s", strings.Join(failures, "；"))
}

func downloadOne(ctx context.Context, opts DownloadOptions, target string) error {
	if strings.TrimSpace(opts.Dest) == "" {
		return errors.New("缺少下载保存路径")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return fmt.Errorf("下载地址无效：%w", err)
	}
	if scheme := strings.ToLower(req.URL.Scheme); scheme != "http" && scheme != "https" {
		return fmt.Errorf("下载地址仅支持 http / https 协议，收到 %q", req.URL.Scheme)
	}
	req.Header.Set("User-Agent", "KafkaDuo-Updater")
	req.Header.Set("Accept", "*/*")
	// The browser download URL is public; only the GitHub API asset endpoint
	// needs authentication and the octet-stream accept header.
	if u, perr := url.Parse(target); perr == nil && strings.EqualFold(u.Hostname(), "api.github.com") && strings.TrimSpace(opts.Token) != "" {
		req.Header.Set("Accept", "application/octet-stream")
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(opts.Token))
		req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	}
	client := opts.Client
	if client == nil {
		client = &http.Client{CheckRedirect: secureRedirectPolicy}
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("连接失败：%w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	total := resp.ContentLength
	if total <= 0 {
		total = opts.AssetSize
	}
	// Bound the bytes written to disk so a misbehaving source cannot fill the
	// disk. Official size plus 20% headroom and 1 MiB slack is plenty for
	// legitimate archives while stopping runaway streams.
	var maxBytes int64
	if opts.AssetSize > 0 {
		maxBytes = opts.AssetSize*6/5 + (1 << 20)
	} else {
		// Unknown declared size: still cap the stream to protect the disk.
		maxBytes = 2 << 30
	}
	if total > maxBytes {
		return fmt.Errorf("更新包大小异常：声明 %d 字节，超过允许上限 %d 字节", total, maxBytes)
	}
	if err := os.MkdirAll(filepath.Dir(opts.Dest), 0o700); err != nil {
		return fmt.Errorf("无法创建下载目录：%w", err)
	}
	// Use an unpredictable O_EXCL temp file in the destination directory.
	// A fixed "<dest>.part" name in a shared temp directory lets a local
	// attacker pre-create a symlink and turn the download into an arbitrary
	// file write.
	destDir := filepath.Dir(opts.Dest)
	tmp, err := os.CreateTemp(destDir, "."+filepath.Base(opts.Dest)+".*.part")
	if err != nil {
		return fmt.Errorf("无法创建下载文件：%w", err)
	}
	part := tmp.Name()
	f := tmp
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		_ = os.Remove(part)
		return fmt.Errorf("无法设置下载文件权限：%w", err)
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(part)
	}
	var written int64
	buf := make([]byte, 64<<10)
	last := time.Time{}
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if maxBytes > 0 && written+int64(n) > maxBytes {
				cleanup()
				return fmt.Errorf("更新包超过预期大小（> %d 字节），已中止下载", maxBytes)
			}
			if _, werr := f.Write(buf[:n]); werr != nil {
				cleanup()
				return fmt.Errorf("写入下载文件失败：%w", werr)
			}
			written += int64(n)
			now := time.Now()
			if opts.Progress != nil && (last.IsZero() || now.Sub(last) >= 100*time.Millisecond) {
				last = now
				opts.Progress(written, total)
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			cleanup()
			return fmt.Errorf("读取下载数据失败：%w", rerr)
		}
	}
	if err := f.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("保存下载文件失败：%w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(part)
		return fmt.Errorf("保存下载文件失败：%w", err)
	}
	if expected := strings.TrimSpace(opts.ExpectedSHA256); expected != "" {
		if err := VerifySHA256File(part, expected); err != nil {
			_ = os.Remove(part)
			return err
		}
	}
	if opts.Progress != nil {
		opts.Progress(written, total)
	}
	if err := os.Rename(part, opts.Dest); err != nil {
		_ = os.Remove(part)
		return fmt.Errorf("保存下载文件失败：%w", err)
	}
	return nil
}

// secureRedirectPolicy refuses HTTPS→HTTP downgrades and caps redirect depth
// for update downloads and release-feed requests. Cross-host Authorization
// stripping is handled by net/http itself.
func secureRedirectPolicy(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("重定向次数过多")
	}
	if len(via) > 0 {
		orig := via[0].URL
		if strings.EqualFold(orig.Scheme, "https") && !strings.EqualFold(req.URL.Scheme, "https") {
			return errors.New("拒绝从 HTTPS 降级到 HTTP 的重定向")
		}
		if scheme := strings.ToLower(req.URL.Scheme); scheme != "http" && scheme != "https" {
			return fmt.Errorf("拒绝重定向到不受支持的协议 %q", req.URL.Scheme)
		}
		// Never forward credentials on a cross-host redirect (Go's default
		// policy still copies Authorization to subdomains of the origin).
		if !strings.EqualFold(req.URL.Host, orig.Host) {
			req.Header.Del("Authorization")
		}
	}
	return nil
}
