// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package update

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestNormalizeSHA256(t *testing.T) {
	good := strings.Repeat("ab", 32)
	for _, raw := range []string{good, "sha256:" + good, "  SHA256:" + strings.ToUpper(good) + " "} {
		got, ok := NormalizeSHA256(raw)
		if !ok || got != good {
			t.Errorf("NormalizeSHA256(%q) = %q, %v", raw, got, ok)
		}
	}
	for _, bad := range []string{"", "abc", "sha256:zz", strings.Repeat("a", 63)} {
		if _, ok := NormalizeSHA256(bad); ok {
			t.Errorf("NormalizeSHA256(%q) should fail", bad)
		}
	}
}

func TestParseChecksumFile(t *testing.T) {
	a, b := strings.Repeat("1", 64), strings.Repeat("2", 64)
	data := []byte("# comment\n" + a + "  kafkaduo-0.1.5-arm64-portable.zip\n" + b + " *./kafkaduo-setup-0.1.5-amd64.exe\n")
	if got, ok := ParseChecksumFile(data, "kafkaduo-0.1.5-arm64-portable.zip"); !ok || got != a {
		t.Errorf("first lookup = %q, %v", got, ok)
	}
	if got, ok := ParseChecksumFile(data, "kafkaduo-setup-0.1.5-amd64.exe"); !ok || got != b {
		t.Errorf("second lookup = %q, %v", got, ok)
	}
	if _, ok := ParseChecksumFile(data, "missing.zip"); ok {
		t.Error("missing asset should not match")
	}
}

func TestExpectedSHA256FromDigestAndChecksumAsset(t *testing.T) {
	payload := []byte("release package bytes")
	sum := sha256Hex(payload)
	asset := Asset{Name: "app.zip", URL: "https://example.com/app.zip"}
	rel := &Release{Version: "1.0.0", Assets: []Asset{asset}}

	// Metadata digest wins without any network access.
	withDigest := asset
	withDigest.Digest = "sha256:" + sum
	got, err := ExpectedSHA256(context.Background(), rel, withDigest, "", nil)
	if err != nil || got != sum {
		t.Fatalf("digest lookup = %q, %v", got, err)
	}

	// Otherwise SHA256SUMS.txt is fetched directly from the release asset.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/SHA256SUMS.txt" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(sum + "  app.zip\n"))
	}))
	defer srv.Close()
	rel.Assets = append(rel.Assets, Asset{Name: ChecksumAssetName, URL: srv.URL + "/SHA256SUMS.txt"})
	got, err = ExpectedSHA256(context.Background(), rel, asset, "", nil)
	if err != nil || got != sum {
		t.Fatalf("checksum asset lookup = %q, %v", got, err)
	}

	// Missing checksum asset fails closed.
	rel.Assets = rel.Assets[:1]
	if _, err := ExpectedSHA256(context.Background(), rel, asset, "", nil); err == nil || !strings.Contains(err.Error(), ChecksumAssetName) {
		t.Errorf("missing checksum error = %v", err)
	}
}

func TestDownloadVerifiesSHA256AndFallsBack(t *testing.T) {
	good := []byte(strings.Repeat("trusted-package-", 2048))
	bad := []byte(strings.Repeat("tampered-mirror-", 2048))
	sum := sha256Hex(good)
	mirror := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(bad)
	}))
	defer mirror.Close()
	direct := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(good)
	}))
	defer direct.Close()

	dest := filepath.Join(t.TempDir(), "app.zip")
	src, err := Download(context.Background(), DownloadOptions{
		URLs:           []string{mirror.URL + "/app.zip", direct.URL + "/app.zip"},
		Dest:           dest,
		AssetSize:      int64(len(good)),
		ExpectedSHA256: sum,
	})
	if err != nil {
		t.Fatalf("Download error: %v", err)
	}
	if src != direct.URL+"/app.zip" {
		t.Errorf("source = %q, want direct fallback after checksum mismatch", src)
	}
	got, _ := os.ReadFile(dest)
	if string(got) != string(good) {
		t.Error("downloaded content mismatch")
	}

	// If every source fails verification nothing is installed.
	badDest := filepath.Join(t.TempDir(), "app.zip")
	if _, err := Download(context.Background(), DownloadOptions{
		URLs:           []string{mirror.URL + "/app.zip"},
		Dest:           badDest,
		AssetSize:      int64(len(good)),
		ExpectedSHA256: sum,
	}); err == nil || !strings.Contains(err.Error(), "校验失败") {
		t.Fatalf("mismatch error = %v", err)
	}
	if _, err := os.Stat(badDest); !os.IsNotExist(err) {
		t.Error("unverified archive must not be kept at destination")
	}
}

func TestDownloadRejectsOversizedBody(t *testing.T) {
	payload := []byte(strings.Repeat("x", 4096))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer srv.Close()
	dest := filepath.Join(t.TempDir(), "app.zip")
	_, err := Download(context.Background(), DownloadOptions{
		URLs:      []string{srv.URL},
		Dest:      dest,
		AssetSize: 1024, // allowed = 1024*6/5 + 1MiB is larger; use tiny max below
	})
	// 4096 bytes is within the ~1 MiB slack, so this succeeds; now test a
	// declared size that makes the cap explicit via Content-Length.
	if err != nil {
		t.Fatalf("small download should succeed: %v", err)
	}
	_ = os.Remove(dest)
	big := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "10000000")
		_, _ = w.Write(payload)
	}))
	defer big.Close()
	if _, err := Download(context.Background(), DownloadOptions{
		URLs:      []string{big.URL},
		Dest:      dest,
		AssetSize: 1024,
	}); err == nil || !strings.Contains(err.Error(), "大小异常") {
		t.Fatalf("oversized Content-Length error = %v", err)
	}
}

func TestReleaseParsesDigest(t *testing.T) {
	sum := strings.Repeat("9", 64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[{"tag_name":"v0.2.0","assets":[
			{"name":"app.zip","browser_download_url":"https://example.com/app.zip","size":10,"digest":"sha256:` + sum + `"}
		]}]`))
	}))
	defer srv.Close()
	rel, err := Check(context.Background(), Options{CurrentVersion: "0.1.0", FeedURL: srv.URL})
	if err != nil || rel == nil || len(rel.Assets) != 1 {
		t.Fatalf("rel=%+v err=%v", rel, err)
	}
	if rel.Assets[0].Digest != "sha256:"+sum {
		t.Errorf("digest = %q", rel.Assets[0].Digest)
	}
}
