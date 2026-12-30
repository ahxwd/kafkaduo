// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package update

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestDownloadNeverSendsTokenOrUsesAPIEndpoint verifies release asset downloads
// stay public: even an api.github.com URL never receives Authorization.
func TestDownloadNeverSendsToken(t *testing.T) {
	var gotAuth, gotAccept string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotAccept = r.Header.Get("Accept")
		_, _ = w.Write([]byte("asset-bytes"))
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, host)
	}}}
	dest := filepath.Join(t.TempDir(), "asset.zip")
	if _, err := Download(context.Background(), DownloadOptions{
		URLs:   []string{"http://api.github.com/repos/x/y/releases/assets/1"},
		Dest:   dest,
		Token:  "ghp_secret",
		Client: client,
	}); err != nil {
		t.Fatalf("Download: %v", err)
	}
	if gotAuth != "" {
		t.Fatalf("download sent Authorization header over HTTP: %q", gotAuth)
	}
	if gotAccept == "application/octet-stream" {
		t.Fatalf("download used the API asset Accept header: %q", gotAccept)
	}
	_ = os.Remove(dest)
}

func TestFetchChecksumAssetNeverSendsToken(t *testing.T) {
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte("checksums"))
	}))
	defer srv.Close()
	asset := Asset{
		Name:   ChecksumAssetName,
		URL:    srv.URL + "/SHA256SUMS.txt",
		APIURL: "https://api.github.com/repos/x/y/releases/assets/2",
	}
	if _, err := fetchChecksumAsset(context.Background(), asset, nil); err != nil {
		t.Fatalf("fetchChecksumAsset: %v", err)
	}
	if gotAuth != "" {
		t.Fatalf("checksum request carried Authorization: %q", gotAuth)
	}
}

func withArchiveLimits(t *testing.T, file, total int64, entries int) {
	t.Helper()
	oldFile, oldTotal, oldEntries := maxUpdateArchiveFileBytes, maxUpdateArchiveTotalBytes, maxUpdateArchiveEntries
	maxUpdateArchiveFileBytes, maxUpdateArchiveTotalBytes, maxUpdateArchiveEntries = file, total, entries
	t.Cleanup(func() {
		maxUpdateArchiveFileBytes, maxUpdateArchiveTotalBytes, maxUpdateArchiveEntries = oldFile, oldTotal, oldEntries
	})
}

func TestUnzipRejectsOversizedEntryAndTotal(t *testing.T) {
	parent := t.TempDir()
	archive := filepath.Join(parent, "big.zip")
	f, err := os.Create(archive)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	write := func(name string, data []byte) {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	write("a.bin", []byte(strings.Repeat("x", 2048)))
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	withArchiveLimits(t, 1024, 1<<20, 100)
	if err := unzipGo(archive, filepath.Join(parent, "out1")); err == nil || !strings.Contains(err.Error(), "条目超过解压上限") {
		t.Fatalf("per-entry limit error = %v", err)
	}
	dest := filepath.Join(parent, "out2")
	withArchiveLimits(t, 1<<20, 1024, 100)
	if err := unzipGo(archive, dest); err == nil || !strings.Contains(err.Error(), "解压总量") {
		t.Fatalf("total limit error = %v", err)
	}
	withArchiveLimits(t, 1<<20, 1<<20, 0)
	if err := unzipGo(archive, filepath.Join(parent, "out3")); err == nil || !strings.Contains(err.Error(), "条目数") {
		t.Fatalf("entry count error = %v", err)
	}
}

func TestExtractTarGzRejectsOversizedEntryAndTotal(t *testing.T) {
	parent := t.TempDir()
	archive := filepath.Join(parent, "big.tar.gz")
	f, err := os.Create(archive)
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	tw := tar.NewWriter(gz)
	body := []byte(strings.Repeat("y", 2048))
	if err := tw.WriteHeader(&tar.Header{Name: "a.bin", Typeflag: tar.TypeReg, Size: int64(len(body)), Mode: 0o644}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(body); err != nil {
		t.Fatal(err)
	}
	_ = tw.Close()
	_ = gz.Close()
	_ = f.Close()
	withArchiveLimits(t, 1024, 1<<20, 100)
	if err := extractTarGz(archive, filepath.Join(parent, "out1")); err == nil || !strings.Contains(err.Error(), "条目超过解压上限") {
		t.Fatalf("tar per-entry limit error = %v", err)
	}
	withArchiveLimits(t, 1<<20, 1024, 100)
	if err := extractTarGz(archive, filepath.Join(parent, "out2")); err == nil || !strings.Contains(err.Error(), "解压总量") {
		t.Fatalf("tar total limit error = %v", err)
	}
}

func TestWindowsUpdateScriptValidatesZipBeforeExtract(t *testing.T) {
	for _, want := range []string{
		"System.IO.Compression.ZipFile]::OpenRead",
		"Entries.Count -gt 20000",
		"Length -gt 1073741824",
		"total -gt 2147483648",
		"archive contains unsafe path",
		"expanded files exceed the size limit",
	} {
		if !strings.Contains(windowsUpdateScript, want) {
			t.Errorf("windows update script missing %q", want)
		}
	}
}
