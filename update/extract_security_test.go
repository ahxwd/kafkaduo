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
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDownloadRejectsNonHTTPURL(t *testing.T) {
	dest := filepath.Join(t.TempDir(), "app.zip")
	if _, err := Download(context.Background(), DownloadOptions{
		URLs: []string{"file:///etc/passwd"},
		Dest: dest,
	}); err == nil || !strings.Contains(err.Error(), "http") {
		t.Fatalf("Download(file://) error = %v, want scheme rejection", err)
	}
	if _, err := os.Stat(dest); !os.IsNotExist(err) {
		t.Fatalf("dest should not be created, stat err = %v", err)
	}
}

func TestUnzipRejectsEscapingSymlink(t *testing.T) {
	parent := t.TempDir()
	dest := filepath.Join(parent, "stage")
	if err := os.MkdirAll(dest, 0o700); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(parent, "bad.zip")
	f, err := os.Create(archive)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	hdr := &zip.FileHeader{Name: "escape"}
	hdr.SetMode(os.ModeSymlink | 0o777)
	w, err := zw.CreateHeader(hdr)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("../../outside")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := unzipGo(archive, dest); err == nil {
		t.Fatal("expected escaping zip symlink to be rejected")
	}
	if _, err := os.Lstat(filepath.Join(dest, "escape")); !os.IsNotExist(err) {
		t.Fatalf("escaping symlink was created: %v", err)
	}
}

func TestUnzipRejectsWriteThroughSymlink(t *testing.T) {
	parent := t.TempDir()
	dest := filepath.Join(parent, "stage")
	if err := os.MkdirAll(dest, 0o700); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(parent, "bad.zip")
	f, err := os.Create(archive)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	hdr := &zip.FileHeader{Name: "sub"}
	hdr.SetMode(os.ModeSymlink | 0o777)
	w, err := zw.CreateHeader(hdr)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("real")); err != nil {
		t.Fatal(err)
	}
	fw, err := zw.Create("sub/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write([]byte("evil")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := unzipGo(archive, dest); err == nil {
		t.Fatal("expected write through archive symlink to be rejected")
	}
}

func TestExtractTarGzRejectsEscapingSymlink(t *testing.T) {
	parent := t.TempDir()
	dest := filepath.Join(parent, "stage")
	if err := os.MkdirAll(dest, 0o700); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(parent, "bad.tar.gz")
	f, err := os.Create(archive)
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{
		Name: "escape", Typeflag: tar.TypeSymlink, Linkname: "../../outside", Mode: 0o777,
	}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := extractTarGz(archive, dest); err == nil {
		t.Fatal("expected escaping tar symlink to be rejected")
	}
	if _, err := os.Lstat(filepath.Join(dest, "escape")); !os.IsNotExist(err) {
		t.Fatalf("escaping symlink was created: %v", err)
	}
}
