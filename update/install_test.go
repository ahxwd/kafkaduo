// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package update

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestValidateMirror(t *testing.T) {
	for _, ok := range []string{"", "https://gh-proxy.com/", "https://gh-proxy.com", "https://127.0.0.1:8080/mirror/", "https://mirror.example.com/?url={url}"} {
		if err := ValidateMirror(ok); err != nil {
			t.Errorf("ValidateMirror(%q) = %v, want nil", ok, err)
		}
	}
	for _, bad := range []string{"gh-proxy.com", "http://gh-proxy.com/", "http://127.0.0.1:8080/mirror/", "ftp://mirror.example.com/", "https://", "file:///tmp/x"} {
		if err := ValidateMirror(bad); err == nil {
			t.Errorf("ValidateMirror(%q) = nil, want error", bad)
		}
	}
}

func TestApplyMirror(t *testing.T) {
	raw := "https://github.com/ahxwd/kafkaduo/releases/download/v0.1.5/app.zip"
	if got := ApplyMirror("", raw); got != raw {
		t.Errorf("empty mirror = %q", got)
	}
	if got := ApplyMirror("https://gh-proxy.com/", raw); got != "https://gh-proxy.com/"+raw {
		t.Errorf("prefix mirror = %q", got)
	}
	if got := ApplyMirror("https://gh-proxy.com", raw); got != "https://gh-proxy.com/"+raw {
		t.Errorf("prefix mirror without slash = %q", got)
	}
	if got := ApplyMirror("https://m.example.com/get?url={url}", raw); got != "https://m.example.com/get?url="+raw {
		t.Errorf("template mirror = %q", got)
	}
}

func TestAssetDownloadURLs(t *testing.T) {
	asset := Asset{
		Name:   "app.zip",
		URL:    "https://github.com/ahxwd/kafkaduo/releases/download/v1/app.zip",
		APIURL: "https://api.github.com/repos/ahxwd/kafkaduo/releases/assets/1",
	}
	urls := AssetDownloadURLs(asset, "https://gh-proxy.com/", "")
	if len(urls) != 2 || !strings.HasPrefix(urls[0], "https://gh-proxy.com/") || urls[1] != asset.URL {
		t.Fatalf("urls without token = %v", urls)
	}
	// Downloads never use the API asset endpoint, even if a token is present.
	urls = AssetDownloadURLs(asset, "", "tok")
	if len(urls) != 1 || urls[0] != asset.URL {
		t.Fatalf("urls with token = %v, want only public URL", urls)
	}
	urls = AssetDownloadURLs(Asset{Name: "x", URL: "https://example.com/x"}, "https://gh-proxy.com/", "tok")
	if len(urls) != 2 {
		t.Fatalf("unexpected duplicate urls = %v", urls)
	}
}

func TestReleasePrefersBrowserDownloadURL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[{"tag_name":"v0.2.0","assets":[
			{"name":"kafkaduo-0.2.0-macos-arm64.dmg","url":"https://api.github.com/repos/ahxwd/kafkaduo/releases/assets/915576513","browser_download_url":"https://github.com/ahxwd/kafkaduo/releases/download/v0.2.0/kafkaduo-0.2.0-macos-arm64.dmg","size":10},
			{"name":"kafkaduo-0.2.0-macos-arm64-portable.zip","url":"https://api.github.com/repos/ahxwd/kafkaduo/releases/assets/915576514","browser_download_url":"https://github.com/ahxwd/kafkaduo/releases/download/v0.2.0/kafkaduo-0.2.0-macos-arm64-portable.zip","size":20}
		]}]`))
	}))
	defer srv.Close()
	rel, err := Check(context.Background(), Options{CurrentVersion: "0.1.0", FeedURL: srv.URL})
	if err != nil || rel == nil || len(rel.Assets) != 2 {
		t.Fatalf("rel = %+v, err %v", rel, err)
	}
	a := rel.Assets[0]
	if a.URL != "https://github.com/ahxwd/kafkaduo/releases/download/v0.2.0/kafkaduo-0.2.0-macos-arm64.dmg" {
		t.Errorf("asset URL = %q, want browser_download_url", a.URL)
	}
	if a.APIURL != "" {
		t.Errorf("asset APIURL = %q, want empty (API endpoint unused)", a.APIURL)
	}
	picked := PickUpdateAsset(rel.Assets, "darwin", "arm64")
	if picked == nil || picked.Name != "kafkaduo-0.2.0-macos-arm64.dmg" {
		t.Errorf("picked asset = %+v, want installer dmg", picked)
	}
}

func TestPickUpdateAsset(t *testing.T) {
	assets := []Asset{
		{Name: "kafkaduo-0.2.0-arm64.dmg", URL: "arm-dmg"},
		{Name: "kafkaduo-0.2.0-amd64.dmg", URL: "amd-dmg"},
		{Name: "kafkaduo-0.2.0-arm64-portable.zip", URL: "arm-zip"},
		{Name: "kafkaduo-0.2.0-amd64-portable.zip", URL: "amd-zip"},
		{Name: "kafkaduo-setup-0.2.0-amd64.exe", URL: "win-setup"},
		{Name: "kafkaduo-0.2.0-windows-amd64-portable.zip", URL: "win-zip"},
		{Name: "kafkaduo_0.2.0_amd64.deb", URL: "deb"},
		{Name: "kafkaduo-0.2.0-linux-amd64.tar.gz", URL: "tar"},
	}
	if a := PickUpdateAsset(assets, "darwin", "arm64"); a == nil || a.URL != "arm-dmg" {
		t.Errorf("darwin/arm64 = %+v, want installer dmg", a)
	}
	if a := PickUpdateAsset(assets, "darwin", "amd64"); a == nil || a.URL != "amd-dmg" {
		t.Errorf("darwin/amd64 = %+v, want installer dmg", a)
	}
	if a := PickUpdateAsset(assets, "windows", "amd64"); a == nil || a.URL != "win-setup" {
		t.Errorf("windows = %+v", a)
	}
	if a := PickUpdateAsset(assets, "linux", "amd64"); a == nil || a.URL != "tar" {
		t.Errorf("linux = %+v", a)
	}
	// Without dmg installers the portable zip is still a usable fallback.
	onlyPortable := []Asset{
		{Name: "kafkaduo-0.2.0-macos-arm64-portable.zip", URL: "arm-zip"},
		{Name: "kafkaduo-0.2.0-macos-amd64-portable.zip", URL: "amd-zip"},
	}
	if a := PickUpdateAsset(onlyPortable, "darwin", "arm64"); a == nil || a.URL != "arm-zip" {
		t.Errorf("darwin portable fallback = %+v", a)
	}
	onlyDMG := assets[:2]
	if a := PickUpdateAsset(onlyDMG, "darwin", "arm64"); a == nil || a.URL != "arm-dmg" {
		t.Errorf("darwin fallback = %+v", a)
	}
	if a := PickUpdateAsset(assets, "plan9", "amd64"); a != nil {
		t.Errorf("plan9 = %+v", a)
	}

	// Releases that publish only single-file binaries work for both browser
	// install selection and in-app self-update.
	raw := []Asset{
		{Name: "kafkaduo-0.2.0-darwin-arm64", URL: "darwin-arm"},
		{Name: "kafkaduo-0.2.0-darwin-amd64", URL: "darwin-amd"},
		{Name: "kafkaduo-0.2.0-linux-amd64", URL: "linux-amd"},
		{Name: "kafkaduo-0.2.0-windows-amd64.exe", URL: "win-exe"},
		{Name: "SHA256SUMS.txt", URL: "sums"},
	}
	for _, tc := range []struct {
		goos, goarch, want string
	}{
		{"darwin", "arm64", "darwin-arm"},
		{"darwin", "amd64", "darwin-amd"},
		{"linux", "amd64", "linux-amd"},
		{"windows", "amd64", "win-exe"},
	} {
		picked := PickUpdateAsset(raw, tc.goos, tc.goarch)
		if picked == nil || picked.URL != tc.want {
			t.Errorf("PickUpdateAsset(raw, %s/%s) = %+v, want %s", tc.goos, tc.goarch, picked, tc.want)
		}
		browser := PickAsset(raw, tc.goos, tc.goarch)
		if browser == nil || browser.URL != tc.want {
			t.Errorf("PickAsset(raw, %s/%s) = %+v, want %s", tc.goos, tc.goarch, browser, tc.want)
		}
	}
}

// TestPickPlatformNamedArtifacts verifies release artifacts whose filenames
// include the platform (macos / windows / linux) and architecture are picked
// correctly for both browser install and in-app self-update, including raw
// standalone binaries.
func TestPickPlatformNamedArtifacts(t *testing.T) {
	assets := []Asset{
		{Name: "kafkaduo-0.2.0-macos-arm64.dmg", URL: "macos-arm-dmg"},
		{Name: "kafkaduo-0.2.0-macos-amd64.dmg", URL: "macos-amd-dmg"},
		{Name: "kafkaduo-0.2.0-macos-arm64-portable.zip", URL: "macos-arm-zip"},
		{Name: "kafkaduo-0.2.0-macos-amd64-portable.zip", URL: "macos-amd-zip"},
		{Name: "kafkaduo-0.2.0-macos-arm64", URL: "macos-arm-bin"},
		{Name: "kafkaduo-0.2.0-windows-amd64-setup.exe", URL: "win-setup"},
		{Name: "kafkaduo-0.2.0-windows-amd64-portable.zip", URL: "win-zip"},
		{Name: "kafkaduo-0.2.0-windows-amd64.exe", URL: "win-exe"},
		{Name: "kafkaduo-0.2.0-linux-amd64.deb", URL: "deb"},
		{Name: "kafkaduo-0.2.0-linux-amd64.rpm", URL: "rpm"},
		{Name: "kafkaduo-0.2.0-linux-amd64-portable.tar.gz", URL: "tar"},
		{Name: "kafkaduo-0.2.0-linux-amd64", URL: "linux-bin"},
		{Name: "SHA256SUMS.txt", URL: "sums"},
	}
	for _, tc := range []struct {
		goos, goarch            string
		wantUpdate, wantBrowser string
	}{
		{"darwin", "arm64", "macos-arm-dmg", "macos-arm-dmg"},
		{"darwin", "amd64", "macos-amd-dmg", "macos-amd-dmg"},
		{"windows", "amd64", "win-setup", "win-setup"},
		{"linux", "amd64", "tar", "deb"},
	} {
		if got := PickUpdateAsset(assets, tc.goos, tc.goarch); got == nil || got.URL != tc.wantUpdate {
			t.Errorf("PickUpdateAsset(%s/%s) = %+v, want %s", tc.goos, tc.goarch, got, tc.wantUpdate)
		}
		if got := PickAsset(assets, tc.goos, tc.goarch); got == nil || got.URL != tc.wantBrowser {
			t.Errorf("PickAsset(%s/%s) = %+v, want %s", tc.goos, tc.goarch, got, tc.wantBrowser)
		}
	}
	raw := []Asset{
		{Name: "kafkaduo-0.2.0-macos-arm64", URL: "macos-arm-bin"},
		{Name: "kafkaduo-0.2.0-macos-amd64", URL: "macos-amd-bin"},
		{Name: "kafkaduo-0.2.0-linux-amd64", URL: "linux-bin"},
		{Name: "kafkaduo-0.2.0-windows-amd64.exe", URL: "win-exe"},
		{Name: "SHA256SUMS.txt", URL: "sums"},
	}
	for _, tc := range []struct {
		goos, goarch, want string
	}{
		{"darwin", "arm64", "macos-arm-bin"},
		{"darwin", "amd64", "macos-amd-bin"},
		{"linux", "amd64", "linux-bin"},
		{"windows", "amd64", "win-exe"},
	} {
		if got := PickUpdateAsset(raw, tc.goos, tc.goarch); got == nil || got.URL != tc.want {
			t.Errorf("PickUpdateAsset(raw, %s/%s) = %+v, want %s", tc.goos, tc.goarch, got, tc.want)
		}
		if got := PickAsset(raw, tc.goos, tc.goarch); got == nil || got.URL != tc.want {
			t.Errorf("PickAsset(raw, %s/%s) = %+v, want %s", tc.goos, tc.goarch, got, tc.want)
		}
	}
}

func TestDownloadFallsBackToDirect(t *testing.T) {
	payload := strings.Repeat("kafkaduo-update-", 4096)
	direct := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "0")
		w.Header().Del("Content-Length")
		_, _ = w.Write([]byte(payload))
	}))
	defer direct.Close()
	mirror := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer mirror.Close()

	dest := filepath.Join(t.TempDir(), "nested", "app.zip")
	var lastDone, lastTotal int64
	calls := 0
	src, err := Download(context.Background(), DownloadOptions{
		URLs: []string{mirror.URL + "/x", direct.URL + "/app.zip"},
		Dest: dest,
		Progress: func(done, total int64) {
			calls++
			lastDone, lastTotal = done, total
		},
	})
	if err != nil {
		t.Fatalf("Download error: %v", err)
	}
	if src != direct.URL+"/app.zip" {
		t.Errorf("source = %q, want direct", src)
	}
	got, err := os.ReadFile(dest)
	if err != nil || string(got) != payload {
		t.Fatalf("downloaded file mismatch: len=%d err=%v", len(got), err)
	}
	if lastDone != int64(len(payload)) || calls == 0 {
		t.Errorf("progress lastDone=%d calls=%d", lastDone, calls)
	}
	if _, err := os.Stat(dest + ".part"); !os.IsNotExist(err) {
		t.Errorf(".part file was left behind")
	}
	_ = lastTotal
}

func TestDownloadMirrorFirst(t *testing.T) {
	payload := "from-mirror"
	var mirrorPath string
	mirror := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mirrorPath = r.URL.Path
		if !strings.HasPrefix(r.URL.Path, "/") || !strings.HasSuffix(r.URL.Path, "/app.zip") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(payload))
	}))
	defer mirror.Close()
	direct := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("direct URL should not be requested when the mirror succeeds")
		_, _ = w.Write([]byte("direct"))
	}))
	defer direct.Close()
	asset := Asset{Name: "app.zip", URL: direct.URL + "/app.zip"}
	urls := AssetDownloadURLs(asset, mirror.URL+"/", "")
	dest := filepath.Join(t.TempDir(), "app.zip")
	if _, err := Download(context.Background(), DownloadOptions{URLs: urls, Dest: dest}); err != nil {
		t.Fatalf("Download error: %v", err)
	}
	got, _ := os.ReadFile(dest)
	if string(got) != payload {
		t.Errorf("content = %q", got)
	}
	if !strings.Contains(mirrorPath, direct.URL+"/app.zip") {
		t.Errorf("mirror path = %q, want upload URL appended", mirrorPath)
	}
}

func makeAppBundle(t *testing.T, root, name, marker string) string {
	t.Helper()
	app := filepath.Join(root, name)
	mac := filepath.Join(app, "Contents", "MacOS")
	if err := os.MkdirAll(mac, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mac, "KafkaDuo"), []byte(marker), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(app, "Contents", "Info.plist"), []byte("<plist>"+marker+"</plist>"), 0o644); err != nil {
		t.Fatal(err)
	}
	return app
}

func TestSelfInstallDarwinReplacesBundle(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS bundle replacement test")
	}
	if _, err := exec.LookPath("ditto"); err != nil {
		t.Skip("ditto not available")
	}
	base := t.TempDir()
	apps := filepath.Join(base, "Applications")
	if err := os.MkdirAll(apps, 0o755); err != nil {
		t.Fatal(err)
	}
	installed := makeAppBundle(t, apps, "KafkaDuo.app", "old-version")
	buildRoot := filepath.Join(base, "build")
	fresh := makeAppBundle(t, buildRoot, "KafkaDuo.app", "new-version")
	archive := filepath.Join(base, "kafkaduo-portable.zip")
	if out, err := exec.Command("ditto", "-c", "-k", "--sequesterRsrc", "--keepParent", fresh, archive).CombinedOutput(); err != nil {
		t.Fatalf("ditto zip: %v: %s", err, out)
	}
	res, err := SelfInstall(InstallRequest{
		AssetName:   "kafkaduo-0.2.0-arm64-portable.zip",
		ArchivePath: archive,
		ExePath:     filepath.Join(installed, "Contents", "MacOS", "KafkaDuo"),
		GOOS:        "darwin",
	})
	if err != nil {
		t.Fatalf("SelfInstall error: %v", err)
	}
	if !samePath(res.RelaunchPath, installed) {
		t.Errorf("RelaunchPath = %q, want %q", res.RelaunchPath, installed)
	}
	got, err := os.ReadFile(filepath.Join(installed, "Contents", "MacOS", "KafkaDuo"))
	if err != nil || string(got) != "new-version" {
		t.Fatalf("bundle not replaced: %q err=%v", got, err)
	}
	// No staging directory may be left next to the installed bundle.
	entries, _ := os.ReadDir(apps)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".kafkaduo-update-") {
			t.Errorf("staging directory left behind: %s", e.Name())
		}
	}
}

// TestSelfInstallDarwinNeedsBundle verifies a zip/dmg bundle update still
// requires a .app, while a standalone macOS binary update can replace the
// executable directly.
func TestSelfInstallDarwinNeedsBundle(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix file modes")
	}
	exe := filepath.Join(t.TempDir(), "KafkaDuo")
	if err := os.WriteFile(exe, []byte("old"), 0o755); err != nil {
		t.Fatal(err)
	}
	if !CanSelfInstall("darwin", exe) {
		t.Error("standalone binary in a writable directory should be self-installable")
	}
	_, err := SelfInstall(InstallRequest{AssetName: "app.zip", ArchivePath: exe, ExePath: exe, GOOS: "darwin"})
	if err == nil || !strings.Contains(err.Error(), ".app") {
		t.Errorf("err = %v, want .app hint", err)
	}

	newBin := filepath.Join(t.TempDir(), "kafkaduo-0.2.0-macos-arm64")
	if err := os.WriteFile(newBin, []byte("new-standalone"), 0o755); err != nil {
		t.Fatal(err)
	}
	res, err := SelfInstall(InstallRequest{
		AssetName:   "kafkaduo-0.2.0-macos-arm64",
		ArchivePath: newBin,
		ExePath:     exe,
		GOOS:        "darwin",
	})
	if err != nil {
		t.Fatalf("SelfInstall raw darwin: %v", err)
	}
	if !samePath(res.RelaunchPath, exe) || res.QuitNow {
		t.Errorf("result = %+v, want relaunch %s", res, exe)
	}
	got, _ := os.ReadFile(exe)
	if string(got) != "new-standalone" {
		t.Errorf("binary = %q, want new-standalone", got)
	}
}

func TestInstallLinuxPortable(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix file modes")
	}
	base := t.TempDir()
	installDir := filepath.Join(base, "kafkaduo")
	if err := os.MkdirAll(installDir, 0o755); err != nil {
		t.Fatal(err)
	}
	exe := filepath.Join(installDir, "kafkaduo")
	if err := os.WriteFile(exe, []byte("old"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Build a release tarball with a new binary and a resource file.
	src := filepath.Join(base, "src")
	if err := os.MkdirAll(filepath.Join(src, "res"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "kafkaduo"), []byte("new-binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "res", "icon.png"), []byte("png"), 0o644); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(base, "kafkaduo-0.2.0-linux-amd64-portable.tar.gz")
	if out, err := exec.Command("tar", "-czf", archive, "-C", src, ".").CombinedOutput(); err != nil {
		t.Skipf("tar unavailable: %v %s", err, out)
	}
	res, err := SelfInstall(InstallRequest{
		AssetName:   "kafkaduo-0.2.0-linux-amd64-portable.tar.gz",
		ArchivePath: archive,
		ExePath:     exe,
		GOOS:        "linux",
	})
	if err != nil {
		t.Fatalf("SelfInstall error: %v", err)
	}
	if !samePath(res.RelaunchPath, exe) {
		t.Errorf("RelaunchPath = %q, want %q", res.RelaunchPath, exe)
	}
	got, _ := os.ReadFile(exe)
	if string(got) != "new-binary" {
		t.Errorf("binary = %q, want new-binary", got)
	}
	if info, err := os.Stat(exe); err != nil || info.Mode().Perm()&0o111 == 0 {
		t.Errorf("new binary is not executable: %v %v", info.Mode(), err)
	}
	if b, _ := os.ReadFile(filepath.Join(installDir, "res", "icon.png")); string(b) != "png" {
		t.Errorf("resource file missing after update")
	}
}

// TestInstallLinuxRawBinary verifies a standalone Linux release binary
// replaces the running executable atomically and preserves its exec bit.
func TestInstallLinuxRawBinary(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix file modes")
	}
	base := t.TempDir()
	installDir := filepath.Join(base, "bin")
	if err := os.MkdirAll(installDir, 0o755); err != nil {
		t.Fatal(err)
	}
	exe := filepath.Join(installDir, "kafkaduo")
	if err := os.WriteFile(exe, []byte("old"), 0o755); err != nil {
		t.Fatal(err)
	}
	fresh := filepath.Join(base, "kafkaduo-0.2.0-linux-amd64")
	if err := os.WriteFile(fresh, []byte("new-binary"), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := SelfInstall(InstallRequest{
		AssetName:   "kafkaduo-0.2.0-linux-amd64",
		ArchivePath: fresh,
		ExePath:     exe,
		GOOS:        "linux",
	})
	if err != nil {
		t.Fatalf("SelfInstall raw Linux: %v", err)
	}
	if !samePath(res.RelaunchPath, exe) {
		t.Errorf("RelaunchPath = %q, want %q", res.RelaunchPath, exe)
	}
	got, _ := os.ReadFile(exe)
	if string(got) != "new-binary" {
		t.Errorf("binary = %q, want new-binary", got)
	}
	if info, err := os.Stat(exe); err != nil || info.Mode().Perm()&0o111 == 0 {
		t.Errorf("updated binary not executable: %v %v", info, err)
	}
	entries, _ := os.ReadDir(installDir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".kafkaduo-update-") {
			t.Errorf("staging file left behind: %s", e.Name())
		}
	}
}

func TestInstallLinuxRejectsDeb(t *testing.T) {
	_, err := SelfInstall(InstallRequest{
		AssetName:   "kafkaduo-0.2.0-linux-amd64.deb",
		ArchivePath: filepath.Join(t.TempDir(), "x.deb"),
		ExePath:     "/usr/bin/kafkaduo",
		GOOS:        "linux",
	})
	if err == nil {
		t.Fatal("expected error when archive is missing")
	}
	// Existing archive in a non-writable dir reports a manual-install hint.
	deb := filepath.Join(t.TempDir(), "x.deb")
	if werr := os.WriteFile(deb, []byte("deb"), 0o644); werr != nil {
		t.Fatal(werr)
	}
	_, err = SelfInstall(InstallRequest{AssetName: "kafkaduo_0.2.0_amd64.deb", ArchivePath: deb, ExePath: "/usr/bin/kafkaduo", GOOS: "linux"})
	if err == nil || !strings.Contains(err.Error(), "系统包管理器") {
		t.Errorf("err = %v, want package manager hint", err)
	}
}

// samePath compares two paths after resolving symlinks, since macOS reports
// /private/var for /var.
func samePath(a, b string) bool {
	if a == b {
		return true
	}
	ra, ea := filepath.EvalSymlinks(a)
	rb, eb := filepath.EvalSymlinks(b)
	return ea == nil && eb == nil && ra == rb
}

// TestWindowsInstallerTargetsCurrentInstallDir verifies the Windows update
// helper receives the running install folder, waits for the old process and
// passes /D= to the NSIS installer so it overwrites that folder instead of
// the installer's default one.
func TestWindowsInstallerTargetsCurrentInstallDir(t *testing.T) {
	base := t.TempDir()
	archive := filepath.Join(base, "kafkaduo-0.2.0-windows-amd64-setup.exe")
	if err := os.WriteFile(archive, []byte("setup"), 0o644); err != nil {
		t.Fatal(err)
	}
	type launch struct {
		name string
		env  map[string]string
		args []string
	}
	var got launch
	old := spawnHelper
	spawnHelper = func(name string, env []string, args ...string) error {
		got.name = name
		got.env = map[string]string{}
		for _, kv := range env {
			k, v, _ := strings.Cut(kv, "=")
			got.env[k] = v
		}
		got.args = append([]string(nil), args...)
		return nil
	}
	defer func() { spawnHelper = old }()

	res, err := SelfInstall(InstallRequest{
		AssetName:   "kafkaduo-0.2.0-windows-amd64-setup.exe",
		ArchivePath: archive,
		ExePath:     `C:\Apps\KafkaDuo\KafkaDuo.exe`,
		GOOS:        "windows",
		PID:         4242,
	})
	if err != nil {
		t.Fatalf("SelfInstall: %v", err)
	}
	if !res.QuitNow || res.RelaunchPath != `C:\Apps\KafkaDuo\KafkaDuo.exe` {
		t.Errorf("result = %+v", res)
	}
	if got.name != "powershell.exe" {
		t.Errorf("helper = %q, want powershell.exe fallback", got.name)
	}
	for k, want := range map[string]string{
		"KAFKADUO_UPDATE_PID":       "4242",
		"KAFKADUO_UPDATE_EXE":       `C:\Apps\KafkaDuo\KafkaDuo.exe`,
		"KAFKADUO_UPDATE_DIR":       `C:\Apps\KafkaDuo`,
		"KAFKADUO_UPDATE_INSTALLER": archive,
		"KAFKADUO_UPDATE_KIND":      "exe",
	} {
		if got.env[k] != want {
			t.Errorf("env %s = %q, want %q", k, got.env[k], want)
		}
	}
	if got.env["KAFKADUO_UPDATE_LOG"] == "" {
		t.Error("missing KAFKADUO_UPDATE_LOG")
	}
	if len(got.args) < 2 || got.args[len(got.args)-2] != "-File" {
		t.Fatalf("helper args = %q, want -File <script>", got.args)
	}
	scriptPath := got.args[len(got.args)-1]
	script, err := os.ReadFile(scriptPath)
	if err != nil {
		t.Fatalf("read helper script: %v", err)
	}
	defer os.RemoveAll(filepath.Dir(scriptPath))
	text := string(script)
	for _, want := range []string{`/S /D=`, "Wait-Process", "ExitCode", "Start-Process", "Start-Process -FilePath $exe"} {
		if !strings.Contains(text, want) {
			t.Errorf("helper script missing %q", want)
		}
	}
	for _, r := range text {
		if r > 127 {
			t.Fatalf("helper script must stay ASCII, found %q", r)
		}
	}
}

// TestWindowsPortableUpdateUsesZipKind verifies the portable zip fallback
// passes its archive and staging paths through the environment.
func TestWindowsPortableUpdateUsesZipKind(t *testing.T) {
	base := t.TempDir()
	archive := filepath.Join(base, "kafkaduo-0.2.0-windows-amd64-portable.zip")
	if err := os.WriteFile(archive, []byte("zip"), 0o644); err != nil {
		t.Fatal(err)
	}
	envOut := map[string]string{}
	old := spawnHelper
	spawnHelper = func(name string, env []string, args ...string) error {
		for _, kv := range env {
			k, v, _ := strings.Cut(kv, "=")
			envOut[k] = v
		}
		if len(args) > 0 {
			scriptPath := args[len(args)-1]
			_ = os.RemoveAll(filepath.Dir(scriptPath))
		}
		return nil
	}
	defer func() { spawnHelper = old }()
	res, err := SelfInstall(InstallRequest{
		AssetName:   "kafkaduo-0.2.0-windows-amd64-portable.zip",
		ArchivePath: archive,
		ExePath:     `D:\Tools\KafkaDuo\KafkaDuo.exe`,
		GOOS:        "windows",
		PID:         99,
	})
	if err != nil {
		t.Fatalf("SelfInstall: %v", err)
	}
	if !res.QuitNow || res.RelaunchPath != `D:\Tools\KafkaDuo\KafkaDuo.exe` {
		t.Errorf("result = %+v", res)
	}
	if envOut["KAFKADUO_UPDATE_KIND"] != "zip" || envOut["KAFKADUO_UPDATE_ARCHIVE"] != archive || envOut["KAFKADUO_UPDATE_STAGE"] == "" {
		t.Errorf("zip env = %v", envOut)
	}
	if envOut["KAFKADUO_UPDATE_DIR"] != `D:\Tools\KafkaDuo` {
		t.Errorf("dir = %q", envOut["KAFKADUO_UPDATE_DIR"])
	}
}

// TestWindowsRawBinaryUpdateUsesBinaryKind verifies a standalone .exe update
// tells the Windows helper to replace the executable after the app exits.
func TestWindowsRawBinaryUpdateUsesBinaryKind(t *testing.T) {
	base := t.TempDir()
	archive := filepath.Join(base, "kafkaduo-0.2.0-windows-amd64.exe")
	if err := os.WriteFile(archive, []byte("binary"), 0o644); err != nil {
		t.Fatal(err)
	}
	envOut := map[string]string{}
	var script string
	old := spawnHelper
	spawnHelper = func(name string, env []string, args ...string) error {
		for _, kv := range env {
			k, v, _ := strings.Cut(kv, "=")
			envOut[k] = v
		}
		if len(args) > 0 {
			data, _ := os.ReadFile(args[len(args)-1])
			script = string(data)
			_ = os.RemoveAll(filepath.Dir(args[len(args)-1]))
		}
		return nil
	}
	defer func() { spawnHelper = old }()
	res, err := SelfInstall(InstallRequest{
		AssetName:   "kafkaduo-0.2.0-windows-amd64.exe",
		ArchivePath: archive,
		ExePath:     `D:\Tools\KafkaDuo\KafkaDuo.exe`,
		GOOS:        "windows",
		PID:         77,
	})
	if err != nil {
		t.Fatalf("SelfInstall: %v", err)
	}
	if !res.QuitNow || res.RelaunchPath != `D:\Tools\KafkaDuo\KafkaDuo.exe` {
		t.Errorf("result = %+v", res)
	}
	if envOut["KAFKADUO_UPDATE_KIND"] != "binary" || envOut["KAFKADUO_UPDATE_ARCHIVE"] != archive {
		t.Errorf("binary env = %v", envOut)
	}
	if !strings.Contains(script, "if ($kind -eq 'binary')") || !strings.Contains(script, "Copy-Item -LiteralPath $archive -Destination $exe -Force") {
		t.Errorf("helper script missing binary replacement branch")
	}
}
