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
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// Bounds applied while unpacking an update archive. A small compressed
// archive must not be able to fill the disk with a decompression bomb: every
// regular entry, the total uncompressed payload and the entry count are
// capped, and symlink targets are limited in length. Variables so security
// tests can exercise the limits with small archives.
var (
	maxUpdateArchiveFileBytes  int64 = 1 << 30 // 1 GiB per entry
	maxUpdateArchiveTotalBytes int64 = 2 << 30 // 2 GiB total
	maxUpdateArchiveEntries          = 20000
	maxUpdateArchiveLinkBytes        = 4096
)

// copyArchiveEntry copies one archive member while enforcing both the
// per-entry and remaining total uncompressed byte budgets.
func copyArchiveEntry(out io.Writer, r io.Reader, remaining *int64) error {
	limit := maxUpdateArchiveFileBytes
	if *remaining < limit {
		limit = *remaining
	}
	if limit < 0 {
		limit = 0
	}
	n, err := io.Copy(out, io.LimitReader(r, limit+1))
	if n > maxUpdateArchiveFileBytes {
		return fmt.Errorf("更新包条目超过解压上限 %d MiB", maxUpdateArchiveFileBytes>>20)
	}
	if n > limit {
		return fmt.Errorf("更新包解压总量超过上限 %d MiB", maxUpdateArchiveTotalBytes>>20)
	}
	*remaining -= n
	return err
}

// InstallRequest describes a downloaded update archive to install over the
// running copy of KafkaDuo.
type InstallRequest struct {
	// AssetName is the release asset filename; its extension or name selects
	// the install strategy (standalone binary, .zip / .dmg / .exe / .tar.gz).
	AssetName string
	// ArchivePath is the downloaded archive on disk.
	ArchivePath string
	// ExePath is the running executable; empty means os.Executable().
	ExePath string
	// GOOS overrides runtime.GOOS (used by tests).
	GOOS string
	// PID is the process the Windows helper must wait for; 0 means os.Getpid().
	PID int
	// CleanupDir is an optional private staging directory the detached
	// Windows helper removes after installing; other platforms let the caller
	// remove it once SelfInstall returns.
	CleanupDir string
}

// InstallResult reports how to start the newly installed version.
type InstallResult struct {
	// RelaunchPath is the bundle (macOS) or executable (Linux / Windows) to
	// launch after restarting.
	RelaunchPath string
	// QuitNow is set when a detached helper finishes the installation and
	// starts the new version, so the app should quit immediately.
	QuitNow bool
}

// CanSelfInstall reports whether the in-app updater can replace the running
// installation on the given platform.
func CanSelfInstall(goos, exePath string) bool {
	switch goos {
	case "darwin":
		if strings.TrimSpace(exePath) == "" {
			return false
		}
		if _, err := appBundleForExe(exePath); err == nil {
			return true
		}
		return dirWritable(filepath.Dir(exePath))
	case "windows":
		return strings.TrimSpace(exePath) != ""
	case "linux":
		if strings.TrimSpace(exePath) == "" {
			return false
		}
		return dirWritable(filepath.Dir(exePath))
	default:
		return false
	}
}

// SelfInstall installs a downloaded update archive in place, overwriting the
// current installation. On macOS the running .app bundle is swapped for the
// new one; on Linux the portable directory is updated file by file; on
// Windows a detached PowerShell helper waits for the app to exit and runs the
// silent installer (or unpacks the portable zip).
func SelfInstall(req InstallRequest) (*InstallResult, error) {
	if strings.TrimSpace(req.ArchivePath) == "" || strings.TrimSpace(req.AssetName) == "" {
		return nil, errors.New("缺少更新安装包信息")
	}
	if _, err := os.Stat(req.ArchivePath); err != nil {
		return nil, fmt.Errorf("找不到已下载的更新安装包：%w", err)
	}
	exe := strings.TrimSpace(req.ExePath)
	if exe == "" {
		var err error
		exe, err = os.Executable()
		if err != nil {
			return nil, fmt.Errorf("无法定位当前程序路径：%w", err)
		}
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	goos := req.GOOS
	if goos == "" {
		goos = runtime.GOOS
	}
	req.ExePath = exe
	req.GOOS = goos
	switch goos {
	case "darwin":
		return installDarwin(req)
	case "windows":
		return installWindows(req)
	case "linux":
		return installLinux(req)
	default:
		return nil, fmt.Errorf("当前系统不支持自动覆盖安装：%s", goos)
	}
}

// Launch starts an installed version detached from the current process. On
// macOS path is the .app bundle; elsewhere it is the executable.
func Launch(path string) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return errors.New("缺少重启目标")
	}
	if runtime.GOOS == "darwin" && strings.HasSuffix(strings.ToLower(path), ".app") {
		return exec.Command("open", "-n", path).Run()
	}
	cmd := exec.Command(path)
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	if err := cmd.Start(); err != nil {
		return err
	}
	_ = cmd.Process.Release()
	return nil
}

// appBundleForExe walks up from the executable looking for the enclosing
// ".app" bundle (…/KafkaDuo.app/Contents/MacOS/KafkaDuo).
func appBundleForExe(exePath string) (string, error) {
	exe, err := filepath.Abs(strings.TrimSpace(exePath))
	if err != nil {
		return "", err
	}
	// Resolve symlinks on the parent directory only when the executable
	// itself does not exist (for example in tests).
	if _, statErr := os.Stat(exe); statErr == nil {
		if resolved, rerr := filepath.EvalSymlinks(exe); rerr == nil {
			exe = resolved
		}
	}
	dir := filepath.Dir(exe)
	for {
		if strings.HasSuffix(strings.ToLower(dir), ".app") {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return "", errors.New("当前程序不是从 KafkaDuo.app 应用包运行，无法自动覆盖安装")
}

func findAppBundle(root string) (string, error) {
	var found string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, rerr := filepath.Rel(root, path)
		if rerr != nil {
			return nil
		}
		depth := strings.Count(rel, string(os.PathSeparator))
		if d.IsDir() && strings.HasSuffix(strings.ToLower(d.Name()), ".app") {
			if found == "" || depth < strings.Count(found, string(os.PathSeparator)) {
				found = path
			}
			return filepath.SkipDir
		}
		if depth >= 2 {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if found == "" {
		return "", errors.New("更新包中未找到 .app 应用")
	}
	return found, nil
}

func installDarwin(req InstallRequest) (*InstallResult, error) {
	name := strings.ToLower(req.AssetName)
	if isRawBinaryNameForGoos(req.AssetName, "darwin") {
		if err := replaceExecutable(req.ExePath, req.ArchivePath); err != nil {
			return nil, err
		}
		relaunch := req.ExePath
		if bundle, berr := appBundleForExe(req.ExePath); berr == nil {
			relaunch = bundle
		}
		return &InstallResult{RelaunchPath: relaunch}, nil
	}
	bundle, err := appBundleForExe(req.ExePath)
	if err != nil {
		return nil, err
	}
	parent := filepath.Dir(bundle)
	stage, err := os.MkdirTemp(parent, ".kafkaduo-update-*")
	if err != nil {
		return nil, fmt.Errorf("没有权限写入安装目录 %s，请关闭后手动安装或前往发布页面下载：%w", parent, err)
	}
	defer os.RemoveAll(stage)
	switch {
	case strings.HasSuffix(name, ".zip"):
		if err := extractZip(req.ArchivePath, stage); err != nil {
			return nil, fmt.Errorf("解压更新包失败：%w", err)
		}
	case strings.HasSuffix(name, ".dmg"):
		if err := extractDMG(req.ArchivePath, stage); err != nil {
			return nil, fmt.Errorf("挂载更新镜像失败：%w", err)
		}
	default:
		return nil, fmt.Errorf("不支持的 macOS 更新包格式：%s", req.AssetName)
	}
	newApp, err := findAppBundle(stage)
	if err != nil {
		return nil, err
	}
	// Move the freshly extracted bundle into place under the same name as
	// the installed one, so the app keeps its path and Dock identity.
	wanted := filepath.Join(stage, filepath.Base(bundle))
	if newApp != wanted {
		if err := os.Rename(newApp, wanted); err != nil {
			return nil, fmt.Errorf("准备新版本失败：%w", err)
		}
		newApp = wanted
	}
	// Keep a backup of the old bundle outside the installation directory:
	// the running process still executes from it until the user restarts.
	backupRoot, err := os.MkdirTemp("", "kafkaduo-old-*")
	if err != nil {
		return nil, fmt.Errorf("无法创建更新备份目录：%w", err)
	}
	backup := filepath.Join(backupRoot, filepath.Base(bundle))
	if err := os.Rename(bundle, backup); err != nil {
		_ = os.RemoveAll(backupRoot)
		return nil, fmt.Errorf("无法替换已安装的 %s：%w", filepath.Base(bundle), err)
	}
	if err := os.Rename(newApp, bundle); err != nil {
		// Roll back so the user is left with a working app.
		if rerr := os.Rename(backup, bundle); rerr != nil {
			return nil, fmt.Errorf("替换应用失败：%v（备份位于 %s，请手动恢复）", err, backup)
		}
		_ = os.RemoveAll(backupRoot)
		return nil, fmt.Errorf("替换应用失败：%w", err)
	}
	return &InstallResult{RelaunchPath: bundle}, nil
}

func extractZip(archive, dest string) error {
	if runtime.GOOS == "darwin" {
		if _, err := exec.LookPath("ditto"); err == nil {
			cmd := exec.Command("ditto", "-x", "-k", archive, dest)
			if out, err := cmd.CombinedOutput(); err == nil {
				return nil
			} else if len(out) == 0 {
				// Fall through to the pure-Go extractor.
			}
		}
	}
	return unzipGo(archive, dest)
}

func unzipGo(archive, dest string) error {
	zr, err := zip.OpenReader(archive)
	if err != nil {
		return err
	}
	defer zr.Close()
	if len(zr.File) > maxUpdateArchiveEntries {
		return fmt.Errorf("更新包条目数 %d 超过上限 %d", len(zr.File), maxUpdateArchiveEntries)
	}
	remaining := maxUpdateArchiveTotalBytes
	for _, f := range zr.File {
		target, err := safeJoin(dest, f.Name)
		if err != nil {
			return err
		}
		if err := ensureExtractPath(dest, target); err != nil {
			return err
		}
		mode := f.Mode()
		if mode&os.ModeSymlink != 0 {
			rc, err := f.Open()
			if err != nil {
				return err
			}
			link, rerr := io.ReadAll(io.LimitReader(rc, int64(maxUpdateArchiveLinkBytes)+1))
			_ = rc.Close()
			if rerr != nil {
				return rerr
			}
			if len(link) > maxUpdateArchiveLinkBytes {
				return fmt.Errorf("更新包符号链接目标过长：%s", f.Name)
			}
			if err := safeLinkTarget(dest, target, string(link)); err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			if info, lerr := os.Lstat(target); lerr == nil {
				if info.IsDir() {
					return fmt.Errorf("更新包符号链接路径与目录冲突：%s", f.Name)
				}
				_ = os.Remove(target)
			}
			if err := os.Symlink(string(link), target); err != nil {
				return err
			}
			continue
		}
		if f.FileInfo().IsDir() {
			if info, lerr := os.Lstat(target); lerr == nil && info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("更新包目录路径与符号链接冲突：%s", f.Name)
			}
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		perm := mode.Perm()
		if perm == 0 {
			perm = 0o644
		}
		if info, lerr := os.Lstat(target); lerr == nil {
			if info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				_ = rc.Close()
				return fmt.Errorf("更新包文件路径与已有目录或符号链接冲突：%s", f.Name)
			}
		}
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
		if err != nil {
			_ = rc.Close()
			return err
		}
		cerr := copyArchiveEntry(out, rc, &remaining)
		_ = rc.Close()
		if err := out.Close(); err != nil && cerr == nil {
			cerr = err
		}
		if cerr != nil {
			return cerr
		}
	}
	return nil
}

func extractDMG(archive, dest string) error {
	mnt, err := os.MkdirTemp("", "kafkaduo-dmg-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(mnt)
	if out, err := exec.Command("hdiutil", "attach", "-nobrowse", "-readonly", "-mountpoint", mnt, archive).CombinedOutput(); err != nil {
		return fmt.Errorf("%v: %s", err, strings.TrimSpace(string(out)))
	}
	defer exec.Command("hdiutil", "detach", mnt, "-quiet").Run()
	app, err := findAppBundle(mnt)
	if err != nil {
		return err
	}
	dst := filepath.Join(dest, filepath.Base(app))
	if out, err := exec.Command("ditto", app, dst).CombinedOutput(); err != nil {
		return fmt.Errorf("%v: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func safeJoin(root, name string) (string, error) {
	clean := filepath.Clean(filepath.FromSlash(name))
	if clean == "." || clean == "" {
		return root, nil
	}
	if filepath.IsAbs(clean) || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) || clean == ".." {
		return "", fmt.Errorf("更新包包含非法路径：%s", name)
	}
	target := filepath.Join(root, clean)
	rel, err := filepath.Rel(root, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("更新包包含非法路径：%s", name)
	}
	return target, nil
}

// safeLinkTarget rejects symlink entries whose target escapes root when
// resolved relative to the link's directory. Absolute targets and volume
// paths are always rejected so an archive cannot redirect writes outside the
// fresh extraction directory.
func safeLinkTarget(root, linkPath, linkName string) error {
	if linkName == "" || strings.ContainsRune(linkName, 0) {
		return fmt.Errorf("更新包包含非法符号链接：%s", filepath.Base(linkPath))
	}
	name := filepath.FromSlash(linkName)
	if filepath.IsAbs(name) || filepath.VolumeName(name) != "" {
		return fmt.Errorf("更新包符号链接目标必须位于解压目录内：%s -> %s", filepath.Base(linkPath), linkName)
	}
	resolved := filepath.Clean(filepath.Join(filepath.Dir(linkPath), name))
	rel, err := filepath.Rel(root, resolved)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
		return fmt.Errorf("更新包符号链接目标越界：%s -> %s", filepath.Base(linkPath), linkName)
	}
	return nil
}

// ensureExtractPath rejects extraction paths whose existing ancestor inside
// root is a symlink, preventing a later archive entry from writing through a
// symlink created by an earlier entry.
func ensureExtractPath(root, target string) error {
	rel, err := filepath.Rel(root, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return fmt.Errorf("更新包路径越界：%s", target)
	}
	if rel == "." || rel == "" {
		return nil
	}
	cur := root
	parts := strings.Split(rel, string(os.PathSeparator))
	for i, part := range parts {
		if part == "" || part == "." {
			continue
		}
		cur = filepath.Join(cur, part)
		// The final component is handled by the caller (a symlink entry is
		// allowed to replace an existing file, but regular entries must not
		// write through a symlink).
		if i < len(parts)-1 {
			if info, lerr := os.Lstat(cur); lerr == nil && info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("更新包路径经过符号链接：%s", rel)
			}
		}
	}
	return nil
}

func installLinux(req InstallRequest) (*InstallResult, error) {
	name := strings.ToLower(req.AssetName)
	if !strings.HasSuffix(name, ".tar.gz") {
		if isRawBinaryNameForGoos(req.AssetName, "linux") {
			if err := replaceExecutable(req.ExePath, req.ArchivePath); err != nil {
				return nil, err
			}
			return &InstallResult{RelaunchPath: req.ExePath}, nil
		}
		return nil, fmt.Errorf("当前安装方式（%s）不支持应用内自动覆盖，请使用系统包管理器安装；更新包已保存到 %s", req.AssetName, req.ArchivePath)
	}
	stage, err := os.MkdirTemp("", "kafkaduo-update-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(stage)
	if err := extractTarGz(req.ArchivePath, stage); err != nil {
		return nil, fmt.Errorf("解压更新包失败：%w", err)
	}
	binary, err := findFileNamed(stage, "kafkaduo")
	if err != nil {
		return nil, err
	}
	srcRoot := filepath.Dir(binary)
	installDir := filepath.Dir(req.ExePath)
	if !dirWritable(installDir) {
		return nil, fmt.Errorf("当前安装目录 %s 不可写，无法自动覆盖安装；更新包已保存到 %s，请手动解压替换", installDir, req.ArchivePath)
	}
	err = filepath.WalkDir(srcRoot, func(path string, d os.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		rel, rerr := filepath.Rel(srcRoot, path)
		if rerr != nil || rel == "." {
			return rerr
		}
		dst := filepath.Join(installDir, rel)
		info, ierr := d.Info()
		if ierr != nil {
			return ierr
		}
		if info.Mode()&os.ModeSymlink != 0 {
			link, lerr := os.Readlink(path)
			if lerr != nil {
				return lerr
			}
			if err := safeLinkTarget(srcRoot, path, link); err != nil {
				return err
			}
			_ = os.Remove(dst)
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return err
			}
			return os.Symlink(link, dst)
		}
		if d.IsDir() {
			return os.MkdirAll(dst, info.Mode().Perm())
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		tmp := dst + ".kafkaduo-new"
		if err := copyFile(path, tmp, info.Mode().Perm()); err != nil {
			return err
		}
		if err := os.Rename(tmp, dst); err != nil {
			_ = os.Remove(tmp)
			return err
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("替换程序文件失败：%w", err)
	}
	return &InstallResult{RelaunchPath: req.ExePath}, nil
}

func extractTarGz(archive, dest string) error {
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	remaining := maxUpdateArchiveTotalBytes
	entries := 0
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		entries++
		if entries > maxUpdateArchiveEntries {
			return fmt.Errorf("更新包条目数超过上限 %d", maxUpdateArchiveEntries)
		}
		target, err := safeJoin(dest, hdr.Name)
		if err != nil {
			return err
		}
		if err := ensureExtractPath(dest, target); err != nil {
			return err
		}
		mode := os.FileMode(hdr.Mode).Perm()
		switch hdr.Typeflag {
		case tar.TypeDir:
			if info, lerr := os.Lstat(target); lerr == nil && info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("更新包目录路径与符号链接冲突：%s", hdr.Name)
			}
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeSymlink:
			if len(hdr.Linkname) > maxUpdateArchiveLinkBytes {
				return fmt.Errorf("更新包符号链接目标过长：%s", hdr.Name)
			}
			if err := safeLinkTarget(dest, target, hdr.Linkname); err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			if info, lerr := os.Lstat(target); lerr == nil {
				if info.IsDir() {
					return fmt.Errorf("更新包符号链接路径与目录冲突：%s", hdr.Name)
				}
				_ = os.Remove(target)
			}
			if err := os.Symlink(hdr.Linkname, target); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			if info, lerr := os.Lstat(target); lerr == nil {
				if info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
					return fmt.Errorf("更新包文件路径与已有目录或符号链接冲突：%s", hdr.Name)
				}
			}
			if mode == 0 {
				mode = 0o644
			}
			out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
			if err != nil {
				return err
			}
			cerr := copyArchiveEntry(out, tr, &remaining)
			if err := out.Close(); err != nil && cerr == nil {
				cerr = err
			}
			if cerr != nil {
				return cerr
			}
		}
	}
	return nil
}

func findFileNamed(root, name string) (string, error) {
	var found string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || found != "" {
			return err
		}
		if !d.IsDir() && d.Name() == name {
			found = path
			return filepath.SkipDir
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if found == "" {
		return "", fmt.Errorf("更新包中未找到 %s 可执行文件", name)
	}
	return found, nil
}

func dirWritable(dir string) bool {
	f, err := os.CreateTemp(dir, ".kafkaduo-write-test-*")
	if err != nil {
		return false
	}
	name := f.Name()
	_ = f.Close()
	_ = os.Remove(name)
	return true
}

// isRawBinaryNameForGoos matches the standalone binary asset names published
// by the release pipeline, e.g. kafkaduo-0.1.9-linux-amd64 or
// kafkaduo-0.1.9-macos-arm64 (legacy darwin names are also accepted).
func isRawBinaryNameForGoos(name, goos string) bool {
	return isRawBinaryAsset(name, goos, "amd64") || isRawBinaryAsset(name, goos, "arm64")
}

// replaceExecutable atomically replaces target with a copy of src, preserving
// executable permissions. The copy is staged in the target directory so a
// crash or partial write never leaves a truncated executable behind.
func replaceExecutable(target, src string) error {
	target = strings.TrimSpace(target)
	if target == "" {
		return errors.New("无法定位当前程序路径")
	}
	info, err := os.Stat(target)
	if err != nil {
		return fmt.Errorf("无法读取当前程序：%w", err)
	}
	mode := info.Mode().Perm() | 0o111
	dir := filepath.Dir(target)
	tmp, err := os.CreateTemp(dir, ".kafkaduo-update-*")
	if err != nil {
		return fmt.Errorf("没有权限写入安装目录 %s：%w", dir, err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	in, err := os.Open(src)
	if err != nil {
		tmp.Close()
		return fmt.Errorf("读取更新二进制失败：%w", err)
	}
	_, cerr := io.Copy(tmp, in)
	_ = in.Close()
	if cerr == nil {
		cerr = tmp.Sync()
	}
	if cerr == nil {
		cerr = tmp.Chmod(mode)
	}
	if err := tmp.Close(); err != nil && cerr == nil {
		cerr = err
	}
	if cerr != nil {
		return fmt.Errorf("写入更新二进制失败：%w", cerr)
	}
	if err := os.Rename(tmpName, target); err != nil {
		return fmt.Errorf("替换程序失败：%w", err)
	}
	return nil
}

func copyFile(src, dst string, perm os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	if perm == 0 {
		perm = 0o644
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	_, cerr := io.Copy(out, in)
	if cerr == nil {
		cerr = out.Sync()
	}
	if err := out.Close(); err != nil && cerr == nil {
		cerr = err
	}
	return cerr
}

// windowsUpdateScript is the helper that installs a downloaded update once the
// running app has exited. Every path comes from environment variables so
// non-ASCII user names and spaces survive the trip to Windows PowerShell; the
// script only needs to be plain ASCII itself.
const windowsUpdateScript = `$ErrorActionPreference = 'Stop'
$log = $env:KAFKADUO_UPDATE_LOG
function Write-UpdateLog([string]$message) {
  try { Add-Content -LiteralPath $log -Value ((Get-Date).ToString('yyyy-MM-dd HH:mm:ss') + ' ' + $message) -Encoding UTF8 } catch {}
}
try {
  $pidToWait = [int]$env:KAFKADUO_UPDATE_PID
  $exe = $env:KAFKADUO_UPDATE_EXE
  $dir = $env:KAFKADUO_UPDATE_DIR
  $kind = $env:KAFKADUO_UPDATE_KIND
  Write-UpdateLog ("start: pid=" + $pidToWait + " kind=" + $kind + " dir=" + $dir)
  try { Wait-Process -Id $pidToWait -Timeout 60 -ErrorAction SilentlyContinue } catch {}
  if ($kind -eq 'binary') {
    $archive = $env:KAFKADUO_UPDATE_ARCHIVE
    Write-UpdateLog ("replacing binary " + $archive + " -> " + $exe)
    Copy-Item -LiteralPath $archive -Destination $exe -Force
    Write-UpdateLog 'binary replaced'
  } elseif ($kind -eq 'zip') {
    $archive = $env:KAFKADUO_UPDATE_ARCHIVE
    $stage = $env:KAFKADUO_UPDATE_STAGE
    Write-UpdateLog ("expanding " + $archive + " into " + $stage)
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $zip = [System.IO.Compression.ZipFile]::OpenRead($archive)
    try {
      if ($zip.Entries.Count -gt 20000) { throw 'archive has too many entries' }
      [int64]$total = 0
      foreach ($entry in $zip.Entries) {
        $name = $entry.FullName
        if ($name -match '(^|[\\/])\.\.([\\/]|$)' -or $name.StartsWith('/') -or $name.StartsWith('\\')) {
          throw ('archive contains unsafe path: ' + $name)
        }
        if ($entry.Length -gt 1073741824) { throw ('archive entry too large: ' + $name) }
        $total += $entry.Length
        if ($total -gt 2147483648) { throw 'archive expands beyond the size limit' }
      }
    } finally {
      $zip.Dispose()
    }
    if (Test-Path -LiteralPath $stage) { Remove-Item -LiteralPath $stage -Recurse -Force -ErrorAction SilentlyContinue }
    Expand-Archive -LiteralPath $archive -DestinationPath $stage -Force
    $extracted = Get-ChildItem -LiteralPath $stage -Recurse -File | Measure-Object -Property Length -Sum
    if ($extracted.Sum -gt 2147483648) { throw 'expanded files exceed the size limit' }
    $src = Join-Path $stage 'KafkaDuo'
    if (-not (Test-Path -LiteralPath $src)) { throw 'archive has no KafkaDuo folder' }
    Copy-Item -Path (Join-Path $src '*') -Destination $dir -Recurse -Force
    Write-UpdateLog 'portable files copied'
  } else {
    $installer = $env:KAFKADUO_UPDATE_INSTALLER
    Write-UpdateLog ("running installer " + $installer)
    # /S installs silently. /D must be the last argument and unquoted, and it
    # has to name the folder the running app came from: the portable folder or
    # a custom install location differs from the installer's default one.
    $p = Start-Process -FilePath $installer -ArgumentList ("/S /D=" + $dir) -Wait -PassThru
    Write-UpdateLog ("installer exit code " + $p.ExitCode)
    if ($p.ExitCode -ne 0) { throw ("installer exited with code " + $p.ExitCode) }
  }
  if (-not (Test-Path -LiteralPath $exe)) { throw ("executable missing after install: " + $exe) }
  Start-Process -FilePath $exe
  Write-UpdateLog 'relaunched'
  $cleanup = $env:KAFKADUO_UPDATE_CLEANUP_DIR
  if ($cleanup -and (Test-Path -LiteralPath $cleanup)) { Remove-Item -LiteralPath $cleanup -Recurse -Force -ErrorAction SilentlyContinue }
  exit 0
} catch {
  Write-UpdateLog ("failed: " + $_.Exception.Message)
  try {
    $exe = $env:KAFKADUO_UPDATE_EXE
    if ($exe -and (Test-Path -LiteralPath $exe)) { Start-Process -FilePath $exe }
  } catch {}
  $cleanup = $env:KAFKADUO_UPDATE_CLEANUP_DIR
  if ($cleanup -and (Test-Path -LiteralPath $cleanup)) { Remove-Item -LiteralPath $cleanup -Recurse -Force -ErrorAction SilentlyContinue }
  exit 1
}
`

// spawnHelper is replaced in tests to capture the helper launch without
// actually starting PowerShell.
var spawnHelper = spawnDetachedProcess

func windowsPowerShell() string {
	root := os.Getenv("SystemRoot")
	if root == "" {
		root = os.Getenv("WINDIR")
	}
	if root != "" {
		p := filepath.Join(root, "System32", "WindowsPowerShell", "v1.0", "powershell.exe")
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return "powershell.exe"
}

// windowsDirBase splits a Windows path using either separator, so the logic
// also behaves predictably when tested from another host OS.
func windowsDirBase(p string) (dir, base string) {
	p = strings.TrimRight(strings.TrimSpace(p), `\/`)
	if p == "" {
		return "", ""
	}
	idx := strings.LastIndexAny(p, `\/`)
	if idx < 0 {
		return ".", p
	}
	if idx == 0 {
		return p[:1], p[1:]
	}
	return p[:idx], p[idx+1:]
}

func windowsJoin(dir, base string) string {
	if dir == "" || dir == "." {
		return base
	}
	sep := `\`
	if strings.Contains(dir, "/") && !strings.Contains(dir, `\`) {
		sep = "/"
	}
	return strings.TrimRight(dir, `\/`) + sep + base
}

func installWindows(req InstallRequest) (*InstallResult, error) {
	name := strings.ToLower(req.AssetName)
	pid := req.PID
	if pid <= 0 {
		pid = os.Getpid()
	}
	exeDir, exeName := windowsDirBase(req.ExePath)
	if exeName == "" {
		return nil, errors.New("无法定位当前程序路径，不能自动覆盖安装")
	}
	exe := windowsJoin(exeDir, exeName)

	helperDir, err := os.MkdirTemp("", "kafkaduo-update-helper-*")
	if err != nil {
		return nil, fmt.Errorf("无法创建更新脚本目录：%w", err)
	}
	scriptPath := filepath.Join(helperDir, "install-update.ps1")
	if err := os.WriteFile(scriptPath, []byte(windowsUpdateScript), 0o600); err != nil {
		return nil, fmt.Errorf("无法写入更新脚本：%w", err)
	}
	kind := "exe"
	var extra []string
	switch {
	case strings.HasSuffix(name, ".exe") && !strings.Contains(name, "setup") && !strings.Contains(name, "installer") && isRawBinaryNameForGoos(req.AssetName, "windows"):
		kind = "binary"
		extra = []string{"KAFKADUO_UPDATE_ARCHIVE=" + req.ArchivePath}
	case strings.HasSuffix(name, ".exe"):
		// NSIS silent installer, targeted at the current install folder.
	case strings.HasSuffix(name, ".zip"):
		stage := filepath.Join(os.TempDir(), fmt.Sprintf("kafkaduo-update-stage-%d", time.Now().UnixNano()))
		kind = "zip"
		extra = []string{
			"KAFKADUO_UPDATE_ARCHIVE=" + req.ArchivePath,
			"KAFKADUO_UPDATE_STAGE=" + stage,
		}
	default:
		return nil, fmt.Errorf("不支持的 Windows 更新包格式：%s", req.AssetName)
	}
	env := []string{
		fmt.Sprintf("KAFKADUO_UPDATE_PID=%d", pid),
		"KAFKADUO_UPDATE_EXE=" + exe,
		"KAFKADUO_UPDATE_DIR=" + exeDir,
		"KAFKADUO_UPDATE_LOG=" + filepath.Join(helperDir, "update.log"),
		"KAFKADUO_UPDATE_INSTALLER=" + req.ArchivePath,
		"KAFKADUO_UPDATE_KIND=" + kind,
		"KAFKADUO_UPDATE_CLEANUP_DIR=" + req.CleanupDir,
	}
	env = append(env, extra...)
	args := []string{"-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-WindowStyle", "Hidden", "-File", scriptPath}
	if err := spawnHelper(windowsPowerShell(), env, args...); err != nil {
		return nil, fmt.Errorf("无法启动更新安装程序：%w", err)
	}
	return &InstallResult{QuitNow: true, RelaunchPath: exe}, nil
}
