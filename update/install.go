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

// InstallRequest describes a downloaded update archive to install over the
// running copy of KafkaDuo.
type InstallRequest struct {
	// AssetName is the release asset filename; its extension selects the
	// install strategy (.zip / .dmg / .exe / .tar.gz).
	AssetName string
	// ArchivePath is the downloaded archive on disk.
	ArchivePath string
	// ExePath is the running executable; empty means os.Executable().
	ExePath string
	// GOOS overrides runtime.GOOS (used by tests).
	GOOS string
	// PID is the process the Windows helper must wait for; 0 means os.Getpid().
	PID int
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
		_, err := appBundleForExe(exePath)
		return err == nil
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
	name := strings.ToLower(req.AssetName)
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
	for _, f := range zr.File {
		target, err := safeJoin(dest, f.Name)
		if err != nil {
			return err
		}
		mode := f.Mode()
		if mode&os.ModeSymlink != 0 {
			rc, err := f.Open()
			if err != nil {
				return err
			}
			link, rerr := io.ReadAll(rc)
			_ = rc.Close()
			if rerr != nil {
				return rerr
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			if err := os.Symlink(string(link), target); err != nil {
				return err
			}
			continue
		}
		if f.FileInfo().IsDir() {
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
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
		if err != nil {
			_ = rc.Close()
			return err
		}
		_, cerr := io.Copy(out, rc)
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
	if out, err := exec.Command("hdiutil", "attach", "-nobrowse", "-readonly", "-noverify", "-mountpoint", mnt, archive).CombinedOutput(); err != nil {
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

func installLinux(req InstallRequest) (*InstallResult, error) {
	name := strings.ToLower(req.AssetName)
	if !strings.HasSuffix(name, ".tar.gz") {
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
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		target, err := safeJoin(dest, hdr.Name)
		if err != nil {
			return err
		}
		mode := os.FileMode(hdr.Mode).Perm()
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeSymlink:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			_ = os.Remove(target)
			if err := os.Symlink(hdr.Linkname, target); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			if mode == 0 {
				mode = 0o644
			}
			out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
			if err != nil {
				return err
			}
			_, cerr := io.Copy(out, tr)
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

func installWindows(req InstallRequest) (*InstallResult, error) {
	name := strings.ToLower(req.AssetName)
	pid := req.PID
	if pid <= 0 {
		pid = os.Getpid()
	}
	exeDir := filepath.Dir(req.ExePath)
	exeName := filepath.Base(req.ExePath)
	psQuote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	if strings.HasSuffix(name, ".exe") {
		// NSIS silent installer: the helper waits for this process to exit,
		// runs the installer silently and then starts the new executable.
		script := fmt.Sprintf(
			"$ErrorActionPreference='SilentlyContinue'; Wait-Process -Id %d -ErrorAction SilentlyContinue; "+
				"Start-Process -FilePath %s -ArgumentList '/S' -Wait; Start-Process -FilePath %s",
			pid, psQuote(req.ArchivePath), psQuote(req.ExePath))
		if err := spawnDetached("powershell", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-WindowStyle", "Hidden", "-Command", script); err != nil {
			return nil, fmt.Errorf("无法启动更新安装程序：%w", err)
		}
		return &InstallResult{QuitNow: true, RelaunchPath: req.ExePath}, nil
	}
	if strings.HasSuffix(name, ".zip") {
		stage := filepath.Join(os.TempDir(), fmt.Sprintf("kafkaduo-update-%d", time.Now().UnixNano()))
		// The portable archive contains a top-level KafkaDuo directory with
		// KafkaDuo.exe next to it; copy its contents over the install dir.
		srcDir := filepath.Join(stage, "KafkaDuo")
		script := fmt.Sprintf(
			"$ErrorActionPreference='SilentlyContinue'; Wait-Process -Id %d -ErrorAction SilentlyContinue; "+
				"Expand-Archive -LiteralPath %s -DestinationPath %s -Force; "+
				"Copy-Item -Path (Join-Path %s '*') -Destination %s -Recurse -Force; "+
				"Start-Process -FilePath %s",
			pid, psQuote(req.ArchivePath), psQuote(stage), psQuote(srcDir), psQuote(exeDir), psQuote(filepath.Join(exeDir, exeName)))
		if err := spawnDetached("powershell", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-WindowStyle", "Hidden", "-Command", script); err != nil {
			return nil, fmt.Errorf("无法启动更新脚本：%w", err)
		}
		return &InstallResult{QuitNow: true, RelaunchPath: filepath.Join(exeDir, exeName)}, nil
	}
	return nil, fmt.Errorf("不支持的 Windows 更新包格式：%s", req.AssetName)
}

func spawnDetached(name string, args ...string) error {
	cmd := exec.Command("cmd", "/c", "start", "", name)
	cmd.Args = append(cmd.Args, args...)
	if err := cmd.Start(); err != nil {
		return err
	}
	_ = cmd.Process.Release()
	return nil
}
