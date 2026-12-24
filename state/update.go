// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/storage"
	"mygo-kafkatool/update"
)

// DefaultAppVersion is used when the runtime version is unavailable, such as
// in development builds and headless tests. It should match mygo.json.
const DefaultAppVersion = "0.1.7"

// DecodeModeNames lists the decode mode keys in UI order.
var DecodeModeNames = []string{"text", "json", "hex", "base64", "xml", "auto"}

// DecodeModeIndex maps a decode mode key to its UI index.
func DecodeModeIndex(name string) int {
	for i, n := range DecodeModeNames {
		if n == name {
			return i
		}
	}
	return 0
}

// DecodeModeKey maps a UI index back to its decode mode key.
func DecodeModeKey(idx int) string {
	if idx < 0 || idx >= len(DecodeModeNames) {
		return "text"
	}
	return DecodeModeNames[idx]
}

// UpdateState is the reactive state of the settings dialog's update section.
type UpdateState struct {
	Checking        *ui.Signal[bool]
	Checked         *ui.Signal[bool]
	Err             *ui.Signal[string]
	Release         *ui.Signal[*update.Release]
	NativeAvailable *ui.Signal[bool]
	Installing      *ui.Signal[bool]
	// Phase is "downloading" or "installing" while Installing is true.
	Phase      *ui.Signal[string]
	Progress   *ui.Signal[float32]
	Downloaded *ui.Signal[int64]
	Total      *ui.Signal[int64]
	Installed  *ui.Signal[bool]
	// RelaunchPath is the newly installed bundle or executable to start
	// after a self-update.
	RelaunchPath *ui.Signal[string]
	InstallErr   *ui.Signal[string]
}

func newUpdateState() *UpdateState {
	return &UpdateState{
		Checking:        ui.NewSignal(false),
		Checked:         ui.NewSignal(false),
		Err:             ui.NewSignal(""),
		Release:         ui.NewSignal[*update.Release](nil),
		NativeAvailable: ui.NewSignal(mygo.Updater.Enabled()),
		Installing:      ui.NewSignal(false),
		Phase:           ui.NewSignal(""),
		Progress:        ui.NewSignal[float32](0),
		Downloaded:      ui.NewSignal[int64](0),
		Total:           ui.NewSignal[int64](0),
		Installed:       ui.NewSignal(false),
		RelaunchPath:    ui.NewSignal(""),
		InstallErr:      ui.NewSignal(""),
	}
}

// CurrentVersion returns the running app version, falling back to the
// compiled-in default in development builds.
func (s *AppState) CurrentVersion() string {
	if v := strings.TrimSpace(mygo.App.Version()); v != "" {
		return strings.TrimPrefix(strings.TrimPrefix(v, "v"), "V")
	}
	return DefaultAppVersion
}

// AutoCheckEnabled reports whether a packaged build should check for updates
// on startup. Development builds and headless tests never auto-check.
func (s *AppState) AutoCheckEnabled() bool {
	if mygo.IsDev() {
		return false
	}
	return s.Prefs.Peek().AutoCheckEnabled()
}

// AutoCheckUpdates checks for updates once on startup when enabled.
func (s *AppState) AutoCheckUpdates(c *ui.Context) {
	if !s.AutoCheckEnabled() {
		return
	}
	s.autoCheckOnce.Do(func() { s.CheckUpdates(c) })
}

// CheckUpdates queries GitHub Releases in the background. When the build
// supports signed self-updates it uses the native updater first; otherwise it
// reads the public GitHub Releases feed.
func (s *AppState) CheckUpdates(c *ui.Context) {
	us := s.Update
	if us.Checking.Peek() || us.Installing.Peek() {
		return
	}
	prefs := s.Prefs.Peek()
	channel := prefs.EffectiveUpdateChannel()
	native := mygo.Updater.Enabled()
	current := s.CurrentVersion()

	us.Checking.Set(true)
	us.Checked.Set(false)
	us.Err.Set("")
	us.Release.Set(nil)
	us.Installed.Set(false)
	us.InstallErr.Set("")
	us.Progress.Set(0)
	us.Phase.Set("")
	us.Downloaded.Set(0)
	us.Total.Set(0)
	us.RelaunchPath.Set("")
	us.NativeAvailable.Set(native)

	RunAsync(c, 20*time.Second, func(ctx context.Context) (*update.Release, error) {
		if native {
			mygo.Updater.SetPrereleases(channel == update.ChannelPrerelease)
			up, err := mygo.Updater.Check(ctx)
			if err != nil {
				return nil, err
			}
			if up == nil {
				return nil, nil
			}
			return &update.Release{
				Version:     up.Version,
				Notes:       up.Notes,
				PublishedAt: up.Date,
				Native:      true,
			}, nil
		}
		return update.Check(ctx, update.Options{
			CurrentVersion: current,
			Channel:        channel,
			FeedURL:        prefs.UpdateFeedURL,
			Token:          strings.TrimSpace(s.UpdateToken.Peek()),
		})
	}, func(rel *update.Release, err error) {
		us.Checking.Set(false)
		us.Checked.Set(true)
		if err != nil {
			us.Err.Set(err.Error())
			return
		}
		us.Release.Set(rel)
	})
}

// InstallUpdate downloads the available update inside the app and installs
// it over the running copy. Builds with the native signed updater keep using
// it; other builds pick the platform package, download it (through the
// configured mirror first, then directly) and replace the installation in
// place.
func (s *AppState) InstallUpdate(c *ui.Context) {
	us := s.Update
	if us.Installing.Peek() {
		return
	}
	rel := us.Release.Peek()
	if rel == nil {
		return
	}
	if rel.Native && mygo.Updater.Enabled() {
		s.installNative(c, rel)
		return
	}
	s.installDownloaded(c, rel)
}

// installNative downloads and installs the update through the native signed
// updater.
func (s *AppState) installNative(c *ui.Context, rel *update.Release) {
	us := s.Update
	if !mygo.Updater.Enabled() {
		return
	}
	channel := s.Prefs.Peek().EffectiveUpdateChannel()
	us.Installing.Set(true)
	us.Phase.Set("")
	us.Progress.Set(0)
	us.Downloaded.Set(0)
	us.Total.Set(0)
	us.RelaunchPath.Set("")
	us.InstallErr.Set("")
	us.Installed.Set(false)

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		mygo.Updater.SetPrereleases(channel == update.ChannelPrerelease)
		up, err := mygo.Updater.Check(ctx)
		if err == nil && up == nil {
			err = errors.New(tr("当前已是最新版本"))
		}
		if err != nil {
			c.Post(func() {
				us.Installing.Set(false)
				us.InstallErr.Set(err.Error())
			})
			return
		}
		lastPct := -1
		err = up.Install(ctx, func(downloaded, total int64) {
			if total <= 0 {
				return
			}
			pct := int(float64(downloaded) * 100 / float64(total))
			if pct == lastPct {
				return
			}
			lastPct = pct
			progress := float32(downloaded) / float32(total)
			c.Post(func() { us.Progress.Set(progress) })
		})
		c.Post(func() {
			us.Installing.Set(false)
			if err != nil {
				us.InstallErr.Set(err.Error())
				return
			}
			us.Progress.Set(1)
			us.Installed.Set(true)
		})
	}()
}

// installDownloaded downloads the chosen release asset into the temp dir and
// installs it in place. The release's asset list must be populated (the
// GitHub Releases feed always is); browsers are never opened.
func (s *AppState) installDownloaded(c *ui.Context, rel *update.Release) {
	us := s.Update
	asset := update.PickUpdateAsset(rel.Assets, runtime.GOOS, runtime.GOARCH)
	if asset == nil {
		us.InstallErr.Set(tr("未找到适合当前系统的更新安装包"))
		return
	}
	mirror := strings.TrimSpace(s.Prefs.Peek().UpdateMirror)
	if err := update.ValidateMirror(mirror); err != nil {
		us.InstallErr.Set(err.Error())
		return
	}
	exePath, err := os.Executable()
	if err != nil {
		us.InstallErr.Set(tr("无法定位当前程序路径，不能自动覆盖安装"))
		return
	}
	if !update.CanSelfInstall(runtime.GOOS, exePath) {
		if runtime.GOOS == "darwin" {
			us.InstallErr.Set(tr("当前程序不是从 KafkaDuo.app 应用包运行，无法自动覆盖安装"))
		} else {
			us.InstallErr.Set(tr("当前安装目录不可写，无法自动覆盖安装，请前往发布页面下载"))
		}
		return
	}
	token := strings.TrimSpace(s.UpdateToken.Peek())
	urls := update.AssetDownloadURLs(*asset, mirror, token)
	// Download into a private per-run temp directory instead of a predictable
	// path directly under the shared temp directory, and clean it up after
	// installation finishes.
	stageDir, err := os.MkdirTemp("", "kafkaduo-update-*")
	if err != nil {
		us.InstallErr.Set(tr("无法创建更新临时目录：") + err.Error())
		return
	}
	dest := filepath.Join(stageDir, filepath.Base(asset.Name))
	assetCopy := *asset

	us.Installing.Set(true)
	us.Phase.Set("downloading")
	us.Progress.Set(0)
	us.Downloaded.Set(0)
	us.Total.Set(0)
	us.RelaunchPath.Set("")
	us.InstallErr.Set("")
	us.Installed.Set(false)

	go func() {
		cleanupStage := true
		defer func() {
			if cleanupStage {
				_ = os.RemoveAll(stageDir)
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
		defer cancel()
		// Integrity gate: every package must match the SHA-256 published in
		// the release metadata or SHA256SUMS.txt. The checksum is always
		// resolved from the official release source, never through a mirror,
		// so a tampered mirror download fails verification and falls back to
		// the official URL instead of being installed.
		expected, derr := update.ExpectedSHA256(ctx, rel, assetCopy, token, nil)
		if derr != nil || expected == "" {
			if derr == nil {
				derr = errors.New("缺少 SHA-256 校验值")
			}
			c.Post(func() {
				us.Installing.Set(false)
				us.Phase.Set("")
				us.InstallErr.Set(tr("无法校验更新包完整性，已拒绝自动安装：") + derr.Error())
			})
			return
		}
		_, err := update.Download(ctx, update.DownloadOptions{
			URLs:           urls,
			Dest:           dest,
			Token:          token,
			AssetSize:      assetCopy.Size,
			ExpectedSHA256: expected,
			Logf:           func(format string, args ...any) { s.Debugf("update", format, args...) },
			Progress: func(downloaded, total int64) {
				progress := float32(0)
				if total > 0 {
					progress = float32(downloaded) / float32(total)
					if progress > 1 {
						progress = 1
					}
				}
				c.Post(func() {
					us.Downloaded.Set(downloaded)
					us.Total.Set(total)
					us.Progress.Set(progress)
				})
			},
		})
		if err != nil {
			c.Post(func() {
				us.Installing.Set(false)
				us.Phase.Set("")
				us.InstallErr.Set(err.Error())
			})
			return
		}
		c.Post(func() {
			us.Phase.Set("installing")
			us.Downloaded.Set(assetCopy.Size)
			us.Total.Set(assetCopy.Size)
			us.Progress.Set(1)
		})
		result, err := update.SelfInstall(update.InstallRequest{
			AssetName:   assetCopy.Name,
			ArchivePath: dest,
			ExePath:     exePath,
			CleanupDir:  stageDir,
		})
		if err != nil {
			c.Post(func() {
				us.Installing.Set(false)
				us.Phase.Set("")
				us.InstallErr.Set(err.Error())
			})
			return
		}
		if result.QuitNow && runtime.GOOS == "windows" {
			// The detached Windows helper consumes the archive after this
			// process exits and removes the staging directory itself.
			cleanupStage = false
		}
		c.Post(func() {
			us.Installing.Set(false)
			us.Phase.Set("")
			us.RelaunchPath.Set(result.RelaunchPath)
			us.Progress.Set(1)
			us.Installed.Set(true)
			if result.QuitNow {
				// A detached helper finishes the install once this process
				// exits (Windows): quit shortly after the UI shows the state.
				go func() {
					time.Sleep(400 * time.Millisecond)
					mygo.App.Quit()
				}()
			}
		})
	}()
}

// RelaunchUpdate starts the newly installed version and quits the old one.
// It falls back to the regular relaunch when no self-update target is known.
func (s *AppState) RelaunchUpdate() {
	if target := strings.TrimSpace(s.Update.RelaunchPath.Peek()); target != "" {
		if err := update.Launch(target); err == nil {
			mygo.App.Quit()
			return
		}
	}
	mygo.App.Relaunch()
}

// SetUpdateMirror persists the optional download mirror used for in-app
// updates. An empty value downloads directly from GitHub.
func (s *AppState) SetUpdateMirror(c *ui.Context, mirror string) {
	mirror = strings.TrimSpace(mirror)
	prefs := s.Prefs.Peek()
	if prefs.UpdateMirror == mirror {
		return
	}
	prefs.UpdateMirror = mirror
	s.UpdatePrefs(c, prefs)
}

// SetUpdateToken persists the optional release-feed access token in the
// isolated credentials file.
func (s *AppState) SetUpdateToken(c *ui.Context, token string) {
	token = strings.TrimSpace(token)
	if s.UpdateToken.Peek() == token {
		return
	}
	s.UpdateToken.Set(token)
	if s.Store == nil {
		return
	}
	if err := s.Store.SaveUpdateToken(token); err != nil && c != nil {
		c.AddToast(ui.Toast{Title: tr("保存更新令牌失败"), Description: err.Error(), Type: "error"})
	}
}

// UpdatePrefs stores new preferences and persists them.
func (s *AppState) UpdatePrefs(c *ui.Context, prefs storage.Preferences) {
	if prefs.LastTopic == nil {
		prefs.LastTopic = map[string]string{}
	}
	s.Prefs.Set(prefs)
	s.SavePrefs(c)
}
