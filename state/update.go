package state

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/storage"
	"mygo-kafkatool/update"
)

// DefaultAppVersion is used when the runtime version is unavailable, such as
// in development builds and headless tests. It should match mygo.json.
const DefaultAppVersion = "0.1.6"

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
	Progress        *ui.Signal[float32]
	Installed       *ui.Signal[bool]
	InstallErr      *ui.Signal[string]
}

func newUpdateState() *UpdateState {
	return &UpdateState{
		Checking:        ui.NewSignal(false),
		Checked:         ui.NewSignal(false),
		Err:             ui.NewSignal(""),
		Release:         ui.NewSignal[*update.Release](nil),
		NativeAvailable: ui.NewSignal(mygo.Updater.Enabled()),
		Installing:      ui.NewSignal(false),
		Progress:        ui.NewSignal[float32](0),
		Installed:       ui.NewSignal(false),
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

// CheckUpdates queries the configured update source in the background. When
// the build supports signed self-updates it uses the native updater first;
// otherwise it reads GitHub Releases or the custom JSON feed.
func (s *AppState) CheckUpdates(c *ui.Context) {
	us := s.Update
	if us.Checking.Peek() {
		return
	}
	prefs := s.Prefs.Peek()
	token := strings.TrimSpace(s.UpdateToken.Peek())
	channel := prefs.EffectiveUpdateChannel()
	native := mygo.Updater.Enabled()
	current := s.CurrentVersion()
	feed := strings.TrimSpace(prefs.UpdateFeedURL)

	us.Checking.Set(true)
	us.Checked.Set(false)
	us.Err.Set("")
	us.Release.Set(nil)
	us.Installed.Set(false)
	us.InstallErr.Set("")
	us.Progress.Set(0)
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
			FeedURL:        feed,
			Token:          token,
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

// InstallUpdate downloads and installs the available update through the
// native signed updater. It is a no-op unless the build supports it.
func (s *AppState) InstallUpdate(c *ui.Context) {
	us := s.Update
	if us.Installing.Peek() || !mygo.Updater.Enabled() {
		return
	}
	channel := s.Prefs.Peek().EffectiveUpdateChannel()
	us.Installing.Set(true)
	us.Progress.Set(0)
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
