// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

// Package update implements KafkaDuo's online update discovery: it reads
// release metadata from GitHub Releases or a custom JSON feed, compares
// semantic versions, and picks the right installer asset for the running
// platform. Installing is done by the caller (the native updater when the
// build supports signed self-updates, or a browser download otherwise).
package update

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// DefaultRepo is the GitHub repository releases are read from when no custom
// feed URL is configured.
const DefaultRepo = "ahxwd/kafkaduo"

// Update channels.
const (
	ChannelStable     = "stable"
	ChannelPrerelease = "prerelease"
)

// Asset is one downloadable file attached to a release.
type Asset struct {
	Name string `json:"name"`
	// URL is the public browser download link (browser_download_url), which
	// needs no token and can be rewritten through a download mirror.
	URL string `json:"url"`
	// APIURL is retained as a deprecated schema field for source
	// compatibility only. File downloads never use the GitHub API endpoint.
	APIURL string `json:"-"`
	Size   int64  `json:"size,omitempty"`
	// Digest is an optional "sha256:<hex>" checksum published with the asset
	// (GitHub release metadata includes it; custom feeds may supply it).
	Digest string `json:"digest,omitempty"`
}

// Release is the newest available version found by Check.
type Release struct {
	Version     string    `json:"version"`
	TagName     string    `json:"tag_name,omitempty"`
	Notes       string    `json:"notes"`
	PageURL     string    `json:"page_url,omitempty"`
	PublishedAt time.Time `json:"published_at,omitempty"`
	Prerelease  bool      `json:"prerelease,omitempty"`
	Assets      []Asset   `json:"assets,omitempty"`
	// Native reports that the native signed updater can install this release
	// in place instead of sending the user to a download page.
	Native bool `json:"-"`
}

// Options configures Check.
type Options struct {
	CurrentVersion string
	Channel        string
	FeedURL        string
	Token          string
	Repo           string
	Client         *http.Client
}

// Check asks the configured source for the newest release and returns it only
// when it is newer than CurrentVersion. It returns (nil, nil) when the app is
// already up to date.
func Check(ctx context.Context, opts Options) (*Release, error) {
	current, ok := ParseVersion(opts.CurrentVersion)
	if !ok {
		return nil, fmt.Errorf("无法识别当前版本号 %q", opts.CurrentVersion)
	}
	var (
		releases []Release
		err      error
	)
	if strings.TrimSpace(opts.FeedURL) != "" {
		releases, err = fetchFeed(ctx, opts)
	} else {
		repo := strings.TrimSpace(opts.Repo)
		if repo == "" {
			repo = DefaultRepo
		}
		releases, err = fetchGitHub(ctx, opts, repo)
	}
	if err != nil {
		return nil, err
	}
	best := pickRelease(releases, opts.Channel)
	if best == nil {
		return nil, nil
	}
	if CompareVersions(best.Version, current.String()) <= 0 {
		return nil, nil
	}
	return best, nil
}

// pickRelease returns the highest-version non-draft release allowed by the
// channel. Prereleases are only considered on the prerelease channel.
func pickRelease(releases []Release, channel string) *Release {
	allowPre := strings.EqualFold(strings.TrimSpace(channel), ChannelPrerelease)
	var best *Release
	for i := range releases {
		rel := releases[i]
		v, ok := ParseVersion(rel.Version)
		if !ok {
			continue
		}
		if rel.Prerelease && !allowPre {
			continue
		}
		if best == nil || CompareVersions(rel.Version, best.Version) > 0 {
			r := rel
			r.Version = v.String()
			best = &r
		}
	}
	return best
}

// githubAPIBase is the GitHub API root; tests point it at a local server.
var githubAPIBase = "https://api.github.com"

func fetchGitHub(ctx context.Context, opts Options, repo string) ([]Release, error) {
	url := fmt.Sprintf("%s/repos/%s/releases?per_page=30", githubAPIBase, repo)
	body, err := httpGet(ctx, opts, url)
	if err != nil {
		return nil, err
	}
	var wire []wireRelease
	if err := json.Unmarshal(body, &wire); err != nil {
		return nil, fmt.Errorf("解析 GitHub Release 数据失败：%w", err)
	}
	out := make([]Release, 0, len(wire))
	for _, w := range wire {
		if w.Draft {
			continue
		}
		out = append(out, w.release())
	}
	return out, nil
}

func fetchFeed(ctx context.Context, opts Options) ([]Release, error) {
	body, err := httpGet(ctx, opts, strings.TrimSpace(opts.FeedURL))
	if err != nil {
		return nil, err
	}
	trimmed := strings.TrimSpace(string(body))
	if trimmed == "" {
		return nil, errors.New("更新源返回了空内容")
	}
	// Accept a single release object, an array of releases, or
	// {"releases":[...]}.
	switch trimmed[0] {
	case '[':
		var wire []wireRelease
		if err := json.Unmarshal(body, &wire); err != nil {
			return nil, fmt.Errorf("解析更新源数据失败：%w", err)
		}
		out := make([]Release, 0, len(wire))
		for _, w := range wire {
			if !w.Draft {
				out = append(out, w.release())
			}
		}
		return out, nil
	default:
		var wrapper struct {
			Releases []wireRelease `json:"releases"`
		}
		if err := json.Unmarshal(body, &wrapper); err == nil && len(wrapper.Releases) > 0 {
			out := make([]Release, 0, len(wrapper.Releases))
			for _, w := range wrapper.Releases {
				if !w.Draft {
					out = append(out, w.release())
				}
			}
			return out, nil
		}
		var single wireRelease
		if err := json.Unmarshal(body, &single); err != nil {
			return nil, fmt.Errorf("解析更新源数据失败：%w", err)
		}
		if single.Draft {
			return nil, nil
		}
		return []Release{single.release()}, nil
	}
}

func httpGet(ctx context.Context, opts Options, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("更新地址无效：%w", err)
	}
	if scheme := strings.ToLower(req.URL.Scheme); scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("更新地址仅支持 http / https 协议，收到 %q", req.URL.Scheme)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	req.Header.Set("User-Agent", "KafkaDuo-Updater")
	if token := strings.TrimSpace(opts.Token); token != "" {
		// Never send the update token over plaintext HTTP to a remote host.
		if !strings.EqualFold(req.URL.Scheme, "https") && !isLoopbackURL(req.URL) {
			return nil, errors.New("更新 Token 只能发送到 HTTPS 更新源（本机回环地址除外）")
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := opts.Client
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second, CheckRedirect: secureRedirectPolicy}
	}
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, errors.New("检查更新超时，请稍后重试")
		}
		return nil, fmt.Errorf("无法连接更新源：%w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, fmt.Errorf("读取更新源响应失败：%w", err)
	}
	if resp.StatusCode != http.StatusOK {
		switch resp.StatusCode {
		case http.StatusNotFound:
			return nil, errors.New("未找到发布版本：仓库可能为私有仓库或尚无 Release，请在设置中填写访问 Token，或配置自定义更新源")
		case http.StatusUnauthorized:
			return nil, errors.New("更新源拒绝访问（HTTP 401）：请检查访问 Token 是否有效")
		case http.StatusForbidden:
			if resp.Header.Get("X-RateLimit-Remaining") == "0" {
				return nil, errors.New("GitHub API 触发限流（HTTP 403）：请稍后重试，或填写访问 Token 提高配额")
			}
			return nil, errors.New("更新源拒绝访问（HTTP 403）：请检查访问 Token 权限或稍后重试")
		default:
			return nil, fmt.Errorf("更新源返回异常状态：HTTP %d", resp.StatusCode)
		}
	}
	return body, nil
}

// isGitHubAPIURL reports whether u targets GitHub's API host exactly (never a
// substring match that a crafted URL such as https://evil.com/api.github.com
// could satisfy to steal the bearer token).
func isGitHubAPIURL(u *url.URL) bool {
	return u != nil && strings.EqualFold(u.Hostname(), "api.github.com")
}

// isLoopbackURL reports whether u points at localhost or a loopback literal.
func isLoopbackURL(u *url.URL) bool {
	if u == nil {
		return false
	}
	host := strings.Trim(strings.ToLower(u.Hostname()), "[]")
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// wireRelease accepts both GitHub's release JSON and KafkaDuo's compact feed
// format ({version, notes, page_url, assets:[{name,url}]}).
type wireRelease struct {
	Version     string    `json:"version"`
	TagName     string    `json:"tag_name"`
	Notes       string    `json:"notes"`
	Body        string    `json:"body"`
	PageURL     string    `json:"page_url"`
	HTMLURL     string    `json:"html_url"`
	Draft       bool      `json:"draft"`
	Prerelease  bool      `json:"prerelease"`
	PublishedAt time.Time `json:"published_at"`
	Assets      []struct {
		Name               string `json:"name"`
		URL                string `json:"url"`
		BrowserDownloadURL string `json:"browser_download_url"`
		Size               int64  `json:"size"`
		Digest             string `json:"digest"`
	} `json:"assets"`
}

func (w wireRelease) release() Release {
	rawVersion := strings.TrimSpace(w.Version)
	if rawVersion == "" {
		rawVersion = strings.TrimSpace(w.TagName)
	}
	version := rawVersion
	if v, ok := ParseVersion(rawVersion); ok {
		version = v.String()
	}
	notes := w.Notes
	if notes == "" {
		notes = w.Body
	}
	page := w.PageURL
	if page == "" {
		page = w.HTMLURL
	}
	pre := w.Prerelease
	if v, ok := ParseVersion(rawVersion); ok && len(v.Pre) > 0 {
		pre = true
	}
	rel := Release{
		Version:     version,
		TagName:     w.TagName,
		Notes:       notes,
		PageURL:     page,
		PublishedAt: w.PublishedAt,
		Prerelease:  pre,
	}
	for _, a := range w.Assets {
		// Prefer the public browser download URL: it works without a token,
		// is what mirrors expect, and avoids pointing users at the JSON API
		// asset endpoint.
		u := strings.TrimSpace(a.BrowserDownloadURL)
		rawURL := strings.TrimSpace(a.URL)
		if u == "" {
			// A GitHub asset API endpoint requires credentials and is never
			// used for downloads; only a public URL (custom feed) is accepted.
			if parsed, perr := url.Parse(rawURL); perr == nil && isGitHubAPIURL(parsed) {
				continue
			}
			u = rawURL
		}
		if strings.TrimSpace(a.Name) == "" || u == "" {
			continue
		}
		rel.Assets = append(rel.Assets, Asset{Name: a.Name, URL: u, Size: a.Size, Digest: strings.TrimSpace(a.Digest)})
	}
	return rel
}

// Version is a parsed semantic version.
type Version struct {
	Major, Minor, Patch int
	Pre                 []string
	Raw                 string
}

// String renders the normalized version without a leading "v".
func (v Version) String() string {
	s := fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
	if len(v.Pre) > 0 {
		s += "-" + strings.Join(v.Pre, ".")
	}
	return s
}

// ParseVersion parses versions like "0.1.1", "v1.2.3", "1.3.0-beta.2" or
// "1.0.0+build.5".
func ParseVersion(raw string) (Version, bool) {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "v")
	s = strings.TrimPrefix(s, "V")
	if i := strings.IndexByte(s, '+'); i >= 0 {
		s = s[:i]
	}
	if s == "" {
		return Version{}, false
	}
	core := s
	pre := ""
	if i := strings.IndexByte(s, '-'); i >= 0 {
		core, pre = s[:i], s[i+1:]
	}
	parts := strings.Split(core, ".")
	if len(parts) == 0 || len(parts) > 3 {
		return Version{}, false
	}
	nums := [3]int{}
	for i, p := range parts {
		if p == "" {
			return Version{}, false
		}
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return Version{}, false
		}
		nums[i] = n
	}
	v := Version{Major: nums[0], Minor: nums[1], Patch: nums[2], Raw: s}
	if pre != "" {
		v.Pre = strings.Split(pre, ".")
	}
	return v, true
}

// CompareVersions compares two semantic versions: negative when a < b, zero
// when equal and positive when a > b. Unparseable versions compare as older.
func CompareVersions(a, b string) int {
	va, oka := ParseVersion(a)
	vb, okb := ParseVersion(b)
	if !oka && !okb {
		return 0
	}
	if !oka {
		return -1
	}
	if !okb {
		return 1
	}
	return compareParsed(va, vb)
}

func compareParsed(a, b Version) int {
	if c := cmpInt(a.Major, b.Major); c != 0 {
		return c
	}
	if c := cmpInt(a.Minor, b.Minor); c != 0 {
		return c
	}
	if c := cmpInt(a.Patch, b.Patch); c != 0 {
		return c
	}
	// A release has higher precedence than a prerelease of the same core.
	if len(a.Pre) == 0 && len(b.Pre) == 0 {
		return 0
	}
	if len(a.Pre) == 0 {
		return 1
	}
	if len(b.Pre) == 0 {
		return -1
	}
	for i := 0; i < len(a.Pre) && i < len(b.Pre); i++ {
		x, y := a.Pre[i], b.Pre[i]
		xn, xerr := strconv.Atoi(x)
		yn, yerr := strconv.Atoi(y)
		switch {
		case xerr == nil && yerr == nil:
			if c := cmpInt(xn, yn); c != 0 {
				return c
			}
		case xerr == nil:
			// Numeric identifiers have lower precedence than alphanumeric.
			return -1
		case yerr == nil:
			return 1
		default:
			if x != y {
				if x < y {
					return -1
				}
				return 1
			}
		}
	}
	return cmpInt(len(a.Pre), len(b.Pre))
}

func cmpInt(a, b int) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// assetPlatformMatches reports whether an asset filename names the platform
// for goos. Current release artifacts use macos / windows / linux; legacy
// macOS artifacts named darwin remain accepted so older releases stay
// updatable.
func assetPlatformMatches(name, goos string) bool {
	name = strings.ToLower(name)
	switch goos {
	case "darwin":
		return strings.Contains(name, "macos") || strings.Contains(name, "darwin") || strings.Contains(name, "osx")
	default:
		return strings.Contains(name, strings.ToLower(goos))
	}
}

// isRawBinaryAsset reports whether name is a single-file executable release
// asset for goos/goarch (rather than an archive or installer package). The
// release pipeline publishes standalone binaries such as
// kafkaduo-0.1.9-linux-amd64, kafkaduo-0.1.9-windows-amd64.exe and
// kafkaduo-0.1.9-macos-arm64.
func isRawBinaryAsset(name, goos, goarch string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" || strings.Contains(name, "sha256") || strings.Contains(name, "checksum") {
		return false
	}
	for _, suffix := range []string{".zip", ".dmg", ".tar.gz", ".deb", ".rpm", ".msi"} {
		if strings.HasSuffix(name, suffix) {
			return false
		}
	}
	if strings.Contains(name, "setup") || strings.Contains(name, "installer") {
		return false
	}
	if goos == "windows" {
		if !strings.HasSuffix(name, ".exe") {
			return false
		}
	} else if strings.HasSuffix(name, ".exe") {
		return false
	}
	if !assetPlatformMatches(name, goos) {
		return false
	}
	switch goarch {
	case "arm64":
		return strings.Contains(name, "arm64")
	case "amd64":
		return strings.Contains(name, "amd64") || strings.Contains(name, "x64")
	default:
		return false
	}
}

// PickAsset selects the best installer asset for the given platform. It
// returns nil when no asset matches.
func PickAsset(assets []Asset, goos, goarch string) *Asset {
	if len(assets) == 0 {
		return nil
	}
	lower := make([]string, len(assets))
	for i, a := range assets {
		lower[i] = strings.ToLower(a.Name)
	}
	pick := func(match func(i int, name string) int) *Asset {
		best := -1
		bestScore := 0
		for i, name := range lower {
			score := match(i, name)
			if score > bestScore {
				best, bestScore = i, score
			}
		}
		if best < 0 {
			return nil
		}
		a := assets[best]
		return &a
	}
	switch goos {
	case "windows":
		return pick(func(_ int, name string) int {
			switch {
			case strings.Contains(name, "setup") && strings.HasSuffix(name, ".exe"):
				return 4
			case strings.HasSuffix(name, ".exe"):
				return 3
			case strings.HasSuffix(name, ".msi"):
				return 2
			}
			return 0
		})
	case "darwin":
		wantArm := goarch == "arm64"
		return pick(func(i int, name string) int {
			if isRawBinaryAsset(assets[i].Name, goos, goarch) {
				return 1
			}
			if !strings.HasSuffix(name, ".dmg") {
				return 0
			}
			hasArm := strings.Contains(name, "arm64")
			if wantArm {
				if hasArm {
					return 3
				}
				// A dmg without an arch suffix is typically universal.
				if !strings.Contains(name, "x64") && !strings.Contains(name, "amd64") {
					return 2
				}
				return 1
			}
			if hasArm {
				return 1
			}
			if strings.Contains(name, "x64") || strings.Contains(name, "amd64") {
				return 3
			}
			return 2
		})
	case "linux":
		return pick(func(i int, name string) int {
			switch {
			case strings.HasSuffix(name, ".deb"):
				return 4
			case strings.HasSuffix(name, ".appimage"):
				return 3
			case strings.HasSuffix(name, ".tar.gz"):
				return 2
			case strings.HasSuffix(name, ".rpm"):
				return 1
			case isRawBinaryAsset(assets[i].Name, goos, goarch):
				return 1
			}
			return 0
		})
	default:
		return nil
	}
}

// PickUpdateAsset selects the artifact that the in-app self-updater should
// download and install. Current release artifacts publish an installer
// package alongside the portable package and standalone binary, so the
// updater prefers the installer first: the .dmg on macOS, the setup .exe on
// Windows and the self-installable portable .tar.gz on Linux. Portable zips
// and standalone binaries remain as fallbacks for older or partial releases.
func PickUpdateAsset(assets []Asset, goos, goarch string) *Asset {
	if len(assets) == 0 {
		return nil
	}
	pick := func(match func(i int, name string) int) *Asset {
		best, bestScore := -1, 0
		for i, a := range assets {
			name := strings.ToLower(a.Name)
			if score := match(i, name); score > bestScore {
				best, bestScore = i, score
			}
		}
		if best < 0 {
			return nil
		}
		a := assets[best]
		return &a
	}
	archMatch := func(name string) int {
		switch goarch {
		case "arm64":
			if strings.Contains(name, "arm64") {
				return 2
			}
		case "amd64":
			if strings.Contains(name, "amd64") || strings.Contains(name, "x64") {
				return 2
			}
		}
		return 0
	}
	switch goos {
	case "darwin":
		// Current macOS releases publish kafkaduo-<ver>-macos-<arch>.dmg as
		// the installer; older releases used kafkaduo-<ver>-<arch>.dmg or a
		// universal kafkaduo-<ver>.dmg. Prefer the arch-matching installer,
		// then a universal dmg, before falling back to the portable zip.
		wantArm := goarch == "arm64"
		if a := pick(func(_ int, name string) int {
			if !strings.HasSuffix(name, ".dmg") {
				return 0
			}
			hasArm := strings.Contains(name, "arm64")
			hasIntel := strings.Contains(name, "amd64") || strings.Contains(name, "x64")
			if wantArm {
				switch {
				case hasArm:
					return 5
				case !hasIntel:
					return 3
				}
				return 0
			}
			switch {
			case hasArm:
				return 0
			case hasIntel:
				return 5
			default:
				return 3
			}
		}); a != nil {
			return a
		}
		if a := pick(func(_ int, name string) int {
			if !strings.HasSuffix(name, ".zip") {
				return 0
			}
			if s := archMatch(name); s > 0 {
				return 3 + s
			}
			if !strings.Contains(name, "arm64") && !strings.Contains(name, "amd64") && !strings.Contains(name, "x64") {
				return 2
			}
			return 0
		}); a != nil {
			return a
		}
		if a := pick(func(i int, _ string) int {
			if isRawBinaryAsset(assets[i].Name, goos, goarch) {
				return 1
			}
			return 0
		}); a != nil {
			return a
		}
		return PickAsset(assets, goos, goarch)
	case "windows":
		if a := pick(func(i int, name string) int {
			switch {
			case strings.HasSuffix(name, ".exe") && (strings.Contains(name, "setup") || strings.Contains(name, "installer")):
				if s := archMatch(name); s > 0 {
					return 10
				}
				return 9
			case strings.HasSuffix(name, "-portable.zip"):
				if s := archMatch(name); s > 0 {
					return 6
				}
				return 3
			case strings.HasSuffix(name, ".zip"):
				if s := archMatch(name); s > 0 {
					return 5
				}
				return 2
			case isRawBinaryAsset(assets[i].Name, goos, goarch):
				return 1
			case strings.HasSuffix(name, ".exe"):
				return 1
			}
			return 0
		}); a != nil {
			return a
		}
		return nil
	case "linux":
		// Linux packages (.deb/.rpm) need a system package manager, so the
		// in-app updater uses the portable tarball that can replace the
		// running installation in place; raw binary is the final fallback.
		if a := pick(func(i int, name string) int {
			switch {
			case strings.HasSuffix(name, ".tar.gz"):
				return 4
			case isRawBinaryAsset(assets[i].Name, goos, goarch):
				return 1
			}
			return 0
		}); a != nil {
			return a
		}
		return nil
	default:
		return nil
	}
}
