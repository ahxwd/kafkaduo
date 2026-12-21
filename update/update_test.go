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
	"strings"
	"testing"
)

func TestCompareVersions(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"0.1.0", "0.1.0", 0},
		{"v0.1.0", "0.1.0", 0},
		{"0.2.0", "0.1.9", 1},
		{"0.1.10", "0.1.9", 1},
		{"1.0.0", "0.9.9", 1},
		{"0.1.0", "0.1.1", -1},
		{"1.0.0-beta.1", "1.0.0", -1},
		{"1.0.0", "1.0.0-rc.1", 1},
		{"1.0.0-beta.2", "1.0.0-beta.10", -1},
		{"1.0.0-beta.1", "1.0.0-alpha.9", 1},
		{"1.0.0-1", "1.0.0-alpha", -1},
		{"1.0.0+build.5", "1.0.0", 0},
		{"not-a-version", "0.1.0", -1},
		{"0.1.0", "bogus", 1},
	}
	for _, tc := range cases {
		got := CompareVersions(tc.a, tc.b)
		if (got < 0) != (tc.want < 0) || (got > 0) != (tc.want > 0) {
			t.Errorf("CompareVersions(%q, %q) = %d, want sign %d", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestParseVersion(t *testing.T) {
	v, ok := ParseVersion("v1.2.3-beta.4+meta")
	if !ok {
		t.Fatal("ParseVersion failed")
	}
	if v.Major != 1 || v.Minor != 2 || v.Patch != 3 || v.String() != "1.2.3-beta.4" {
		t.Errorf("parsed = %+v (%s)", v, v.String())
	}
	if _, ok := ParseVersion("abc"); ok {
		t.Error("expected parse failure")
	}
}

func TestCheckGitHub(t *testing.T) {
	var gotPath, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[
			{"tag_name":"v0.1.0","body":"old","html_url":"https://github.com/ahxwd/kafkaduo/releases/tag/v0.1.0","assets":[]},
			{"tag_name":"v0.2.0","body":"new notes","html_url":"https://github.com/ahxwd/kafkaduo/releases/tag/v0.2.0","published_at":"2026-12-17T00:00:00Z","assets":[
				{"name":"KafkaDuo-Setup-0.2.0.exe","browser_download_url":"https://example.com/setup.exe","size":100},
				{"name":"kafkaduo-0.2.0.dmg","browser_download_url":"https://example.com/app.dmg"}
			]},
			{"tag_name":"v0.3.0-beta.1","prerelease":true,"body":"beta","assets":[]},
			{"tag_name":"v0.9.0","draft":true,"body":"draft","assets":[]}
		]`))
	}))
	defer srv.Close()

	// GitHub API shape: drafts are ignored, prereleases only on the
	// prerelease channel and the newest stable wins.
	oldBase := githubAPIBase
	githubAPIBase = srv.URL
	t.Cleanup(func() { githubAPIBase = oldBase })
	rel, err := Check(context.Background(), Options{CurrentVersion: "0.1.0", Channel: ChannelStable, Token: "ghp_x"})
	if err != nil {
		t.Fatalf("Check error: %v", err)
	}
	if rel == nil || rel.Version != "0.2.0" || rel.Notes != "new notes" {
		t.Fatalf("github release = %+v", rel)
	}
	if !strings.HasSuffix(gotPath, "/repos/ahxwd/kafkaduo/releases") || gotAuth != "Bearer ghp_x" {
		t.Errorf("request path=%q auth=%q", gotPath, gotAuth)
	}
	if a := PickAsset(rel.Assets, "darwin", "arm64"); a == nil || a.Name != "kafkaduo-0.2.0.dmg" {
		t.Errorf("picked asset = %+v", a)
	}
	rel, err = Check(context.Background(), Options{CurrentVersion: "0.1.0", Channel: ChannelPrerelease})
	if err != nil || rel == nil || rel.Version != "0.3.0-beta.1" {
		t.Fatalf("github prerelease = %+v, err %v", rel, err)
	}

	// Point the GitHub request at the test server by swapping the base URL
	// through a custom client transport is overkill; exercise fetchGitHub's
	// parsing via the custom feed path and the GitHub URL separately.
	feedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"version":"0.2.0","notes":"new notes","page_url":"https://example.com/release","assets":[{"name":"kafkaduo-0.2.0.dmg","url":"https://example.com/app.dmg"}]}`))
	}))
	defer feedSrv.Close()

	rel, err = Check(context.Background(), Options{
		CurrentVersion: "0.1.0",
		Channel:        ChannelStable,
		FeedURL:        feedSrv.URL,
	})
	if err != nil {
		t.Fatalf("Check error: %v", err)
	}
	if rel == nil || rel.Version != "0.2.0" || rel.Notes != "new notes" || rel.PageURL != "https://example.com/release" {
		t.Fatalf("release = %+v", rel)
	}
	if len(rel.Assets) != 1 || rel.Assets[0].URL != "https://example.com/app.dmg" {
		t.Errorf("assets = %+v", rel.Assets)
	}

	// Up to date: no release returned.
	rel, err = Check(context.Background(), Options{CurrentVersion: "0.2.0", FeedURL: feedSrv.URL})
	if err != nil || rel != nil {
		t.Errorf("up-to-date check = %+v, err %v", rel, err)
	}

	// Token is forwarded.
	authSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"version":"0.3.0","notes":"private","assets":[]}`))
	}))
	defer authSrv.Close()
	rel, err = Check(context.Background(), Options{CurrentVersion: "0.1.0", FeedURL: authSrv.URL, Token: "tok"})
	if err != nil || rel == nil || rel.Version != "0.3.0" {
		t.Errorf("token check = %+v, err %v", rel, err)
	}
	if _, err := Check(context.Background(), Options{CurrentVersion: "0.1.0", FeedURL: authSrv.URL}); err == nil || !strings.Contains(err.Error(), "401") {
		t.Errorf("expected 401 error, got %v", err)
	}

	// 404 gets a friendly hint.
	notFound := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer notFound.Close()
	if _, err := Check(context.Background(), Options{CurrentVersion: "0.1.0", FeedURL: notFound.URL}); err == nil || !strings.Contains(err.Error(), "Token") {
		t.Errorf("expected friendly 404 error, got %v", err)
	}
}

func TestCheckChannels(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"releases":[
			{"version":"0.2.0","notes":"stable","prerelease":false},
			{"version":"0.3.0-beta.1","notes":"beta","prerelease":true}
		]}`))
	}))
	defer srv.Close()

	rel, err := Check(context.Background(), Options{CurrentVersion: "0.1.0", Channel: ChannelStable, FeedURL: srv.URL})
	if err != nil || rel == nil || rel.Version != "0.2.0" {
		t.Fatalf("stable = %+v, err %v", rel, err)
	}
	rel, err = Check(context.Background(), Options{CurrentVersion: "0.1.0", Channel: ChannelPrerelease, FeedURL: srv.URL})
	if err != nil || rel == nil || rel.Version != "0.3.0-beta.1" || !rel.Prerelease {
		t.Fatalf("prerelease = %+v, err %v", rel, err)
	}
}

func TestPickAsset(t *testing.T) {
	assets := []Asset{
		{Name: "kafkaduo-0.2.0-arm64.dmg", URL: "arm"},
		{Name: "kafkaduo-0.2.0.dmg", URL: "universal"},
		{Name: "KafkaDuo.exe", URL: "win"},
		{Name: "kafkaduo_0.2.0_amd64.deb", URL: "deb"},
		{Name: "kafkaduo-0.2.0-linux-amd64.tar.gz", URL: "tar"},
	}
	if a := PickAsset(assets, "darwin", "arm64"); a == nil || a.URL != "arm" {
		t.Errorf("darwin/arm64 = %+v", a)
	}
	if a := PickAsset(assets, "darwin", "amd64"); a == nil || a.URL != "universal" {
		t.Errorf("darwin/amd64 = %+v", a)
	}
	if a := PickAsset(assets, "windows", "amd64"); a == nil || a.URL != "win" {
		t.Errorf("windows = %+v", a)
	}
	if a := PickAsset(assets, "linux", "amd64"); a == nil || a.URL != "deb" {
		t.Errorf("linux = %+v", a)
	}
	if a := PickAsset(assets, "plan9", "amd64"); a != nil {
		t.Errorf("plan9 = %+v", a)
	}
	if a := PickAsset(nil, "linux", "amd64"); a != nil {
		t.Errorf("empty = %+v", a)
	}
}
