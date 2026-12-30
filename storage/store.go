// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

// Package storage persists connection profiles and preferences locally with
// atomic writes and keeps SASL passwords in a separate 0600 file.
package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mygo-kafkatool/kafka"
)

const (
	fileVersion     = 1
	connectionsName = "connections.json"
	credentialsName = "credentials.json"
	prefsName       = "preferences.json"
)

// Preferences holds app-level settings that survive restarts.
type Preferences struct {
	ActiveProfileID  string  `json:"active_profile_id,omitempty"`
	SidebarWidth     float32 `json:"sidebar_width,omitempty"`
	SidebarCollapsed bool    `json:"sidebar_collapsed,omitempty"`
	// SidebarPosition places the sidebar on the "left" (default) or "right".
	SidebarPosition string `json:"sidebar_position,omitempty"`
	// FontScale multiplies interface text sizes (1 = design size).
	FontScale float64 `json:"font_scale,omitempty"`
	// FontFamily selects the UI font: "system" (default), "sans", "serif"
	// or "mono".
	FontFamily string `json:"font_family,omitempty"`
	// AppIcon selects the application icon variant: "default", "dark",
	// "light", "mono" or "custom" (a user image saved in the config dir).
	AppIcon string `json:"app_icon,omitempty"`
	// Zoom scales the whole interface (1 = 100%).
	Zoom float64 `json:"zoom,omitempty"`
	// WindowOpacity is the window opacity between 0.5 and 1 (1 = opaque).
	WindowOpacity float64 `json:"window_opacity,omitempty"`
	// BackgroundImage enables the custom window background image saved in
	// the config directory (background_image).
	BackgroundImage bool              `json:"background_image,omitempty"`
	Theme           string            `json:"theme,omitempty"` // "system" | "light" | "dark"
	LastTopic       map[string]string `json:"last_topic,omitempty"`
	LastTab         string            `json:"last_tab,omitempty"`

	// Message browsing defaults applied to newly opened Topic tabs.
	DefaultFetchLimit   int    `json:"default_fetch_limit,omitempty"`
	DefaultFetchStart   string `json:"default_fetch_start,omitempty"` // "latest" | "earliest"
	DefaultFilterMode   string `json:"default_filter_mode,omitempty"` // "keyword" | "regex"
	DefaultDecodeMode   string `json:"default_decode_mode,omitempty"` // "text" | "json" | "hex" | "base64" | "xml"
	HideDetailByDefault bool   `json:"hide_detail_by_default,omitempty"`
	// MessageTimeMode controls how message timestamps are rendered:
	// "local" (default, local time), "utc" or "raw" (Unix milliseconds).
	MessageTimeMode string `json:"message_time_mode,omitempty"`
	// TimeZone selects an IANA time zone used to render message timestamps
	// when MessageTimeMode is "local". Empty follows the system local zone.
	TimeZone string `json:"time_zone,omitempty"`
	// MonitorWindowMinutes controls the look-back window of the in-memory
	// consumer-group Lag/TPS heartbeat charts: 5 (default), 10 or 30.
	MonitorWindowMinutes int `json:"monitor_window_minutes,omitempty"`
	// LagSnapshotKeep is how many saved lag snapshots are retained per
	// consumer group (default 5, max 50).
	LagSnapshotKeep int `json:"lag_snapshot_keep,omitempty"`
	// ConnectionFolders lists user-created sidebar folders. Connections are
	// assigned to a folder through ClusterProfile.Folder.
	ConnectionFolders []string `json:"connection_folders,omitempty"`
	// PinnedMessageColumns maps "<profileID>|<topic>" to the extra columns
	// pinned in that Topic's message table (headers or JSON fields).
	PinnedMessageColumns map[string][]kafka.MessageColumn `json:"pinned_message_columns,omitempty"`
	// ConnectivityReports caches the last Test connectivity result per
	// connection profile so its single-line summary survives reopening the
	// connection dialog and app restarts.
	ConnectivityReports map[string]kafka.ConnectivityReport `json:"connectivity_reports,omitempty"`
	// SidebarSort orders folders and connections in the sidebar:
	// "default" (saved order), "name-asc", "name-desc" or
	// "connected-first" (online connections listed before offline ones).
	SidebarSort string `json:"sidebar_sort,omitempty"`

	// HideInternalTopics hides internal topics (such as __consumer_offsets)
	// from the sidebar topic list when enabled.
	HideInternalTopics bool `json:"hide_internal_topics,omitempty"`
	// MaxTopicTabs is how many Topic detail tabs may stay open per
	// connection (default 5, range 1–10). Opening another evicts the oldest
	// inactive Topic tab of that connection.
	MaxTopicTabs int `json:"max_topic_tabs,omitempty"`
	// Topic creation dialog defaults.
	DefaultTopicPartitions    int `json:"default_topic_partitions,omitempty"`
	DefaultTopicReplicas      int `json:"default_topic_replicas,omitempty"`
	DefaultTopicRetentionHour int `json:"default_topic_retention_hours,omitempty"`
	// DefaultTopicCompression, DefaultTopicCleanupPolicy and
	// DefaultTopicMinInsyncReplicas prefill the create-topic dialog. Empty /
	// zero means "fall back to the cluster default" (the config is omitted).
	DefaultTopicCompression       string `json:"default_topic_compression,omitempty"`
	DefaultTopicCleanupPolicy     string `json:"default_topic_cleanup_policy,omitempty"`
	DefaultTopicMinInsyncReplicas int    `json:"default_topic_min_insync_replicas,omitempty"`
	// LagWarnThreshold highlights consumer-group lag at or above this value
	// (default 1, meaning any positive lag is highlighted).
	LagWarnThreshold int64 `json:"lag_warn_threshold,omitempty"`
	// LagMonitorThreshold is the total-lag monitoring threshold shown on the
	// consumer group detail page. Zero follows LagWarnThreshold.
	LagMonitorThreshold int64 `json:"lag_monitor_threshold,omitempty"`

	// Language selects the UI language: "system" (follow OS), "zh-CN"
	// (default) or "en-US".
	Language string `json:"language,omitempty"`

	// Online updates. AutoCheckUpdates defaults to false when unset: the
	// app does not contact the update feed on startup unless enabled.
	AutoCheckUpdates *bool  `json:"auto_check_updates,omitempty"`
	UpdateChannel    string `json:"update_channel,omitempty"` // "stable" | "prerelease"
	UpdateFeedURL    string `json:"update_feed_url,omitempty"`
	// UpdateMirror is an optional download mirror for release assets (for
	// example "https://gh-proxy.com/" or "https://mirror.example.com/{url}")
	// used by the in-app updater. Empty downloads directly from GitHub.
	UpdateMirror string `json:"update_mirror,omitempty"`

	// MetricsURL is an optional Prometheus-format metrics endpoint used by the
	// cluster overview for CPU / memory / disk IO. It may contain {host} or
	// {broker} placeholders to scrape each broker individually.
	MetricsURL string `json:"metrics_url,omitempty"`

	// DebugMode collects runtime diagnostics into <config dir>/debug.log so
	// issues can be reproduced and shared for troubleshooting.
	DebugMode bool `json:"debug_mode,omitempty"`
	// LogRetentionDays is how many days compressed debug log archives are
	// kept (default 7, range 1–90).
	LogRetentionDays int `json:"log_retention_days,omitempty"`

	// AutoConnect controls whether the last active profile is connected
	// automatically when the app opens. It is off by default: the user
	// explicitly clicks “连接” to open a session.
	AutoConnect bool `json:"auto_connect,omitempty"`

	// Automatic backups. BackupAuto defaults to true when unset; the interval
	// is measured in hours (default 24 = daily) and BackupKeep is how many
	// backup files are retained (default 7).
	BackupAuto          *bool `json:"backup_auto,omitempty"`
	BackupIntervalHours int   `json:"backup_interval_hours,omitempty"`
	BackupKeep          int   `json:"backup_keep,omitempty"`

	// AutoLockMinutes locks the app after this many minutes without pointer
	// or keyboard activity (0 disables automatic locking). Automatic locking
	// only applies when an app lock password is configured.
	AutoLockMinutes int `json:"auto_lock_minutes,omitempty"`
	// BiometricUnlock allows Touch ID (macOS) or Windows Hello (Windows) to
	// unlock the app lock screen. It defaults to true when unset.
	BiometricUnlock *bool `json:"biometric_unlock,omitempty"`
}

// Backup defaults.
const (
	DefaultBackupIntervalHours = 24
	DefaultBackupKeep          = 7
	MaxBackupIntervalHours     = 24 * 30
	MaxBackupKeep              = 100
)

// DefaultFetchLimit is used when no preference (or an invalid one) is stored.
const DefaultFetchLimit = 100

// MaxFetchLimit mirrors the preview / scan cap enforced by the protocol and
// state layers.
const MaxFetchLimit = kafka.MaxFetchLimit

// EffectiveFetchLimit clamps the configured default fetch limit.
func (p Preferences) EffectiveFetchLimit() int {
	switch {
	case p.DefaultFetchLimit < 1:
		return DefaultFetchLimit
	case p.DefaultFetchLimit > MaxFetchLimit:
		return MaxFetchLimit
	default:
		return p.DefaultFetchLimit
	}
}

// Topic tab limit defaults and bounds.
const (
	DefaultMaxTopicTabs = 5
	MinMaxTopicTabs     = 1
	MaxMaxTopicTabs     = 10
)

// EffectiveMaxTopicTabs clamps how many Topic tabs stay open per connection.
func (p Preferences) EffectiveMaxTopicTabs() int {
	switch {
	case p.MaxTopicTabs < MinMaxTopicTabs:
		return DefaultMaxTopicTabs
	case p.MaxTopicTabs > MaxMaxTopicTabs:
		return MaxMaxTopicTabs
	default:
		return p.MaxTopicTabs
	}
}

// EffectiveFetchStart returns "latest" or "earliest".
func (p Preferences) EffectiveFetchStart() string {
	if p.DefaultFetchStart == string(kafka.StartEarliest) {
		return string(kafka.StartEarliest)
	}
	return string(kafka.StartLatest)
}

// EffectiveFilterMode returns "keyword" or "regex".
func (p Preferences) EffectiveFilterMode() string {
	if p.DefaultFilterMode == "regex" {
		return "regex"
	}
	return "keyword"
}

// EffectiveDecodeMode returns one of text/json/hex/base64/xml/auto.
func (p Preferences) EffectiveDecodeMode() string {
	switch p.DefaultDecodeMode {
	case "json", "hex", "base64", "xml", "auto":
		return p.DefaultDecodeMode
	default:
		return "text"
	}
}

// TimeZoneOption describes one selectable time zone.
type TimeZoneOption struct {
	// Value is the IANA zone name; empty means follow the system zone.
	Value string
	// Label is the human readable region/city label.
	Label string
}

// TimeZoneOptions lists the selectable time zones across common countries
// and regions. The first entry follows the system local zone.
func TimeZoneOptions() []TimeZoneOption {
	return []TimeZoneOption{
		{Value: "", Label: "跟随系统（本地时区）"},
		{Value: "UTC", Label: "UTC · 协调世界时"},
		{Value: "Asia/Shanghai", Label: "中国 · 北京 (UTC+8)"},
		{Value: "Asia/Hong_Kong", Label: "中国香港 (UTC+8)"},
		{Value: "Asia/Taipei", Label: "中国台湾 · 台北 (UTC+8)"},
		{Value: "Asia/Tokyo", Label: "日本 · 东京 (UTC+9)"},
		{Value: "Asia/Seoul", Label: "韩国 · 首尔 (UTC+9)"},
		{Value: "Asia/Singapore", Label: "新加坡 (UTC+8)"},
		{Value: "Asia/Bangkok", Label: "泰国 · 曼谷 (UTC+7)"},
		{Value: "Asia/Jakarta", Label: "印度尼西亚 · 雅加达 (UTC+7)"},
		{Value: "Asia/Kolkata", Label: "印度 · 加尔各答 (UTC+5:30)"},
		{Value: "Asia/Dubai", Label: "阿联酋 · 迪拜 (UTC+4)"},
		{Value: "Asia/Riyadh", Label: "沙特阿拉伯 · 利雅得 (UTC+3)"},
		{Value: "Europe/Istanbul", Label: "土耳其 · 伊斯坦布尔 (UTC+3)"},
		{Value: "Europe/Moscow", Label: "俄罗斯 · 莫斯科 (UTC+3)"},
		{Value: "Europe/Berlin", Label: "德国 · 柏林 (UTC+1/+2)"},
		{Value: "Europe/Paris", Label: "法国 · 巴黎 (UTC+1/+2)"},
		{Value: "Europe/Amsterdam", Label: "荷兰 · 阿姆斯特丹 (UTC+1/+2)"},
		{Value: "Europe/Madrid", Label: "西班牙 · 马德里 (UTC+1/+2)"},
		{Value: "Europe/Stockholm", Label: "瑞典 · 斯德哥尔摩 (UTC+1/+2)"},
		{Value: "Europe/London", Label: "英国 · 伦敦 (UTC+0/+1)"},
		{Value: "Africa/Cairo", Label: "埃及 · 开罗 (UTC+2)"},
		{Value: "Africa/Johannesburg", Label: "南非 · 约翰内斯堡 (UTC+2)"},
		{Value: "America/New_York", Label: "美国 · 纽约 (UTC-5/-4)"},
		{Value: "America/Chicago", Label: "美国 · 芝加哥 (UTC-6/-5)"},
		{Value: "America/Denver", Label: "美国 · 丹佛 (UTC-7/-6)"},
		{Value: "America/Los_Angeles", Label: "美国 · 洛杉矶 (UTC-8/-7)"},
		{Value: "America/Toronto", Label: "加拿大 · 多伦多 (UTC-5/-4)"},
		{Value: "America/Mexico_City", Label: "墨西哥 · 墨西哥城 (UTC-6/-5)"},
		{Value: "America/Sao_Paulo", Label: "巴西 · 圣保罗 (UTC-3)"},
		{Value: "America/Argentina/Buenos_Aires", Label: "阿根廷 · 布宜诺斯艾利斯 (UTC-3)"},
		{Value: "Australia/Sydney", Label: "澳大利亚 · 悉尼 (UTC+10/+11)"},
		{Value: "Pacific/Auckland", Label: "新西兰 · 奥克兰 (UTC+12/+13)"},
	}
}

// EffectiveTimeZone returns the validated IANA time zone name, or "" to
// follow the system local zone.
func (p Preferences) EffectiveTimeZone() string {
	tz := strings.TrimSpace(p.TimeZone)
	if tz == "" {
		return ""
	}
	for _, opt := range TimeZoneOptions() {
		if opt.Value == tz {
			return tz
		}
	}
	return ""
}

// MonitorWindowOptions lists the supported heartbeat look-back windows.
var MonitorWindowOptions = []int{5, 10, 30}

// DefaultMonitorWindowMinutes is the default heartbeat look-back window.
const DefaultMonitorWindowMinutes = 5

// EffectiveMonitorWindowMinutes returns 5, 10 or 30.
func (p Preferences) EffectiveMonitorWindowMinutes() int {
	for _, n := range MonitorWindowOptions {
		if p.MonitorWindowMinutes == n {
			return n
		}
	}
	return DefaultMonitorWindowMinutes
}

// Lag snapshot retention defaults and bounds.
const (
	DefaultLagSnapshotKeep = 5
	MaxLagSnapshotKeep     = 50
)

// EffectiveLagSnapshotKeep clamps how many lag snapshots are kept per group.
func (p Preferences) EffectiveLagSnapshotKeep() int {
	switch {
	case p.LagSnapshotKeep < 1:
		return DefaultLagSnapshotKeep
	case p.LagSnapshotKeep > MaxLagSnapshotKeep:
		return MaxLagSnapshotKeep
	default:
		return p.LagSnapshotKeep
	}
}

// Supported UI languages.
const (
	LanguageChinese = "zh-CN"
	LanguageEnglish = "en-US"
	// LanguageSystem follows the operating system's preferred language.
	LanguageSystem = "system"
)

// Display preference defaults and bounds.
const (
	DefaultSidebarPosition = "left"
	DefaultFontScale       = 1.0
	MinFontScale           = 0.8
	MaxFontScale           = 1.4
	DefaultZoom            = 1.0
	MinZoom                = 0.7
	MaxZoom                = 1.6
	DefaultWindowOpacity   = 1.0
	MinWindowOpacity       = 0.5
)

// EffectiveSidebarPosition returns "left" or "right".
func (p Preferences) EffectiveSidebarPosition() string {
	if p.SidebarPosition == "right" {
		return "right"
	}
	return DefaultSidebarPosition
}

// Supported sidebar sort modes.
const (
	SidebarSortDefault        = "default"
	SidebarSortNameAsc        = "name-asc"
	SidebarSortNameDesc       = "name-desc"
	SidebarSortConnectedFirst = "connected-first"
)

// EffectiveSidebarSort returns the validated sidebar sort mode; unknown
// values fall back to the saved order ("default").
func (p Preferences) EffectiveSidebarSort() string {
	switch p.SidebarSort {
	case SidebarSortNameAsc, SidebarSortNameDesc, SidebarSortConnectedFirst:
		return p.SidebarSort
	default:
		return SidebarSortDefault
	}
}

// EffectiveFontScale clamps the text scale multiplier.
func (p Preferences) EffectiveFontScale() float64 {
	switch {
	case p.FontScale <= 0:
		return DefaultFontScale
	case p.FontScale < MinFontScale:
		return MinFontScale
	case p.FontScale > MaxFontScale:
		return MaxFontScale
	default:
		return p.FontScale
	}
}

// EffectiveZoom clamps the interface zoom factor.
func (p Preferences) EffectiveZoom() float64 {
	switch {
	case p.Zoom <= 0:
		return DefaultZoom
	case p.Zoom < MinZoom:
		return MinZoom
	case p.Zoom > MaxZoom:
		return MaxZoom
	default:
		return p.Zoom
	}
}

// EffectiveWindowOpacity clamps the window opacity.
func (p Preferences) EffectiveWindowOpacity() float64 {
	switch {
	case p.WindowOpacity <= 0:
		return DefaultWindowOpacity
	case p.WindowOpacity < MinWindowOpacity:
		return MinWindowOpacity
	case p.WindowOpacity > 1:
		return 1
	default:
		return p.WindowOpacity
	}
}

// Log archive retention defaults and bounds.
const (
	DefaultLogRetentionDays = 7
	MinLogRetentionDays     = 1
	MaxLogRetentionDays     = 90
)

// EffectiveLogRetentionDays clamps the debug log archive retention period.
func (p Preferences) EffectiveLogRetentionDays() int {
	switch {
	case p.LogRetentionDays <= 0:
		return DefaultLogRetentionDays
	case p.LogRetentionDays < MinLogRetentionDays:
		return MinLogRetentionDays
	case p.LogRetentionDays > MaxLogRetentionDays:
		return MaxLogRetentionDays
	default:
		return p.LogRetentionDays
	}
}

// Defaults for topic creation and lag highlighting.
const (
	DefaultTopicPartitions     = 3
	DefaultTopicReplicas       = 1
	DefaultTopicRetentionHours = 168 // 7 days
	MaxTopicRetentionHours     = 24 * 365 * 10
	DefaultLagWarnThreshold    = 1
	DefaultLagMonitorThreshold = 1
)

// EffectiveMessageTimeMode returns "local", "utc" or "raw".
func (p Preferences) EffectiveMessageTimeMode() string {
	switch p.MessageTimeMode {
	case "utc", "raw":
		return p.MessageTimeMode
	default:
		return "local"
	}
}

// EffectiveDefaultTopicPartitions clamps the default partition count used by
// the create-topic dialog.
func (p Preferences) EffectiveDefaultTopicPartitions() int {
	switch {
	case p.DefaultTopicPartitions < 1:
		return DefaultTopicPartitions
	case p.DefaultTopicPartitions > 4096:
		return 4096
	default:
		return p.DefaultTopicPartitions
	}
}

// EffectiveDefaultTopicReplicas clamps the default replication factor used by
// the create-topic dialog.
func (p Preferences) EffectiveDefaultTopicReplicas() int {
	switch {
	case p.DefaultTopicReplicas < 1:
		return DefaultTopicReplicas
	case p.DefaultTopicReplicas > 64:
		return 64
	default:
		return p.DefaultTopicReplicas
	}
}

// EffectiveLagWarnThreshold returns the lag value at or above which consumer
// group lag is highlighted. Values below 1 fall back to the default (1).
func (p Preferences) EffectiveLagWarnThreshold() int64 {
	if p.LagWarnThreshold < 1 {
		return DefaultLagWarnThreshold
	}
	return p.LagWarnThreshold
}

// EffectiveLagMonitorThreshold returns the total-lag monitoring threshold used
// by the consumer group detail page; zero follows the highlight threshold.
func (p Preferences) EffectiveLagMonitorThreshold() int64 {
	if p.LagMonitorThreshold >= 1 {
		return p.LagMonitorThreshold
	}
	return p.EffectiveLagWarnThreshold()
}

// EffectiveDefaultTopicRetentionHours clamps the default topic retention
// period in hours (default 168 = 7 days).
func (p Preferences) EffectiveDefaultTopicRetentionHours() int {
	switch {
	case p.DefaultTopicRetentionHour < 1:
		return DefaultTopicRetentionHours
	case p.DefaultTopicRetentionHour > MaxTopicRetentionHours:
		return MaxTopicRetentionHours
	default:
		return p.DefaultTopicRetentionHour
	}
}

// EffectiveDefaultTopicCompression returns the configured default
// compression.type, or "" to fall back to the cluster default.
func (p Preferences) EffectiveDefaultTopicCompression() string {
	switch v := strings.ToLower(strings.TrimSpace(p.DefaultTopicCompression)); v {
	case "producer", "gzip", "snappy", "lz4", "zstd":
		return v
	default:
		return ""
	}
}

// EffectiveDefaultTopicCleanupPolicy returns the canonical cleanup.policy
// ("delete", "compact" or "compact,delete"), or "" to fall back to the
// cluster default.
func (p Preferences) EffectiveDefaultTopicCleanupPolicy() string {
	raw := strings.ToLower(strings.TrimSpace(p.DefaultTopicCleanupPolicy))
	if raw == "" {
		return ""
	}
	hasCompact, hasDelete := false, false
	for _, part := range strings.Split(raw, ",") {
		switch strings.TrimSpace(part) {
		case "compact":
			hasCompact = true
		case "delete":
			hasDelete = true
		default:
			return ""
		}
	}
	switch {
	case hasCompact && hasDelete:
		return "compact,delete"
	case hasCompact:
		return "compact"
	case hasDelete:
		return "delete"
	default:
		return ""
	}
}

// EffectiveDefaultTopicMinInsyncReplicas returns the configured default
// min.insync.replicas, or 0 to fall back to the cluster default.
func (p Preferences) EffectiveDefaultTopicMinInsyncReplicas() int {
	switch {
	case p.DefaultTopicMinInsyncReplicas < 1:
		return 0
	case p.DefaultTopicMinInsyncReplicas > 64:
		return 64
	default:
		return p.DefaultTopicMinInsyncReplicas
	}
}

// EffectiveFontFamily returns the selected font family key: "system",
// "sans", "serif" or "mono".
func (p Preferences) EffectiveFontFamily() string {
	switch strings.ToLower(strings.TrimSpace(p.FontFamily)) {
	case "sans", "serif", "mono":
		return strings.ToLower(strings.TrimSpace(p.FontFamily))
	default:
		return "system"
	}
}

// EffectiveAppIcon returns the selected app icon variant.
func (p Preferences) EffectiveAppIcon() string {
	switch strings.ToLower(strings.TrimSpace(p.AppIcon)) {
	case "dark", "light", "mono", "custom":
		return strings.ToLower(strings.TrimSpace(p.AppIcon))
	default:
		return "default"
	}
}

// systemLanguage guesses the OS UI language from the environment locale.
func systemLanguage() string {
	for _, key := range []string{"LC_ALL", "LC_MESSAGES", "LANG", "LANGUAGE"} {
		v := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
		if v == "" {
			continue
		}
		if strings.HasPrefix(v, "en") {
			return LanguageEnglish
		}
		return LanguageChinese
	}
	return LanguageChinese
}

// EffectiveLanguage returns "zh-CN" or "en-US"; "system" follows the OS
// locale and unknown values default to Chinese.
func (p Preferences) EffectiveLanguage() string {
	switch strings.ToLower(strings.TrimSpace(p.Language)) {
	case LanguageSystem:
		return systemLanguage()
	case "en", "en-us", "en_us", "english":
		return LanguageEnglish
	default:
		return LanguageChinese
	}
}

// AutoCheckEnabled reports whether updates are checked automatically on
// startup. It defaults to false when unset.
func (p Preferences) AutoCheckEnabled() bool {
	return p.AutoCheckUpdates != nil && *p.AutoCheckUpdates
}

// EffectiveUpdateChannel returns "stable" or "prerelease".
func (p Preferences) EffectiveUpdateChannel() string {
	if p.UpdateChannel == "prerelease" {
		return "prerelease"
	}
	return "stable"
}

// EffectiveMetricsURL returns the trimmed Prometheus metrics endpoint, or ""
// when no host metrics source is configured.
func (p Preferences) EffectiveMetricsURL() string {
	return strings.TrimSpace(p.MetricsURL)
}

// BackupAutoEnabled reports whether automatic backups are enabled. It
// defaults to true when unset.
func (p Preferences) BackupAutoEnabled() bool {
	return p.BackupAuto == nil || *p.BackupAuto
}

// EffectiveBackupIntervalHours clamps the automatic backup interval.
func (p Preferences) EffectiveBackupIntervalHours() int {
	switch {
	case p.BackupIntervalHours < 1:
		return DefaultBackupIntervalHours
	case p.BackupIntervalHours > MaxBackupIntervalHours:
		return MaxBackupIntervalHours
	default:
		return p.BackupIntervalHours
	}
}

// EffectiveBackupKeep clamps how many automatic backups are retained.
func (p Preferences) EffectiveBackupKeep() int {
	switch {
	case p.BackupKeep < 1:
		return DefaultBackupKeep
	case p.BackupKeep > MaxBackupKeep:
		return MaxBackupKeep
	default:
		return p.BackupKeep
	}
}

// MaxAutoLockMinutes is the longest automatic lock interval (24 hours).
const MaxAutoLockMinutes = 24 * 60

// EffectiveAutoLockMinutes returns the automatic lock delay in minutes, or 0
// when automatic locking is disabled.
func (p Preferences) EffectiveAutoLockMinutes() int {
	if p.AutoLockMinutes < 1 || p.AutoLockMinutes > MaxAutoLockMinutes {
		return 0
	}
	return p.AutoLockMinutes
}

// EffectiveBiometricUnlock reports whether biometric unlock is enabled. It
// defaults to true when unset; devices without biometrics ignore it.
func (p Preferences) EffectiveBiometricUnlock() bool {
	return p.BiometricUnlock == nil || *p.BiometricUnlock
}

// Data is everything Load returns.
type Data struct {
	Profiles    []kafka.ClusterProfile
	Preferences Preferences
	// UpdateToken is the optional access token for private release feeds,
	// stored in credentials.json rather than preferences.json.
	UpdateToken string
	// BackupKey is the optional user-configured passphrase used to encrypt
	// backups with post-quantum ML-KEM-768 + AES-256-GCM. It lives in
	// credentials.json (0600), never in preferences.json.
	BackupKey string
	// AppLockSalt and AppLockHash are the app lock password salt and derived
	// hash (hex). Empty when no app lock password is configured.
	AppLockSalt string
	AppLockHash string
}

type connectionsFile struct {
	Version     int                    `json:"version"`
	UpdatedAt   string                 `json:"updated_at"`
	Connections []kafka.ClusterProfile `json:"connections"`
}

type credentialsFile struct {
	Version         int               `json:"version"`
	Passwords       map[string]string `json:"passwords"`
	JAASConfigs     map[string]string `json:"jaas_configs,omitempty"`
	KSQLDBPasswords map[string]string `json:"ksqldb_passwords,omitempty"`
	UpdateToken     string            `json:"update_token,omitempty"`
	BackupKey       string            `json:"backup_key,omitempty"`
	AppLockSalt     string            `json:"app_lock_salt,omitempty"`
	AppLockHash     string            `json:"app_lock_hash,omitempty"`
}

// Store is rooted at a directory holding the JSON files.
type Store struct {
	Dir string
}

// DefaultStore opens the per-user configuration directory:
// macOS ~/Library/Application Support/KafkaDuo, Linux $XDG_CONFIG_HOME or
// ~/.config/KafkaDuo, Windows %AppData%\KafkaDuo. KAFKADUO_HOME overrides it.
func DefaultStore() (*Store, error) {
	if dir := strings.TrimSpace(os.Getenv("KAFKADUO_HOME")); dir != "" {
		return New(dir)
	}
	base, err := os.UserConfigDir()
	if err != nil || base == "" {
		home, herr := os.UserHomeDir()
		if herr != nil {
			return nil, fmt.Errorf("无法定位用户配置目录：%w", herr)
		}
		base = filepath.Join(home, ".config")
	}
	return New(filepath.Join(base, "KafkaDuo"))
}

// New returns a Store rooted at dir, creating the directory if needed.
func New(dir string) (*Store, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("配置目录不能为空")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("创建配置目录 %s 失败：%w", dir, err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, fmt.Errorf("设置配置目录 %s 权限失败：%w", dir, err)
	}
	return &Store{Dir: dir}, nil
}

func (s *Store) path(name string) string { return filepath.Join(s.Dir, name) }

// Load reads connections, merges the isolated passwords and reads preferences.
// Missing files are not errors; corrupt files return a descriptive error.
func (s *Store) Load() (*Data, error) {
	data := &Data{Profiles: []kafka.ClusterProfile{}}

	if raw, err := os.ReadFile(s.path(connectionsName)); err == nil {
		var cf connectionsFile
		if err := json.Unmarshal(raw, &cf); err != nil {
			return nil, fmt.Errorf("解析 %s 失败：%w", connectionsName, err)
		}
		data.Profiles = cf.Connections
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("读取 %s 失败：%w", connectionsName, err)
	}

	credPath := s.path(credentialsName)
	// Tighten a credentials file that was created or copied with looser
	// permissions before reading it, so stored passwords never stay
	// world/group readable even when the file turns out to be corrupt.
	if info, serr := os.Stat(credPath); serr == nil && info.Mode().Perm()&0o077 != 0 {
		_ = os.Chmod(credPath, 0o600)
	}
	if creds, err := readCredentialsFile(credPath); err == nil {
		for i := range data.Profiles {
			if pw, ok := creds.Passwords[data.Profiles[i].ID]; ok {
				data.Profiles[i].SASLPassword = pw
			}
			if kpw, ok := creds.KSQLDBPasswords[data.Profiles[i].ID]; ok {
				data.Profiles[i].KSQLDBPassword = kpw
			}
			if jaas, ok := creds.JAASConfigs[data.Profiles[i].ID]; ok {
				for j := range data.Profiles[i].ExtraProperties {
					if strings.EqualFold(strings.TrimSpace(data.Profiles[i].ExtraProperties[j].Key), "sasl.jaas.config") &&
						strings.TrimSpace(data.Profiles[i].ExtraProperties[j].Value) == "" {
						data.Profiles[i].ExtraProperties[j].Value = jaas
					}
				}
			}
		}
		data.UpdateToken = creds.UpdateToken
		data.BackupKey = creds.BackupKey
		data.AppLockSalt = creds.AppLockSalt
		data.AppLockHash = creds.AppLockHash
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	if raw, err := os.ReadFile(s.path(prefsName)); err == nil {
		if err := json.Unmarshal(raw, &data.Preferences); err != nil {
			return nil, fmt.Errorf("解析 %s 失败：%w", prefsName, err)
		}
		// Older versions allowed larger fetch limits; silently clamp them to
		// the current hard cap instead of failing to load.
		if data.Preferences.DefaultFetchLimit > MaxFetchLimit {
			data.Preferences.DefaultFetchLimit = MaxFetchLimit
		}
		if data.Preferences.MaxTopicTabs > MaxMaxTopicTabs {
			data.Preferences.MaxTopicTabs = MaxMaxTopicTabs
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("读取 %s 失败：%w", prefsName, err)
	}
	if data.Preferences.LastTopic == nil {
		data.Preferences.LastTopic = map[string]string{}
	}
	return data, nil
}

// SaveProfiles writes connections.json without passwords and credentials.json
// (0600) with them. Both writes are atomic: temp file, fsync, rename.
func (s *Store) SaveProfiles(profiles []kafka.ClusterProfile) error {
	sanitized := make([]kafka.ClusterProfile, len(profiles))
	passwords := make(map[string]string)
	ksqlPasswords := make(map[string]string)
	jaasConfigs := make(map[string]string)
	for i, p := range profiles {
		c := p.Clone()
		if c.SASLPassword != "" {
			passwords[c.ID] = c.SASLPassword
		}
		c.SASLPassword = ""
		if c.KSQLDBPassword != "" {
			ksqlPasswords[c.ID] = c.KSQLDBPassword
		}
		c.KSQLDBPassword = ""
		for j := range c.ExtraProperties {
			if strings.EqualFold(strings.TrimSpace(c.ExtraProperties[j].Key), "sasl.jaas.config") &&
				strings.TrimSpace(c.ExtraProperties[j].Value) != "" {
				jaasConfigs[c.ID] = c.ExtraProperties[j].Value
				c.ExtraProperties[j].Value = ""
			}
		}
		sanitized[i] = c
	}
	cf := connectionsFile{
		Version:     fileVersion,
		UpdatedAt:   time.Now().Format(time.RFC3339),
		Connections: sanitized,
	}
	raw, err := json.MarshalIndent(cf, "", "  ")
	if err != nil {
		return err
	}
	// Write the authoritative credentials first: if the process crashes
	// between the two writes, saved passwords are never lost (connections.json
	// may lag behind for one save, and the next save repairs it).
	creds, err := s.readCredentials()
	if err != nil {
		return fmt.Errorf("读取 %s 失败，已中止保存以保护现有凭据：%w", credentialsName, err)
	}
	creds.Passwords = passwords
	creds.JAASConfigs = jaasConfigs
	creds.KSQLDBPasswords = ksqlPasswords
	if err := s.writeCredentials(creds); err != nil {
		return err
	}
	if err := writeFileAtomic(s.path(connectionsName), raw, 0o600); err != nil {
		return fmt.Errorf("写入 %s 失败：%w", connectionsName, err)
	}
	return nil
}

// readCredentials loads credentials.json for a read-modify-write update. A
// missing file yields empty credentials; a read, decrypt or parse error is
// returned so callers can abort instead of overwriting every stored secret
// (passwords, backup key, update token, app lock hash) with an empty file.
func (s *Store) readCredentials() (credentialsFile, error) {
	return readCredentialsStrict(s.path(credentialsName))
}

// writeCredentials atomically writes credentials.json with 0600 permissions.
func (s *Store) writeCredentials(creds credentialsFile) error {
	creds.Version = fileVersion
	craw, err := encodeCredentialsFile(creds)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(s.path(credentialsName), craw, 0o600); err != nil {
		return fmt.Errorf("写入 %s 失败：%w", credentialsName, err)
	}
	return nil
}

// SaveUpdateToken stores the optional release-feed access token in
// credentials.json (0600), preserving stored passwords and JAAS configs.
func (s *Store) SaveUpdateToken(token string) error {
	creds, err := s.readCredentials()
	if err != nil {
		return fmt.Errorf("读取 %s 失败，已中止保存以保护现有凭据：%w", credentialsName, err)
	}
	creds.UpdateToken = strings.TrimSpace(token)
	return s.writeCredentials(creds)
}

// SaveBackupKey stores the optional backup encryption passphrase in
// credentials.json (0600), preserving every other stored credential.
func (s *Store) SaveBackupKey(key string) error {
	creds, err := s.readCredentials()
	if err != nil {
		return fmt.Errorf("读取 %s 失败，已中止保存以保护现有凭据：%w", credentialsName, err)
	}
	creds.BackupKey = strings.TrimSpace(key)
	return s.writeCredentials(creds)
}

// SavePreferences writes preferences.json atomically.
func (s *Store) SavePreferences(prefs Preferences) error {
	if prefs.LastTopic == nil {
		prefs.LastTopic = map[string]string{}
	}
	raw, err := json.MarshalIndent(prefs, "", "  ")
	if err != nil {
		return err
	}
	if err := writeFileAtomic(s.path(prefsName), raw, 0o600); err != nil {
		return fmt.Errorf("写入 %s 失败：%w", prefsName, err)
	}
	return nil
}

// writeFileAtomic writes data to path via a temp file in the same directory,
// fsyncs it, renames it over path and fsyncs the directory.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(perm); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// exportFile is the JSON shape of an exported connection bundle.
type exportFile struct {
	Version     int                    `json:"version"`
	ExportedAt  string                 `json:"exported_at"`
	Redacted    bool                   `json:"redacted"`
	Connections []kafka.ClusterProfile `json:"connections"`
}

// Export renders the given profiles as an indented JSON bundle. When redact
// is true, passwords are cleared.
func Export(profiles []kafka.ClusterProfile, redact bool) ([]byte, error) {
	out := make([]kafka.ClusterProfile, len(profiles))
	for i, p := range profiles {
		c := p.Clone()
		c.Normalize()
		if redact {
			c.SASLPassword = ""
			c.KSQLDBPassword = ""
			for j := range c.ExtraProperties {
				if kafka.SensitiveExtraKey(c.ExtraProperties[j].Key) {
					c.ExtraProperties[j].Value = ""
				}
			}
		}
		out[i] = c
	}
	return json.MarshalIndent(exportFile{
		Version:     fileVersion,
		ExportedAt:  time.Now().Format(time.RFC3339),
		Redacted:    redact,
		Connections: out,
	}, "", "  ")
}

// Import parses an exported bundle or a plain array of profiles, normalises
// each one and guarantees unique IDs.
func Import(raw []byte) ([]kafka.ClusterProfile, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, errors.New("导入内容为空")
	}
	var profiles []kafka.ClusterProfile
	if strings.HasPrefix(trimmed, "[") {
		if err := json.Unmarshal([]byte(trimmed), &profiles); err != nil {
			return nil, fmt.Errorf("解析连接数组失败：%w", err)
		}
	} else {
		var ef exportFile
		if err := json.Unmarshal([]byte(trimmed), &ef); err != nil {
			return nil, fmt.Errorf("解析连接配置失败：%w", err)
		}
		profiles = ef.Connections
	}
	if len(profiles) == 0 {
		return nil, errors.New("导入内容里没有连接配置")
	}
	seen := map[string]bool{}
	seenClientIDs := map[string]bool{}
	for i := range profiles {
		profiles[i].Normalize()
		if profiles[i].ID == "" || seen[profiles[i].ID] {
			profiles[i].ID = kafka.NewID()
		}
		seen[profiles[i].ID] = true
		// Imported connections must not share a client.id with each other.
		if seenClientIDs[profiles[i].ClientID] {
			profiles[i].ClientID = kafka.NewClientID()
		}
		seenClientIDs[profiles[i].ClientID] = true
		if strings.TrimSpace(profiles[i].Name) == "" {
			profiles[i].Name = fmt.Sprintf("导入连接 %d", i+1)
		}
	}
	return profiles, nil
}
