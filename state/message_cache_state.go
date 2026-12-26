// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// MaxTailMemoryBytes caps the hot live-tail window kept in RAM for the active
// tab. Older records stay in the per-tab private disk cache (up to the same
// logical count and MaxTailRetainedBytes limits), so a busy topic cannot grow
// the process by tens of MiB per tail while the full retained window remains
// available for the active session. Closing the tab deletes the cache file.
const MaxTailMemoryBytes = 8 << 20

// messageCacheRoot returns the private directory for per-tab message cache
// files. It lives under the user's KafkaDuo config/cache directory when a
// Store is available; tests and zero-value states fall back to a private
// process temp directory.
func (s *AppState) messageCacheRoot() string {
	if s == nil {
		return ""
	}
	if s.Store != nil && strings.TrimSpace(s.Store.Dir) != "" {
		return filepath.Join(s.Store.Dir, "cache", "messages")
	}
	if s.cacheRoot == "" {
		if dir, err := os.MkdirTemp("", "kafkaduo-message-cache-*"); err == nil {
			_ = os.Chmod(dir, 0o700)
			s.cacheRoot = dir
		}
	}
	return s.cacheRoot
}

// topicCachePath maps one (profileID, tabID) pair to its private cache file.
func (s *AppState) topicCachePath(profileID, tabID string) string {
	root := s.messageCacheRoot()
	if root == "" || strings.TrimSpace(profileID) == "" || strings.TrimSpace(tabID) == "" {
		return ""
	}
	return filepath.Join(root, hashMessageCacheFile(profileID, tabID))
}

// cleanupStaleMessageCaches removes every message cache file left by a
// previous process. Cache keys are per-process and never persisted, so files
// from an earlier run are both unreadable and unnecessary.
func cleanupStaleMessageCaches(storeDir string) {
	if strings.TrimSpace(storeDir) == "" {
		return
	}
	_ = os.RemoveAll(filepath.Join(storeDir, "cache", "messages"))
}

func (s *AppState) messageCacheKey() ([]byte, error) {
	if s == nil {
		return nil, errors.New("应用状态不可用")
	}
	if len(s.cacheKey) == 0 {
		key := make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return nil, err
		}
		s.cacheKey = key
	}
	return s.cacheKey, nil
}

// messageCacheKeyFor derives a per-tab key from the process secret and the
// owning (profileID, tabID) pair. A cache file from one cluster/tab therefore
// cannot authenticate as another even if its path were swapped.
func (s *AppState) messageCacheKeyFor(profileID, tabID string) ([]byte, error) {
	base, err := s.messageCacheKey()
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, base)
	var lenBuf [8]byte
	for _, part := range []string{profileID, tabID} {
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(part)))
		_, _ = mac.Write(lenBuf[:])
		_, _ = mac.Write([]byte(part))
	}
	return mac.Sum(nil), nil
}

func (s *AppState) recreateTopicDiskCache(tab WorkspaceTab, d *TopicData, limit int, maxBytes int64) *messageDiskCache {
	if s == nil || d == nil {
		return nil
	}
	s.closeTopicDiskCache(d)
	path := s.topicCachePath(tab.ProfileID, tab.ID)
	if path == "" {
		return nil
	}
	key, kerr := s.messageCacheKeyFor(tab.ProfileID, tab.ID)
	if kerr != nil {
		s.Debugf("memory", "生成消息缓存密钥失败：%v", kerr)
		return nil
	}
	c, err := openMessageDiskCache(path, limit, maxBytes, key)
	if err != nil {
		s.Debugf("memory", "创建消息磁盘缓存失败（%s）：%v", tab.ID, err)
		return nil
	}
	d.diskCache = c
	d.cacheTail = false
	d.cacheFull = false
	d.tailCacheApplied = 0
	return c
}

// closeTopicDiskCache deletes a tab's cache file immediately and releases the
// in-memory tail window reference. It is called when a tab is closed,
// disconnected, locked, evicted by the memory scheduler or superseded by a
// new fetch/tail session.
func (s *AppState) closeTopicDiskCache(d *TopicData) {
	if d == nil {
		return
	}
	if d.diskCache != nil {
		_ = d.diskCache.Close()
		d.diskCache = nil
	}
	d.cacheTail = false
	d.cacheFull = false
	d.tailCacheApplied = 0
	d.tailWin = nil
}

// spillTopicMessagesToDisk moves a Topic tab's in-memory message window into
// its private disk cache while preserving the logical window, then clears the
// RAM references. Tail tabs already keep the full logical window on disk, so
// only their hot window is dropped. It returns the retained bytes released
// from memory. If the disk cache cannot be created, memory is kept as a safe
// fallback instead of silently dropping data.
func (s *AppState) spillTopicMessagesToDisk(tabID string, d *TopicData) int64 {
	if s == nil || d == nil {
		return 0
	}
	tab, ok := s.TabByID(tabID)
	if !ok || tab.Kind != TabTopic || tab.ProfileID == "" {
		return 0
	}
	released := topicRetainedBytes(d)
	if d.TailRunning.Peek() || d.tailCancel != nil || d.cacheTail {
		if d.diskCache == nil || !d.cacheFull {
			// A tail without a working cache stays bounded in memory; only
			// clear it when the disk cache is known to hold the full window.
			return 0
		}
		if d.tailWin != nil {
			d.tailWin.reset()
		}
		setTopicMessagesKnown(d, nil, 0)
		return released
	}
	if d.diskCache != nil && d.cacheFull {
		if d.tailWin != nil {
			d.tailWin.reset()
		}
		setTopicMessagesKnown(d, nil, 0)
		return released
	}
	msgs := d.Messages.Peek()
	if len(msgs) == 0 {
		return 0
	}
	// Keep a snapshot of the full preview window. Preview windows are already
	// bounded by the 48 MiB fetch budget and the 100000 record cap.
	c := s.recreateTopicDiskCache(tab, d, MaxFetchLimit, int64(MaxTailRetainedBytes))
	if c == nil {
		return 0
	}
	if err := c.Replace(msgs); err != nil {
		s.Debugf("memory", "写入消息磁盘缓存失败（%s）：%v", tabID, err)
		s.closeTopicDiskCache(d)
		return 0
	}
	d.cacheTail = false
	d.cacheFull = true
	if d.tailWin != nil {
		d.tailWin.reset()
	}
	setTopicMessagesKnown(d, nil, 0)
	return released
}

// hydrateTopicMessagesFromDisk restores a tab's message window from its
// private disk cache after a tab switch or memory-scheduler release. Preview
// windows are restored completely and the cache file is then removed (the
// active tab is the only one that keeps messages in RAM). Live-tail windows
// restore only the newest hot slice and keep the full window on disk so older
// records remain cached until the tab closes.
func (s *AppState) hydrateTopicMessagesFromDisk(tabID string) bool {
	if s == nil {
		return false
	}
	tab, ok := s.TabByID(tabID)
	if !ok || tab.Kind != TabTopic {
		return false
	}
	d, ok := s.topicData[tabID]
	if !ok || d == nil || d.Messages == nil {
		return false
	}
	if len(d.Messages.Peek()) > 0 {
		return false
	}
	c := d.diskCache
	if c == nil || !d.cacheFull {
		return false
	}
	if d.cacheTail {
		msgs, seq, err := c.LoadTailWithSeq(MaxTailMemoryBytes)
		if err != nil {
			s.Debugf("memory", "读取消息磁盘缓存失败（%s）：%v", tabID, err)
			s.closeTopicDiskCache(d)
			return false
		}
		if len(msgs) == 0 {
			return false
		}
		if d.tailWin == nil {
			limit, lerr := tailLimitFrom(d)
			if lerr != nil || limit < 1 {
				limit = MaxFetchLimit
			}
			d.tailWin = newMessageWindow(limit, MaxTailMemoryBytes)
		}
		d.tailWin.reset()
		d.tailWin.add(msgs)
		setTopicMessagesKnown(d, d.tailWin.snapshot(), int64(d.tailWin.bytes))
		d.tailCacheApplied = seq
		ensureTopicSelection(d)
		return true
	}
	msgs, err := c.LoadAll()
	if err != nil {
		s.Debugf("memory", "读取消息磁盘缓存失败（%s）：%v", tabID, err)
		s.closeTopicDiskCache(d)
		return false
	}
	setTopicMessagesKnown(d, msgs, messagesRetainedBytes(msgs))
	s.closeTopicDiskCache(d)
	ensureTopicSelection(d)
	return true
}

func ensureTopicSelection(d *TopicData) {
	if d == nil || d.SelectedKey == nil || d.Messages == nil {
		return
	}
	msgs := d.Messages.Peek()
	if len(msgs) == 0 {
		return
	}
	cur := d.SelectedKey.Peek()
	if cur != "" && containsMessageKey(msgs, cur) {
		return
	}
	d.SelectedKey.Set(MessageKey(msgs[len(msgs)-1]))
}

// suspendTopicTabMemory moves a tab that is no longer active to its private
// disk cache. It is used when switching tabs, when the memory scheduler
// downgrades an idle connection, and by the one-click memory release.
func (s *AppState) suspendTopicTabMemory(tabID string) int64 {
	if s == nil || tabID == "" {
		return 0
	}
	d, ok := s.topicData[tabID]
	if !ok || d == nil {
		return 0
	}
	released := s.spillTopicMessagesToDisk(tabID, d)
	MaybeScheduleMemoryTrim(released)
	return released
}

// hydrateTopicTabMemory loads a Topic tab back into memory when it becomes
// active. It is a no-op when the tab already has messages or no cache exists.
func (s *AppState) hydrateTopicTabMemory(tabID string) bool {
	return s.hydrateTopicMessagesFromDisk(tabID)
}

// setActiveTabCell changes the workspace active tab while maintaining the
// per-tab memory lifecycle: the previous Topic tab is spilled to disk and the
// new Topic tab is hydrated from disk when needed.
func (s *AppState) setActiveTabCell(tabID string) {
	if s == nil {
		return
	}
	prev := s.ActiveTabID.Peek()
	if prev != "" && prev != tabID {
		if old, ok := s.TabByID(prev); ok && old.Kind == TabTopic {
			s.pauseTopicViz(old.ID, old.ProfileID, old.Topic)
			s.suspendTopicTabMemory(prev)
		}
	}
	s.ActiveTabID.Set(tabID)
	if tabID != "" {
		if t, ok := s.TabByID(tabID); ok && t.Kind == TabTopic {
			s.hydrateTopicTabMemory(tabID)
		}
	}
}

// prepareTopicTailCache creates a fresh full-window disk cache for a live
// tail session, superseding any preview cache left by a previous fetch.
func (s *AppState) prepareTopicTailCache(tab WorkspaceTab, d *TopicData, limit int, maxBytes int64) *messageDiskCache {
	if s == nil || d == nil {
		return nil
	}
	c := s.recreateTopicDiskCache(tab, d, limit, maxBytes)
	if c == nil {
		return nil
	}
	d.cacheTail = true
	d.cacheFull = true
	d.tailCacheApplied = 0
	return c
}

// CloseMessageCaches closes and removes every per-tab message cache file. It
// is safe to call at application shutdown after the UI event loop stops, and
// does not touch UI signals.
func (s *AppState) CloseMessageCaches() {
	if s == nil {
		return
	}
	for _, d := range s.topicData {
		if d == nil {
			continue
		}
		if d.diskCache != nil {
			_ = d.diskCache.Close()
			d.diskCache = nil
		}
		d.cacheTail = false
		d.cacheFull = false
		d.tailCacheApplied = 0
		d.tailWin = nil
	}
	if s.cacheRoot != "" {
		_ = os.RemoveAll(s.cacheRoot)
		s.cacheRoot = ""
	}
	if s.Store != nil && strings.TrimSpace(s.Store.Dir) != "" {
		dir := filepath.Join(s.Store.Dir, "cache", "messages")
		_ = os.RemoveAll(dir)
		_ = os.Remove(filepath.Join(s.Store.Dir, "cache"))
	}
	// Drop the process key as well: any cache file that somehow survived is
	// unreadable afterwards.
	for i := range s.cacheKey {
		s.cacheKey[i] = 0
	}
	s.cacheKey = nil
}
