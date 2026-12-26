// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

var testDiskCacheKey = bytes.Repeat([]byte{0x5a}, 32)

func testCacheRecord(topic string, offset int64, value []byte) kafka.MessageRecord {
	return kafka.MessageRecord{
		Topic:          topic,
		Partition:      0,
		Offset:         offset,
		Timestamp:      1_700_000_000_000 + offset,
		Key:            []byte(fmt.Sprintf("k-%d", offset)),
		Value:          value,
		Headers:        []kafka.MessageHeader{{Key: "trace", Value: []byte(fmt.Sprintf("v-%d", offset))}},
		KeySize:        len(fmt.Sprintf("k-%d", offset)),
		ValueSize:      len(value),
		Tombstone:      len(value) == 0,
		KeyPreview:     fmt.Sprintf("k-%d", offset),
		ValPreview:     previewForTest(value),
		PartitionStart: 10,
		PartitionEnd:   20 + offset,
	}
}

func topicCacheStats(d *TopicData) (int, int64) {
	if d == nil || d.diskCache == nil {
		return 0, 0
	}
	return d.diskCache.Stats()
}

func previewForTest(b []byte) string {
	if len(b) > 120 {
		return string(b[:120])
	}
	return string(b)
}

func TestMessageDiskCacheRoundTripPermissionsAndBounds(t *testing.T) {
	base := t.TempDir()
	path := filepath.Join(base, "nested", "messages.kdc")
	c, err := openMessageDiskCache(path, 2, 0, testDiskCacheKey)
	if err != nil {
		t.Fatalf("open cache: %v", err)
	}
	defer c.Close()
	if info, err := os.Stat(path); err != nil {
		t.Fatalf("stat cache: %v", err)
	} else if info.Mode().Perm() != 0o600 {
		t.Errorf("cache file mode = %o, want 600", info.Mode().Perm())
	}
	if info, err := os.Stat(filepath.Dir(path)); err != nil {
		t.Fatalf("stat cache dir: %v", err)
	} else if info.Mode().Perm() != 0o700 {
		t.Errorf("cache dir mode = %o, want 700", info.Mode().Perm())
	}

	recs := []kafka.MessageRecord{
		testCacheRecord("orders", 0, []byte("zero")),
		testCacheRecord("orders", 1, []byte("one")),
		testCacheRecord("orders", 2, nil),
	}
	start, end, err := c.Append(recs[:2])
	if err != nil || start != 0 || end != 2 {
		t.Fatalf("append first batch = (%d,%d,%v), want (0,2,nil)", start, end, err)
	}
	start, end, err = c.Append(recs[2:])
	if err != nil || start != 2 || end != 3 {
		t.Fatalf("append second batch = (%d,%d,%v), want (2,3,nil)", start, end, err)
	}
	count, retained := c.Stats()
	if count != 2 {
		t.Fatalf("retained count = %d, want 2 (newest limit)", count)
	}
	got, err := c.LoadAll()
	if err != nil {
		t.Fatalf("load all: %v", err)
	}
	if len(got) != 2 || got[0].Offset != 1 || got[1].Offset != 2 {
		t.Fatalf("loaded offsets = %+v, want 1..2", got)
	}
	if !reflect.DeepEqual(got[0], recs[1]) || !reflect.DeepEqual(got[1], recs[2]) {
		t.Fatalf("round-trip mismatch:\n got=%+v\nwant=%+v / %+v", got, recs[1], recs[2])
	}
	if want := int64(kafka.MessageRetainedBytes(recs[1]) + kafka.MessageRetainedBytes(recs[2])); retained != want {
		t.Errorf("retained bytes = %d, want %d", retained, want)
	}
	if total := c.TotalAppended(); total != 3 {
		t.Errorf("total appended = %d, want 3", total)
	}

	// Replace writes a complete new window and resets the append sequence.
	replacement := []kafka.MessageRecord{testCacheRecord("orders", 9, []byte("nine"))}
	if err := c.Replace(replacement); err != nil {
		t.Fatalf("replace: %v", err)
	}
	got, err = c.LoadAll()
	if err != nil || len(got) != 1 || !reflect.DeepEqual(got[0], replacement[0]) {
		t.Fatalf("replacement load = %+v, err=%v", got, err)
	}
	if c.TotalAppended() != 1 {
		t.Errorf("total appended after replace = %d, want 1", c.TotalAppended())
	}

	// LoadTail returns the newest records fitting the byte budget, always
	// keeping at least the newest one, and reports the append sequence.
	tail, seq, err := c.LoadTailWithSeq(1)
	if err != nil || len(tail) != 1 || tail[0].Offset != 9 || seq != 1 {
		t.Fatalf("load tail = %+v seq=%d err=%v, want newest offset 9 seq 1", tail, seq, err)
	}
}

func TestMessageDiskCacheByteBudgetAndCompaction(t *testing.T) {
	base := t.TempDir()
	payload := bytes.Repeat([]byte("x"), 1<<20)
	path := filepath.Join(base, "compact.kdc")
	c, err := openMessageDiskCache(path, 2, 0, testDiskCacheKey)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i := int64(0); i < 10; i++ {
		if _, _, err := c.Append([]kafka.MessageRecord{testCacheRecord("big", i, payload)}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if count, _ := c.Stats(); count != 2 {
		t.Fatalf("retained count after 10 appends = %d, want 2", count)
	}
	// Trimming plus compaction must keep the file bounded to the live tail
	// (two ~1 MiB records plus at most one dead prefix), not the full history.
	if c.fileSize > 6<<20 {
		t.Errorf("cache file size = %d, want compacted below 6 MiB", c.fileSize)
	}
	if got, err := c.LoadAll(); err != nil || len(got) != 2 || got[0].Offset != 8 || got[1].Offset != 9 {
		t.Fatalf("compacted window = %+v err=%v, want offsets 8..9", got, err)
	}
	// Reopen the same path with a two-record count limit and verify trimming.
	c2, err := openMessageDiskCache(filepath.Join(base, "bytes.kdc"), 10, int64(kafka.MessageRetainedBytes(testCacheRecord("bytes", 0, []byte("keep"))))*2+1, testDiskCacheKey)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	for i := int64(0); i < 4; i++ {
		if _, _, err := c2.Append([]kafka.MessageRecord{testCacheRecord("bytes", i, []byte("keep"))}); err != nil {
			t.Fatalf("append bytes %d: %v", i, err)
		}
	}
	got, err := c2.LoadAll()
	if err != nil || len(got) != 2 || got[0].Offset != 2 || got[1].Offset != 3 {
		t.Fatalf("byte-budget window = %+v err=%v, want offsets 2..3", got, err)
	}

	// A single oversized record is still retained as the newest record.
	c3, err := openMessageDiskCache(filepath.Join(base, "single.kdc"), 10, 1, testDiskCacheKey)
	if err != nil {
		t.Fatal(err)
	}
	defer c3.Close()
	if _, _, err := c3.Append([]kafka.MessageRecord{testCacheRecord("big", 0, []byte("old")), testCacheRecord("big", 1, []byte("new"))}); err != nil {
		t.Fatal(err)
	}
	got, err = c3.LoadAll()
	if err != nil || len(got) != 1 || got[0].Offset != 1 {
		t.Fatalf("oversized budget window = %+v err=%v, want newest offset 1", got, err)
	}
}

func TestMessageDiskCacheRejectsCorruptRecord(t *testing.T) {
	base := t.TempDir()
	c, err := openMessageDiskCache(filepath.Join(base, "bad.kdc"), 10, 0, testDiskCacheKey)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, _, err := c.Append([]kafka.MessageRecord{testCacheRecord("bad", 1, []byte("hello"))}); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	_, werr := c.file.WriteAt([]byte{0xff, 0xff, 0xff, 0xff}, int64(len(messageCacheMagic)))
	c.mu.Unlock()
	if werr != nil {
		t.Fatal(werr)
	}
	if _, err := c.LoadAll(); err == nil {
		t.Fatal("corrupt cache record should fail to load")
	}
}

func TestMessageCacheDerivedKeysAreBoundToProfileAndTab(t *testing.T) {
	st := newStateWithStore(t)
	k1, err := st.messageCacheKeyFor("profile-a", "topic:profile-a:orders")
	if err != nil {
		t.Fatal(err)
	}
	k2, err := st.messageCacheKeyFor("profile-b", "topic:profile-b:orders")
	if err != nil {
		t.Fatal(err)
	}
	k3, err := st.messageCacheKeyFor("profile-a", "topic:profile-a:payments")
	if err != nil {
		t.Fatal(err)
	}
	if len(k1) != 32 || bytes.Equal(k1, k2) || bytes.Equal(k1, k3) || bytes.Equal(k2, k3) {
		t.Fatalf("derived keys are not unique per profile/tab: %x %x %x", k1, k2, k3)
	}
	// A different process key must produce different tab keys even for the
	// same profile/tab identifiers.
	st2 := newStateWithStore(t)
	k4, err := st2.messageCacheKeyFor("profile-a", "topic:profile-a:orders")
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(k1, k4) {
		t.Fatal("separate processes derived the same cache key")
	}
}

func TestMessageDiskCacheEncryptsAtRestAndRejectsTamper(t *testing.T) {
	base := t.TempDir()
	path := filepath.Join(base, "secret.kdc")
	c, err := openMessageDiskCache(path, 10, 0, testDiskCacheKey)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	secret := []byte("TOP-SECRET-PAYLOAD-123")
	if _, _, err := c.Append([]kafka.MessageRecord{testCacheRecord("confidential-topic", 7, secret)}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, plain := range [][]byte{secret, []byte("confidential-topic"), []byte("k-7")} {
		if bytes.Contains(raw, plain) {
			t.Errorf("cache file leaked plaintext %q", plain)
		}
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("cache permissions = %v err=%v, want 0600", info, err)
	}
	// Flip one ciphertext/nonce byte: AEAD authentication must reject it.
	c.mu.Lock()
	off := c.entries[0].offset + 4 + 12 // block length + nonce
	orig := make([]byte, 1)
	_, rerr := c.file.ReadAt(orig, off)
	if rerr == nil {
		orig[0] ^= 0xff
		_, rerr = c.file.WriteAt(orig, off)
	}
	c.mu.Unlock()
	if rerr != nil {
		t.Fatalf("tamper cache: %v", rerr)
	}
	if _, err := c.LoadAll(); err == nil {
		t.Fatal("tampered encrypted cache record should fail authentication")
	}
}

func TestTopicTabDiskCacheIsolationAndCleanup(t *testing.T) {
	a := v016Profile("cache-a", "连接A")
	b := v016Profile("cache-b", "连接B")
	st, store := newV016State(t, a, b)
	st.setConnState(b.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	tabA := WorkspaceTab{ID: "topic:" + a.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: a.ID}
	tabA2 := WorkspaceTab{ID: "topic:" + a.ID + ":payments", Kind: TabTopic, Title: "Topic · payments", Topic: "payments", ProfileID: a.ID}
	tabB := WorkspaceTab{ID: "topic:" + b.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: b.ID}
	st.Tabs.Set([]WorkspaceTab{tabA, tabA2, tabB})
	st.ActiveTabID.Set(tabA.ID)
	st.SetActiveProfile(nil, a.ID)

	dA := st.TopicDataFor(tabA.ID, tabA.Topic)
	dA2 := st.TopicDataFor(tabA2.ID, tabA2.Topic)
	dB := st.TopicDataFor(tabB.ID, tabB.Topic)
	dA.Messages.Set([]kafka.MessageRecord{testCacheRecord("orders", 1, []byte("A-orders"))})
	dA2.Messages.Set([]kafka.MessageRecord{testCacheRecord("payments", 2, []byte("A-payments"))})
	dB.Messages.Set([]kafka.MessageRecord{testCacheRecord("orders", 3, []byte("B-orders"))})

	// Switching away from A/orders spills it to its private cache and leaves
	// the active tab's messages in memory.
	st.SelectTab(nil, tabA2.ID)
	if len(dA.Messages.Peek()) != 0 {
		t.Fatal("inactive orders tab still holds messages in memory")
	}
	pathA := dA.diskCache.Path()
	pathA2 := dA2.diskCache.Path()
	if pathA == "" || pathA == pathA2 {
		t.Fatalf("cache paths not distinct: %q / %q", pathA, pathA2)
	}
	for _, raw := range []string{"orders", "payments", a.ID, b.ID} {
		if strings.Contains(filepath.Base(pathA), raw) {
			t.Errorf("cache filename %q leaks raw identifier %q", filepath.Base(pathA), raw)
		}
	}
	if _, err := os.Stat(pathA); err != nil {
		t.Fatalf("spilled cache missing: %v", err)
	}
	// Only A/orders is on disk so far; A/payments is active in memory.
	if len(dA2.Messages.Peek()) != 1 || dA2.diskCache != nil {
		t.Fatal("active tab should keep messages in memory without a cache file")
	}

	// Switching back restores the preview window byte-for-byte and removes its
	// cache file (the active tab is the only one holding previews in RAM).
	st.SelectTab(nil, tabA.ID)
	got := dA.Messages.Peek()
	if len(got) != 1 || string(got[0].Value) != "A-orders" {
		t.Fatalf("restored A/orders = %+v", got)
	}
	if _, err := os.Stat(pathA); !os.IsNotExist(err) {
		t.Errorf("preview cache not removed after hydration: %v", err)
	}
	if len(dA2.Messages.Peek()) != 0 {
		t.Fatal("A/payments messages not spilled after switching away")
	}
	pathA2 = dA2.diskCache.Path()
	if _, err := os.Stat(pathA2); err != nil {
		t.Fatalf("spilled A/payments cache missing: %v", err)
	}

	// Connection B sees none of A's data and has an independent cache path.
	st.SelectTab(nil, tabB.ID)
	if len(dB.Messages.Peek()) != 1 || string(dB.Messages.Peek()[0].Value) != "B-orders" {
		t.Fatalf("B/orders messages = %+v", dB.Messages.Peek())
	}
	if len(dA.Messages.Peek()) != 0 {
		t.Fatal("A/orders messages reappeared while B is active")
	}
	st.suspendTopicTabMemory(tabB.ID)
	pathB := dB.diskCache.Path()
	if pathB == "" || pathB == pathA || pathB == pathA2 {
		t.Fatalf("B cache path collision: %q", pathB)
	}
	loadedB, err := dB.diskCache.LoadAll()
	if err != nil || len(loadedB) != 1 || string(loadedB[0].Value) != "B-orders" {
		t.Fatalf("B cache content = %+v err=%v", loadedB, err)
	}

	// Closing one tab removes only its own cache; closing the rest and locking
	// leave no message cache files behind.
	st.CloseTab(tabB.ID)
	if _, err := os.Stat(pathB); !os.IsNotExist(err) {
		t.Errorf("closed B tab cache not removed: %v", err)
	}
	// Closing B focused its neighbour A/payments, so that preview window is
	// hydrated back into memory and its cache file intentionally removed.
	if len(dA2.Messages.Peek()) != 1 || string(dA2.Messages.Peek()[0].Value) != "A-payments" {
		t.Fatalf("A/payments not hydrated after closing B: %+v", dA2.Messages.Peek())
	}
	if _, err := os.Stat(pathA); err != nil {
		t.Errorf("unrelated A/orders cache was removed with B: %v", err)
	}
	st.LockApp(nil)
	for _, p := range []string{pathA, pathA2, pathB} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Errorf("cache survived lock/close: %s (%v)", p, err)
		}
	}
	root := filepath.Join(store.Dir, "cache", "messages")
	if entries, err := os.ReadDir(root); err == nil && len(entries) != 0 {
		t.Errorf("message cache directory still has %d entries after lock", len(entries))
	}
}

func TestCloseMessageCachesRemovesAllFilesAndStartupCleansLeftovers(t *testing.T) {
	store, err := storage.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	st := New(store)
	p := v016Profile("shutdown-cache", "关闭清理连接")
	st.Profiles.Set([]kafka.ClusterProfile{p})
	st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	tab := WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, tab.Topic)
	d.Messages.Set([]kafka.MessageRecord{testCacheRecord("orders", 1, []byte("cached-data"))})
	st.SelectTab(nil, tab.ID) // no-op hydration path
	other := WorkspaceTab{ID: "brokers:" + p.ID, Kind: TabBrokers, Title: "集群概览", ProfileID: p.ID}
	st.Tabs.Set([]WorkspaceTab{tab, other})
	st.SelectTab(nil, other.ID)
	if d.diskCache == nil {
		t.Fatal("switching away did not create a disk cache")
	}
	cacheDir := filepath.Join(store.Dir, "cache", "messages")
	if _, err := os.Stat(d.diskCache.Path()); err != nil {
		t.Fatalf("cache file missing before shutdown: %v", err)
	}
	// An orphan file simulates a tab whose state was already detached.
	if err := os.WriteFile(filepath.Join(cacheDir, "orphan.tmp"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	st.CloseMessageCaches()
	if d.diskCache != nil || d.cacheFull || d.cacheTail {
		t.Error("CloseMessageCaches did not detach the tab cache")
	}
	if len(st.cacheKey) != 0 {
		t.Error("CloseMessageCaches did not clear the process cache key")
	}
	if _, err := os.Stat(cacheDir); !os.IsNotExist(err) {
		t.Errorf("CloseMessageCaches left cache directory behind: %v", err)
	}
	st.CloseMessageCaches() // idempotent

	// A new process/state cleans anything left in cache/messages at startup.
	if err := os.MkdirAll(cacheDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cacheDir, "stale.kdc"), []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = New(store)
	if _, err := os.Stat(cacheDir); !os.IsNotExist(err) {
		t.Errorf("startup did not clear stale message caches: %v", err)
	}
}

func TestDiskCacheSpillReleasesHeapForManyTabs(t *testing.T) {
	p := v016Profile("disk-heap", "多标签内存连接")
	st, _ := newV016State(t, p)
	st.SetActiveProfile(nil, p.ID)
	const tabs = 10
	const payload = 2 << 20
	tabList := make([]WorkspaceTab, 0, tabs)
	for i := 0; i < tabs; i++ {
		name := fmt.Sprintf("topic-%d", i)
		tab := WorkspaceTab{ID: "topic:" + p.ID + ":" + name, Kind: TabTopic, Title: "Topic · " + name, Topic: name, ProfileID: p.ID}
		tabList = append(tabList, tab)
	}
	st.Tabs.Set(tabList)
	st.ActiveTabID.Set(tabList[0].ID)
	for i, tab := range tabList {
		func() {
			d := st.TopicDataFor(tab.ID, tab.Topic)
			d.Messages.Set([]kafka.MessageRecord{testCacheRecord(tab.Topic, int64(i), bytes.Repeat([]byte{byte('a' + i)}, payload))})
		}()
	}
	runtime.GC()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	released := st.clearInactiveCaches()
	wantReleased := int64((tabs - 1) * payload)
	if released < wantReleased {
		t.Fatalf("clearInactiveCaches released %d bytes, want >= %d", released, wantReleased)
	}
	for i, tab := range tabList {
		d := st.TopicDataFor(tab.ID, tab.Topic)
		if i == 0 {
			if len(d.Messages.Peek()) != 1 {
				t.Error("active tab messages were cleared")
			}
			continue
		}
		if len(d.Messages.Peek()) != 0 {
			t.Errorf("inactive tab %d still holds %d messages", i, len(d.Messages.Peek()))
		}
		if d.diskCache == nil {
			t.Errorf("inactive tab %d has no disk cache", i)
			continue
		}
		if _, err := os.Stat(d.diskCache.Path()); err != nil {
			t.Errorf("inactive tab %d cache missing: %v", i, err)
		}
	}
	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	if after.HeapAlloc >= before.HeapAlloc {
		t.Fatalf("heap did not fall after moving inactive tabs to disk: before=%d after=%d", before.HeapAlloc, after.HeapAlloc)
	}
	drop := int64(before.HeapAlloc) - int64(after.HeapAlloc)
	if drop < wantReleased/2 {
		t.Fatalf("heap fell by only %d bytes after spilling %d retained bytes", drop, wantReleased)
	}
	st.CloseMessageCaches()
	for i, tab := range tabList {
		if d := st.topicData[tab.ID]; d != nil && d.diskCache != nil {
			t.Errorf("tab %d cache survived shutdown cleanup", i)
		}
	}
}

func TestClearInactiveCachesSpillsPreviewAndHydratesOnSelect(t *testing.T) {
	p := v016Profile("release-cache", "释放缓存连接")
	st, _ := newV016State(t, p)
	st.SetActiveProfile(nil, p.ID)
	activeTab := WorkspaceTab{ID: "topic:" + p.ID + ":active", Kind: TabTopic, Title: "Topic · active", Topic: "active", ProfileID: p.ID}
	idleTab := WorkspaceTab{ID: "topic:" + p.ID + ":idle", Kind: TabTopic, Title: "Topic · idle", Topic: "idle", ProfileID: p.ID}
	st.Tabs.Set([]WorkspaceTab{activeTab, idleTab})
	st.ActiveTabID.Set(activeTab.ID)
	active := st.TopicDataFor(activeTab.ID, "active")
	idle := st.TopicDataFor(idleTab.ID, "idle")
	active.Messages.Set([]kafka.MessageRecord{testCacheRecord("active", 1, []byte("active-data"))})
	idle.Messages.Set([]kafka.MessageRecord{testCacheRecord("idle", 2, bytes.Repeat([]byte("I"), 512<<10))})
	activePathBefore := ""
	if active.diskCache != nil {
		activePathBefore = active.diskCache.Path()
	}
	_ = activePathBefore

	released := st.clearInactiveCaches()
	if released < 512<<10 {
		t.Fatalf("clearInactiveCaches released %d bytes, want at least the idle payload", released)
	}
	if len(active.Messages.Peek()) != 1 {
		t.Fatal("active tab messages were cleared by release")
	}
	if len(idle.Messages.Peek()) != 0 {
		t.Fatal("inactive preview messages were not moved off heap")
	}
	if idle.diskCache == nil {
		t.Fatal("inactive preview was dropped instead of spilled to disk")
	}
	idlePath := idle.diskCache.Path()
	if _, err := os.Stat(idlePath); err != nil {
		t.Fatalf("idle preview cache missing: %v", err)
	}
	// Selecting the idle tab restores the full preview and removes its cache.
	st.SelectTab(nil, idleTab.ID)
	got := idle.Messages.Peek()
	if len(got) != 1 || got[0].Offset != 2 || len(got[0].Value) != 512<<10 {
		t.Fatalf("hydrated idle preview = %d records, offset/len mismatch", len(got))
	}
	if _, err := os.Stat(idlePath); !os.IsNotExist(err) {
		t.Errorf("hydrated preview cache was not removed: %v", err)
	}
}

func TestLiveTailSpillsOlderRecordsToDiskAndCleansOnTabClose(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "big-orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "tail-disk"
	p.Name = "磁盘缓存实时消费"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-tail-disk"
	p.KafkaVersion = "3.7"
	st := newV014State(t, p)
	tab := WorkspaceTab{ID: "topic:" + p.ID + ":big-orders", Kind: TabTopic, Title: "Topic · big-orders", Topic: "big-orders", ProfileID: p.ID}
	other := WorkspaceTab{ID: "brokers:" + p.ID, Kind: TabBrokers, Title: "集群概览", ProfileID: p.ID}
	st.Tabs.Set([]WorkspaceTab{tab, other})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, tab.Topic)
	d.FetchLimit.Set("100")

	tt := ui.NewTester(func() {
		ui.Button("start").OnClick(func() { st.StartTail(ui.Current(), tab.ID) })
	}, 400, 200)
	t.Cleanup(tt.Close)
	if err := tt.Click("start"); err != nil {
		t.Fatalf("start tail: %v", err)
	}
	wait := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			tt.Frame()
			if cond() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("%s timed out; tailReceived=%d messages=%d cache=%v", what, d.TailReceived.Peek(), len(d.Messages.Peek()), d.diskCache != nil)
	}
	wait("tail running", func() bool { return d.TailRunning.Peek() })
	time.Sleep(150 * time.Millisecond)
	tt.Frame()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	prod, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	payload := bytes.Repeat([]byte("x"), 512<<10)
	const firstBatch = 20 // ~10 MiB, larger than the 8 MiB hot-memory budget
	for i := 0; i < firstBatch; i++ {
		rec := &kgo.Record{Topic: "big-orders", Partition: 0, Value: payload, Key: []byte(fmt.Sprintf("k%02d", i))}
		if err := prod.ProduceSync(ctx, rec).FirstErr(); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}
	wait("first live batch", func() bool {
		count, _ := topicCacheStats(d)
		return d.TailReceived.Peek() >= firstBatch && count >= firstBatch && len(d.Messages.Peek()) > 0
	})
	if d.diskCache == nil {
		t.Fatal("live tail did not create a disk cache")
	}
	cachePath := d.diskCache.Path()
	if info, err := os.Stat(cachePath); err != nil {
		t.Fatalf("live tail cache missing: %v", err)
	} else if info.Mode().Perm() != 0o600 {
		t.Errorf("live tail cache mode = %o, want 600", info.Mode().Perm())
	}
	hot := d.Messages.Peek()
	hotBytes := topicRetainedBytes(d)
	oneRecord := int64(kafka.MessageRetainedBytes(testCacheRecord("big-orders", 0, payload)))
	if len(hot) >= firstBatch {
		t.Fatalf("hot window kept all %d records; expected older records to spill", len(hot))
	}
	if hotBytes > MaxTailMemoryBytes+oneRecord {
		t.Fatalf("hot window retained %d bytes, want <= %d (8 MiB + one record)", hotBytes, MaxTailMemoryBytes+oneRecord)
	}
	if got, want := hot[len(hot)-1].Offset, int64(firstBatch-1); got != want {
		t.Fatalf("newest hot offset = %d, want %d", got, want)
	}
	statsCount, _ := d.diskCache.Stats()
	if statsCount != firstBatch {
		t.Errorf("disk cache count = %d, want full logical window %d", statsCount, firstBatch)
	}
	if statsCount <= len(hot) {
		t.Errorf("expected older records on disk: cache=%d hot=%d", statsCount, len(hot))
	}

	// Switching away while tailing releases the hot window and keeps writing
	// new records to the disk cache; switching back restores the newest hot
	// slice without duplicating records already loaded from disk.
	st.SelectTab(nil, other.ID)
	wait("background tail cleared hot window", func() bool { return len(d.Messages.Peek()) == 0 && d.TailRunning.Peek() })
	const extraBatch = 5
	for i := firstBatch; i < firstBatch+extraBatch; i++ {
		rec := &kgo.Record{Topic: "big-orders", Partition: 0, Value: payload, Key: []byte(fmt.Sprintf("k%02d", i))}
		if err := prod.ProduceSync(ctx, rec).FirstErr(); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}
	wait("background live batch", func() bool {
		count, _ := topicCacheStats(d)
		return d.TailReceived.Peek() >= firstBatch+extraBatch && count >= firstBatch+extraBatch
	})
	if len(d.Messages.Peek()) != 0 {
		t.Fatalf("background tail retained %d hot records", len(d.Messages.Peek()))
	}
	if statsCount, _ := d.diskCache.Stats(); statsCount != firstBatch+extraBatch {
		t.Fatalf("disk cache count after background batch = %d, want %d", statsCount, firstBatch+extraBatch)
	}

	st.SelectTab(nil, tab.ID)
	hydrated := d.Messages.Peek()
	if len(hydrated) == 0 {
		t.Fatal("switching back did not hydrate the hot tail from disk")
	}
	seen := map[string]bool{}
	for _, m := range hydrated {
		key := MessageKey(m)
		if seen[key] {
			t.Errorf("duplicate record %s after hydration", key)
		}
		seen[key] = true
	}
	if got, want := hydrated[len(hydrated)-1].Offset, int64(firstBatch+extraBatch-1); got != want {
		t.Errorf("hydrated newest offset = %d, want %d", got, want)
	}
	if len(hydrated) >= firstBatch+extraBatch {
		t.Errorf("hydrated window kept all %d records; hot memory cap not enforced", len(hydrated))
	}
	if selected := d.SelectedKey.Peek(); selected == "" || !containsMessageKey(hydrated, selected) {
		t.Errorf("selected key %q not valid after hydration", selected)
	}

	st.CloseTab(tab.ID)
	if d.diskCache != nil {
		t.Error("closing the tab did not detach its disk cache")
	}
	if _, err := os.Stat(cachePath); !os.IsNotExist(err) {
		t.Errorf("closing the tab did not delete its cache file: %v", err)
	}
	if len(d.Messages.Peek()) != 0 || d.TailRunning.Peek() {
		t.Errorf("closed tab kept messages=%d tailRunning=%v", len(d.Messages.Peek()), d.TailRunning.Peek())
	}
}

func TestSimultaneousClustersLiveTailCachesStayIsolated(t *testing.T) {
	clusterA := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer clusterA.Close()
	clusterB := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer clusterB.Close()

	mkProfile := func(id, name string, addrs []string) kafka.ClusterProfile {
		p := kafka.NewProfile()
		p.ID = id
		p.Name = name
		p.BootstrapServers = strings.Join(addrs, ",")
		p.ClientID = "kafkaduo-" + id
		p.KafkaVersion = "3.7"
		return p
	}
	pA := mkProfile("cluster-A", "集群A", clusterA.ListenAddrs())
	pB := mkProfile("cluster-B", "集群B", clusterB.ListenAddrs())
	st := newStateWithStore(t)
	st.Profiles.Set([]kafka.ClusterProfile{pA, pB})
	for _, p := range []kafka.ClusterProfile{pA, pB} {
		st.setConnState(p.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	}
	tabA := WorkspaceTab{ID: "topic:" + pA.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: pA.ID}
	tabB := WorkspaceTab{ID: "topic:" + pB.ID + ":orders", Kind: TabTopic, Title: "Topic · orders", Topic: "orders", ProfileID: pB.ID}
	st.Tabs.Set([]WorkspaceTab{tabA, tabB})
	st.ActiveTabID.Set(tabA.ID)
	st.ActiveProfileID.Set(pA.ID)
	dA := st.TopicDataFor(tabA.ID, "orders")
	dB := st.TopicDataFor(tabB.ID, "orders")

	tt := ui.NewTester(func() {
		ui.Button("startA").OnClick(func() { st.StartTail(ui.Current(), tabA.ID) })
		ui.Button("startB").OnClick(func() { st.StartTail(ui.Current(), tabB.ID) })
	}, 400, 200)
	t.Cleanup(tt.Close)
	if err := tt.Click("startA"); err != nil {
		t.Fatal(err)
	}
	if err := tt.Click("startB"); err != nil {
		t.Fatal(err)
	}
	wait := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			tt.Frame()
			if cond() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("%s timed out; A=%d B=%d", what, dA.TailReceived.Peek(), dB.TailReceived.Peek())
	}
	wait("both tails running", func() bool { return dA.TailRunning.Peek() && dB.TailRunning.Peek() })
	time.Sleep(200 * time.Millisecond)
	tt.Frame()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	produce := func(addrs []string, prefix string, count int) {
		t.Helper()
		prod, err := kgo.NewClient(kgo.SeedBrokers(addrs...))
		if err != nil {
			t.Fatal(err)
		}
		defer prod.Close()
		for i := 0; i < count; i++ {
			rec := &kgo.Record{Topic: "orders", Partition: 0, Key: []byte(fmt.Sprintf("%s-%d", prefix, i)), Value: []byte(fmt.Sprintf("%s-payload-%d", prefix, i))}
			if err := prod.ProduceSync(ctx, rec).FirstErr(); err != nil {
				t.Fatalf("produce %s/%d: %v", prefix, i, err)
			}
		}
	}
	const perCluster = 4
	produce(clusterA.ListenAddrs(), "A", perCluster)
	produce(clusterB.ListenAddrs(), "B", perCluster)
	wait("both clustered tails received", func() bool {
		countA, _ := topicCacheStats(dA)
		countB, _ := topicCacheStats(dB)
		return dA.TailReceived.Peek() >= perCluster && dB.TailReceived.Peek() >= perCluster &&
			countA >= perCluster && countB >= perCluster
	})

	pathA := dA.diskCache.Path()
	pathB := dB.diskCache.Path()
	if pathA == "" || pathB == "" || pathA == pathB {
		t.Fatalf("cache paths not isolated: A=%q B=%q", pathA, pathB)
	}
	loadedA, err := dA.diskCache.LoadAll()
	if err != nil || len(loadedA) != perCluster {
		t.Fatalf("A cache load = %d records err=%v", len(loadedA), err)
	}
	for _, m := range loadedA {
		if !strings.HasPrefix(string(m.Value), "A-payload-") {
			t.Errorf("A cache contains foreign record %q", m.Value)
		}
	}
	loadedB, err := dB.diskCache.LoadAll()
	if err != nil || len(loadedB) != perCluster {
		t.Fatalf("B cache load = %d records err=%v", len(loadedB), err)
	}
	for _, m := range loadedB {
		if !strings.HasPrefix(string(m.Value), "B-payload-") {
			t.Errorf("B cache contains foreign record %q", m.Value)
		}
	}

	// Focus B: A's hot window clears while its cache remains; B hydrates only
	// B records and never sees A's same-named topic.
	st.SelectTab(nil, tabB.ID)
	gotB := dB.Messages.Peek()
	if len(gotB) != perCluster {
		t.Fatalf("B hydrated records = %d, want %d", len(gotB), perCluster)
	}
	for _, m := range gotB {
		if !strings.HasPrefix(string(m.Value), "B-payload-") {
			t.Errorf("B hydrated foreign record %q", m.Value)
		}
	}
	if len(dA.Messages.Peek()) != 0 {
		t.Errorf("A kept %d hot records while B is active", len(dA.Messages.Peek()))
	}

	// Closing B removes only B's cache; A is restored with its own data.
	st.CloseTab(tabB.ID)
	if _, err := os.Stat(pathB); !os.IsNotExist(err) {
		t.Errorf("B cache not removed on close: %v", err)
	}
	if _, err := os.Stat(pathA); err != nil {
		t.Errorf("A cache was removed with B: %v", err)
	}
	gotA := dA.Messages.Peek()
	if len(gotA) != perCluster {
		t.Fatalf("A hydrated records = %d, want %d", len(gotA), perCluster)
	}
	for _, m := range gotA {
		if !strings.HasPrefix(string(m.Value), "A-payload-") {
			t.Errorf("A hydrated foreign record %q", m.Value)
		}
	}
	st.CloseTab(tabA.ID)
	for _, p := range []string{pathA, pathB} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Errorf("cache survived tab close: %s (%v)", p, err)
		}
	}
}
