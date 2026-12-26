// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"bufio"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"mygo-kafkatool/kafka"
)

// Message tab disk cache.
//
// Live tails and large preview windows can retain up to 48 MiB of message
// payloads per Topic tab. Keeping every inactive tab's window in memory is
// what makes a workspace with several connections and a dozen tabs grow to
// hundreds of MiB. Instead, a tab's retained window can live in a private
// per-tab file while only the newest hot slice (<= MaxTailMemoryBytes) stays
// in RAM. Each cache file is keyed by a hash of (profileID, tabID), created
// with 0600 permissions inside the app's 0700 cache directory, encrypted with
// AES-256-GCM using an in-memory per-process key, never shares data with
// another connection, and is deleted as soon as the tab is closed,
// disconnected, locked or evicted. Because the key is never persisted, cache
// files left by a crash are unreadable and are removed at next startup.
const (
	messageCacheMagic = "KDMC2\x00\x00\x00"
	// messageCacheFlushBytes bounds the temporary encoding buffer used while
	// appending a batch to disk.
	messageCacheFlushBytes = 256 << 10
	// messageCacheMaxRecord bounds one encoded record so a corrupt or
	// truncated cache file cannot trigger an enormous allocation on load.
	messageCacheMaxRecord = 256 << 20
	// messageCacheCompactDeadBytes is the minimum dead prefix that triggers
	// rewriting a cache file after trimming old records.
	messageCacheCompactDeadBytes = 4 << 20
)

// diskCacheEntry locates one retained record inside a cache file. weight is
// the same retained-byte estimate used by the in-memory message window so
// count and byte limits stay consistent between memory and disk.
type diskCacheEntry struct {
	offset int64
	weight int64
}

// messageDiskCache is a bounded, append-only binary log of MessageRecords.
// It is safe for concurrent use: the live tail goroutine appends flushed
// batches while the UI thread may load the hot tail after a tab switch.
type messageDiskCache struct {
	mu       sync.Mutex
	path     string
	file     *os.File
	aead     cipher.AEAD
	entries  []diskCacheEntry
	head     int
	count    int
	retained int64
	fileSize int64
	appended int64
	limit    int
	maxBytes int64
	closed   bool
}

// newMessageCacheAEAD builds the AES-256-GCM authenticator for a cache key.
func newMessageCacheAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) == 0 {
		return nil, errors.New("消息缓存密钥为空")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// openMessageDiskCache creates a fresh private cache file at path encrypted
// with key. The key is held only in process memory and never written to disk.
func openMessageDiskCache(path string, limit int, maxBytes int64, key []byte) (*messageDiskCache, error) {
	if limit < 1 {
		limit = 1
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("消息缓存路径为空")
	}
	aead, err := newMessageCacheAEAD(key)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, err
	}
	// Remove any stale entry first so an existing symlink can never redirect
	// the cache write outside the private cache directory.
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, err
	}
	if _, err := f.WriteAt([]byte(messageCacheMagic), 0); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, err
	}
	return &messageDiskCache{
		path:     path,
		file:     f,
		aead:     aead,
		fileSize: int64(len(messageCacheMagic)),
		limit:    limit,
		maxBytes: maxBytes,
	}, nil
}

// Path returns the private cache file path (used by tests and diagnostics).
func (c *messageDiskCache) Path() string {
	if c == nil {
		return ""
	}
	return c.path
}

// Stats returns the logical retained count and retained-byte estimate.
func (c *messageDiskCache) Stats() (count int, bytes int64) {
	if c == nil {
		return 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.count, c.retained
}

// TotalAppended returns the monotonic sequence number of the newest appended
// record. It lets a UI callback skip batches that a tab-switch hydration
// already loaded from disk.
func (c *messageDiskCache) TotalAppended() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.appended
}

// Close closes and removes the cache file immediately. It is idempotent.
func (c *messageDiskCache) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	var firstErr error
	if c.file != nil {
		if err := c.file.Close(); err != nil {
			firstErr = err
		}
		c.file = nil
	}
	for _, path := range []string{c.path, c.path + ".compact"} {
		if path == "" {
			continue
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
	}
	c.entries = nil
	c.head = 0
	c.count = 0
	c.retained = 0
	c.fileSize = 0
	return firstErr
}

// seal encrypts one encoded record and prefixes the random GCM nonce.
func (c *messageDiskCache) seal(plain []byte) ([]byte, error) {
	if c.aead == nil {
		return nil, errors.New("消息缓存密钥不可用")
	}
	ns := c.aead.NonceSize()
	out := make([]byte, ns, ns+len(plain)+c.aead.Overhead())
	if _, err := io.ReadFull(rand.Reader, out); err != nil {
		return nil, err
	}
	out = c.aead.Seal(out, out[:ns], plain, []byte(messageCacheMagic))
	return out, nil
}

// Append writes a batch of records to the cache, then trims the oldest
// retained records to the configured count and retained-byte limits. The
// returned [seqStart, seqEnd) range identifies the appended records. On error
// the cache is rolled back to its prior logical state.
func (c *messageDiskCache) Append(batch []kafka.MessageRecord) (seqStart, seqEnd int64, err error) {
	if c == nil {
		return 0, 0, errors.New("消息缓存不可用")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.appendLocked(batch)
}

func (c *messageDiskCache) appendLocked(batch []kafka.MessageRecord) (seqStart, seqEnd int64, err error) {
	if c.closed || c.file == nil {
		return c.appended, c.appended, errors.New("消息缓存已关闭")
	}
	if len(batch) == 0 {
		return c.appended, c.appended, nil
	}
	startSize := c.fileSize
	startSeq := c.appended
	newEntries := make([]diskCacheEntry, 0, len(batch))
	pending := make([]byte, 0, min(len(batch)*256, messageCacheFlushBytes))
	pendingOffset := startSize
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		if _, werr := c.file.WriteAt(pending, pendingOffset); werr != nil {
			return werr
		}
		pendingOffset += int64(len(pending))
		pending = pending[:0]
		return nil
	}
	rollback := func() {
		_ = c.file.Truncate(startSize)
		c.fileSize = startSize
	}
	for i := range batch {
		plain := encodeCachedMessage(batch[i])
		payload, serr := c.seal(plain)
		if serr != nil {
			rollback()
			return startSeq, startSeq, fmt.Errorf("加密消息磁盘缓存失败：%w", serr)
		}
		if len(payload) > messageCacheMaxRecord {
			rollback()
			return startSeq, startSeq, fmt.Errorf("消息过大（%d 字节），无法写入磁盘缓存", len(payload))
		}
		newEntries = append(newEntries, diskCacheEntry{
			offset: pendingOffset + int64(len(pending)),
			weight: int64(kafka.MessageRetainedBytes(batch[i])),
		})
		pending = binary.BigEndian.AppendUint32(pending, uint32(len(payload)))
		pending = append(pending, payload...)
		if len(pending) >= messageCacheFlushBytes {
			if ferr := flush(); ferr != nil {
				rollback()
				return startSeq, startSeq, ferr
			}
		}
	}
	if ferr := flush(); ferr != nil {
		rollback()
		return startSeq, startSeq, ferr
	}
	c.entries = append(c.entries, newEntries...)
	c.fileSize = pendingOffset
	c.appended += int64(len(batch))
	c.count += len(batch)
	for i := range batch {
		c.retained += int64(kafka.MessageRetainedBytes(batch[i]))
	}
	c.trimLocked()
	return startSeq, c.appended, nil
}

// Replace truncates the cache and writes msgs as its complete window.
func (c *messageDiskCache) Replace(msgs []kafka.MessageRecord) error {
	if c == nil {
		return errors.New("消息缓存不可用")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.file == nil {
		return errors.New("消息缓存已关闭")
	}
	if err := c.file.Truncate(int64(len(messageCacheMagic))); err != nil {
		return err
	}
	if _, err := c.file.WriteAt([]byte(messageCacheMagic), 0); err != nil {
		return err
	}
	c.entries = c.entries[:0]
	c.head = 0
	c.count = 0
	c.retained = 0
	c.fileSize = int64(len(messageCacheMagic))
	c.appended = 0
	if len(msgs) == 0 {
		return nil
	}
	_, _, err := c.appendLocked(msgs)
	return err
}

// trimLocked drops the oldest entries until both count and byte limits hold
// (always retaining at least the newest record), then compacts the file when
// enough dead bytes accumulated.
func (c *messageDiskCache) trimLocked() {
	for c.count > 0 && (c.count > c.limit || (c.maxBytes > 0 && c.retained > c.maxBytes && c.count > 1)) {
		if c.head >= len(c.entries) {
			break
		}
		e := c.entries[c.head]
		c.retained -= e.weight
		c.count--
		c.head++
	}
	if c.head > 1024 && c.head*2 >= len(c.entries) {
		c.entries = append([]diskCacheEntry(nil), c.entries[c.head:]...)
		c.head = 0
	}
	if c.head >= len(c.entries) {
		return
	}
	deadStart := int64(len(messageCacheMagic))
	liveStart := c.entries[c.head].offset
	if liveStart <= deadStart {
		return
	}
	dead := liveStart - deadStart
	live := c.fileSize - liveStart
	if dead >= messageCacheCompactDeadBytes || (dead > 1<<20 && dead >= live) {
		_ = c.compactLocked()
	}
}

// compactLocked rewrites only the retained tail of the cache file, keeping
// the same private path and record order.
func (c *messageDiskCache) compactLocked() error {
	if c.head <= 0 || c.head >= len(c.entries) || c.file == nil {
		return nil
	}
	start := c.entries[c.head].offset
	tailLen := c.fileSize - start
	if tailLen < 0 {
		return errors.New("消息缓存索引损坏")
	}
	tmpPath := c.path + ".compact"
	_ = os.Remove(tmpPath)
	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_ = tmp.Chmod(0o600)
	fail := func(cerr error) error {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return cerr
	}
	if _, err := tmp.Write([]byte(messageCacheMagic)); err != nil {
		return fail(err)
	}
	if tailLen > 0 {
		src := io.NewSectionReader(c.file, start, tailLen)
		if _, err := io.CopyN(tmp, src, tailLen); err != nil {
			return fail(err)
		}
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := c.file.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, c.path); err != nil {
		// Reopen the untouched old file so the cache remains usable.
		c.file, _ = os.OpenFile(c.path, os.O_RDWR, 0o600)
		_ = os.Remove(tmpPath)
		return err
	}
	f, err := os.OpenFile(c.path, os.O_RDWR, 0o600)
	if err != nil {
		c.file = nil
		return err
	}
	c.file = f
	delta := start - int64(len(messageCacheMagic))
	for i := c.head; i < len(c.entries); i++ {
		c.entries[i].offset -= delta
	}
	c.entries = append([]diskCacheEntry(nil), c.entries[c.head:]...)
	c.head = 0
	c.fileSize = int64(len(messageCacheMagic)) + tailLen
	return nil
}

// LoadAll reads every retained record in order.
func (c *messageDiskCache) LoadAll() ([]kafka.MessageRecord, error) {
	msgs, _, err := c.LoadTailWithSeq(0)
	return msgs, err
}

// LoadTail reads the newest retained records that fit maxBytes (0 loads all)
// along with the current append sequence. At least the newest record is
// returned even when it alone exceeds maxBytes.
func (c *messageDiskCache) LoadTail(maxBytes int64) ([]kafka.MessageRecord, error) {
	msgs, _, err := c.LoadTailWithSeq(maxBytes)
	return msgs, err
}

// LoadTailWithSeq is LoadTail plus the cache's monotonic appended sequence so
// the caller can discard already-loaded batches from queued UI callbacks.
func (c *messageDiskCache) LoadTailWithSeq(maxBytes int64) ([]kafka.MessageRecord, int64, error) {
	if c == nil {
		return nil, 0, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.file == nil || c.count == 0 || c.head >= len(c.entries) {
		return nil, c.appended, nil
	}
	start := len(c.entries)
	var total int64
	for i := len(c.entries) - 1; i >= c.head; i-- {
		w := c.entries[i].weight
		if maxBytes > 0 && i < len(c.entries)-1 && total+w > maxBytes {
			break
		}
		total += w
		start = i
	}
	if start >= len(c.entries) {
		return nil, c.appended, nil
	}
	out := make([]kafka.MessageRecord, 0, len(c.entries)-start)
	startOffset := c.entries[start].offset
	section := io.NewSectionReader(c.file, startOffset, c.fileSize-startOffset)
	reader := bufio.NewReaderSize(section, 256<<10)
	ns := c.aead.NonceSize()
	for i := start; i < len(c.entries); i++ {
		sealed, err := readCachedBlock(reader)
		if err != nil {
			return nil, c.appended, fmt.Errorf("读取消息磁盘缓存失败：%w", err)
		}
		if len(sealed) < ns+c.aead.Overhead() {
			return nil, c.appended, errors.New("读取消息磁盘缓存失败：记录长度异常")
		}
		plain, err := c.aead.Open(nil, sealed[:ns], sealed[ns:], []byte(messageCacheMagic))
		if err != nil {
			return nil, c.appended, errors.New("读取消息磁盘缓存失败：校验失败")
		}
		rec, err := decodeCachedMessage(plain)
		if err != nil {
			return nil, c.appended, fmt.Errorf("读取消息磁盘缓存失败：%w", err)
		}
		out = append(out, rec)
	}
	return out, c.appended, nil
}

// encodeCachedMessage serializes one record into a compact binary payload.
func encodeCachedMessage(m kafka.MessageRecord) []byte {
	buf := make([]byte, 0, len(m.Key)+len(m.Value)+len(m.KeyPreview)+len(m.ValPreview)+96)
	buf = appendCacheString(buf, m.Topic)
	buf = binary.AppendVarint(buf, int64(m.Partition))
	buf = binary.AppendVarint(buf, m.Offset)
	buf = binary.AppendVarint(buf, m.Timestamp)
	buf = appendCacheBytes(buf, m.Key)
	buf = appendCacheBytes(buf, m.Value)
	buf = binary.AppendUvarint(buf, uint64(len(m.Headers)))
	for i := range m.Headers {
		buf = appendCacheString(buf, m.Headers[i].Key)
		buf = appendCacheBytes(buf, m.Headers[i].Value)
	}
	buf = binary.AppendUvarint(buf, uint64(m.KeySize))
	buf = binary.AppendUvarint(buf, uint64(m.ValueSize))
	if m.Tombstone {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	buf = appendCacheString(buf, m.KeyPreview)
	buf = appendCacheString(buf, m.ValPreview)
	buf = binary.AppendVarint(buf, m.PartitionStart)
	buf = binary.AppendVarint(buf, m.PartitionEnd)
	return buf
}

func appendCacheString(buf []byte, s string) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(s)))
	return append(buf, s...)
}

func appendCacheBytes(buf []byte, b []byte) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(b)))
	return append(buf, b...)
}

type cacheReader struct {
	b []byte
	i int
}

func (r *cacheReader) uvarint() (uint64, bool) {
	v, n := binary.Uvarint(r.b[r.i:])
	if n <= 0 {
		return 0, false
	}
	r.i += n
	return v, true
}

func (r *cacheReader) varint() (int64, bool) {
	v, n := binary.Varint(r.b[r.i:])
	if n <= 0 {
		return 0, false
	}
	r.i += n
	return v, true
}

func (r *cacheReader) bytes() ([]byte, bool) {
	n, ok := r.uvarint()
	if !ok || n > uint64(len(r.b)-r.i) {
		return nil, false
	}
	if n == 0 {
		return nil, true
	}
	out := make([]byte, int(n))
	copy(out, r.b[r.i:r.i+int(n)])
	r.i += int(n)
	return out, true
}

func (r *cacheReader) str() (string, bool) {
	n, ok := r.uvarint()
	if !ok || n > uint64(len(r.b)-r.i) {
		return "", false
	}
	s := string(r.b[r.i : r.i+int(n)])
	r.i += int(n)
	return s, true
}

func decodeCachedMessage(payload []byte) (kafka.MessageRecord, error) {
	var m kafka.MessageRecord
	r := cacheReader{b: payload}
	if v, ok := r.str(); ok {
		m.Topic = v
	} else {
		return m, errors.New("消息缓存记录损坏（topic）")
	}
	if v, ok := r.varint(); ok {
		m.Partition = int32(v)
	} else {
		return m, errors.New("消息缓存记录损坏（partition）")
	}
	if v, ok := r.varint(); ok {
		m.Offset = v
	} else {
		return m, errors.New("消息缓存记录损坏（offset）")
	}
	if v, ok := r.varint(); ok {
		m.Timestamp = v
	} else {
		return m, errors.New("消息缓存记录损坏（timestamp）")
	}
	if v, ok := r.bytes(); ok {
		m.Key = v
	} else {
		return m, errors.New("消息缓存记录损坏（key）")
	}
	if v, ok := r.bytes(); ok {
		m.Value = v
	} else {
		return m, errors.New("消息缓存记录损坏（value）")
	}
	hc, ok := r.uvarint()
	if !ok || hc > uint64(len(payload)) {
		return m, errors.New("消息缓存记录损坏（headers）")
	}
	if hc > 0 {
		m.Headers = make([]kafka.MessageHeader, 0, int(hc))
		for i := uint64(0); i < hc; i++ {
			hk, ok := r.str()
			if !ok {
				return m, errors.New("消息缓存记录损坏（header key）")
			}
			hv, ok := r.bytes()
			if !ok {
				return m, errors.New("消息缓存记录损坏（header value）")
			}
			m.Headers = append(m.Headers, kafka.MessageHeader{Key: hk, Value: hv})
		}
	}
	if v, ok := r.uvarint(); ok {
		m.KeySize = int(v)
	} else {
		return m, errors.New("消息缓存记录损坏（key size）")
	}
	if v, ok := r.uvarint(); ok {
		m.ValueSize = int(v)
	} else {
		return m, errors.New("消息缓存记录损坏（value size）")
	}
	if r.i >= len(r.b) {
		return m, errors.New("消息缓存记录损坏（tombstone）")
	}
	m.Tombstone = r.b[r.i] != 0
	r.i++
	if v, ok := r.str(); ok {
		m.KeyPreview = v
	} else {
		return m, errors.New("消息缓存记录损坏（key preview）")
	}
	if v, ok := r.str(); ok {
		m.ValPreview = v
	} else {
		return m, errors.New("消息缓存记录损坏（value preview）")
	}
	if v, ok := r.varint(); ok {
		m.PartitionStart = v
	} else {
		return m, errors.New("消息缓存记录损坏（partition start）")
	}
	if v, ok := r.varint(); ok {
		m.PartitionEnd = v
	} else {
		return m, errors.New("消息缓存记录损坏（partition end）")
	}
	if r.i != len(r.b) {
		return m, errors.New("消息缓存记录包含多余数据")
	}
	return m, nil
}

func readCachedBlock(r *bufio.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(hdr[:])
	if size == 0 || size > messageCacheMaxRecord {
		return nil, fmt.Errorf("消息缓存记录长度异常：%d", size)
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// hashMessageCacheFile derives an opaque filename from the owning profile and
// tab IDs so user-controlled topic names never become path components and two
// connections can never share a cache file.
func hashMessageCacheFile(profileID, tabID string) string {
	parts := []string{profileID, tabID}
	h := sha256.New()
	var lenBuf [8]byte
	for _, part := range parts {
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(part)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil)) + ".kdc"
}
