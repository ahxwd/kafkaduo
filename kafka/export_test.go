// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

// maxWriteRecorder records the largest single Write call so tests can assert
// the export really streams in bounded chunks instead of one giant buffer.
type maxWriteRecorder struct {
	total    int
	maxWrite int
}

func (w *maxWriteRecorder) Write(p []byte) (int, error) {
	w.total += len(p)
	if len(p) > w.maxWrite {
		w.maxWrite = len(p)
	}
	return len(p), nil
}

func exportSampleRecords(n int, valueBytes int) []MessageRecord {
	recs := make([]MessageRecord, 0, n)
	for i := 0; i < n; i++ {
		val := []byte(fmt.Sprintf(`{"id":%d,"payload":%q}`, i, strings.Repeat("x", valueBytes)))
		recs = append(recs, MessageRecord{
			Topic: "orders", Partition: int32(i % 4), Offset: int64(i), Timestamp: 1700000000000 + int64(i),
			Key: []byte(fmt.Sprintf("k-%d", i)), Value: val,
			KeySize: len("k-0"), ValueSize: len(val),
			Headers: []MessageHeader{{Key: "trace", Value: []byte("t-1")}},
		})
	}
	return recs
}

func TestExportMessagesToMatchesWrapper(t *testing.T) {
	recs := exportSampleRecords(5, 32)
	for _, format := range []string{"json", "csv", "txt"} {
		var streamed bytes.Buffer
		if err := ExportMessagesTo(&streamed, recs, format, DecodeJSON); err != nil {
			t.Fatalf("%s stream: %v", format, err)
		}
		wrapped, err := ExportMessages(recs, format, DecodeJSON)
		if err != nil {
			t.Fatalf("%s wrapper: %v", format, err)
		}
		if streamed.String() != string(wrapped) {
			t.Errorf("%s streamed output differs from wrapper\nstreamed=%s\nwrapped=%s", format, streamed.String(), wrapped)
		}
		// Every export format is value-only: no topic/offset/key/header
		// envelope and no app-constructed JSON report.
		txt := streamed.String()
		if strings.Contains(txt, `"messages"`) || strings.Contains(txt, `"topic"`) ||
			strings.Contains(txt, "topic,partition,offset") || strings.Contains(txt, "Topic: ") {
			t.Errorf("%s export should only contain values, got:\n%s", format, txt)
		}
		lines := strings.Split(strings.TrimSuffix(txt, "\n"), "\n")
		if len(lines) != len(recs) {
			t.Fatalf("%s export lines = %d, want %d", format, len(lines), len(recs))
		}
		for i, r := range recs {
			if lines[i] != string(r.Value) {
				t.Errorf("%s export line %d = %q, want raw value %q", format, i, lines[i], string(r.Value))
			}
		}
	}
	// Empty record sets export nothing.
	for _, format := range []string{"json", "csv", "txt"} {
		var buf bytes.Buffer
		if err := ExportMessagesTo(&buf, nil, format, DecodeText); err != nil {
			t.Fatal(err)
		}
		if buf.Len() != 0 {
			t.Errorf("empty %s export = %q, want empty", format, buf.String())
		}
	}
	// Values decode according to the selected mode, still one value per line.
	var txtBuf bytes.Buffer
	if err := ExportMessagesTo(&txtBuf, recs[:2], "txt", DecodeText); err != nil {
		t.Fatal(err)
	}
	txt := txtBuf.String()
	if strings.Count(txt, "\n") != 2 {
		t.Errorf("text export should have one line per selected record: %q", txt)
	}
	if strings.Contains(txt, "trace") || strings.Contains(txt, "k-0") {
		t.Errorf("text export should not include key/header metadata: %q", txt)
	}
	if err := ExportMessagesTo(&bytes.Buffer{}, recs, "xml", DecodeText); err == nil {
		t.Error("expected error for unknown format")
	}
}

// TestExportMessagesStreamsChunks verifies a large export is written to the
// destination in bounded chunks rather than a single full-document write.
func TestExportMessagesStreamsChunks(t *testing.T) {
	recs := exportSampleRecords(200, 1024) // ~200 KiB of payload
	for _, format := range []string{"json", "csv"} {
		w := &maxWriteRecorder{}
		if err := ExportMessagesTo(w, recs, format, DecodeText); err != nil {
			t.Fatalf("%s export: %v", format, err)
		}
		if w.total < 200*1024 {
			t.Fatalf("%s export wrote only %d bytes", format, w.total)
		}
		if w.maxWrite > 64*1024 {
			t.Errorf("%s export wrote a %d-byte chunk, want streaming chunks <= 64 KiB", format, w.maxWrite)
		}
	}
}

func TestExportMessagesDoesNotRetainDecodedList(t *testing.T) {
	// The streaming exporter decodes one record at a time; exporting the same
	// data twice must allocate roughly the same per-record working set and not
	// build a full []ExportedMessage slice. AllocsPerRun stays proportional to
	// record count only (per-record decode), which is checked via the chunked
	// writer path plus a bounded single-record test.
	recs := exportSampleRecords(1, 64)
	var buf bytes.Buffer
	allocs := testing.AllocsPerRun(5, func() {
		buf.Reset()
		if err := ExportMessagesTo(&buf, recs, "json", DecodeText); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > 60 {
		t.Errorf("single-record streaming export allocated %.1f objects, want bounded per-record work", allocs)
	}
}

func BenchmarkExportMessagesToJSON(b *testing.B) {
	recs := exportSampleRecords(1000, 128)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w := &maxWriteRecorder{}
		if err := ExportMessagesTo(w, recs, "json", DecodeText); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkExportMessagesToCSV(b *testing.B) {
	recs := exportSampleRecords(1000, 128)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w := &maxWriteRecorder{}
		if err := ExportMessagesTo(w, recs, "csv", DecodeText); err != nil {
			b.Fatal(err)
		}
	}
}
