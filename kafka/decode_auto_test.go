// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

func gzipBytes(t *testing.T, in []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(in); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func zlibBytes(t *testing.T, in []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zlib.NewWriter(&buf)
	if _, err := zw.Write(in); err != nil {
		t.Fatalf("zlib write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zlib close: %v", err)
	}
	return buf.Bytes()
}

func TestSmartDecodeJSONAndXML(t *testing.T) {
	jsonRes := SmartDecodeBytes([]byte(`{"b":1,"a":"x"}`))
	if jsonRes.Format != "JSON" {
		t.Fatalf("JSON format = %q, want JSON", jsonRes.Format)
	}
	if !json.Valid([]byte(jsonRes.Text)) {
		t.Errorf("decoded JSON is not valid: %q", jsonRes.Text)
	}
	if !strings.Contains(jsonRes.Text, "\n") {
		t.Errorf("JSON should be pretty-printed, got %q", jsonRes.Text)
	}

	xmlRes := SmartDecodeBytes([]byte(`<root><a>1</a><b>two</b></root>`))
	if xmlRes.Format != "XML" {
		t.Fatalf("XML format = %q, want XML", xmlRes.Format)
	}
	if !strings.Contains(xmlRes.Text, "\n") || !strings.Contains(xmlRes.Text, "<b>two</b>") {
		t.Errorf("XML should be pretty-printed, got %q", xmlRes.Text)
	}

	textRes := SmartDecodeBytes([]byte("plain text message"))
	if textRes.Format != "Text" || textRes.Text != "plain text message" {
		t.Errorf("Text result = %+v", textRes)
	}
}

func TestSmartDecodeCompressionAndBase64Chains(t *testing.T) {
	payload := []byte(`{"orderId":"A-1","amount":42}`)

	gz := SmartDecodeBytes(gzipBytes(t, payload))
	if gz.Format != "JSON" || !strings.Contains(gz.Text, "orderId") {
		t.Fatalf("gzip result = %+v", gz)
	}
	if !strings.Contains(strings.Join(gz.Chain, ">"), "Gzip") {
		t.Errorf("gzip chain = %v, want Gzip step", gz.Chain)
	}

	zl := SmartDecodeBytes(zlibBytes(t, payload))
	if zl.Format != "JSON" || !strings.Contains(zl.Text, "amount") {
		t.Fatalf("zlib result = %+v", zl)
	}

	b64 := []byte(base64.StdEncoding.EncodeToString(payload))
	b64Res := SmartDecodeBytes(b64)
	if b64Res.Format != "JSON" || !strings.Contains(b64Res.Text, "orderId") {
		t.Fatalf("base64 result = %+v", b64Res)
	}

	// base64(gzip(json)) exercises nested decoding.
	nested := []byte(base64.StdEncoding.EncodeToString(gzipBytes(t, payload)))
	nestedRes := SmartDecodeBytes(nested)
	if nestedRes.Format != "JSON" || !strings.Contains(nestedRes.Text, "orderId") {
		t.Fatalf("nested result = %+v", nestedRes)
	}
	if len(nestedRes.Chain) < 2 || nestedRes.Chain[0] != "Base64" || nestedRes.Chain[1] != "Gzip" {
		t.Errorf("nested chain = %v, want Base64 + Gzip", nestedRes.Chain)
	}
}

func TestSmartDecodeProtobufWire(t *testing.T) {
	// field 1 varint 150, field 2 string "hello"
	raw := []byte{0x08, 0x96, 0x01, 0x12, 0x05, 'h', 'e', 'l', 'l', 'o'}
	res := SmartDecodeBytes(raw)
	if res.Format != "Protobuf" {
		t.Fatalf("Protobuf format = %q (text=%q)", res.Format, res.Text)
	}
	if !strings.Contains(res.Text, "1: 150") || !strings.Contains(res.Text, `2: "hello"`) {
		t.Errorf("Protobuf text = %q", res.Text)
	}

	// Nested message: field 1 varint 1, field 3 nested { field 1: "x" }.
	nested := []byte{0x08, 0x01, 0x1a, 0x03, 0x0a, 0x01, 'x'}
	nres := SmartDecodeBytes(nested)
	if nres.Format != "Protobuf" || !strings.Contains(nres.Text, `1: "x"`) {
		t.Errorf("nested protobuf = %+v", nres)
	}
}

func TestSmartDecodeMsgpack(t *testing.T) {
	// map {"a": 1, "b": "x"}
	raw := []byte{0x82, 0xa1, 'a', 0x01, 0xa1, 'b', 0xa1, 'x'}
	res := SmartDecodeBytes(raw)
	if res.Format != "MsgPack" {
		t.Fatalf("MsgPack format = %q (text=%q)", res.Format, res.Text)
	}
	if !strings.Contains(res.Text, `"a": 1`) || !strings.Contains(res.Text, `"b": "x"`) {
		t.Errorf("MsgPack text = %q", res.Text)
	}

	// array [1, "two", true]
	arr := []byte{0x93, 0x01, 0xa3, 't', 'w', 'o', 0xc3}
	ares := SmartDecodeBytes(arr)
	if ares.Format != "MsgPack" || !strings.Contains(ares.Text, "two") || !strings.Contains(ares.Text, "true") {
		t.Errorf("MsgPack array = %+v", ares)
	}
}

func TestSmartDecodeAvroContainer(t *testing.T) {
	var buf bytes.Buffer
	buf.WriteString("Obj\x01")
	// metadata map: one entry avro.schema = "string"
	buf.WriteByte(0x02)
	buf.WriteByte(byte(11 << 1)) // key length 11 (zigzag)
	buf.WriteString("avro.schema")
	schema := []byte(`"string"`)
	buf.WriteByte(byte(len(schema) << 1))
	buf.Write(schema)
	buf.WriteByte(0x00) // end of metadata map
	sync := bytes.Repeat([]byte{0x5a}, 16)
	buf.Write(sync)
	// one block with two string records: "hello", "world"
	data := append([]byte{byte(5 << 1)}, []byte("hello")...)
	data = append(data, append([]byte{byte(5 << 1)}, []byte("world")...)...)
	buf.WriteByte(byte(2 << 1))         // record count 2
	buf.WriteByte(byte(len(data) << 1)) // block byte size
	buf.Write(data)
	buf.Write(sync)

	res := SmartDecodeBytes(buf.Bytes())
	if res.Format != "Avro" {
		t.Fatalf("Avro format = %q (text=%q)", res.Format, res.Text)
	}
	if !strings.Contains(res.Text, "hello") || !strings.Contains(res.Text, "world") {
		t.Errorf("Avro text = %q", res.Text)
	}
}

func TestSmartDecodeBinaryFallbackHex(t *testing.T) {
	raw := []byte{0x00, 0xff, 0x10, 0x80, 0xfe, 0x01}
	res := SmartDecodeBytes(raw)
	if res.Format != "Hex" {
		t.Fatalf("fallback format = %q (text=%q)", res.Format, res.Text)
	}
	if !strings.Contains(res.Text, "00 ff 10") {
		t.Errorf("hex dump = %q", res.Text)
	}
	if SmartFormatLabel(res) == "" {
		t.Error("SmartFormatLabel should not be empty")
	}
}

func TestDecodeBytesAutoMode(t *testing.T) {
	raw := gzipBytes(t, []byte(`{"ok":true}`))
	got := DecodeBytes(raw, DecodeAuto)
	if !strings.Contains(got, "ok") || !strings.Contains(got, "\n") {
		t.Errorf("DecodeBytes(auto) = %q", got)
	}
	if SmartDecodeBytes(nil).Format != "Empty" {
		t.Errorf("empty input should decode as Empty")
	}
}
