// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"bytes"
	"compress/bzip2"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

// maxSmartDecodedBytes caps the bytes a smart decoder will inflate or expand
// from a compressed / encoded payload, so a tiny gzip bomb cannot exhaust
// memory while inspecting one message.
const maxSmartDecodedBytes = 8 << 20

// SmartDecodeResult is the outcome of the automatic ("auto") message decoder.
// Format names the detected payload format, Text is the formatted rendering,
// Chain lists every wrapper that was peeled (for example Gzip → Base64 → JSON)
// and Note carries an optional truncation or caveat hint.
type SmartDecodeResult struct {
	Format string   `json:"format"`
	Text   string   `json:"text"`
	Chain  []string `json:"chain,omitempty"`
	Note   string   `json:"note,omitempty"`
}

// SmartDecodeBytes detects the payload format of b without any schema
// configuration and renders it in a readable form. Supported formats:
// JSON, XML, Protobuf (wire format), MessagePack, Avro container files
// (embedded schema), Gzip / Zlib / Bzip2 compressed payloads and Base64
// encoded text. Unknown UTF-8 payloads render as text and unknown binary
// payloads fall back to a hex dump.
func SmartDecodeBytes(b []byte) SmartDecodeResult {
	res := smartDecode(b, 0)
	if res.Text == "" && res.Format == "" {
		res.Format = "Text"
	}
	return res
}

func smartDecode(b []byte, depth int) SmartDecodeResult {
	if len(b) == 0 {
		return SmartDecodeResult{Format: "Empty", Text: ""}
	}
	if depth > 4 {
		return SmartDecodeResult{Format: "Text", Text: string(b)}
	}
	// Compressed wrappers first: their magic bytes are unambiguous.
	if len(b) >= 2 && b[0] == 0x1f && b[1] == 0x8b {
		if out, err := gunzipLimited(b); err == nil {
			inner := smartDecode(out, depth+1)
			inner.Chain = append([]string{"Gzip"}, inner.Chain...)
			return inner
		}
	}
	if len(b) >= 2 && b[0] == 0x78 && (int(b[0])<<8|int(b[1]))%31 == 0 {
		if out, err := zlibLimited(b); err == nil {
			inner := smartDecode(out, depth+1)
			inner.Chain = append([]string{"Zlib"}, inner.Chain...)
			return inner
		}
	}
	if len(b) >= 3 && b[0] == 'B' && b[1] == 'Z' && b[2] == 'h' {
		if out, ok := bzip2Limited(b); ok {
			inner := smartDecode(out, depth+1)
			inner.Chain = append([]string{"Bzip2"}, inner.Chain...)
			return inner
		}
	}
	// Avro container file: "Obj\x01" magic.
	if len(b) >= 4 && bytes.Equal(b[:4], []byte("Obj\x01")) {
		if res, ok := decodeAvroContainer(b); ok {
			res.Chain = append([]string{"Avro"}, res.Chain...)
			return res
		}
	}
	if utf8.Valid(b) && isPrintableText(b) {
		trimmed := bytes.TrimSpace(b)
		if len(trimmed) > 0 {
			// Base64 text (possibly wrapping JSON, gzip, protobuf, ...).
			if dec, ok := tryBase64Text(trimmed); ok {
				inner := smartDecode(dec, depth+1)
				if inner.Format != "Hex" && inner.Format != "Empty" {
					inner.Chain = append([]string{"Base64"}, inner.Chain...)
					return inner
				}
			}
			if (trimmed[0] == '{' || trimmed[0] == '[') && json.Valid(trimmed) {
				var v any
				if err := json.Unmarshal(trimmed, &v); err == nil {
					if out, err := json.MarshalIndent(v, "", "  "); err == nil {
						return SmartDecodeResult{Format: "JSON", Text: string(out)}
					}
				}
			}
			if trimmed[0] == '<' {
				if out := prettyXML(trimmed); out != "" {
					return SmartDecodeResult{Format: "XML", Text: out}
				}
			}
		}
		return SmartDecodeResult{Format: "Text", Text: string(b)}
	}
	// Binary payloads: try the schema-less decoders in order of confidence.
	if out, ok := decodeProtobufWire(b); ok {
		return SmartDecodeResult{Format: "Protobuf", Text: out}
	}
	if out, ok := decodeMsgpack(b); ok {
		return SmartDecodeResult{Format: "MsgPack", Text: out}
	}
	return SmartDecodeResult{
		Format: "Hex",
		Text:   fmt.Sprintf("（未识别的二进制数据，共 %d 字节，以下为十六进制预览）\n%s", len(b), HexDump(b, 512)),
	}
}

func gunzipLimited(b []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	return readLimited(zr)
}

func zlibLimited(b []byte) ([]byte, error) {
	zr, err := zlib.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	return readLimited(zr)
}

func bzip2Limited(b []byte) ([]byte, bool) {
	zr := bzip2.NewReader(bytes.NewReader(b))
	out, err := readLimited(zr)
	if err != nil {
		return nil, false
	}
	return out, true
}

func readLimited(r io.Reader) ([]byte, error) {
	out, err := io.ReadAll(io.LimitReader(r, maxSmartDecodedBytes+1))
	if err != nil {
		return nil, err
	}
	if len(out) > maxSmartDecodedBytes {
		out = out[:maxSmartDecodedBytes]
	}
	return out, nil
}

// tryBase64Text decodes t when it looks like a standard base64 string.
func tryBase64Text(t []byte) ([]byte, bool) {
	if len(t) < 8 || len(t) > 1<<20 {
		return nil, false
	}
	for _, c := range t {
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '+', c == '/', c == '=', c == '-', c == '_':
		default:
			return nil, false
		}
	}
	s := string(t)
	if dec, err := base64.StdEncoding.DecodeString(s); err == nil && len(dec) >= 4 {
		return dec, true
	}
	if dec, err := base64.RawStdEncoding.DecodeString(s); err == nil && len(dec) >= 4 {
		return dec, true
	}
	if dec, err := base64.URLEncoding.DecodeString(s); err == nil && len(dec) >= 4 {
		return dec, true
	}
	if dec, err := base64.RawURLEncoding.DecodeString(s); err == nil && len(dec) >= 4 {
		return dec, true
	}
	return nil, false
}

// ---------------------------------------------------------------------------
// Protobuf wire format (schema-less)
// ---------------------------------------------------------------------------

type protoField struct {
	num      int
	wire     int
	varint   uint64
	fixed64  uint64
	fixed32  uint32
	raw      []byte
	str      string
	isStr    bool
	nested   []protoField
	isNested bool
}

// decodeProtobufWire attempts a conservative schema-less protobuf decoding.
// It rejects any payload that does not parse cleanly to the last byte, and
// requires the shape to look like a real message (field numbers starting in
// the common range plus at least one string/nested field or multiple fields)
// so ordinary binary blobs are not misreported as protobuf.
func decodeProtobufWire(b []byte) (string, bool) {
	fields, ok := parseProtobufFields(b, 0)
	if !ok || len(fields) == 0 {
		return "", false
	}
	if fields[0].num < 1 || fields[0].num > 15 {
		return "", false
	}
	interesting := false
	for _, f := range fields {
		if f.isStr || f.isNested {
			interesting = true
			break
		}
	}
	if !interesting && len(fields) < 2 {
		return "", false
	}
	var sb strings.Builder
	renderProtoFields(&sb, fields, 0)
	return strings.TrimRight(sb.String(), "\n"), true
}

func parseProtobufFields(b []byte, depth int) ([]protoField, bool) {
	if depth > 4 || len(b) == 0 || len(b) > maxSmartDecodedBytes {
		return nil, false
	}
	var out []protoField
	pos := 0
	for pos < len(b) {
		if len(out) >= 512 {
			return nil, false
		}
		tag, n := binary.Uvarint(b[pos:])
		if n <= 0 {
			return nil, false
		}
		pos += n
		num := int(tag >> 3)
		wire := int(tag & 7)
		if num < 1 || num > 536870911 {
			return nil, false
		}
		f := protoField{num: num, wire: wire}
		switch wire {
		case 0:
			v, m := binary.Uvarint(b[pos:])
			if m <= 0 {
				return nil, false
			}
			f.varint = v
			pos += m
		case 1:
			if pos+8 > len(b) {
				return nil, false
			}
			f.fixed64 = binary.LittleEndian.Uint64(b[pos : pos+8])
			pos += 8
		case 2:
			l, m := binary.Uvarint(b[pos:])
			if m <= 0 {
				return nil, false
			}
			pos += m
			if l > uint64(len(b)-pos) {
				return nil, false
			}
			f.raw = b[pos : pos+int(l)]
			pos += int(l)
			if len(f.raw) > 0 && utf8.Valid(f.raw) && isPrintableText(f.raw) {
				f.str = string(f.raw)
				f.isStr = true
			} else if depth < 4 {
				if nested, ok := parseProtobufFields(f.raw, depth+1); ok && len(nested) > 0 && nested[0].num >= 1 && nested[0].num <= 15 {
					f.nested = nested
					f.isNested = true
				}
			}
		case 5:
			if pos+4 > len(b) {
				return nil, false
			}
			f.fixed32 = binary.LittleEndian.Uint32(b[pos : pos+4])
			pos += 4
		default:
			return nil, false
		}
		out = append(out, f)
	}
	return out, true
}

func renderProtoFields(sb *strings.Builder, fields []protoField, indent int) {
	pad := strings.Repeat("  ", indent)
	for _, f := range fields {
		sb.WriteString(pad)
		fmt.Fprintf(sb, "%d: ", f.num)
		switch f.wire {
		case 0:
			fmt.Fprintf(sb, "%d\n", f.varint)
		case 1:
			fmt.Fprintf(sb, "fixed64: %d\n", f.fixed64)
		case 5:
			fmt.Fprintf(sb, "fixed32: %d\n", f.fixed32)
		case 2:
			switch {
			case f.isNested:
				sb.WriteString("{\n")
				renderProtoFields(sb, f.nested, indent+1)
				sb.WriteString(pad)
				sb.WriteString("}\n")
			case f.isStr:
				sb.WriteString(strconv.Quote(f.str))
				sb.WriteString("\n")
			default:
				fmt.Fprintf(sb, "bytes(%d): %s\n", len(f.raw), hex.EncodeToString(f.raw[:min(len(f.raw), 64)]))
			}
		}
	}
}

// isPrintableText reports whether b is mostly printable text (tabs, newlines
// and printable runes); short control runs are tolerated in structured text.
func isPrintableText(b []byte) bool {
	bad, total := 0, 0
	for len(b) > 0 {
		r, size := utf8.DecodeRune(b)
		b = b[size:]
		total++
		if r == utf8.RuneError && size == 1 {
			return false
		}
		if r == '\n' || r == '\r' || r == '\t' {
			continue
		}
		if r < 0x20 || r == 0x7f {
			bad++
		}
	}
	return total > 0 && bad*10 <= total
}

// ---------------------------------------------------------------------------
// MessagePack
// ---------------------------------------------------------------------------

type msgpackExt struct {
	Type int8
	Data []byte
}

// decodeMsgpack decodes a MessagePack value that consumes the whole payload.
func decodeMsgpack(b []byte) (string, bool) {
	if len(b) == 0 || len(b) > maxSmartDecodedBytes {
		return "", false
	}
	r := &mpReader{b: b}
	v, ok := r.read(0)
	if !ok || r.pos != len(b) {
		return "", false
	}
	// Reject a bare scalar (a single integer or bool is too ambiguous).
	switch v.(type) {
	case map[string]any, []any, string, []byte, float32, float64, msgpackExt:
	default:
		return "", false
	}
	out, err := json.MarshalIndent(msgpackNormalize(v), "", "  ")
	if err != nil {
		return "", false
	}
	return string(out), true
}

func msgpackNormalize(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = msgpackNormalize(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = msgpackNormalize(val)
		}
		return out
	case []byte:
		return base64.StdEncoding.EncodeToString(x)
	case msgpackExt:
		return fmt.Sprintf("ext(%d):%s", x.Type, base64.StdEncoding.EncodeToString(x.Data))
	default:
		return v
	}
}

type mpReader struct {
	b   []byte
	pos int
}

func (r *mpReader) need(n int) bool { return n >= 0 && r.pos+n <= len(r.b) }

func (r *mpReader) read(depth int) (any, bool) {
	if depth > 32 || r.pos >= len(r.b) {
		return nil, false
	}
	c := r.b[r.pos]
	r.pos++
	switch {
	case c <= 0x7f:
		return int64(c), true
	case c >= 0xe0:
		return int64(int8(c)), true
	case c >= 0xa0 && c <= 0xbf:
		return r.readStr(int(c & 0x1f))
	case c >= 0x90 && c <= 0x9f:
		return r.readArray(int(c&0x0f), depth)
	case c >= 0x80 && c <= 0x8f:
		return r.readMap(int(c&0x0f), depth)
	}
	switch c {
	case 0xc0:
		return nil, true
	case 0xc2:
		return false, true
	case 0xc3:
		return true, true
	case 0xc4, 0xc5, 0xc6:
		n, ok := r.readBinLen(c)
		if !ok || !r.need(n) {
			return nil, false
		}
		out := append([]byte(nil), r.b[r.pos:r.pos+n]...)
		r.pos += n
		return out, true
	case 0xc7, 0xc8, 0xc9:
		n, ok := r.readBinLen(c - 3)
		if !ok || !r.need(n+1) {
			return nil, false
		}
		t := int8(r.b[r.pos])
		r.pos++
		out := append([]byte(nil), r.b[r.pos:r.pos+n]...)
		r.pos += n
		return msgpackExt{Type: t, Data: out}, true
	case 0xca:
		if !r.need(4) {
			return nil, false
		}
		v := math.Float32frombits(binary.BigEndian.Uint32(r.b[r.pos : r.pos+4]))
		r.pos += 4
		return float64(v), true
	case 0xcb:
		if !r.need(8) {
			return nil, false
		}
		v := math.Float64frombits(binary.BigEndian.Uint64(r.b[r.pos : r.pos+8]))
		r.pos += 8
		return v, true
	case 0xcc:
		if !r.need(1) {
			return nil, false
		}
		v := uint64(r.b[r.pos])
		r.pos++
		return int64(v), true
	case 0xcd:
		if !r.need(2) {
			return nil, false
		}
		v := binary.BigEndian.Uint16(r.b[r.pos : r.pos+2])
		r.pos += 2
		return int64(v), true
	case 0xce:
		if !r.need(4) {
			return nil, false
		}
		v := binary.BigEndian.Uint32(r.b[r.pos : r.pos+4])
		r.pos += 4
		return int64(v), true
	case 0xcf:
		if !r.need(8) {
			return nil, false
		}
		v := binary.BigEndian.Uint64(r.b[r.pos : r.pos+8])
		r.pos += 8
		return v, true
	case 0xd0:
		if !r.need(1) {
			return nil, false
		}
		v := int64(int8(r.b[r.pos]))
		r.pos++
		return v, true
	case 0xd1:
		if !r.need(2) {
			return nil, false
		}
		v := int64(int16(binary.BigEndian.Uint16(r.b[r.pos : r.pos+2])))
		r.pos += 2
		return v, true
	case 0xd2:
		if !r.need(4) {
			return nil, false
		}
		v := int64(int32(binary.BigEndian.Uint32(r.b[r.pos : r.pos+4])))
		r.pos += 4
		return v, true
	case 0xd3:
		if !r.need(8) {
			return nil, false
		}
		v := int64(binary.BigEndian.Uint64(r.b[r.pos : r.pos+8]))
		r.pos += 8
		return v, true
	case 0xd4, 0xd5, 0xd6, 0xd7, 0xd8:
		n := 1 << (c - 0xd4)
		if !r.need(n + 1) {
			return nil, false
		}
		t := int8(r.b[r.pos])
		r.pos++
		out := append([]byte(nil), r.b[r.pos:r.pos+n]...)
		r.pos += n
		return msgpackExt{Type: t, Data: out}, true
	case 0xd9, 0xda, 0xdb:
		n, ok := r.readStrLen(c)
		if !ok {
			return nil, false
		}
		return r.readStr(n)
	case 0xdc, 0xdd:
		n, ok := r.readContainerLen(c - 0xdc)
		if !ok {
			return nil, false
		}
		return r.readArray(n, depth)
	case 0xde, 0xdf:
		n, ok := r.readContainerLen(c - 0xde)
		if !ok {
			return nil, false
		}
		return r.readMap(n, depth)
	}
	return nil, false
}

func (r *mpReader) readBinLen(c byte) (int, bool) {
	switch c {
	case 0xc4:
		if !r.need(1) {
			return 0, false
		}
		n := int(r.b[r.pos])
		r.pos++
		return n, true
	case 0xc5:
		if !r.need(2) {
			return 0, false
		}
		n := int(binary.BigEndian.Uint16(r.b[r.pos : r.pos+2]))
		r.pos += 2
		return n, true
	default:
		if !r.need(4) {
			return 0, false
		}
		n := binary.BigEndian.Uint32(r.b[r.pos : r.pos+4])
		r.pos += 4
		if uint64(n) > uint64(len(r.b)) {
			return 0, false
		}
		return int(n), true
	}
}

func (r *mpReader) readStrLen(c byte) (int, bool) {
	switch c {
	case 0xd9:
		if !r.need(1) {
			return 0, false
		}
		n := int(r.b[r.pos])
		r.pos++
		return n, true
	case 0xda:
		if !r.need(2) {
			return 0, false
		}
		n := int(binary.BigEndian.Uint16(r.b[r.pos : r.pos+2]))
		r.pos += 2
		return n, true
	default:
		if !r.need(4) {
			return 0, false
		}
		n := binary.BigEndian.Uint32(r.b[r.pos : r.pos+4])
		r.pos += 4
		if uint64(n) > uint64(len(r.b)) {
			return 0, false
		}
		return int(n), true
	}
}

func (r *mpReader) readContainerLen(kind byte) (int, bool) {
	if kind == 0 {
		if !r.need(2) {
			return 0, false
		}
		n := int(binary.BigEndian.Uint16(r.b[r.pos : r.pos+2]))
		r.pos += 2
		return n, true
	}
	if !r.need(4) {
		return 0, false
	}
	n := binary.BigEndian.Uint32(r.b[r.pos : r.pos+4])
	r.pos += 4
	if uint64(n) > uint64(len(r.b)) {
		return 0, false
	}
	return int(n), true
}

func (r *mpReader) readStr(n int) (string, bool) {
	if n < 0 || !r.need(n) {
		return "", false
	}
	s := string(r.b[r.pos : r.pos+n])
	r.pos += n
	return s, true
}

func (r *mpReader) readArray(n, depth int) (any, bool) {
	if n < 0 || n > 100000 || n > len(r.b)-r.pos {
		return nil, false
	}
	out := make([]any, 0, n)
	for i := 0; i < n; i++ {
		v, ok := r.read(depth + 1)
		if !ok {
			return nil, false
		}
		out = append(out, v)
	}
	return out, true
}

func (r *mpReader) readMap(n, depth int) (any, bool) {
	if n < 0 || n > 100000 || n*2 > len(r.b)-r.pos {
		return nil, false
	}
	out := make(map[string]any, n)
	for i := 0; i < n; i++ {
		k, ok := r.read(depth + 1)
		if !ok {
			return nil, false
		}
		v, ok := r.read(depth + 1)
		if !ok {
			return nil, false
		}
		out[fmt.Sprint(msgpackNormalize(k))] = v
	}
	return out, true
}

// ---------------------------------------------------------------------------
// Avro container files (embedded schema)
// ---------------------------------------------------------------------------

type avroSchema struct {
	typ      string
	name     string
	fields   []avroField
	symbols  []string
	items    *avroSchema
	values   *avroSchema
	size     int
	branches []*avroSchema
}

type avroField struct {
	name string
	typ  *avroSchema
}

func decodeAvroContainer(b []byte) (SmartDecodeResult, bool) {
	if len(b) < 4+16 || !bytes.Equal(b[:4], []byte("Obj\x01")) {
		return SmartDecodeResult{}, false
	}
	r := &avroReader{b: b, pos: 4}
	meta := map[string][]byte{}
	for {
		count, err := r.long()
		if err != nil {
			return SmartDecodeResult{}, false
		}
		if count == 0 {
			break
		}
		if count < 0 {
			count = -count
			if _, err := r.long(); err != nil { // block byte size
				return SmartDecodeResult{}, false
			}
		}
		if count > 1000 {
			return SmartDecodeResult{}, false
		}
		for i := int64(0); i < count; i++ {
			k, err := r.str()
			if err != nil {
				return SmartDecodeResult{}, false
			}
			v, err := r.bytes()
			if err != nil {
				return SmartDecodeResult{}, false
			}
			meta[k] = v
		}
	}
	if !r.need(16) {
		return SmartDecodeResult{}, false
	}
	sync := append([]byte(nil), r.b[r.pos:r.pos+16]...)
	r.pos += 16

	rawSchema, ok := meta["avro.schema"]
	if !ok || len(rawSchema) == 0 {
		return SmartDecodeResult{}, false
	}
	var schemaJSON any
	if err := json.Unmarshal(rawSchema, &schemaJSON); err != nil {
		return SmartDecodeResult{}, false
	}
	names := map[string]*avroSchema{}
	schema, err := parseAvroSchema(schemaJSON, names, "")
	if err != nil {
		return SmartDecodeResult{}, false
	}
	codec := string(meta["avro.codec"])
	if codec == "" {
		codec = "null"
	}
	if codec != "null" && codec != "deflate" && codec != "bzip2" {
		return SmartDecodeResult{
			Format: "Avro",
			Text:   fmt.Sprintf("（Avro 容器文件，Schema 已内嵌，但 codec %q 暂不支持解码）\nSchema:\n%s", codec, string(rawSchema)),
			Note:   "unsupported codec " + codec,
		}, true
	}

	const maxRecords = 200
	var records []any
	truncated := false
	for r.pos < len(r.b) {
		count, err := r.long()
		if err != nil || count <= 0 {
			break
		}
		size, err := r.long()
		if err != nil || size < 0 || uint64(size) > uint64(len(r.b)-r.pos) {
			break
		}
		block := r.b[r.pos : r.pos+int(size)]
		r.pos += int(size)
		if !r.need(16) || !bytes.Equal(r.b[r.pos:r.pos+16], sync) {
			break
		}
		r.pos += 16
		var data []byte
		switch codec {
		case "deflate":
			fr := flate.NewReader(bytes.NewReader(block))
			out, derr := readLimited(fr)
			fr.Close()
			if derr != nil {
				return SmartDecodeResult{}, false
			}
			data = out
		case "bzip2":
			out, berr := readLimited(bzip2.NewReader(bytes.NewReader(block)))
			if berr != nil {
				return SmartDecodeResult{}, false
			}
			data = out
		default:
			data = block
		}
		br := &avroReader{b: data}
		for i := int64(0); i < count; i++ {
			if len(records) >= maxRecords {
				truncated = true
				break
			}
			val, derr := decodeAvroDatum(br, schema, names, 0)
			if derr != nil {
				return SmartDecodeResult{}, false
			}
			records = append(records, val)
		}
	}
	if len(records) == 0 {
		return SmartDecodeResult{
			Format: "Avro",
			Text:   "（Avro 容器文件，Schema 已内嵌，但没有可解码的记录）\nSchema:\n" + string(rawSchema),
		}, true
	}
	out, err := json.MarshalIndent(records, "", "  ")
	if err != nil {
		return SmartDecodeResult{}, false
	}
	res := SmartDecodeResult{Format: "Avro", Text: string(out)}
	if truncated {
		res.Note = fmt.Sprintf("仅展示前 %d 条记录", maxRecords)
	}
	return res, true
}

func parseAvroSchema(raw any, names map[string]*avroSchema, ns string) (*avroSchema, error) {
	switch v := raw.(type) {
	case string:
		if s, ok := names[v]; ok {
			return s, nil
		}
		switch v {
		case "null", "boolean", "int", "long", "float", "double", "bytes", "string":
			return &avroSchema{typ: v}, nil
		}
		if idx := strings.LastIndex(v, "."); idx >= 0 {
			if s, ok := names[v[idx+1:]]; ok {
				return s, nil
			}
		}
		return nil, fmt.Errorf("unknown avro type %q", v)
	case []any:
		s := &avroSchema{typ: "union"}
		for _, br := range v {
			b, err := parseAvroSchema(br, names, ns)
			if err != nil {
				return nil, err
			}
			s.branches = append(s.branches, b)
		}
		return s, nil
	case map[string]any:
		t, _ := v["type"].(string)
		switch t {
		case "record", "error":
			name, _ := v["name"].(string)
			full := name
			if nspace, _ := v["namespace"].(string); nspace != "" && !strings.Contains(name, ".") {
				full = nspace + "." + name
			}
			s := &avroSchema{typ: "record", name: full}
			names[full] = s
			if idx := strings.LastIndex(full, "."); idx >= 0 {
				names[full[idx+1:]] = s
			}
			fields, _ := v["fields"].([]any)
			for _, fr := range fields {
				fm, ok := fr.(map[string]any)
				if !ok {
					return nil, fmt.Errorf("bad avro field")
				}
				fname, _ := fm["name"].(string)
				ft, err := parseAvroSchema(fm["type"], names, full)
				if err != nil {
					return nil, err
				}
				s.fields = append(s.fields, avroField{name: fname, typ: ft})
			}
			return s, nil
		case "enum":
			name, _ := v["name"].(string)
			s := &avroSchema{typ: "enum", name: name}
			if syms, ok := v["symbols"].([]any); ok {
				for _, sym := range syms {
					if str, ok := sym.(string); ok {
						s.symbols = append(s.symbols, str)
					}
				}
			}
			names[name] = s
			return s, nil
		case "array":
			items, err := parseAvroSchema(v["items"], names, ns)
			if err != nil {
				return nil, err
			}
			return &avroSchema{typ: "array", items: items}, nil
		case "map":
			values, err := parseAvroSchema(v["values"], names, ns)
			if err != nil {
				return nil, err
			}
			return &avroSchema{typ: "map", values: values}, nil
		case "fixed":
			name, _ := v["name"].(string)
			size := 0
			if f, ok := v["size"].(float64); ok {
				size = int(f)
			}
			s := &avroSchema{typ: "fixed", name: name, size: size}
			names[name] = s
			return s, nil
		default:
			// {"type": "string", "logicalType": "..."} or nested type.
			if inner, ok := v["type"]; ok {
				switch inner.(type) {
				case string:
					if t != "" {
						if s, ok := names[t]; ok {
							return s, nil
						}
						return &avroSchema{typ: t}, nil
					}
				default:
					return parseAvroSchema(inner, names, ns)
				}
			}
			return nil, fmt.Errorf("unsupported avro type %v", v["type"])
		}
	default:
		return nil, fmt.Errorf("bad avro schema")
	}
}

type avroReader struct {
	b   []byte
	pos int
}

func (r *avroReader) need(n int) bool { return n >= 0 && r.pos+n <= len(r.b) }

func (r *avroReader) long() (int64, error) {
	var u uint64
	var shift uint
	for {
		if r.pos >= len(r.b) || shift >= 70 {
			return 0, io.ErrUnexpectedEOF
		}
		c := r.b[r.pos]
		r.pos++
		u |= uint64(c&0x7f) << shift
		if c&0x80 == 0 {
			break
		}
		shift += 7
	}
	return int64(u>>1) ^ -int64(u&1), nil
}

func (r *avroReader) bytes() ([]byte, error) {
	n, err := r.long()
	if err != nil {
		return nil, err
	}
	if n < 0 || n > int64(len(r.b)-r.pos) {
		return nil, io.ErrUnexpectedEOF
	}
	out := append([]byte(nil), r.b[r.pos:r.pos+int(n)]...)
	r.pos += int(n)
	return out, nil
}

func (r *avroReader) str() (string, error) {
	b, err := r.bytes()
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func decodeAvroDatum(r *avroReader, s *avroSchema, names map[string]*avroSchema, depth int) (any, error) {
	if depth > 32 || s == nil {
		return nil, fmt.Errorf("avro depth")
	}
	switch s.typ {
	case "null":
		return nil, nil
	case "boolean":
		if !r.need(1) {
			return nil, io.ErrUnexpectedEOF
		}
		v := r.b[r.pos] != 0
		r.pos++
		return v, nil
	case "int":
		v, err := r.long()
		return int64(int32(v)), err
	case "long":
		return r.long()
	case "float":
		if !r.need(4) {
			return nil, io.ErrUnexpectedEOF
		}
		v := math.Float32frombits(binary.LittleEndian.Uint32(r.b[r.pos : r.pos+4]))
		r.pos += 4
		return v, nil
	case "double":
		if !r.need(8) {
			return nil, io.ErrUnexpectedEOF
		}
		v := math.Float64frombits(binary.LittleEndian.Uint64(r.b[r.pos : r.pos+8]))
		r.pos += 8
		return v, nil
	case "bytes":
		b, err := r.bytes()
		if err != nil {
			return nil, err
		}
		return base64.StdEncoding.EncodeToString(b), nil
	case "string":
		return r.str()
	case "fixed":
		if !r.need(s.size) {
			return nil, io.ErrUnexpectedEOF
		}
		b := append([]byte(nil), r.b[r.pos:r.pos+s.size]...)
		r.pos += s.size
		return hex.EncodeToString(b), nil
	case "enum":
		idx, err := r.long()
		if err != nil || idx < 0 || int(idx) >= len(s.symbols) {
			return nil, fmt.Errorf("avro enum index")
		}
		return s.symbols[idx], nil
	case "array":
		var out []any
		for {
			count, err := r.long()
			if err != nil {
				return nil, err
			}
			if count == 0 {
				break
			}
			if count < 0 {
				count = -count
				if _, err := r.long(); err != nil {
					return nil, err
				}
			}
			if count > 100000 {
				return nil, fmt.Errorf("avro array too large")
			}
			for i := int64(0); i < count; i++ {
				v, err := decodeAvroDatum(r, s.items, names, depth+1)
				if err != nil {
					return nil, err
				}
				out = append(out, v)
			}
		}
		return out, nil
	case "map":
		out := map[string]any{}
		for {
			count, err := r.long()
			if err != nil {
				return nil, err
			}
			if count == 0 {
				break
			}
			if count < 0 {
				count = -count
				if _, err := r.long(); err != nil {
					return nil, err
				}
			}
			if count > 100000 {
				return nil, fmt.Errorf("avro map too large")
			}
			for i := int64(0); i < count; i++ {
				k, err := r.str()
				if err != nil {
					return nil, err
				}
				v, err := decodeAvroDatum(r, s.values, names, depth+1)
				if err != nil {
					return nil, err
				}
				out[k] = v
			}
		}
		return out, nil
	case "record":
		out := map[string]any{}
		for _, f := range s.fields {
			v, err := decodeAvroDatum(r, f.typ, names, depth+1)
			if err != nil {
				return nil, err
			}
			out[f.name] = v
		}
		return out, nil
	case "union":
		idx, err := r.long()
		if err != nil || idx < 0 || int(idx) >= len(s.branches) {
			return nil, fmt.Errorf("avro union index")
		}
		return decodeAvroDatum(r, s.branches[idx], names, depth+1)
	default:
		return nil, fmt.Errorf("unsupported avro type %q", s.typ)
	}
}

// SmartFormatLabel returns a short display label for a detected format.
func SmartFormatLabel(res SmartDecodeResult) string {
	label := res.Format
	if len(res.Chain) > 0 {
		label = strings.Join(append(append([]string(nil), res.Chain...), res.Format), " → ")
	}
	if res.Note != "" {
		label += " · " + res.Note
	}
	return label
}

// sortedKeys is a small helper used by tests and deterministic renderers.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
