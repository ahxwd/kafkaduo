// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestNormalizeChroot(t *testing.T) {
	cases := map[string]string{
		"":                    "",
		"/":                   "",
		"  ":                  "",
		"///":                 "",
		"kafka":               "/kafka",
		"/kafka/":             "/kafka",
		"/kafka":              "/kafka",
		" /kafka// ":          "/kafka",
		"/biz/kafka-cluster":  "/biz/kafka-cluster",
		"biz/kafka-cluster/":  "/biz/kafka-cluster",
		"/biz//kafka-cluster": "/biz/kafka-cluster",
	}
	for in, want := range cases {
		if got := NormalizeChroot(in); got != want {
			t.Errorf("NormalizeChroot(%q) = %q, want %q", in, got, want)
		}
	}
	if got := ChrootDisplay(""); got != "/" {
		t.Errorf("ChrootDisplay(\"\") = %q, want /", got)
	}
	if got := ChrootDisplay("kafka/"); got != "/kafka" {
		t.Errorf("ChrootDisplay(kafka/) = %q, want /kafka", got)
	}
}

func TestParseHostPorts(t *testing.T) {
	got, err := ParseHostPorts(" 10.0.0.1:9092 , 10.0.0.2:9092 ,, PLAINTEXT://broker3:9093 ")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"10.0.0.1:9092", "10.0.0.2:9092", "broker3:9093"}
	if len(got) != len(want) {
		t.Fatalf("got %v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("got[%d]=%q want %q", i, got[i], want[i])
		}
	}
	if _, err := ParseHostPorts("host-without-port"); err == nil {
		t.Error("expected error for missing port")
	}
	if _, err := ParseHostPorts("host:99999"); err == nil {
		t.Error("expected error for invalid port")
	}
	if _, err := ParseHostPorts(" , "); err == nil {
		t.Error("expected error for empty list")
	}
	if got, err := ParseHostPorts("[::1]:9092"); err != nil || got[0] != "[::1]:9092" {
		t.Errorf("ipv6: got %v err %v", got, err)
	}
}

func validProfile() ClusterProfile {
	return ClusterProfile{
		ID:                         "c1",
		Name:                       "test",
		DiscoveryMode:              DiscoveryBootstrap,
		BootstrapServers:           "10.0.0.1:9092,10.0.0.2:9092",
		ClientID:                   "kafkaduo-test",
		SecurityProtocol:           SecurityPlaintext,
		SASLMechanism:              SASLPlain,
		ZKTimeoutMs:                5000,
		AllowExtraOverrideClientID: false,
	}
}

// TestNewProfileGeneratesDistinctClientIDs verifies that every new profile
// gets its own random client.id and that legacy profiles without one are
// backfilled during Normalize.
func TestNewProfileGeneratesDistinctClientIDs(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 50; i++ {
		p := NewProfile()
		if !strings.HasPrefix(p.ClientID, "kafkaduo-") || len(p.ClientID) <= len("kafkaduo-") {
			t.Fatalf("client.id = %q", p.ClientID)
		}
		if seen[p.ClientID] {
			t.Fatalf("duplicate client.id generated: %q", p.ClientID)
		}
		seen[p.ClientID] = true
		if seen[p.ID] {
			t.Fatalf("duplicate profile id generated: %q", p.ID)
		}
		seen[p.ID] = true
	}

	legacy := validProfile()
	legacy.ClientID = ""
	legacy.Normalize()
	if !strings.HasPrefix(legacy.ClientID, "kafkaduo-") {
		t.Fatalf("legacy profile client.id not backfilled: %q", legacy.ClientID)
	}
}

func TestValidate(t *testing.T) {
	p := validProfile()
	if problems := p.Validate(); len(problems) != 0 {
		t.Fatalf("valid profile reported problems: %v", problems)
	}

	p2 := ClusterProfile{DiscoveryMode: DiscoveryZooKeeper, SecurityProtocol: SecuritySASLSSL, SASLMechanism: "SCRAM-SHA-256"}
	problems := strings.Join(p2.Validate(), " | ")
	for _, want := range []string{"连接名称", "client.id", "zk_hosts", "用户名", "密码"} {
		if !strings.Contains(problems, want) {
			t.Errorf("problems missing %q: %s", want, problems)
		}
	}

	pUnsupported := validProfile()
	pUnsupported.SecurityProtocol = SecuritySASLPlaintext
	pUnsupported.SASLMechanism = "OAUTHBEARER"
	problems = strings.Join(pUnsupported.Validate(), " | ")
	if !strings.Contains(problems, "仅支持 PLAIN") {
		t.Errorf("expected unsupported mechanism notice, got: %s", problems)
	}

	p3 := validProfile()
	p3.ExtraProperties = []ExtraPropItem{
		{Key: "fetch.max.bytes", Value: "1", Enabled: true},
		{Key: "fetch.max.bytes", Value: "2", Enabled: true},
		{Key: "", Value: "x", Enabled: true},
		{Key: "ignored.empty", Value: "x", Enabled: false},
	}
	problems = strings.Join(p3.Validate(), " | ")
	if !strings.Contains(problems, "重复") || !strings.Contains(problems, "Key 为空") {
		t.Errorf("expected duplicate and empty-key notices, got: %s", problems)
	}
}

func TestEffectiveConfigPriority(t *testing.T) {
	p := validProfile()
	p.ExtraProperties = []ExtraPropItem{
		{Key: "fetch.max.bytes", Value: "10485760", Enabled: true, Note: "大拉取"},
		{Key: "security.protocol", Value: "SASL_SSL", Enabled: true}, // form must win
		{Key: "disabled.key", Value: "x", Enabled: false},
		{Key: "custom.gateway.header", Value: "abc", Enabled: true},
	}
	eff := p.Effective("")
	lookup := func(key string) (EffectiveEntry, bool) {
		for _, e := range eff.Entries {
			if e.Key == key {
				return e, true
			}
		}
		return EffectiveEntry{}, false
	}
	if e, ok := lookup("fetch.max.bytes"); !ok || e.Value != "10485760" || e.Source != SourceExtra {
		t.Errorf("fetch.max.bytes = %+v ok=%v", e, ok)
	}
	if e, ok := lookup("security.protocol"); !ok || e.Value != "PLAINTEXT" || e.Source != SourceForm {
		t.Errorf("form must override extra: %+v", e)
	}
	if _, ok := lookup("disabled.key"); ok {
		t.Error("disabled extra property leaked into effective config")
	}
	if e, ok := lookup("client.id"); !ok || e.Value != "kafkaduo-test" || e.Source != SourceClientID {
		t.Errorf("client.id = %+v", e)
	}
	if len(eff.Unmapped) != 1 || eff.Unmapped[0] != "custom.gateway.header" {
		t.Errorf("unmapped = %v", eff.Unmapped)
	}
	if eff.ClientID != "kafkaduo-test" || eff.ClientIDFromExtra {
		t.Errorf("client id = %q fromExtra=%v", eff.ClientID, eff.ClientIDFromExtra)
	}
}

func TestEffectiveClientIDOverrideAndMasking(t *testing.T) {
	p := validProfile()
	p.SecurityProtocol = SecuritySASLSSL
	p.SASLUsername = "alice"
	p.SASLPassword = "s3cret"
	p.ExtraProperties = []ExtraPropItem{
		{Key: "client.id", Value: "extra-client", Enabled: true},
	}
	// Default: explicit client.id wins.
	eff := p.Effective("")
	if eff.ClientID != "kafkaduo-test" || eff.ClientIDFromExtra {
		t.Errorf("explicit client.id should win by default: %+v", eff)
	}
	// With override allowed: extra wins.
	p.AllowExtraOverrideClientID = true
	eff = p.Effective("")
	if eff.ClientID != "extra-client" || !eff.ClientIDFromExtra {
		t.Errorf("extra client.id should win when override allowed: %+v", eff)
	}
	// Passwords are masked in entries.
	found := false
	for _, e := range eff.Entries {
		if strings.Contains(e.Value, "s3cret") {
			t.Errorf("password leaked in entry %q", e.Key)
		}
		if e.Key == "sasl.password" {
			found = true
			if !e.Masked || e.Value != "••••••••" {
				t.Errorf("sasl.password not masked: %+v", e)
			}
		}
	}
	if !found {
		t.Error("sasl.password missing from effective config")
	}
	if strings.Contains(eff.JSON(), "s3cret") {
		t.Error("password leaked in JSON preview")
	}
	// Disabled client.id extra does not override even when allowed.
	p.ExtraProperties[0].Enabled = false
	eff = p.Effective("")
	if eff.ClientID != "kafkaduo-test" || eff.ClientIDFromExtra {
		t.Errorf("disabled extra client.id should not override: %+v", eff)
	}
}

func TestPresetsAndJSONRoundTrip(t *testing.T) {
	presets := Presets()
	if len(presets) < 4 {
		t.Fatalf("expected built-in presets, got %d", len(presets))
	}
	for _, pr := range presets {
		if pr.ID == "" || pr.Name == "" || len(pr.Items) == 0 {
			t.Errorf("bad preset %+v", pr)
		}
	}
	items, err := ParseExtraPropertiesJSON(`{"request.timeout.ms":"30000","client.id":"gw-01","num":5}`)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 3 || items[0].Key != "request.timeout.ms" || items[2].Value != "5" {
		t.Errorf("parsed object items = %+v", items)
	}
	back, err := ParseExtraPropertiesJSON(FormatExtraPropertiesJSON(items))
	if err != nil {
		t.Fatal(err)
	}
	if len(back) != 3 || back[1].Value != "gw-01" {
		t.Errorf("round trip = %+v", back)
	}
	arr, err := ParseExtraPropertiesJSON(`[{"key":"a","value":"b","enabled":false,"note":"n"}]`)
	if err != nil || len(arr) != 1 || arr[0].Enabled || arr[0].Note != "n" {
		t.Errorf("array parse = %+v err=%v", arr, err)
	}
	if _, err := ParseExtraPropertiesJSON("not json"); err == nil {
		t.Error("expected error for invalid JSON")
	}
}

func TestZKBrokerParsingAndSelection(t *testing.T) {
	data := []byte(`{
		"listener_security_protocol_map": {"PLAINTEXT":"PLAINTEXT","SASL_PLAINTEXT":"SASL_PLAINTEXT","SASL_SSL":"SASL_SSL"},
		"endpoints": ["PLAINTEXT://broker1.internal:9092","SASL_PLAINTEXT://broker1.internal:9093","SASL_SSL://broker1.internal:9094"],
		"jmx_port": 9999, "host": "broker1.internal", "port": 9092, "version": 6, "rack": "rack-a"
	}`)
	b, err := ParseZKBroker("1", data)
	if err != nil {
		t.Fatal(err)
	}
	if b.ID != "1" || b.Host != "broker1.internal" || b.Port != 9092 || b.Rack != "rack-a" || b.Version != 6 {
		t.Errorf("broker = %+v", b)
	}
	cases := []struct {
		proto string
		want  string
		match bool
	}{
		{SecurityPlaintext, "broker1.internal:9092", true},
		{SecuritySASLPlaintext, "broker1.internal:9093", true},
		{SecuritySASLSSL, "broker1.internal:9094", true},
	}
	for _, c := range cases {
		addr, ok := SelectBrokerAddress(b, c.proto)
		if addr != c.want || ok != c.match {
			t.Errorf("SelectBrokerAddress(%s) = %q,%v want %q,%v", c.proto, addr, ok, c.want, c.match)
		}
	}
	// Old-style node with only host/port falls back and reports unmatched.
	old, err := ParseZKBroker("2", []byte(`{"host":"legacy","port":9092,"version":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if addr, ok := SelectBrokerAddress(old, SecuritySASLSSL); addr != "legacy:9092" || ok {
		t.Errorf("fallback = %q,%v", addr, ok)
	}
	// Endpoints-only node derives host/port.
	epOnly, err := ParseZKBroker("3", []byte(`{"endpoints":["PLAINTEXT://10.1.2.3:19092"]}`))
	if err != nil || epOnly.Host != "10.1.2.3" || epOnly.Port != 19092 {
		t.Errorf("endpoint-only = %+v err=%v", epOnly, err)
	}
	if _, err := ParseZKBroker("4", []byte(`{"version":1}`)); err == nil {
		t.Error("expected error for broker without host or endpoints")
	}
}

func TestSelectBrokerAddressNamedListeners(t *testing.T) {
	// Mirrors a Kubernetes deployment that registers custom listener names
	// (EXTERNAL/INTERNAL) and maps them to protocols. The external listener
	// must win over the internal host:port fallback.
	data := []byte(`{
		"listener_security_protocol_map": {"EXTERNAL":"PLAINTEXT","INTERNAL":"PLAINTEXT"},
		"endpoints": ["INTERNAL://hfxlgawhbp001.bigdata.hikvision.com:9092","EXTERNAL://63.64.11.4:9093"],
		"host": "hfxlgawhbp001.bigdata.hikvision.com", "port": 9092, "version": 6
	}`)
	b, err := ParseZKBroker("0", data)
	if err != nil {
		t.Fatal(err)
	}
	addr, matched := SelectBrokerAddress(b, SecurityPlaintext)
	if addr != "63.64.11.4:9093" || !matched {
		t.Errorf("SelectBrokerAddress(PLAINTEXT) = %q,%v want 63.64.11.4:9093,true", addr, matched)
	}

	// A protocol mismatch must not match a listener whose mapped protocol
	// differs; it falls back to host:port and reports unmatched.
	mismatch, err := ParseZKBroker("1", []byte(`{
		"listener_security_protocol_map": {"INTERNAL":"SASL_SSL"},
		"endpoints": ["INTERNAL://broker1.internal:9094"],
		"host": "broker1.internal", "port": 9092
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if addr, matched := SelectBrokerAddress(mismatch, SecurityPlaintext); addr != "broker1.internal:9092" || matched {
		t.Errorf("protocol mismatch = %q,%v want broker1.internal:9092,false", addr, matched)
	}
	if addr, matched := SelectBrokerAddress(mismatch, SecuritySASLSSL); addr != "broker1.internal:9094" || !matched {
		t.Errorf("SASL_SSL listener = %q,%v want broker1.internal:9094,true", addr, matched)
	}

	// Loopback external endpoint is deprioritized when a non-loopback
	// matching endpoint exists.
	loop, err := ParseZKBroker("2", []byte(`{
		"listener_security_protocol_map": {"EXTERNAL":"PLAINTEXT","INTERNAL":"PLAINTEXT"},
		"endpoints": ["EXTERNAL://127.0.0.1:9093","INTERNAL://10.1.2.3:9092"],
		"host": "10.1.2.3", "port": 9092
	}`))
	if err != nil {
		t.Fatal(err)
	}
	if addr, matched := SelectBrokerAddress(loop, SecurityPlaintext); addr != "10.1.2.3:9092" || !matched {
		t.Errorf("loopback external = %q,%v want 10.1.2.3:9092,true", addr, matched)
	}
}

func TestDecodeBytesAndPreview(t *testing.T) {
	if got := DecodeBytes([]byte(`{"b":1,"a":[1,2]}`), DecodeJSON); !strings.Contains(got, "\n  \"a\"") {
		t.Errorf("JSON not pretty: %q", got)
	}
	if got := DecodeBytes([]byte("hello"), DecodeText); got != "hello" {
		t.Errorf("text = %q", got)
	}
	bin := []byte{0xff, 0xfe, 0x00, 0x41}
	txt := DecodeBytes(bin, DecodeText)
	if !strings.Contains(txt, "非 UTF-8") || !strings.Contains(txt, "ff fe 00 41") {
		t.Errorf("binary fallback = %q", txt)
	}
	if got := DecodeBytes(bin, DecodeBase64); got == "" {
		t.Error("base64 empty")
	}
	if got := DecodeBytes([]byte{0xde, 0xad, 0xbe, 0xef}, DecodeHex); !strings.Contains(got, "de ad be ef") {
		t.Errorf("hex = %q", got)
	}
	xmlDoc := `<?xml version="1.0"?><order><id>7</id><status>PAID</status></order>`
	if got := DecodeBytes([]byte(xmlDoc), DecodeXML); !strings.Contains(got, "\n  <id>7</id>") {
		t.Errorf("XML not pretty: %q", got)
	}
	if got := DecodeBytes([]byte("not xml"), DecodeXML); got != "not xml" {
		t.Errorf("non-XML fallback = %q", got)
	}
	if got := PreviewBytes([]byte("  a\n b   c  "), 80); got != "a b c" {
		t.Errorf("preview = %q", got)
	}
	if got := PreviewBytes([]byte("abcdefghij"), 4); got != "abcd…" {
		t.Errorf("preview trunc = %q", got)
	}
	if got := PreviewBytes(bin, 80); !strings.HasPrefix(got, "0xfffe0041") {
		t.Errorf("binary preview = %q", got)
	}
}

func TestEncodeInput(t *testing.T) {
	if b, err := EncodeInput("hi", EncodingText); err != nil || string(b) != "hi" {
		t.Errorf("text = %q %v", b, err)
	}
	if b, err := EncodeInput("0xde ad-be ef", EncodingHex); err != nil || string(b) != "\xde\xad\xbe\xef" {
		t.Errorf("hex = %x %v", b, err)
	}
	if _, err := EncodeInput("zz", EncodingHex); err == nil {
		t.Error("expected hex error")
	}
	if b, err := EncodeInput("aGVsbG8=", EncodingBase64); err != nil || string(b) != "hello" {
		t.Errorf("base64 = %q %v", b, err)
	}
	if b, err := EncodeInput(`  {"a": 1, "b": [2, 3]}  `, EncodingJSON); err != nil || string(b) != `{"a": 1, "b": [2, 3]}` {
		t.Errorf("json = %q %v", b, err)
	}
	if _, err := EncodeInput(`{"a":`, EncodingJSON); err == nil || !strings.Contains(err.Error(), "JSON 格式无效") {
		t.Errorf("invalid json error = %v", err)
	}
	if b, err := EncodeInput("  ", EncodingJSON); err != nil || b != nil {
		t.Errorf("empty json = %q %v", b, err)
	}
	pretty, err := FormatJSONInput(`{"orderId":1,"tags":["a","b"]}`)
	if err != nil {
		t.Fatalf("FormatJSONInput: %v", err)
	}
	if pretty != "{\n  \"orderId\": 1,\n  \"tags\": [\n    \"a\",\n    \"b\"\n  ]\n}" {
		t.Errorf("pretty json = %q", pretty)
	}
	if _, err := FormatJSONInput(""); err == nil {
		t.Error("expected empty JSON validation error")
	}
}

func TestExtraPropertyOptsValidation(t *testing.T) {
	if opts, err := extraPropertyOpts([]ExtraPropItem{
		{Key: "fetch.max.bytes", Value: "1048576", Enabled: true},
		{Key: "compression.type", Value: "lz4", Enabled: true},
		{Key: "acks", Value: "1", Enabled: true}, // acks=1 yields two options
		{Key: "client.id", Value: "x", Enabled: true},
		{Key: "unknown.key", Value: "x", Enabled: true},
		{Key: "fetch.max.bytes", Value: "not-a-number", Enabled: false},
	}); err != nil || len(opts) != 4 {
		t.Errorf("opts=%d err=%v", len(opts), err)
	}
	if _, err := extraPropertyOpts([]ExtraPropItem{{Key: "fetch.max.bytes", Value: "abc", Enabled: true}}); err == nil {
		t.Error("expected numeric validation error")
	}
	if _, err := extraPropertyOpts([]ExtraPropItem{{Key: "compression.type", Value: "brotli", Enabled: true}}); err == nil {
		t.Error("expected compression validation error")
	}
}

func TestClientOptsBuild(t *testing.T) {
	for _, proto := range []string{SecurityPlaintext, SecuritySASLPlaintext, SecuritySASLSSL} {
		p := validProfile()
		p.SecurityProtocol = proto
		p.SASLUsername = "u"
		p.SASLPassword = "p"
		p.TLSInsecureSkipVerify = true
		target := &ResolvedTarget{Bootstrap: []string{"127.0.0.1:9092"}, Effective: p.Effective("")}
		opts, err := clientOpts(p, target)
		if err != nil {
			t.Fatalf("%s: %v", proto, err)
		}
		if len(opts) < 2 {
			t.Errorf("%s: too few opts", proto)
		}
	}
}

func TestExportMessages(t *testing.T) {
	recs := []MessageRecord{{
		Topic: "orders", Partition: 1, Offset: 42, Timestamp: 1700000000000,
		Key: []byte("k1"), Value: []byte(`{"id":1}`),
		Headers: []MessageHeader{{Key: "trace", Value: []byte("abc")}},
		KeySize: 2, ValueSize: 8,
	}}
	js, err := ExportMessages(recs, "json", DecodeJSON)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Count    int               `json:"count"`
		Messages []ExportedMessage `json:"messages"`
	}
	if err := json.Unmarshal(js, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Count != 1 || decoded.Messages[0].Offset != 42 || !strings.Contains(decoded.Messages[0].Value, "\n") {
		t.Errorf("json export = %s", js)
	}
	if decoded.Messages[0].Headers[0].Key != "trace" {
		t.Errorf("headers = %+v", decoded.Messages[0].Headers)
	}
	csvOut, err := ExportMessages(recs, "csv", DecodeText)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(csvOut), "orders,1,42,1700000000000") {
		t.Errorf("csv export = %s", csvOut)
	}
	if _, err := ExportMessages(recs, "xml", DecodeText); err == nil {
		t.Error("expected error for unknown format")
	}
}

func TestProfileCloneAndNormalize(t *testing.T) {
	p := ClusterProfile{Name: " n ", DiscoveryMode: " ZooKeeper ", ZKHosts: "zk:2181", ZKChroot: " kafka/ ", ClientID: " cid "}
	p.Normalize()
	if p.DiscoveryMode != DiscoveryZooKeeper || p.ZKChroot != "/kafka" || p.ClientID != "cid" ||
		p.SecurityProtocol != SecurityPlaintext || p.SASLMechanism != SASLPlain ||
		p.ID == "" || p.ZKTimeoutMs != int(DefaultZKTimeout/time.Millisecond) {
		t.Errorf("normalized = %+v", p)
	}
	p.ExtraProperties = []ExtraPropItem{{Key: "a", Value: "b", Enabled: true}}
	c := p.Clone()
	c.ExtraProperties[0].Value = "changed"
	if p.ExtraProperties[0].Value != "b" {
		t.Error("Clone shares the ExtraProperties slice")
	}
	if p.UsesSASL() || p.UsesTLS() {
		t.Error("plaintext should not use SASL/TLS")
	}
}

func TestKafkaVersionOptionsAndSelection(t *testing.T) {
	opts := KafkaVersionOptions()
	for _, want := range []string{"0.10.0", "0.10.2", "0.11", "1.0", "1.1", "2.0", "2.1", "2.8", "3.0", "3.7"} {
		found := false
		for _, got := range opts {
			if got == want {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("KafkaVersionOptions missing %q: %v", want, opts)
		}
		if !IsSupportedKafkaVersion(want) {
			t.Errorf("IsSupportedKafkaVersion(%q) = false", want)
		}
	}
	if IsSupportedKafkaVersion("4.0") || IsSupportedKafkaVersion("") || IsSupportedKafkaVersion("3.8") {
		t.Error("unsupported Kafka version reported as supported")
	}
	if DefaultKafkaVersion != "3.7" || !IsSupportedKafkaVersion(DefaultKafkaVersion) {
		t.Errorf("DefaultKafkaVersion = %q", DefaultKafkaVersion)
	}

	// Callers get a copy of the option list.
	opts[0] = "mutated"
	if KafkaVersionOptions()[0] != "0.10.0" {
		t.Error("KafkaVersionOptions exposed internal slice")
	}

	p := NewProfile()
	if p.EffectiveKafkaVersion() != DefaultKafkaVersion {
		t.Errorf("new profile version = %q", p.EffectiveKafkaVersion())
	}
	p.KafkaVersion = ""
	if p.EffectiveKafkaVersion() != DefaultKafkaVersion {
		t.Errorf("empty version = %q", p.EffectiveKafkaVersion())
	}
	p.KafkaVersion = "2.4"
	if p.EffectiveKafkaVersion() != "2.4" {
		t.Errorf("explicit version = %q", p.EffectiveKafkaVersion())
	}
}

func TestKafkaVersionsFor(t *testing.T) {
	for _, v := range KafkaVersionOptions() {
		vers, err := kafkaVersionsFor(v)
		if err != nil || vers == nil {
			t.Errorf("kafkaVersionsFor(%q) = %v, %v", v, vers, err)
		}
	}
	if vers, err := kafkaVersionsFor(""); err != nil || vers == nil {
		t.Errorf("kafkaVersionsFor(\"\") = %v, %v", vers, err)
	}
	if _, err := kafkaVersionsFor("4.0"); err == nil {
		t.Error("expected error for unsupported Kafka version")
	}
}

func TestNormalizeDualDiscoveryAndValidate(t *testing.T) {
	// Legacy ZooKeeper-only profiles (no zk_discovery_enabled) keep their
	// old meaning: ZooKeeper only, bootstrap.servers is ignored and cleared.
	legacy := validProfile()
	legacy.DiscoveryMode = DiscoveryZooKeeper
	legacy.ZKHosts = "zk1:2181"
	legacy.Normalize()
	if !legacy.UsesZKDiscovery() || legacy.UsesBootstrap() || legacy.BootstrapServers != "" {
		t.Errorf("legacy zk normalize = mode %q zk=%v bootstrap=%q", legacy.DiscoveryMode, legacy.UsesZKDiscovery(), legacy.BootstrapServers)
	}
	if !legacy.ZKDiscoveryEnabled {
		t.Error("legacy zk profile should set zk_discovery_enabled")
	}

	// Direct bootstrap plus ZooKeeper discovery can coexist.
	dual := validProfile()
	dual.ZKDiscoveryEnabled = true
	dual.ZKHosts = "zk1:2181,zk2:2181"
	dual.Normalize()
	if dual.DiscoveryMode != DiscoveryZooKeeper || !dual.UsesZKDiscovery() || !dual.UsesBootstrap() {
		t.Errorf("dual normalize = mode %q zk=%v bootstrap=%q", dual.DiscoveryMode, dual.UsesZKDiscovery(), dual.BootstrapServers)
	}
	if probs := dual.Validate(); len(probs) != 0 {
		t.Errorf("dual profile problems = %v", probs)
	}

	// ZooKeeper only (bootstrap empty) is valid.
	onlyZK := validProfile()
	onlyZK.BootstrapServers = ""
	onlyZK.ZKDiscoveryEnabled = true
	onlyZK.ZKHosts = "zk1:2181"
	onlyZK.Normalize()
	if probs := onlyZK.Validate(); len(probs) != 0 {
		t.Errorf("zk-only profile problems = %v", probs)
	}

	// Neither bootstrap nor ZooKeeper is invalid.
	none := validProfile()
	none.BootstrapServers = ""
	if probs := strings.Join(none.Validate(), " | "); !strings.Contains(probs, "bootstrap.servers") || !strings.Contains(probs, "ZooKeeper") {
		t.Errorf("empty discovery problems = %s", probs)
	}

	// Unsupported versions are rejected.
	badVer := validProfile()
	badVer.KafkaVersion = "4.0"
	if probs := strings.Join(badVer.Validate(), " | "); !strings.Contains(probs, "不支持的 Kafka 版本") {
		t.Errorf("bad version problems = %s", probs)
	}
}
