// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"strings"
	"testing"
)

func TestParseJAASPlainSection(t *testing.T) {
	raw := `
// Kafka client JAAS configuration
KafkaClient {
    org.apache.kafka.common.security.plain.PlainLoginModule required
    username="admin"
    password="s3cret//not-a-comment";
};
`
	cfg, err := ParseJAAS(raw)
	if err != nil {
		t.Fatalf("ParseJAAS error: %v", err)
	}
	if cfg.Section != "KafkaClient" {
		t.Errorf("Section = %q, want KafkaClient", cfg.Section)
	}
	if cfg.Mechanism != SASLPlain {
		t.Errorf("Mechanism = %q, want %q", cfg.Mechanism, SASLPlain)
	}
	if cfg.Username != "admin" || cfg.Password != "s3cret//not-a-comment" {
		t.Errorf("credentials = %q/%q", cfg.Username, cfg.Password)
	}
	if !strings.Contains(cfg.LoginModule, "PlainLoginModule") {
		t.Errorf("LoginModule = %q", cfg.LoginModule)
	}
}

func TestParseJAASBareScramProperty(t *testing.T) {
	raw := `org.apache.kafka.common.security.scram.ScramLoginModule required username="scram-user" password="p@ss=word";`
	cfg, err := ParseJAAS(raw)
	if err != nil {
		t.Fatalf("ParseJAAS error: %v", err)
	}
	if cfg.Section != "" {
		t.Errorf("Section = %q, want empty for bare property", cfg.Section)
	}
	if cfg.Mechanism != SASLScramSHA512 {
		t.Errorf("Mechanism = %q, want %q", cfg.Mechanism, SASLScramSHA512)
	}
	if cfg.Username != "scram-user" || cfg.Password != "p@ss=word" {
		t.Errorf("credentials = %q/%q", cfg.Username, cfg.Password)
	}
}

func TestParseJAASBrokerUserStyle(t *testing.T) {
	raw := `KafkaServer {
    org.apache.kafka.common.security.plain.PlainLoginModule required
    user_alice="alice-secret";
};`
	cfg, err := ParseJAAS(raw)
	if err != nil {
		t.Fatalf("ParseJAAS error: %v", err)
	}
	if cfg.Username != "alice" || cfg.Password != "alice-secret" {
		t.Errorf("credentials = %q/%q, want alice/alice-secret", cfg.Username, cfg.Password)
	}
}

func TestParseJAASErrors(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{"empty", "   \n// only comment\n", "为空"},
		{"unclosed brace", `KafkaClient { org.apache.kafka.common.security.plain.PlainLoginModule required username="a" password="b";`, "花括号"},
		{"no module", `KafkaClient { username="a" password="b"; };`, "LoginModule"},
		{"missing password", `org.apache.kafka.common.security.plain.PlainLoginModule required username="a";`, "缺少 username 或 password"},
		{"oauth", `org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required username="a" password="b";`, "OAuthBearer"},
		{"kerberos", `com.sun.security.auth.module.Krb5LoginModule required username="a" password="b";`, "Kerberos"},
		{"unknown", `com.example.CustomLoginModule required username="a" password="b";`, "不支持"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseJAAS(tc.raw); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestEffectiveSASLFromJAAS(t *testing.T) {
	p := validProfile()
	p.SecurityProtocol = SecuritySASLPlaintext
	p.SASLMechanism = ""
	p.SASLUsername = ""
	p.SASLPassword = ""
	p.ExtraProperties = []ExtraPropItem{{
		Key:     "sasl.jaas.config",
		Value:   `org.apache.kafka.common.security.scram.ScramLoginModule required username="u1" password="p1";`,
		Enabled: true,
	}}
	mech, user, pass, err := p.EffectiveSASL()
	if err != nil {
		t.Fatalf("EffectiveSASL error: %v", err)
	}
	if mech != SASLScramSHA512 || user != "u1" || pass != "p1" {
		t.Errorf("got %q/%q/%q, want %q/u1/p1", mech, user, pass, SASLScramSHA512)
	}
	if problems := p.Validate(); len(problems) != 0 {
		t.Errorf("JAAS-only profile reported problems: %v", problems)
	}
	// The effective preview masks the JAAS value and reports the resolved
	// mechanism and credentials from the form fields.
	eff := p.Effective("")
	got := map[string]string{}
	for _, e := range eff.Entries {
		got[e.Key] = e.Value
	}
	if got["sasl.mechanism"] != SASLScramSHA512 {
		t.Errorf("sasl.mechanism = %q, want %q", got["sasl.mechanism"], SASLScramSHA512)
	}
	if got["sasl.username"] != "u1" || got["sasl.password"] != MaskValue("p1") {
		t.Errorf("effective credentials = %q/%q", got["sasl.username"], got["sasl.password"])
	}
	if got["sasl.jaas.config"] != MaskValue("x") {
		t.Errorf("sasl.jaas.config = %q, want masked", got["sasl.jaas.config"])
	}
}

func TestEffectiveSASLFormWinsAndDisabledIgnored(t *testing.T) {
	p := validProfile()
	p.SecurityProtocol = SecuritySASLPlaintext
	p.SASLMechanism = SASLScramSHA256
	p.SASLUsername = "form-user"
	p.SASLPassword = "form-pass"
	p.ExtraProperties = []ExtraPropItem{
		{Key: "sasl.jaas.config", Value: `org.apache.kafka.common.security.scram.ScramLoginModule required username="jaas-user" password="jaas-pass";`, Enabled: false},
	}
	mech, user, pass, err := p.EffectiveSASL()
	if err != nil {
		t.Fatalf("EffectiveSASL error: %v", err)
	}
	if mech != SASLScramSHA256 || user != "form-user" || pass != "form-pass" {
		t.Errorf("got %q/%q/%q, want form values", mech, user, pass)
	}

	p.ExtraProperties[0].Enabled = true
	mech, user, pass, err = p.EffectiveSASL()
	if err != nil {
		t.Fatalf("EffectiveSASL error: %v", err)
	}
	if mech != SASLScramSHA256 || user != "form-user" || pass != "form-pass" {
		t.Errorf("enabled JAAS should not override form values: %q/%q/%q", mech, user, pass)
	}
}

func TestEffectiveSASLInvalidJAAS(t *testing.T) {
	p := validProfile()
	p.SecurityProtocol = SecuritySASLPlaintext
	p.SASLUsername = ""
	p.SASLPassword = ""
	p.ExtraProperties = []ExtraPropItem{{Key: "sasl.jaas.config", Value: "KafkaClient { not-a-module", Enabled: true}}
	_, _, _, err := p.EffectiveSASL()
	if err == nil || !strings.Contains(err.Error(), "解析失败") {
		t.Fatalf("err = %v, want 解析失败", err)
	}
	problems := strings.Join(p.Validate(), " | ")
	if !strings.Contains(problems, "解析失败") {
		t.Errorf("Validate should surface parse failure, got: %s", problems)
	}
}

func TestSASLMechanisms(t *testing.T) {
	got := SASLMechanisms()
	want := []string{SASLPlain, SASLScramSHA256, SASLScramSHA512}
	if len(got) != len(want) {
		t.Fatalf("SASLMechanisms = %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("SASLMechanisms[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}
