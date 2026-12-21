// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// SASL mechanisms supported by KafkaDuo.
const (
	SASLPlain       = "PLAIN"
	SASLScramSHA256 = "SCRAM-SHA-256"
	SASLScramSHA512 = "SCRAM-SHA-512"
)

// SASLMechanisms returns the supported SASL mechanism identifiers in display
// order.
func SASLMechanisms() []string {
	return []string{SASLPlain, SASLScramSHA256, SASLScramSHA512}
}

// JAASConfig is the result of parsing a standalone jaas.conf section or a
// bare sasl.jaas.config property value.
type JAASConfig struct {
	Section     string
	LoginModule string
	Mechanism   string
	Username    string
	Password    string
	Options     map[string]string
}

var (
	jaasModuleRe = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_.$]*LoginModule`)
	jaasOptionRe = regexp.MustCompile(`([A-Za-z_][A-Za-z0-9_.\-]*)\s*=\s*("(?:[^"\\]|\\.)*"|[^\s;]+)`)
)

// ParseJAAS accepts either a standalone jaas.conf file (for example a
// "KafkaClient { ... };" block) or the value of the sasl.jaas.config property
// (a bare login module plus options). It extracts the login module, username,
// password and the matching SASL mechanism.
func ParseJAAS(raw string) (*JAASConfig, error) {
	body := strings.TrimSpace(stripJAASComments(raw))
	if body == "" {
		return nil, fmt.Errorf("JAAS 配置为空")
	}
	section := ""
	if idx := strings.Index(body, "{"); idx >= 0 {
		prefix := strings.TrimSpace(body[:idx])
		if fields := strings.Fields(prefix); len(fields) > 0 {
			section = fields[len(fields)-1]
		}
		inner, ok := jaasBraceBody(body[idx:])
		if !ok {
			return nil, fmt.Errorf("JAAS 配置缺少配对的右花括号")
		}
		body = strings.TrimSpace(inner)
	}
	if body == "" {
		return nil, fmt.Errorf("JAAS 配置缺少 LoginModule 定义")
	}
	loc := jaasModuleRe.FindStringIndex(body)
	if loc == nil {
		return nil, fmt.Errorf("JAAS 配置未找到 LoginModule（例如 org.apache.kafka.common.security.plain.PlainLoginModule）")
	}
	module := body[loc[0]:loc[1]]
	options := map[string]string{}
	for _, m := range jaasOptionRe.FindAllStringSubmatch(body[loc[1]:], -1) {
		key := m[1]
		val := m[2]
		if len(val) >= 2 && strings.HasPrefix(val, `"`) && strings.HasSuffix(val, `"`) {
			if unq, err := strconv.Unquote(val); err == nil {
				val = unq
			} else {
				val = val[1 : len(val)-1]
			}
		}
		options[key] = val
	}
	cfg := &JAASConfig{
		Section:     section,
		LoginModule: module,
		Options:     options,
		Username:    options["username"],
		Password:    options["password"],
	}
	// Broker-style blocks may only declare user_<name>="<password>".
	if cfg.Username == "" {
		for k, v := range options {
			if strings.HasPrefix(k, "user_") {
				cfg.Username = strings.TrimPrefix(k, "user_")
				if cfg.Password == "" {
					cfg.Password = v
				}
				break
			}
		}
	}
	lowerModule := strings.ToLower(module)
	switch {
	case strings.Contains(lowerModule, "plainloginmodule"):
		cfg.Mechanism = SASLPlain
	case strings.Contains(lowerModule, "scramloginmodule"):
		// ScramLoginModule serves both SCRAM-SHA-256 and SCRAM-SHA-512; the
		// more common SHA-512 is the default and the UI lets users switch.
		cfg.Mechanism = SASLScramSHA512
	case strings.Contains(lowerModule, "oauthbearer"):
		return nil, fmt.Errorf("暂不支持 OAuthBearer JAAS 登录模块")
	case strings.Contains(lowerModule, "krb5") || strings.Contains(lowerModule, "gssapi"):
		return nil, fmt.Errorf("暂不支持 Kerberos/GSSAPI JAAS 登录模块")
	default:
		return nil, fmt.Errorf("不支持的 JAAS LoginModule：%s", module)
	}
	if cfg.Username == "" || cfg.Password == "" {
		return nil, fmt.Errorf("JAAS 配置缺少 username 或 password 选项")
	}
	return cfg, nil
}

// EffectiveSASL resolves the SASL mechanism and credentials from the form
// fields, falling back to an enabled sasl.jaas.config extra property.
func (p ClusterProfile) EffectiveSASL() (mechanism, username, password string, err error) {
	mechanism = strings.ToUpper(strings.TrimSpace(p.SASLMechanism))
	if mechanism == "" {
		mechanism = SASLPlain
	}
	username = p.SASLUsername
	password = p.SASLPassword
	for _, item := range p.ExtraProperties {
		if !item.Enabled {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(item.Key), "sasl.jaas.config") {
			continue
		}
		if strings.TrimSpace(item.Value) == "" {
			continue
		}
		cfg, perr := ParseJAAS(item.Value)
		if perr != nil {
			return "", "", "", fmt.Errorf("扩展属性 sasl.jaas.config 解析失败：%w", perr)
		}
		if username == "" {
			username = cfg.Username
		}
		if password == "" {
			password = cfg.Password
		}
		if cfg.Mechanism != "" && (mechanism == "" || mechanism == SASLPlain) {
			mechanism = cfg.Mechanism
		}
	}
	return mechanism, username, password, nil
}

// stripJAASComments removes //, # and /* */ comments while preserving quoted
// option values.
func stripJAASComments(s string) string {
	var b strings.Builder
	inQuote := false
	escaped := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inQuote {
			b.WriteByte(ch)
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
			} else if ch == '"' {
				inQuote = false
			}
			continue
		}
		if ch == '"' {
			inQuote = true
			b.WriteByte(ch)
			continue
		}
		if ch == '#' || (ch == '/' && i+1 < len(s) && s[i+1] == '/') {
			for i < len(s) && s[i] != '\n' {
				i++
			}
			b.WriteByte('\n')
			continue
		}
		if ch == '/' && i+1 < len(s) && s[i+1] == '*' {
			i += 2
			for i+1 < len(s) && !(s[i] == '*' && s[i+1] == '/') {
				i++
			}
			i++
			b.WriteByte(' ')
			continue
		}
		b.WriteByte(ch)
	}
	return b.String()
}

// jaasBraceBody returns the text between the first '{' and its matching '}'.
func jaasBraceBody(s string) (string, bool) {
	depth := 0
	inQuote := false
	escaped := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inQuote {
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
			} else if ch == '"' {
				inQuote = false
			}
			continue
		}
		switch ch {
		case '"':
			inQuote = true
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				if len(s) < 2 || s[0] != '{' {
					return "", false
				}
				return s[1:i], true
			}
		}
	}
	return "", false
}
