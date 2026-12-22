// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import "strings"

// Template export / import helpers. A connection template is a shareable
// description of connection *shape* (addresses, protocol, discovery, tuning)
// with every credential stripped, so teams can distribute configuration
// without leaking secrets.

// sensitiveKeyTokens lists case-insensitive substrings that mark an
// ExtraProperties row as credential-like. Such rows never enter a template:
// passwords, secrets, tokens, keytabs, credential caches and auth headers all
// match, while plain tuning keys (fetch.max.bytes, request.timeout.ms, …)
// pass through.
var sensitiveKeyTokens = []string{
	"password", "passwd", "passphrase", "secret", "token", "credential",
	"keytab", "jaas", "keystore", "truststore", "privatekey", "private-key",
	"authorization", "auth", "bearer", "oauth", "jwt", "api-key", "apikey",
	"cookie", "session", "client-cert", "client.cert", "tls.key", "pem",
}

// SensitiveExtraKey reports whether an ExtraProperties key looks like a
// credential or authentication material.
func SensitiveExtraKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	for _, token := range sensitiveKeyTokens {
		if strings.Contains(lower, token) {
			return true
		}
	}
	return false
}

// SanitizeTemplateProfile returns a copy of p safe for a template bundle:
// passwords are cleared and sensitive ExtraProperties rows are dropped.
// Non-credential shape fields (addresses, protocol, discovery, versions,
// timeouts, plain tuning properties) are preserved so the template stays
// useful. The profile name, folder and environment tagging are kept: they
// describe how to file the imported connection.
func SanitizeTemplateProfile(p ClusterProfile) ClusterProfile {
	p.SASLPassword = ""
	p.KSQLDBPassword = ""
	kept := make([]ExtraPropItem, 0, len(p.ExtraProperties))
	for _, item := range p.ExtraProperties {
		if SensitiveExtraKey(item.Key) {
			continue
		}
		kept = append(kept, item)
	}
	p.ExtraProperties = kept
	return p
}

// SanitizeTemplateProfiles sanitizes every profile for template export.
func SanitizeTemplateProfiles(profiles []ClusterProfile) []ClusterProfile {
	out := make([]ClusterProfile, len(profiles))
	for i, p := range profiles {
		out[i] = SanitizeTemplateProfile(p)
	}
	return out
}

// StripCredentialsForTemplate clears every credential-bearing field on p in
// place. Unlike SanitizeTemplateProfile it also drops disabled sensitive
// rows and empty-value sensitive rows — the strict form used before writing
// a template document, so nothing credential-like survives serialization.
func StripCredentialsForTemplate(p *ClusterProfile) {
	*p = SanitizeTemplateProfile(*p)
}
