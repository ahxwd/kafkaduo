// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"mygo-kafkatool/kafka"
)

// Template documents are credential-free connection bundles shared between
// people and environments. They are ordinary JSON: `kind` marks the document
// so a plain connections export can never be mistaken for a template, and
// every profile has been through kafka.SanitizeTemplateProfile before it is
// written.

// TemplateKind is the marker string of a template document.
const TemplateKind = "kafkaduo-connection-template"

// MaxTemplateBytes caps the raw size of a template document before parsing.
const MaxTemplateBytes = 16 << 20 // 16 MiB

// templateFile is the JSON shape of an exported connection template.
type templateFile struct {
	Version     int                    `json:"version"`
	Kind        string                 `json:"kind"`
	ExportedAt  string                 `json:"exported_at"`
	Folders     []string               `json:"folders,omitempty"`
	Connections []kafka.ClusterProfile `json:"connections"`
}

// ExportTemplates serializes the given profiles (and their folder paths) as
// an indented JSON template with every credential stripped. The profiles are
// sanitized here — callers cannot accidentally leak a password by passing an
// unsanitized list.
func ExportTemplates(profiles []kafka.ClusterProfile, folders []string) ([]byte, error) {
	clean := make([]kafka.ClusterProfile, 0, len(profiles))
	for _, p := range profiles {
		c := kafka.SanitizeTemplateProfile(p.Clone())
		c.Normalize()
		clean = append(clean, c)
	}
	doc := templateFile{
		Version:     fileVersion,
		Kind:        TemplateKind,
		ExportedAt:  time.Now().Format(time.RFC3339),
		Folders:     folders,
		Connections: clean,
	}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, err
	}
	return raw, nil
}

// ImportTemplates parses a template document (or a plain profile array for
// tolerance) and returns its connections and folder paths. It does not
// validate folder depth or capacity caps — those belong to the applying
// state layer, which knows the current configuration. Connection IDs are
// left as-is: conflict resolution decides which IDs survive.
func ImportTemplates(raw []byte) (connections []kafka.ClusterProfile, folders []string, err error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, nil, errors.New("模板内容为空")
	}
	if len(trimmed) > MaxTemplateBytes {
		return nil, nil, fmt.Errorf("模板文件超过大小上限（%d MiB）", MaxTemplateBytes/(1<<20))
	}
	var doc templateFile
	if strings.HasPrefix(trimmed, "[") {
		var profiles []kafka.ClusterProfile
		if jerr := json.Unmarshal([]byte(trimmed), &profiles); jerr != nil {
			return nil, nil, fmt.Errorf("解析连接数组失败：%w", jerr)
		}
		return profiles, nil, nil
	}
	if jerr := json.Unmarshal([]byte(trimmed), &doc); jerr != nil {
		return nil, nil, fmt.Errorf("解析连接模板失败：%w", jerr)
	}
	if doc.Kind != "" && doc.Kind != TemplateKind {
		return nil, nil, errors.New("不是 KafkaDuo 连接模板文件（kind 不匹配）")
	}
	return doc.Connections, doc.Folders, nil
}
