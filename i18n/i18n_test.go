// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package i18n

import (
	"regexp"
	"testing"
)

func TestNormalizeAndSet(t *testing.T) {
	cases := map[string]string{
		"":          LanguageChinese,
		"zh-CN":     LanguageChinese,
		"zh":        LanguageChinese,
		"en":        LanguageEnglish,
		"en-US":     LanguageEnglish,
		"en_US":     LanguageEnglish,
		" English ": LanguageEnglish,
		"fr-FR":     LanguageChinese,
	}
	for in, want := range cases {
		if got := Normalize(in); got != want {
			t.Errorf("Normalize(%q) = %q, want %q", in, got, want)
		}
	}

	Set(LanguageEnglish)
	t.Cleanup(func() { Set(LanguageChinese) })
	if Current() != LanguageEnglish || !IsEnglish() {
		t.Fatalf("Current() = %q, want English", Current())
	}
	if got := T("新建连接"); got != "New Connection" {
		t.Errorf("T(新建连接) = %q, want New Connection", got)
	}
	if got := Tf("%d 个 Topic", 3); got != "3 Topics" {
		t.Errorf("Tf = %q, want 3 Topics", got)
	}

	Set(LanguageChinese)
	if Current() != LanguageChinese || IsEnglish() {
		t.Fatalf("Current() = %q, want Chinese", Current())
	}
	if got := T("新建连接"); got != "新建连接" {
		t.Errorf("T in Chinese = %q, want source text", got)
	}
	if got := T("未收录的字符串"); got != "未收录的字符串" {
		t.Errorf("missing translation = %q, want source text", got)
	}
}

func TestCatalogVerbsMatchSource(t *testing.T) {
	verb := regexp.MustCompile(`%[-+#0-9.]*[a-zA-Z%]`)
	for zh, en := range Catalog {
		if en == "" {
			t.Errorf("empty translation for %q", zh)
			continue
		}
		want := verb.FindAllString(zh, -1)
		got := verb.FindAllString(en, -1)
		if len(want) != len(got) {
			t.Errorf("format verbs differ for %q -> %q: %v vs %v", zh, en, want, got)
			continue
		}
		for i := range want {
			if want[i] != got[i] {
				t.Errorf("format verb %d differs for %q -> %q: %q vs %q", i, zh, en, want[i], got[i])
			}
		}
	}
}

func TestCatalogCoversCoreViews(t *testing.T) {
	for _, key := range []string{"新建连接", "基础信息", "接入发现方式", "ZooKeeper 发现", "Kafka 集群版本", "设置", "界面语言", "实时消费"} {
		en, ok := Catalog[key]
		if !ok || en == "" || en == key {
			t.Errorf("Catalog missing English translation for %q (got %q)", key, en)
		}
	}
}
