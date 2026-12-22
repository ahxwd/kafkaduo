// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package i18n

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// TestCatalogCoversEveryLiteralKey scans every non-test Go source file for
// literal translation keys passed to tr / trf / i18n.T / i18n.Tf and verifies
// each one has a non-empty English translation. This keeps newly added UI
// copy from silently falling back to Chinese in the English interface.
func TestCatalogCoversEveryLiteralKey(t *testing.T) {
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	call := regexp.MustCompile(`\b(?:tr|trf|i18n\.T|i18n\.Tf)\(\s*"((?:[^"\\]|\\.)*)"(\s*\+)?`)
	skipDirs := map[string]bool{
		".git": true, ".workbuddy": true, "website": true, "output": true,
		"docs": true, "node_modules": true, "vendor": true,
	}

	missing := map[string][]string{}
	checked := 0
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root && skipDirs[d.Name()] {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, m := range call.FindAllStringSubmatch(string(src), -1) {
			// A literal followed by "+" is only a concatenation fragment,
			// not a standalone catalog key.
			if m[2] != "" {
				continue
			}
			key, err := strconv.Unquote(`"` + m[1] + `"`)
			if err != nil {
				continue
			}
			checked++
			en, ok := Catalog[key]
			if !ok || en == "" {
				rel, _ := filepath.Rel(root, path)
				missing[key] = append(missing[key], rel)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk source tree: %v", err)
	}
	if checked < 500 {
		t.Fatalf("only %d translation keys scanned; scanner likely broken", checked)
	}
	if len(missing) > 0 {
		for key, files := range missing {
			t.Errorf("missing English translation for %q (used in %s)", key, strings.Join(uniqueStrings(files), ", "))
		}
	}
	t.Logf("verified %d literal translation keys against %d catalog entries", checked, len(Catalog))
}

func uniqueStrings(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}
